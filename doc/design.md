# tributary design notes

## Layers

| Layer | Code | Threads | Converts record data |
|---|---|---|---|
| Factories | `VarFactoryResolver` (Java), on top of delegating-connector | none | no |
| Toolkit | `config`, `task-configs`, `codec`, `data`, `headers`, `converters`, `realm`, `mdc` | none | only when called |
| Adapter | `vthread`, `vthread.*` | supervisors, lanes, unit loops | no |

The plugin classes, the interfaces they forward to, the plugin layer of the config and the reasons for each are
delegating-connector's, and its design notes describe them. This file covers what tributary adds.

## Factories as vars

delegating-connector resolves `connector.factory` and `task.factory` through `FactoryResolver`s it finds with
`ServiceLoader`. Tributary registers `VarFactoryResolver`, which claims every name with a slash: class names never
contain one, and qualified symbols always do.

- **The var holds a fn of `[props existing]`** that returns an instance of the interface: usually a `reify`, or a
  `deftype` when the instance carries fields. Clojure cannot `reify` Connect's abstract classes, which is why
  delegating-connector mirrors them as interfaces.
- **Clojure loads lazily.** The resolver touches Clojure only inside `resolve`, so the worker's plugin scanner never
  starts the Clojure runtime.
- **The value is checked.** A var that cannot be loaded, does not exist, or holds a non-fn is a `ConnectException`
  naming the var. Maps, sets, vectors, keywords and symbols implement `IFn` but are rejected. Clojure throws checked
  exceptions without declaring them (a missing namespace is a `FileNotFoundException`), so the resolver catches
  `Exception`.
- **Calls go through the var**, so redefining it at a REPL takes effect on the next factory call.

## Validation in Clojure

`config/validate` (the usual implementation of the second layer) runs `ConfigDef.validate`, then malli on the keys
that passed, then the spec's cross-field `:validate` on a config that is otherwise valid. `config/parse!` in `start`
runs the same evaluation and throws a `ConnectException` listing every message. Messages never include values. Both
read only the spec's keys, so the plugin-layer keys in a task config do not disturb them.

## Threads and structured concurrency

`StructuredTaskScope` is lexical: the thread that opens a scope must fork into it, join it and close it. Kafka Connect
is callback-based. `put`, `preCommit`, `open` and `close` run on the worker's task thread; a source task's `stop`
runs on another thread, and `commitRecord` on the producer's callback thread. So:
- Each task, and each source connector's monitor, starts one **supervisor** virtual thread. The supervisor owns a
  long-lived `:await-all` scope and forks lanes or unit loops into it.
- Callbacks talk to the supervisor only through queues and atoms. A non-owner thread cannot fork; the JDK throws
  `WrongThreadException`.
- Bounded work uses short nested scopes:
  - each `:process` call, which `vthread.record.timeout.ms` interrupts;
  - fan-out inside a record (`scope/pmap-bounded`);
  - each monitor read.
- `stop` signals the lanes and gives them three quarters of `vthread.shutdown.timeout.ms`. It then interrupts the
  supervisor, which cancels the scope and interrupts every lane, and closes the emit producer in whatever time is
  left. It always returns, and logs if a lane ignored the interrupt. The library's own shutdown fits in that budget
  (4 s by default, below Connect's 5 s `task.shutdown.graceful.timeout.ms`); the definition's `:stop` runs after it.
- Forked threads get the caller's Clojure bindings and SLF4J MDC (`mdc/convey`), so the worker's
  `connector.context` and the lineage fields (`kafka_topic`, `kafka_partition`, `kafka_offset`, `unit`,
  `source_partition`) appear on every log line.

`vthread.scope` is the only namespace that names `StructuredTaskScope`. JDK 25 ships it as a preview API that works
from Clojure without `--enable-preview`. The API changed in 21 and 26; when it moves again, only that file changes.
CI is pinned to `temurin-25`.

### Carrier threads

Virtual threads share a small pool of carrier threads, one per CPU unless
`-Djdk.virtualThreadScheduler.parallelism` says otherwise. A worker with two carriers and work that blocks them can
starve everything else in the JVM, health checks included, and a worker often runs dozens of connectors. So:
- each task caps its unfinished records (`vthread.max.in.flight`) and nothing forks without a bound;
- CPU-heavy or JNI work (anything that pins a carrier) belongs on platform threads, via `:thread :platform` in the
  definition;
- size the scheduler deliberately before moving many connectors over.

## Sink offsets and errors

Offsets, lanes, pausing and revocation use a record's original consumer coordinates (`originalTopic`,
`originalKafkaPartition`, `originalKafkaOffset`), because the worker keys commits, rebalances and pause/resume that
way. A transformation that renames the topic (RegexRouter, for example) changes `.topic` but not those.

- `put` registers each record with the offset tracker, then enqueues it on its lane. The lane decodes nothing;
  `:process` gets the raw `SinkRecord`.
- A record is done when one of these happens:
  - `:process` returned and every emitted record was acknowledged;
  - `:on-error` handled the failure and its emits were acknowledged;
  - under `errors.tolerance=all`, the dead letter queue acknowledged the report, or no queue is configured and the
    record was skipped.
- `preCommit` returns, per partition, the oldest offset still unfinished. When a partition has no unfinished
  records it returns the worker's offset, which also covers records a transformation filtered out.
- `put` never throws `RetriableException`, because the worker would redeliver the whole batch. Retriable failures
  (`RetriableException`, or `ex-info` with `:kafka.connect/retriable true`) are retried inside the lane with
  exponential backoff and jitter, until `vthread.retry.timeout.ms`.
- Under `errors.tolerance=none` the failure is stored and the lane stops. The next `put` or `preCommit` throws it as
  a `ConnectException`, and the worker fails the task. The failed record's offset is never committed.
- Backpressure: `put` pauses a partition when it holds `vthread.partition.buffer.max` unfinished records, and every
  partition when the task holds `vthread.max.in.flight`. It resumes them at half those marks. Only the task thread
  pauses and resumes; the consumer is not thread-safe. While anything is paused or in flight, `put` sets
  `SinkTaskContext.timeout(100)`, which bounds the worker's next consumer poll so `put` runs again soon.
- `close(revoked)` gives the revoked lanes `vthread.revoke.timeout.ms` to finish their current record, interrupts
  them, drops their offsets and resumes the partitions. The new owner reprocesses anything unfinished
  (at-least-once).

## Source units

- The connector's `:units` fn returns ids such as realm names or `[realm service]` pairs.
- `taskConfigs` splits the sorted ids across tasks under `task.units`. Task configs carry ids only; a task
  resolves settings and secrets itself.
- The monitor re-reads the units against a fresh snapshot and calls `requestTaskReconfiguration` when the set
  changes. That restarts every task of the connector, so a unit must be safe to stop and reopen from its stored
  offset.
- A unit loop:
  1. opens the unit with the offset stored for its source partition (`{"unit" (pr-str unit)}` by default);
  2. polls on its own schedule;
  3. queues records on a bounded queue, which the worker drains through `poll`.
- Failures back off per unit, from 5 s to 5 min by default; the other units keep running.
- `commitRecord(record, metadata)` is routed to the producing unit and runs `:ack` on that unit's thread. A nil
  metadata means the record was filtered or dropped, not written.

## Multi-realm rules

- Routing keys come only from admin-controlled settings, such as an accounts database or the connector's own config.
  Never route from data a realm's users can edit. If routes came from realm data, anyone who can edit their own
  realm's records could claim another realm's key and receive its records, or make the key ambiguous so its records
  stop arriving.
- A key claimed by more than one realm routes nowhere and is reported (`realm/index` `:ambiguous`).
- Re-read the source on each refresh. A refresh loop that re-queries one database value never sees a change.
- Keep resolved secrets out of task configs. The worker stores task configs in its config topic and shows them on
  `/connectors/<name>/tasks`.
- Pool per-realm resources (`realm/resource-pool`) and close them when the task stops, rather than opening a session
  on every `put`.

A `RealmSource` over a database belongs in the application that owns the database, which keeps database clients out
of this library.

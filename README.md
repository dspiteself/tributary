# tributary

Write Kafka Connect connectors in Clojure. Tributary builds on
[delegating-connector](https://github.com/dspiteself/delegating-connector), a small Kotlin library with no Clojure
in it, and has three layers:

1. **Factories.** Kafka Connect makes a connector extend abstract classes (`SinkConnector`, `SinkTask`, ...).
   delegating-connector mirrors them as interfaces (`ISinkConnector`, `ISinkTask`, `ISourceConnector`,
   `ISourceTask`), and its four plugin classes forward every Connect call to an instance of the matching interface,
   built by the factory the config names. Tributary registers a factory resolver with it, so a factory can be a
   Clojure var holding a fn of `[props existing]`.
2. **Conversion toolkit.** Explicit functions for bytes, Connect data and headers, plus `Converter` classes for EDN,
   Transit and JSON. Nothing converts record data for you. `config` turns one malli schema into a `ConfigDef`, a
   parser and the validation the worker's REST API runs.
3. **Virtual-thread adapter.** An optional factory builder that takes a higher-level definition (`:process`, emits,
   work units). It runs records on virtual threads under structured scopes and owns offsets, retries, emits and
   shutdown.

The worker and the library must agree on these versions:
- Kafka Connect 3.7.0, the version the tests run against.
- JDK 21 or later for the factories and the toolkit.
- JDK 25 for the adapter, which uses the `StructuredTaskScope` preview API (JEP 505). It works without
  `--enable-preview`.

## Build

```bash
clojure -T:build compile-java
```

Git and `:local/root` consumers run `clojure -X:deps prep` instead; `:deps/prep-lib` compiles the resolver and the
converter classes into `target/classes`. The Kafka libraries are not dependencies, because the worker provides them.
The `:kafka` alias pins the version the tests run against.

Until delegating-connector is published, build it first and install it in your local Maven repository:

```bash
git clone https://github.com/dspiteself/delegating-connector
cd delegating-connector && ./gradlew publishToMavenLocal
```

To build `target/tributary-0.1.0-SNAPSHOT.jar`:

```bash
clojure -T:build jar
```

## Installing in a Connect worker

Put these jars in one directory under the worker's `plugin.path`, or all on the worker's classpath:
- delegating-connector and its `kotlin-stdlib` dependency;
- tributary and its dependencies, Clojure included;
- your connector code.

delegating-connector finds tributary's resolver with `ServiceLoader` on its own class loader, so they must share
a plugin directory.

## A connector on the interfaces

`connector.factory` names a factory var: a fn of `[props existing]` that returns an `ISinkConnector` or
`ISourceConnector`. Any name with a slash is a var; delegating-connector resolves names without one as Java classes.
The connector's `taskFactory()` names the task factory var, the counterpart of Connect's `taskClass()`, and the
plugin writes it into every task config as `task.factory`.

```clojure
(ns my.connectors.audit
  (:require [tributary.codec :as codec]
            [tributary.config :as config]
            [tributary.task-configs :as task-configs])
  (:import (io.github.dspiteself.delegating ISinkConnector ISinkTask)
           (org.apache.kafka.connect.sink SinkRecord)))

(def spec
  (config/spec [:map
                [:target.url {:doc "Where records go." :importance :high} [:string {:min 1}]]
                [:target.password {:connect/type :password} :string]
                [:batch.size {:default 100} [:int {:min 1}]]]
               {:validate (fn [c] (when (= "http://localhost" (:target.url c))
                                    {:target.url ["must not be localhost"]}))}))

(defn connector [_props existing]
  (or existing
      (let [props (atom nil)]
        (reify ISinkConnector
          (version [_] "1.0.0")
          (config [_] (config/config-def spec))
          (validate [_ p] (config/validate spec p))
          (start [_ p] (config/parse! spec p) (reset! props (into {} p)))
          (taskFactory [_] "my.connectors.audit/task")
          (taskConfigs [_ max-tasks] (task-configs/copies @props max-tasks))
          (stop [_])))))

(defn task [_props _existing]
  (let [codec (codec/edn)]
    (reify ISinkTask
      (version [_] "1.0.0")
      (start [_ p] (config/parse! spec p))
      (put [_ records]
        (doseq [^SinkRecord r records]
          (let [value (codec/decode codec (.value r))]
            ...)))
      (stop [_]))))
```

Connector config:

```properties
connector.class=io.github.dspiteself.delegating.DelegatingSinkConnector
connector.factory=my.connectors.audit/connector
topics=audit
target.url=https://audit.example
target.password=${file:/secrets/audit.properties:password}
```

The contract:
- **Required methods match Connect's abstract ones.** Connect's concrete methods are interface defaults with the
  same behavior: `preCommit` flushes and returns the offered offsets, `validate` checks against `config()`,
  `alterOffsets` returns false, and `open`, `close`, `commit` and `commitRecord` do nothing.
- **Factories are cheap and side-effect free.** The worker calls them, with `existing` nil, to answer `validate`,
  `config` and offset requests on a connector it never starts. Real work belongs in `start`.
- **`existing`** is the instance the plugin used before. After `reconfigure` it is the stopped previous connector,
  which the factory may return again. Task objects are new on every start, so a task factory nearly always gets nil.
- **Factory errors are reported, not thrown.** A factory that cannot be loaded, throws, or returns the wrong
  interface is a validation error on `connector.factory`, and a `ConnectException` at start.
- **Task configs must map strings to strings.** A `preCommit` that returns null fails the task.

delegating-connector's documentation has the details. `examples/clj/examples/core_sink.clj` is a complete
example.

### Config layers

A connector's configuration has two layers:

| Layer | Keys | Known |
|---|---|---|
| Plugin (`DelegatingConfig`) | `connector.factory`; in task configs also `task.factory`, `task.index`, `task.units` | always |
| Implementation | the keys its `config()` defines | once `connector.factory` is resolved |

- **`config()`** is called with no props, so the generic plugin returns `connector.factory` alone. A named plugin
  (below) fixes its factory, so its `config()` adds the implementation's keys.
- **`validate(props)`** checks the plugin layer, then resolves the factory and runs the implementation's `validate`.
  On the generic plugin, the worker shows the implementation's errors without key docs.
- **Task configs.** The plugin writes `connector.factory`, `task.factory` and `task.index` into every task config,
  so a task can always resolve both factories. `taskConfigs` returns the implementation's keys, plus `task.units`
  when it assigns work units (`task-configs/group-units`). The task plugin checks these keys before it calls the
  task factory, because the worker never validates task configs.
- **Reserved keys.** An implementation's `config()` must not define a plugin-layer key, and a connector config must
  not set `task.factory`, `task.index` or `task.units`. Both are validation errors; a task key in a connector config
  also fails the connector at start.

## Config and validation

`(config/spec schema {:validate f})` takes a malli map schema, in which each entry is one config key. From it,
`config-def`, `validate` and `parse!`:
- builds the plugin's `ConfigDef`, with types, defaults, docs, groups, enum recommenders and `PASSWORD` keys;
- parses the props into a typed map (`{:target.url "..." :batch.size 100}`);
- validates every key and attaches each message to the key it is about.

An implementation's `validate` runs the same checks as `parse!` in `start`, without starting anything. So both
`PUT /connector-plugins/DelegatingSinkConnector/config/validate` and `PUT /connectors/<name>/config` reject a bad config
before a task runs.

Entry properties:

| Property | Meaning |
|---|---|
| `:doc` | Documentation |
| `:default` | Default value; makes the key optional |
| `:optional` | Optional without a default |
| `:importance` | `:high`, `:medium`, `:low` |
| `:group`, `:display`, `:width`, `:dependents` | Shown by Connect UIs |
| `:connect/type` | Overrides the inferred type, e.g. `:password` |

Extra schemas cover common config shapes: `config/duration` (`"PT5M"`) and `(config/edn-of schema)` for a value
written as EDN.

A password stays an `org.apache.kafka.common.config.types.Password` in the parsed config, so it prints as `[hidden]`.
Call `(.value password)` where the secret is used, and prefer worker config providers (`${file:...}`) to plaintext.

## Named plugins

The generic plugin documents only `connector.factory`, because the worker calls `config()` without props, before
any factory is resolved. A connector that should appear under its own name, with its own key docs at
`GET /connector-plugins/<name>/config`, is a one-line Java subclass naming its factory:

```java
public final class AuditSinkConnector extends io.github.dspiteself.delegating.DelegatingSinkConnector {
    public AuditSinkConnector() { super("my.connectors.audit/connector"); }
}
```

The plugin adds its factory to the props it passes on, so its tasks still find the connector. Register the class in
`META-INF/services/org.apache.kafka.connect.sink.SinkConnector`. Workers running with
`plugin.discovery=service_load`, or the hybrid modes that warn or fail, need that manifest.

## Explicit conversion

Configure the worker's converters as usual. A connector then converts what arrives itself.

Bytes or strings, from `ByteArrayConverter` or `StringConverter`:

```clojure
(codec/decode (codec/edn) (.value record))
(codec/decode (codec/json {:key-fn keyword}) (.value record))
;; content-type.<topic> config keys
(let [codecs (codec/topic-codecs props)]
  (codec/decode (codec/topic-codec codecs (.topic record)) (.value record)))
```

Connect data, from a schemaful JsonConverter, Avro or Protobuf:

```clojure
(data/connect->clj (.valueSchema record) (.value record))   ; Struct -> map, logical types -> java.time
(data/clj->connect (data/malli->schema Order) order)          ; map -> Struct for a schemaful converter
(data/coerce! Order value)                                    ; malli validation that throws ex-info
```

Headers, including `SimpleHeaderConverter`'s type inference:

```clojure
(headers/string (.headers record) "realm")   ; "42" stays "42" even if inferred as a Long
```

Every codec reads and writes UTF-8. A failed decode throws and never returns partial data.

## Converters

| Class | Settings |
|---|---|
| `io.github.dspiteself.tributary.converters.EdnConverter` | `edn.readers`, `edn.data.readers`, `edn.unknown.tags` |
| `io.github.dspiteself.tributary.converters.TransitConverter` | `transit.format` (`json`, `json-verbose`, `msgpack`), `transit.read.handlers`, `transit.write.handlers` |
| `io.github.dspiteself.tributary.converters.ClojureJsonConverter` | `json.keywordize.keys`, `json.bigdec` |

These converters:
- decode to schemaless Clojure data and encode Clojure data;
- reject a `Struct` with a message pointing at `data/struct->map`;
- pass tombstones through;
- serve as header converters too;
- expose a `ConfigDef`, so the worker validates `value.converter.*` keys.

## The virtual-thread adapter

```clojure
(ns my.connectors.echo
  (:require [tributary.codec :as codec]
            [tributary.vthread :as vthread]))

(def connector
  (vthread/sink
   {:config  [:map [:echo.tag {:default "echo"} :string]]
    :outputs #{:result}
    :process (fn [{:keys [config]} record]
               [{:output :result
                 :value  (assoc (codec/decode (codec/edn) (.value record)) :tag (:echo.tag config))}])}))
```

`vthread/sink` returns a connector factory, so the config is just `connector.factory=my.connectors.echo/connector`.
Its tasks come from the library's `vthread/sink-task`, which finds the definition through the task config's
`connector.factory`.

How the sink adapter runs:
- **Lanes.** Each partition gets a lane, a virtual thread that processes its records in order. A `:lane-key` spreads
  a partition across `vthread.lanes.per.partition` lanes and keeps same-key order.
- **Commits.** The task commits, per partition, up to the oldest record not yet done.
- **Emits.** A record that emits is done only when the broker acknowledges every emitted record. Each `:output`
  writes to `output.<name>.topic` through `output.<name>.converter`, which defaults to `EdnConverter`.
- **Failures.** A failure is retried in the lane if it is retriable. After that, Connect's `errors.tolerance`
  decides: `none` fails the task; `all` reports the record to the dead letter queue (or skips it when none is set).
  `:on-error` can emit to an error output instead.
- **Backpressure.** Partitions are paused at `vthread.partition.buffer.max` or `vthread.max.in.flight` and resumed
  as lanes drain. Only the worker's task thread calls pause and resume.
- **Shutdown.** `stop` fits the lanes and the emit producer into `vthread.shutdown.timeout.ms` (4 s, below Connect's
  5 s graceful timeout). Lanes get most of it to finish their current record and are then interrupted. `stop` always
  returns.
- **Coordinates.** Offsets and pausing follow each record's original consumer partition and offset, so a
  topic-renaming transformation is safe.

How the source adapter runs:
- The connector reads its work units (`:units`, e.g. realms) and splits them across tasks as ids only. It re-reads
  them every `vthread.units.refresh.interval.ms` and reconfigures tasks when they change.
- Each unit runs in its own loop: it opens from its stored offset, polls on its own schedule and backs off on its
  own when it fails.
- `:ack` runs on the unit's thread after the worker's `commitRecord`, so a side effect such as deleting a file
  happens only once the record is written.

See `doc/design.md` for the threading model.

## Multi-realm helpers

`tributary.realm` has three helpers:
- **`RealmSource`** snapshots realm settings from an admin-controlled source.
- **`index`/`route`** route a key from a record to exactly one realm, using only those settings. A key claimed by two
  realms routes nowhere.
- **`resource-pool`** holds per `[realm service]` connections or sessions. It opens them lazily, retires idle, old or
  failed ones, and closes them together.

`examples/clj/examples/realm_router_sink.clj` uses all three.

## Tests

The tests need delegating-connector in your local Maven repository (see Build).

```bash
clojure -T:build prep-tests
clojure -M:kafka:test                         # all suites
clojure -M:kafka:test --focus :core           # also :toolkit, :vthread, :integration
```

The `:integration` suite starts an embedded broker and Connect worker, which takes about a minute. It runs the
example connectors through the REST API.

## License

Copyright 2026 Tyler Tallman. Licensed under the [Apache License, Version 2.0](LICENSE).

;; Copyright 2026 Tyler Tallman
;; SPDX-License-Identifier: Apache-2.0

(ns tributary.vthread.sink
  "Sink task runtime of the virtual-thread adapter.

  Records are handed to lanes. A lane is a virtual thread forked by the
  task's supervisor; it processes its records one at a time, in offset order.
  By default there is one lane per TopicPartition. With a :lane-key, records
  of a partition are spread over vthread.lanes.per.partition lanes by
  (mod (hash key) n), so records with the same key stay in order.

  Threads:
  - put, pre-commit, open, close and stop run on the worker's task thread.
    Only that thread calls SinkTaskContext.pause/resume/timeout, because the
    worker's consumer is not thread-safe.
  - Lanes only touch the offset tracker, the emitter and the errant record
    reporter, which are thread-safe.

  A record is done when its :process call returned and every record it
  emitted was acknowledged, or when its failure was handled. pre-commit
  commits, per partition, up to the oldest record that is not done.

  Offsets, lanes and pausing use a record's original consumer coordinates
  (originalTopic, originalKafkaPartition, originalKafkaOffset), which is how
  the worker keys commits, rebalances and pause/resume. A transformation that
  renames the topic does not change them."
  (:require [clojure.tools.logging :as log]
            [tributary.mdc :as mdc]
            [tributary.task-configs :as task-configs]
            [tributary.vthread.emit :as emit]
            [tributary.vthread.errors :as errors]
            [tributary.vthread.offsets :as offsets]
            [tributary.vthread.scope :as scope])
  (:import (java.util ArrayList Collection Map)
           (java.util.concurrent LinkedBlockingQueue)
           (org.apache.kafka.common TopicPartition)
           (org.apache.kafka.connect.errors ConnectException)
           (org.apache.kafka.connect.sink ErrantRecordReporter SinkRecord SinkTaskContext)))

(set! *warn-on-reflection* true)

(def config-entries
  [[:vthread.max.in.flight
    {:default 1000 :group "Virtual threads"
     :doc     "Unfinished records a task may hold before it pauses all of its partitions."}
    [:int {:min 1}]]
   [:vthread.partition.buffer.max
    {:default 200 :group "Virtual threads"
     :doc     "Unfinished records a partition may hold before it is paused."}
    [:int {:min 1}]]
   [:vthread.lanes.per.partition
    {:default 8 :group "Virtual threads"
     :doc     "Lanes per partition when the definition has a :lane-key."}
    [:int {:min 1 :max 1024}]]
   [:vthread.record.timeout.ms
    {:default 300000 :group "Virtual threads"
     :doc     "Time a :process call may take before it is interrupted and fails."}
    [:int {:min 1}]]
   [:vthread.retry.timeout.ms
    {:default 60000 :group "Virtual threads"
     :doc     "How long a record failing with a retriable error is retried."}
    [:int {:min 0}]]
   [:vthread.retry.backoff.ms
    {:default 200 :group "Virtual threads" :doc "First retry delay."}
    [:int {:min 1}]]
   [:vthread.retry.backoff.max.ms
    {:default 10000 :group "Virtual threads" :doc "Longest retry delay."}
    [:int {:min 1}]]
   [:vthread.batch.max.records
    {:default 500 :group "Virtual threads"
     :doc     "Most records handed to one :process-batch call."}
    [:int {:min 1}]]
   [:vthread.shutdown.timeout.ms
    {:default 4000 :group "Virtual threads"
     :doc     "Time lanes get to finish their current record when the task stops, before they are interrupted."}
    [:int {:min 0}]]
   [:vthread.revoke.timeout.ms
    {:default 4000 :group "Virtual threads"
     :doc     "Time lanes of revoked partitions get to finish their current record before they are interrupted."}
    [:int {:min 0}]]])

(def ^:private tick-ms
  "Bound on the worker's next consumer poll while partitions are paused or
  records are in flight, so put runs again soon to resume partitions and
  surface failures."
  100)

(defn- settings [config props]
  {:max-in-flight        (:vthread.max.in.flight config)
   :partition-buffer-max (:vthread.partition.buffer.max config)
   :lanes-per-partition  (:vthread.lanes.per.partition config)
   :record-timeout-ms    (:vthread.record.timeout.ms config)
   :retry                {:timeout-ms     (:vthread.retry.timeout.ms config)
                          :backoff-ms     (:vthread.retry.backoff.ms config)
                          :backoff-max-ms (:vthread.retry.backoff.max.ms config)}
   :batch-max            (:vthread.batch.max.records config)
   :shutdown-timeout-ms  (:vthread.shutdown.timeout.ms config)
   :revoke-timeout-ms    (:vthread.revoke.timeout.ms config)
   :tolerance            (errors/tolerance props)})

(defn- tp-of
  "The consumer TopicPartition a record was read from, before any
  transformation."
  ^TopicPartition [^SinkRecord r]
  (TopicPartition. (.originalTopic r) (int (.originalKafkaPartition r))))

(defn- offset-of ^long [^SinkRecord r]
  (.originalKafkaOffset r))

(defn- describe [records]
  (let [^SinkRecord r (first records)
        where         (str (.originalTopic r) "-" (.originalKafkaPartition r) "@" (offset-of r))]
    (if (next records) (str (count records) " records from " where) (str "record " where))))

(defn- complete! [state records]
  (doseq [^SinkRecord r records]
    (offsets/completed! (:tracker state) (tp-of r) (offset-of r))))

(defn- fail-task! [state lane ^Throwable e]
  (compare-and-set! (:failure state) nil e)
  (reset! (:status lane) :failed))

(defn- report! [state records ^Exception e]
  (let [^SinkTaskContext context       (get-in state [:ctx :context])
        ^ErrantRecordReporter reporter (.errantRecordReporter context)]
    (if reporter
      (doseq [^SinkRecord r records]
        (.get (.report reporter r e)))
      (log/warn e "Skipping" (describe records)
                "after a failure: errors.tolerance is all and no dead letter queue is configured"))))

(defn- tolerate-or-fail! [state lane records ^Exception e]
  (if (= :all (get-in state [:settings :tolerance]))
    (try
      (report! state records e)
      (complete! state records)
      (catch InterruptedException ie (throw ie))
      (catch Exception report-error
        (fail-task! state lane (ConnectException. (str "Reporting " (describe records)
                                                       " to the dead letter queue failed")
                                                  report-error))))
    (fail-task! state lane (ConnectException. (str (get-in state [:ctx :definition-name]) " failed on "
                                                   (describe records) ": " (ex-message e))
                                              e))))

(defn- run-process [state records]
  (let [{:keys [process process-batch]} (:definition state)
        ctx                             (:ctx state)]
    (scope/call {:timeout (get-in state [:settings :record-timeout-ms])
                 :name    "kc-record"}
                (if process-batch
                  #(process-batch ctx records)
                  #(process ctx (first records))))))

(defn- process! [state lane records]
  (let [{:keys [on-error process-batch]} (:definition state)
        emitter                          (:emitter state)]
    (try
      (errors/with-retry (get-in state [:settings :retry])
        #(emit/send-all! emitter (run-process state records)))
      (complete! state records)
      (catch InterruptedException e (throw e))
      (catch Exception e
        (if on-error
          (try
            (emit/send-all! emitter (on-error (:ctx state) (if process-batch records (first records)) e))
            (complete! state records)
            (catch InterruptedException ie (throw ie))
            (catch Exception handler-error
              (.addSuppressed handler-error e)
              (tolerate-or-fail! state lane records handler-error)))
          (tolerate-or-fail! state lane records e))))))

(defn- next-batch [^LinkedBlockingQueue queue first-item batch-max]
  (let [batch (ArrayList.)]
    (.add batch first-item)
    (when batch-max
      (.drainTo queue batch (int (dec batch-max))))
    (into [] (remove #(= ::wake %)) batch)))

(defn- run-lane [state lane]
  (reset! (:thread lane) (Thread/currentThread))
  (let [^LinkedBlockingQueue queue (:queue lane)
        batch-max                  (when (get-in state [:definition :process-batch])
                                     (get-in state [:settings :batch-max]))]
    (try
      (loop []
        (let [item (.take queue)]
          (when (= :running @(:status lane))
            (when-not (= ::wake item)
              (let [records (next-batch queue item batch-max)]
                (when (seq records)
                  (mdc/with-fields (let [^SinkRecord r (first records)]
                                     {"kafka_topic"     (.originalTopic r)
                                      "kafka_partition" (.originalKafkaPartition r)
                                      "kafka_offset"    (offset-of r)})
                    (process! state lane records)))))
            (when (= :running @(:status lane))
              (recur)))))
      (catch InterruptedException _ nil)
      (catch Throwable t
        (fail-task! state lane (ConnectException. "Sink lane failed" t)))
      (finally
        (deliver (:done lane) true)))))

(defn- lane-for! [state ^SinkRecord r]
  (let [tp        (tp-of r)
        lane-key  (get-in state [:definition :lane-key])
        id        (if lane-key
                    [tp (mod (hash (lane-key r)) (get-in state [:settings :lanes-per-partition]))]
                    [tp])]
    (or (get @(:lanes state) id)
        (let [lane {:id     id
                    :tp     tp
                    :queue  (LinkedBlockingQueue.)
                    :status (atom :running)
                    :thread (atom nil)
                    :done   (promise)}]
          (swap! (:lanes state) assoc id lane)
          (scope/submit! (:supervisor state) #(run-lane state lane))
          lane))))

(defn- check-failure! [state]
  (when-let [^Throwable e @(:failure state)]
    (throw (if (instance? ConnectException e) e (ConnectException. e)))))

(defn- reconcile-pause! [state]
  (let [{:keys [tracker paused settings]}             state
        {:keys [max-in-flight partition-buffer-max]}  settings
        ^SinkTaskContext context                      (get-in state [:ctx :context])
        total                                         (offsets/total-pending tracker)
        assigned                                      (set (.assignment context))
        full?                                         (fn [tp]
                                                        (or (>= total max-in-flight)
                                                            (>= (offsets/pending-count tracker tp) partition-buffer-max)))
        drained?                                      (fn [tp]
                                                        (and (< total (max 1 (quot max-in-flight 2)))
                                                             (< (offsets/pending-count tracker tp)
                                                                (max 1 (quot partition-buffer-max 2)))))
        current                                       @paused
        to-pause                                      (into #{} (comp (remove current) (filter full?)) assigned)
        to-resume                                     (into #{} (filter #(or (not (assigned %)) (drained? %))) current)
        resumable                                     (filter assigned to-resume)
        now-paused                                    (apply disj (into current to-pause) to-resume)]
    (when (seq to-pause)
      (.pause context (into-array TopicPartition to-pause)))
    (when (seq resumable)
      (.resume context (into-array TopicPartition resumable)))
    (reset! paused now-paused)
    (when (or (seq now-paused) (pos? total))
      (.timeout context tick-ms))))

(defn- stop-lanes!
  "Asks `lanes` to finish their current record, interrupts them after
  three quarters of `budget-ms` and waits out the rest."
  [lanes budget-ms]
  (let [grace    (scope/grace-ms budget-ms)
        deadline (+ (System/currentTimeMillis) (- budget-ms grace))]
    (doseq [lane lanes]
      (reset! (:status lane) :closing)
      (.put ^LinkedBlockingQueue (:queue lane) ::wake))
    (doseq [lane lanes]
      (deref (:done lane) (max 0 (- deadline (System/currentTimeMillis))) nil))
    (doseq [lane lanes
            :when (not (realized? (:done lane)))]
      (some-> ^Thread @(:thread lane) .interrupt))
    (let [deadline (+ (System/currentTimeMillis) grace)]
      (doseq [lane lanes]
        (deref (:done lane) (max 0 (- deadline (System/currentTimeMillis))) nil)))))

;; Task fns, called by vthread/sink-task's ISinkTask on the worker's task thread

(defn start [definition ctx config]
  (let [props     (:props ctx)
        resources (when-let [f (:start definition)] (f ctx))
        ctx       (assoc ctx :resources resources)]
    (try
      {:definition definition
       :ctx        ctx
       :settings   (settings config props)
       :tracker    (offsets/tracker)
       :lanes      (atom {})
       :paused     (atom #{})
       :failure    (atom nil)
       :emitter    (emit/emitter {:outputs          (:outputs definition)
                                  :props            props
                                  :config           config
                                  :client-id        (str "kc-" (get props "name") "-" (get props task-configs/index-key) "-emit")
                                  :producer-factory (:producer-factory definition)})
       :supervisor (scope/supervisor {:name   (str "kc-" (get props "name") "-" (get props task-configs/index-key))
                                      :thread (:thread definition :virtual)})}
      (catch Throwable t
        (when-let [stop (:stop definition)]
          (stop ctx resources))
        (throw t)))))

(defn put! [state ^Collection records]
  (check-failure! state)
  (doseq [^SinkRecord r records]
    (let [lane (lane-for! state r)]
      (offsets/dispatched! (:tracker state) (tp-of r) (offset-of r))
      (.put ^LinkedBlockingQueue (:queue lane) r)))
  (reconcile-pause! state))

(defn pre-commit! ^Map [state ^Map current]
  (check-failure! state)
  (offsets/committable (:tracker state) current))

(defn open! [_state _partitions])

(defn close! [state ^Collection partitions]
  (let [tps                      (set partitions)
        lanes                    (filter #(tps (:tp %)) (vals @(:lanes state)))
        ^SinkTaskContext context (get-in state [:ctx :context])
        paused                   (filter tps @(:paused state))]
    (stop-lanes! lanes (get-in state [:settings :revoke-timeout-ms]))
    (swap! (:lanes state) #(apply dissoc % (map :id lanes)))
    (offsets/drop! (:tracker state) tps)
    (when (seq paused)
      (try
        (.resume context (into-array TopicPartition paused))
        (catch IllegalStateException _ nil))
      (swap! (:paused state) #(apply disj % paused)))))

(defn stop!
  "Stops lanes and the emit producer within vthread.shutdown.timeout.ms, then
  runs the definition's :stop."
  [state]
  (when state
    (let [{:keys [shutdown-timeout-ms]} (:settings state)
          deadline                      (+ (System/currentTimeMillis) shutdown-timeout-ms)]
      (doseq [lane (vals @(:lanes state))]
        (reset! (:status lane) :closing)
        (.put ^LinkedBlockingQueue (:queue lane) ::wake))
      (when (= :abandoned (scope/stop-within! (:supervisor state) shutdown-timeout-ms))
        (log/warn "Sink lanes ignored interruption and were abandoned; the task stopped without them"))
      (try
        (emit/close! (:emitter state) (max 0 (- deadline (System/currentTimeMillis))))
        (catch Exception e
          (log/warn e "Closing the emit producer failed")))
      (when-let [f (get-in state [:definition :stop])]
        (f (:ctx state) (get-in state [:ctx :resources]))))))

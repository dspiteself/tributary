;; Copyright 2026 Tyler Tallman
;; SPDX-License-Identifier: Apache-2.0

(ns tributary.test-support
  "Mock Connect contexts and record builders."
  (:import (java.util HashMap)
           (java.util.concurrent CompletableFuture)
           (org.apache.kafka.common TopicPartition)
           (org.apache.kafka.connect.data Schema)
           (org.apache.kafka.connect.sink ErrantRecordReporter SinkConnectorContext SinkRecord SinkTaskContext)
           (org.apache.kafka.connect.source SourceConnectorContext SourceTaskContext)
           (org.apache.kafka.connect.storage OffsetStorageReader)))

(defn props ^HashMap [m]
  (HashMap. ^java.util.Map (into {} (map (fn [[k v]] [(if (keyword? k) (subs (str k) 1) k) v])) m)))

(defn sink-record
  ([topic partition offset value] (sink-record topic partition offset nil value))
  ([topic partition offset key value]
   (SinkRecord. topic (int partition) nil key nil value (long offset))))

(defn tp [topic partition]
  (TopicPartition. topic (int partition)))

(declare offset-reader)

(defn connector-context
  "A context usable by both sink and source connectors, recording calls."
  [& {:keys [offsets]}]
  (let [calls (atom [])]
    {:calls   calls
     :context (reify
                SinkConnectorContext
                SourceConnectorContext
                (requestTaskReconfiguration [_] (swap! calls conj [:reconfigure]))
                (raiseError [_ e] (swap! calls conj [:raise e]))
                (offsetStorageReader [_] (offset-reader offsets)))}))

(defn errant-reporter
  "An ErrantRecordReporter that records reports. With :fail, its futures fail."
  [& {:keys [fail]}]
  (let [reports (atom [])]
    {:reports  reports
     :reporter (reify ErrantRecordReporter
                 (report [_ record error]
                   (swap! reports conj [record error])
                   (if fail
                     (CompletableFuture/failedFuture (ex-info "dlq down" {}))
                     (CompletableFuture/completedFuture nil))))}))

(defn sink-context
  "A SinkTaskContext that records calls and the thread each one came from."
  [& {:keys [assignment reporter config]}]
  (let [calls      (atom [])
        assignment (atom (set assignment))
        record!    (fn [& call] (swap! calls conj (conj (vec call) (Thread/currentThread))))]
    {:calls      calls
     :assignment assignment
     :context    (reify SinkTaskContext
                   (configs [_] (or config {}))
                   (offset [_ offsets] (record! :offsets offsets))
                   (offset [_ tp offset] (record! :offset tp offset))
                   (timeout [_ ms] (record! :timeout ms))
                   (assignment [_] @assignment)
                   (pause [_ tps] (record! :pause (set tps)))
                   (resume [_ tps] (record! :resume (set tps)))
                   (requestCommit [_] (record! :request-commit))
                   (errantRecordReporter [_] reporter))}))

(defn offset-reader [offsets]
  (reify OffsetStorageReader
    (offset [_ partition] (get offsets (into {} partition)))
    (offsets [_ partitions] (into {} (map (fn [p] [p (get offsets (into {} p))])) partitions))))

(defn source-context [& {:keys [offsets]}]
  (reify SourceTaskContext
    (configs [_] {})
    (offsetStorageReader [_] (offset-reader offsets))))

(def string-schema Schema/STRING_SCHEMA)

(defn wait-until
  "Polls `pred` every 10 ms until it is truthy or `ms` pass. Returns its value."
  [ms pred]
  (let [deadline (+ (System/currentTimeMillis) ms)]
    (loop []
      (or (pred)
          (when (< (System/currentTimeMillis) deadline)
            (Thread/sleep 10)
            (recur))))))

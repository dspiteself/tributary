;; Copyright 2026 Tyler Tallman
;; SPDX-License-Identifier: Apache-2.0

(ns tributary.vthread.sink-test
  (:require [clojure.edn :as edn]
            [clojure.test :refer [deftest is testing use-fixtures]]
            [tributary.mdc :as mdc]
            [tributary.test-support :as ts]
            [tributary.vthread :as vthread])
  (:import (io.github.dspiteself.delegating ISinkConnector ISinkTask)
           (java.nio.charset StandardCharsets)
           (java.util HashMap)
           (org.apache.kafka.clients.consumer OffsetAndMetadata)
           (org.apache.kafka.clients.producer MockProducer ProducerRecord)
           (org.apache.kafka.common.serialization ByteArraySerializer)
           (org.apache.kafka.connect.errors ConnectException RetriableException)
           (org.apache.kafka.connect.sink SinkRecord)
           (org.slf4j MDC)))

;; Each test sets the behavior its definition delegates to.
(def behavior (atom nil))
(def producer (atom nil))

(use-fixtures :each (fn [t] (reset! behavior nil) (reset! producer nil) (t)))

(defn- call-behavior [k & args]
  (apply (get @behavior k) args))

(def plain
  (vthread/sink {:process (fn [ctx record] (call-behavior :process ctx record))}))

(def keyed
  (vthread/sink {:process  (fn [ctx record] (call-behavior :process ctx record))
                 :lane-key (fn [^SinkRecord r] (.key r))}))

(def emitting
  (vthread/sink {:outputs          #{:result}
                 :process          (fn [ctx record] (call-behavior :process ctx record))
                 :producer-factory (fn [_props]
                                     (reset! producer (MockProducer. false (ByteArraySerializer.) (ByteArraySerializer.))))}))

(def handled
  (vthread/sink {:outputs          #{:errors}
                 :process          (fn [_ _] (throw (ex-info "bad record" {})))
                 :on-error         (fn [_ ^SinkRecord record e]
                                     [{:output :errors :value {:offset (.kafkaOffset record) :error (ex-message e)}}])
                 :producer-factory (fn [_props]
                                     (reset! producer (MockProducer. true (ByteArraySerializer.) (ByteArraySerializer.))))}))

(defn- start
  "Builds a task with the library's task factory and starts it, as the
  DelegatingSinkTask plugin would."
  [definition props & {:keys [assignment reporter]}]
  (let [{:keys [context calls]} (ts/sink-context :assignment (or assignment [(ts/tp "t" 0)]) :reporter reporter)
        props (ts/props (merge {"connector.factory" (str "tributary.vthread.sink-test/" definition)
                                "name"              "test"}
                               props))
        ^ISinkTask task (vthread/sink-task props nil)]
    (.initialize task context)
    (.start task props)
    {:state task :calls calls}))

(defn- committed [state offsets]
  (into {} (map (fn [[tp ^OffsetAndMetadata om]] [[(.topic tp) (.partition tp)] (.offset om)]))
        (.preCommit ^ISinkTask state (HashMap. ^java.util.Map offsets))))

(defn- current [& tp-offsets]
  (into {} (map (fn [[t p o]] [(ts/tp t p) (OffsetAndMetadata. o)])) tp-offsets))

(deftest processes-in-order-and-commits-watermarks
  (let [seen  (atom [])
        _     (reset! behavior {:process (fn [_ ^SinkRecord r] (swap! seen conj (.kafkaOffset r)) nil)})
        {:keys [state]} (start "plain" {})]
    (.put ^ISinkTask state (map #(ts/sink-record "t" 0 % (str %)) (range 10)))
    (is (ts/wait-until 2000 #(= 10 (count @seen))))
    (is (= (range 10) @seen))
    (is (ts/wait-until 2000 #(= {["t" 0] 10} (committed state (current ["t" 0 10])))))
    (.stop ^ISinkTask state)))

(deftest out-of-order-completion-holds-the-watermark
  (let [release (promise)
        keys    (let [lane #(mod (hash %) 8)]
                  (first (for [a (range 100) b (range 100) :when (not= (lane a) (lane b))] [a b])))
        done    (atom #{})
        _       (reset! behavior {:process (fn [_ ^SinkRecord r]
                                             (when (= (first keys) (.key r)) @release)
                                             (swap! done conj (.kafkaOffset r))
                                             nil)})
        {:keys [state]} (start "keyed" {})]
    (.put ^ISinkTask state [(ts/sink-record "t" 0 0 (first keys) "slow")
                               (ts/sink-record "t" 0 1 (second keys) "fast")])
    (is (ts/wait-until 2000 #(contains? @done 1)))
    (is (= {["t" 0] 0} (committed state (current ["t" 0 2]))) "offset 1 is done but 0 is not")
    (deliver release true)
    (is (ts/wait-until 2000 #(= {["t" 0] 2} (committed state (current ["t" 0 2])))))
    (.stop ^ISinkTask state)))

(deftest stop-returns-while-a-record-hangs
  (let [interrupted (promise)
        _           (reset! behavior {:process (fn [_ _]
                                                 (try (Thread/sleep 60000)
                                                      (catch InterruptedException e
                                                        (deliver interrupted true)
                                                        (throw e))))})
        {:keys [state]} (start "plain" {"vthread.shutdown.timeout.ms" "200"})
        started (System/currentTimeMillis)]
    (.put ^ISinkTask state [(ts/sink-record "t" 0 0 "x")])
    (Thread/sleep 50)
    (.stop ^ISinkTask state)
    (is (< (- (System/currentTimeMillis) started) 3000))
    (is (true? (deref interrupted 2000 false)))))

(deftest pause-and-resume-only-on-the-task-thread
  (let [release (promise)
        _       (reset! behavior {:process (fn [_ _] @release nil)})
        {:keys [state calls]} (start "plain" {"vthread.partition.buffer.max" "2"})
        tp (ts/tp "t" 0)]
    (.put ^ISinkTask state (map #(ts/sink-record "t" 0 % "x") (range 5)))
    (is (some #(= [:pause #{tp}] (subvec % 0 2)) @calls))
    (deliver release true)
    (is (ts/wait-until 2000 #(do (.put ^ISinkTask state [])
                                 (some (fn [c] (= [:resume #{tp}] (subvec c 0 2))) @calls))))
    (is (every? #(identical? (Thread/currentThread) (peek %))
                (filter #(#{:pause :resume :timeout} (first %)) @calls)))
    (.stop ^ISinkTask state)))

(deftest retriable-failures-are-retried-in-the-lane
  (let [attempts (atom 0)
        _        (reset! behavior {:process (fn [_ _]
                                              (when (< (swap! attempts inc) 3)
                                                (throw (RetriableException. "busy")))
                                              nil)})
        {:keys [state]} (start "plain" {"vthread.retry.backoff.ms" "5"})]
    (.put ^ISinkTask state [(ts/sink-record "t" 0 0 "x")])
    (is (ts/wait-until 2000 #(= {["t" 0] 1} (committed state (current ["t" 0 1])))))
    (is (= 3 @attempts))
    (.stop ^ISinkTask state)))

(deftest tolerance-none-fails-the-task-on-the-next-call
  (reset! behavior {:process (fn [_ _] (throw (ex-info "bad" {})))})
  (let [{:keys [state]} (start "plain" {})]
    (.put ^ISinkTask state [(ts/sink-record "t" 0 0 "x")])
    (is (ts/wait-until 2000 #(try (.put ^ISinkTask state []) false
                                  (catch ConnectException e
                                    (and (not (instance? RetriableException e))
                                         (re-find #"failed on record t-0@0: bad" (ex-message e)))))))
    (is (thrown? ConnectException (committed state (current ["t" 0 1]))))
    (.stop ^ISinkTask state)))

(deftest tolerance-all-reports-and-moves-on
  (testing "with a dead letter queue"
    (reset! behavior {:process (fn [_ ^SinkRecord r] (when (= 0 (.kafkaOffset r)) (throw (ex-info "bad" {}))) nil)})
    (let [{:keys [reports reporter]} (ts/errant-reporter)
          {:keys [state]} (start "plain" {"errors.tolerance" "all"} :reporter reporter)]
      (.put ^ISinkTask state [(ts/sink-record "t" 0 0 "x") (ts/sink-record "t" 0 1 "y")])
      (is (ts/wait-until 2000 #(= {["t" 0] 2} (committed state (current ["t" 0 2])))))
      (is (= [0] (map #(.kafkaOffset ^SinkRecord (first %)) @reports)))
      (.stop ^ISinkTask state)))
  (testing "without one, the record is skipped"
    (reset! behavior {:process (fn [_ _] (throw (ex-info "bad" {})))})
    (let [{:keys [state]} (start "plain" {"errors.tolerance" "all"})]
      (.put ^ISinkTask state [(ts/sink-record "t" 0 0 "x")])
      (is (ts/wait-until 2000 #(= {["t" 0] 1} (committed state (current ["t" 0 1])))))
      (.stop ^ISinkTask state)))
  (testing "a failing dead letter queue fails the task"
    (reset! behavior {:process (fn [_ _] (throw (ex-info "bad" {})))})
    (let [{:keys [reporter]} (ts/errant-reporter :fail true)
          {:keys [state]} (start "plain" {"errors.tolerance" "all"} :reporter reporter)]
      (.put ^ISinkTask state [(ts/sink-record "t" 0 0 "x")])
      (is (ts/wait-until 2000 #(try (.put ^ISinkTask state []) false (catch ConnectException _ true))))
      (.stop ^ISinkTask state))))

(deftest emits-hold-the-offset-until-acked
  (reset! behavior {:process (fn [_ ^SinkRecord r] [{:output :result :value {:echo (.value r) :n #{1 2}}}])})
  (let [{:keys [state]} (start "emitting" {"output.result.topic" "out" "bootstrap.servers" "localhost:1"})]
    (.put ^ISinkTask state [(ts/sink-record "t" 0 0 "hello")])
    (is (ts/wait-until 2000 #(= 1 (count (.history ^MockProducer @producer)))))
    (is (= {["t" 0] 0} (committed state (current ["t" 0 1]))) "not committed before the ack")
    (let [^ProducerRecord sent (first (.history ^MockProducer @producer))]
      (is (= "out" (.topic sent)))
      (is (= {:echo "hello" :n #{1 2}} (edn/read-string (String. ^bytes (.value sent) StandardCharsets/UTF_8)))))
    (.completeNext ^MockProducer @producer)
    (is (ts/wait-until 2000 #(= {["t" 0] 1} (committed state (current ["t" 0 1])))))
    (.stop ^ISinkTask state)))

(deftest unknown-outputs-fail-the-record
  (reset! behavior {:process (fn [_ _] [{:output :nope :value 1}])})
  (let [{:keys [state]} (start "emitting" {"output.result.topic" "out" "bootstrap.servers" "localhost:1"})]
    (.put ^ISinkTask state [(ts/sink-record "t" 0 0 "x")])
    (is (ts/wait-until 2000 #(try (.put ^ISinkTask state []) false
                                  (catch ConnectException e (boolean (re-find #"Unknown output :nope" (ex-message e)))))))
    (.stop ^ISinkTask state)))

(deftest on-error-emits-to-an-error-output
  (let [{:keys [state]} (start "handled" {"output.errors.topic" "errors" "bootstrap.servers" "localhost:1"})]
    (.put ^ISinkTask state [(ts/sink-record "t" 0 0 "x")])
    (is (ts/wait-until 2000 #(= {["t" 0] 1} (committed state (current ["t" 0 1])))))
    (is (= {:offset 0 :error "bad record"}
           (edn/read-string (String. ^bytes (.value ^ProducerRecord (first (.history ^MockProducer @producer)))
                                     StandardCharsets/UTF_8))))
    (.stop ^ISinkTask state)))

(deftest outputs-are-validated
  (is (re-find #"is required to emit"
               (->> (let [props (ts/props {"output.result.topic" "out"})]
                      (.validate ^ISinkConnector (emitting props nil) props))
                    (.configValues)
                    (mapcat #(.errorMessages ^org.apache.kafka.common.config.ConfigValue %))
                    first))))

(deftest close-drops-revoked-partitions
  (let [release (promise)
        _       (reset! behavior {:process (fn [_ _] @release nil)})
        {:keys [state]} (start "plain" {"vthread.revoke.timeout.ms" "100"} :assignment [(ts/tp "t" 0) (ts/tp "t" 1)])]
    (.put ^ISinkTask state [(ts/sink-record "t" 0 0 "x") (ts/sink-record "t" 1 0 "y")])
    (.close ^ISinkTask state [(ts/tp "t" 0)])
    (is (= {["t" 0] 5 ["t" 1] 0} (committed state (current ["t" 0 5] ["t" 1 1]))))
    (deliver release true)
    (.stop ^ISinkTask state)))

(deftest process-sees-the-task-thread-mdc
  (let [seen (promise)
        _    (reset! behavior {:process (fn [_ _] (deliver seen [(MDC/get "connector.context") (MDC/get "kafka_offset")]) nil)})
        {:keys [state]} (start "plain" {})]
    (mdc/with-fields {"connector.context" "[test|task-0] "}
      (.put ^ISinkTask state [(ts/sink-record "t" 0 7 "x")]))
    (is (= ["[test|task-0] " "7"] (deref seen 2000 nil)))
    (.stop ^ISinkTask state)))

(defn- renamed
  "A record as a topic-renaming transformation (e.g. RegexRouter) hands it to
  put: new topic, original consumer coordinates kept."
  [^SinkRecord r topic]
  (.newRecord r topic (.kafkaPartition r) (.keySchema r) (.key r) (.valueSchema r) (.value r) (.timestamp r)))

(deftest transformed-topics-track-the-consumer-partition
  (let [release (promise)
        _       (reset! behavior {:process (fn [_ _] @release nil)})
        {:keys [state calls]} (start "plain" {"vthread.partition.buffer.max" "2"})
        records (map #(renamed (ts/sink-record "t" 0 % "x") "renamed") (range 3))]
    (is (= ["renamed" "t"] [(.topic ^SinkRecord (first records)) (.originalTopic ^SinkRecord (first records))]))
    (.put ^ISinkTask state records)
    (testing "commits hold at the oldest unfinished offset of the original partition"
      (is (= {["t" 0] 0} (committed state (current ["t" 0 3])))))
    (testing "backpressure pauses the original partition"
      (is (some #(= [:pause #{(ts/tp "t" 0)}] (subvec % 0 2)) @calls)))
    (deliver release true)
    (is (ts/wait-until 2000 #(= {["t" 0] 3} (committed state (current ["t" 0 3])))))
    (testing "revoking the original partition drops its lanes"
      (.close ^ISinkTask state [(ts/tp "t" 0)])
      (is (empty? @(:lanes @state))))
    (.stop ^ISinkTask state)))

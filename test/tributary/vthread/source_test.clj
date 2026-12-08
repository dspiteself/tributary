;; Copyright 2026 Tyler Tallman
;; SPDX-License-Identifier: Apache-2.0

(ns tributary.vthread.source-test
  (:require [clojure.test :refer [deftest is testing use-fixtures]]
            [tributary.test-support :as ts]
            [tributary.vthread :as vthread]
            [examples.counter-source :as counter])
  (:import (io.github.dspiteself.delegating DelegatingSourceConnector ISourceTask)
           (org.apache.kafka.clients.producer RecordMetadata)
           (org.apache.kafka.common TopicPartition)
           (org.apache.kafka.connect.data Schema)
           (org.apache.kafka.connect.source SourceRecord)))

(use-fixtures :each (fn [t] (reset! counter/acks []) (t)))

(defn- start-task
  "Builds a task with the library's task factory and starts it, as the
  DelegatingSourceTask plugin would."
  [definition props & {:keys [offsets]}]
  (let [props (ts/props (merge {"connector.factory" definition "name" "test"} props))
        ^ISourceTask task (vthread/source-task props nil)]
    (.initialize task (ts/source-context :offsets offsets))
    (.start task props)
    task))

(defn- poll-values [state n]
  (loop [out []]
    (if (>= (count out) n)
      out
      (recur (into out (map #(.value ^SourceRecord %)) (.poll ^ISourceTask state))))))

(deftest counter-resumes-from-stored-offsets
  (let [state (start-task "examples.counter-source/connector"
                          {"counter.topic" "out" "counter.limit" "3"
                           "task.units" "[\"a\" \"b\"]" "vthread.poll.timeout.ms" "50"}
                          :offsets {{"unit" "\"b\""} {"n" 2}})
        values (poll-values state 4)]
    (is (= #{"a-1" "a-2" "a-3" "b-3"} (set values)))
    (.stop ^ISourceTask state)))

(deftest commit-record-is-routed-to-the-unit
  (let [state   (start-task "examples.counter-source/connector"
                            {"counter.topic" "out" "counter.limit" "2"
                             "task.units" "[\"a\"]" "vthread.poll.timeout.ms" "50"})
        records (loop [out []]
                  (if (< (count out) 2) (recur (into out (.poll ^ISourceTask state))) out))]
    (.commitRecord ^ISourceTask state (first records) (RecordMetadata. (TopicPartition. "out" 0) 0 0 0 0 0))
    (.commitRecord ^ISourceTask state (second records) nil)
    (is (ts/wait-until 2000 #(= [["a" "a-1" true] ["a" "a-2" false]] @counter/acks)))
    (.stop ^ISourceTask state)))

(def flaky-polls (atom 0))

(def flaky
  (vthread/source
   {:poll-unit (fn [{:keys [source-partition]} unit _]
                 (if (= "bad" unit)
                   (do (swap! flaky-polls inc) (throw (ex-info "unit down" {})))
                   {:records [(SourceRecord. (source-partition unit) {"n" 1} "out" Schema/STRING_SCHEMA "ok")]
                    :next-poll 10000}))}))

(deftest a-failing-unit-does-not-stop-the-others
  (reset! flaky-polls 0)
  (let [state (start-task "tributary.vthread.source-test/flaky"
                          {"task.units" "[\"bad\" \"good\"]"
                           "vthread.unit.backoff.ms" "10" "vthread.unit.backoff.max.ms" "20"
                           "vthread.poll.timeout.ms" "50"})]
    (is (= ["ok"] (poll-values state 1)))
    (is (ts/wait-until 2000 #(<= 3 @flaky-polls)) "the bad unit keeps retrying with backoff")
    (.stop ^ISourceTask state)))

(def hanging
  (vthread/source
   {:poll-unit (fn [_ _ _] (Thread/sleep 60000))}))

(deftest stop-returns-while-a-unit-hangs
  (let [state   (start-task "tributary.vthread.source-test/hanging"
                            {"vthread.shutdown.timeout.ms" "100"})
        started (System/currentTimeMillis)]
    (Thread/sleep 50)
    (.stop ^ISourceTask state)
    (is (< (- (System/currentTimeMillis) started) 3000))))

(def units-source (atom ["a" "b"]))

(def monitored
  (vthread/source
   {:units     (fn [_] @units-source)
    :poll-unit (fn [_ _ s] {:records [] :state s})}))

(deftest monitor-reconfigures-on-unit-changes
  (reset! units-source ["a" "b" "c"])
  (let [{:keys [context calls]} (ts/connector-context)
        connector (doto (DelegatingSourceConnector.) (.initialize context))]
    (.start connector (ts/props {"connector.factory" "tributary.vthread.source-test/monitored"
                                 "name" "mon" "vthread.units.refresh.interval.ms" "50"}))
    (testing "units are split across tasks as ids only"
      (let [configs (.taskConfigs connector 2)]
        (is (= 2 (count configs)))
        (is (= #{"a" "b" "c"} (set (mapcat #(read-string (get % "task.units")) configs))))))
    (is (empty? @calls))
    (reset! units-source ["a" "b"])
    (is (ts/wait-until 2000 #(= [[:reconfigure]] @calls)))
    (is (= #{"a" "b"} (set (mapcat #(read-string (get % "task.units")) (.taskConfigs connector 2)))))
    (.stop connector)))

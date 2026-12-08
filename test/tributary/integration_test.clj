;; Copyright 2026 Tyler Tallman
;; SPDX-License-Identifier: Apache-2.0

(ns tributary.integration-test
  "Runs the example connectors on an embedded Kafka broker and Connect worker."
  (:require [clojure.edn :as edn]
            [clojure.test :refer [deftest is testing use-fixtures]]
            [tributary.test-support :as ts]
            [examples.core-sink :as core-sink])
  (:import (java.nio.charset StandardCharsets)
           (org.apache.kafka.clients.consumer ConsumerRecord)
           (org.apache.kafka.connect.runtime.rest.entities ConfigInfo ConfigInfos ConnectorOffset)
           (org.apache.kafka.connect.util.clusters EmbeddedConnectCluster EmbeddedConnectCluster$Builder)))

(def ^:dynamic ^EmbeddedConnectCluster *connect* nil)

(defn- builder-call
  "Calls a public method that the builder inherits from its package-private
  superclass, which Clojure's reflector cannot reach."
  [builder method-name & {:keys [arg-class arg]}]
  (let [m (.getDeclaredMethod (Class/forName "org.apache.kafka.connect.util.clusters.EmbeddedConnectBuilder")
                              method-name
                              (into-array Class (if arg-class [arg-class] [])))]
    (.setAccessible m true)
    (.invoke m builder (object-array (if arg-class [arg] [])))))

(use-fixtures :once
  (fn [t]
    (let [builder (-> (EmbeddedConnectCluster$Builder.)
                      (.name "tributary")
                      (.numWorkers 1))
          _       (builder-call builder "workerProps"
                                :arg-class java.util.Map :arg (java.util.HashMap. {"offset.flush.interval.ms" "500"}))
          ^EmbeddedConnectCluster connect (builder-call builder "build")]
      (.start connect)
      (try
        (binding [*connect* connect]
          (t))
        (finally
          (.stop connect))))))

(def string-converter "org.apache.kafka.connect.storage.StringConverter")
(def bytes-converter "org.apache.kafka.connect.converters.ByteArrayConverter")

(defn- errors-by-key [^ConfigInfos infos]
  (into {}
        (keep (fn [^ConfigInfo info]
                (let [v (.configValue info)]
                  (when (seq (.errors v)) [(.name v) (vec (.errors v))]))))
        (.values infos)))

(defn- utf8 [^bytes b] (String. b StandardCharsets/UTF_8))

(defn- offsets-of [connector]
  (into {}
        (map (fn [^ConnectorOffset o] [(into {} (.partition o)) (into {} (.offset o))]))
        (.offsets (.connectorOffsets *connect* connector))))

(deftest rest-validation
  (testing "the generic plugin reports errors on the definition's keys"
    (let [infos (.validateConnectorConfig *connect* "DelegatingSinkConnector"
                                          {"connector.class"    "io.github.dspiteself.delegating.DelegatingSinkConnector"
                                           "name"               "invalid"
                                           "topics"             "in"
                                           "connector.factory"  "examples.core-sink/connector"
                                           "value.content.type" "application/xml"})]
      (is (pos? (.errorCount infos)))
      (is (contains? (errors-by-key infos) "store.name"))
      (is (contains? (errors-by-key infos) "value.content.type"))))
  (testing "an unknown definition var"
    (let [infos (.validateConnectorConfig *connect* "DelegatingSinkConnector"
                                          {"connector.class"   "io.github.dspiteself.delegating.DelegatingSinkConnector"
                                           "name"              "invalid"
                                           "topics"            "in"
                                           "connector.factory" "examples.nope/connector"})]
      (is (contains? (errors-by-key infos) "connector.factory"))))
  (testing "a task key in a connector config is an error on that key"
    (let [infos (.validateConnectorConfig *connect* "DelegatingSinkConnector"
                                          {"connector.class"   "io.github.dspiteself.delegating.DelegatingSinkConnector"
                                           "name"              "invalid"
                                           "topics"            "in"
                                           "connector.factory" "examples.core-sink/connector"
                                           "store.name"        "s1"
                                           "task.units"        "[1]"})]
      (is (= #{"task.units"} (set (keys (errors-by-key infos)))))))
  (testing "the generic plugin documents only connector.factory"
    (let [body (.executeGet *connect* (.endpointForResource *connect* "connector-plugins/DelegatingSinkConnector/config"))]
      (is (re-find #"\"connector.factory\"" body))
      (is (not (re-find #"\"task\.(factory|index|units)\"" body)))))
  (testing "the named plugin documents its keys"
    (let [body (.executeGet *connect* (.endpointForResource *connect* "connector-plugins/examples.EchoSinkConnector/config"))]
      (is (re-find #"\"echo.tag\"" body))
      (is (re-find #"\"vthread.max.in.flight\"" body))))
  (testing "a bad config is rejected when the connector is created"
    (is (thrown? Exception
                 (.configureConnector *connect* "rejected"
                                      {"connector.class"   "io.github.dspiteself.delegating.DelegatingSinkConnector"
                                       "topics"            "in"
                                       "connector.factory" "examples.core-sink/connector"})))))

(deftest core-only-sink
  (reset! core-sink/stores {})
  (.createTopic (.kafka *connect*) "core-in" 1)
  (.configureConnector *connect* "core"
                       {"connector.class"   "io.github.dspiteself.delegating.DelegatingSinkConnector"
                        "tasks.max"         "1"
                        "topics"            "core-in"
                        "value.converter"   string-converter
                        "key.converter"     string-converter
                        "connector.factory" "examples.core-sink/connector"
                        "store.name"        "itest"})
  (.assertConnectorAndAtLeastNumTasksAreRunning (.assertions *connect*) "core" 1 "core sink did not start")
  (doseq [i (range 5)]
    (.produce (.kafka *connect*) "core-in" nil (pr-str {:i i :name "Zoë"})))
  (is (ts/wait-until 30000 #(= 5 (count (get @core-sink/stores "itest")))))
  (is (= (map (fn [i] {:i i :name "Zoë"}) (range 5)) (get @core-sink/stores "itest")))
  (.deleteConnector *connect* "core"))

(deftest vthread-echo-sink
  (.createTopic (.kafka *connect*) "echo-in" 1)
  (.createTopic (.kafka *connect*) "echo-out" 1)
  (.configureConnector *connect* "echo"
                       {"connector.class"     "examples.EchoSinkConnector"
                        "tasks.max"           "1"
                        "topics"              "echo-in"
                        "value.converter"     bytes-converter
                        "key.converter"       bytes-converter
                        "echo.tag"            "itest"
                        "output.result.topic" "echo-out"
                        "bootstrap.servers"   (.bootstrapServers (.kafka *connect*))})
  (.assertConnectorAndAtLeastNumTasksAreRunning (.assertions *connect*) "echo" 1 "echo sink did not start")
  (doseq [i (range 4)]
    (.produce (.kafka *connect*) "echo-in" nil (pr-str {:i i})))
  (let [records (.consume (.kafka *connect*) 4 30000 (into-array String ["echo-out"]))
        values  (map (fn [^ConsumerRecord r] (edn/read-string (utf8 (.value r)))) records)]
    (is (= (map (fn [i] {:i i :tag "itest" :source {:topic "echo-in" :offset i}}) (range 4))
           (sort-by :i values))))
  (is (ts/wait-until 30000 #(= {"kafka_offset" 4}
                               (get (offsets-of "echo") {"kafka_topic" "echo-in" "kafka_partition" 0}))))
  (.deleteConnector *connect* "echo"))

(deftest vthread-counter-source-resumes-from-offsets
  (.createTopic (.kafka *connect*) "counter-out" 1)
  (let [config {"connector.class"   "io.github.dspiteself.delegating.DelegatingSourceConnector"
                "tasks.max"         "2"
                "value.converter"   string-converter
                "key.converter"     string-converter
                "connector.factory" "examples.counter-source/connector"
                "counter.topic"     "counter-out"
                "counter.units"     "a,b"
                "counter.limit"     "3"}]
    (.configureConnector *connect* "counter" config)
    (.assertConnectorAndExactlyNumTasksAreRunning (.assertions *connect*) "counter" 2 "counter source did not start")
    (let [first-run (.consume (.kafka *connect*) 6 30000 (into-array String ["counter-out"]))]
      (is (= #{"a-1" "a-2" "a-3" "b-1" "b-2" "b-3"} (set (map #(utf8 (.value ^ConsumerRecord %)) first-run)))))
    (is (ts/wait-until 30000 #(= {{"unit" "\"a\""} {"n" 3} {"unit" "\"b\""} {"n" 3}} (offsets-of "counter"))))
    (.configureConnector *connect* "counter" (assoc config "counter.limit" "5"))
    (let [all (ts/wait-until 30000 #(let [records (try (.consumeAll (.kafka *connect*) 2000 (into-array String ["counter-out"]))
                                                       (catch Exception _ nil))
                                          values  (some->> records seq (map (fn [^ConsumerRecord r] (utf8 (.value r)))))]
                                      (when (= 10 (count values)) values)))]
      (is (= #{"a-1" "a-2" "a-3" "a-4" "a-5" "b-1" "b-2" "b-3" "b-4" "b-5"} (set all)))
      (is (= 10 (count all)) "nothing was produced twice"))
    (.deleteConnector *connect* "counter")))

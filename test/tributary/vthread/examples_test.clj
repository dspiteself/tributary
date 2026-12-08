;; Copyright 2026 Tyler Tallman
;; SPDX-License-Identifier: Apache-2.0

(ns tributary.vthread.examples-test
  (:require [clojure.test :refer [deftest is testing]]
            [tributary.vthread :as vthread]
            [tributary.test-support :as ts]
            [examples.realm-router-sink :as router])
  (:import (io.github.dspiteself.delegating ISinkConnector ISinkTask)
           (java.nio.charset StandardCharsets)
           (java.util HashMap)
           (org.apache.kafka.clients.consumer OffsetAndMetadata)
           (org.apache.kafka.connect.sink SinkRecord)))

(def realms
  (pr-str {"production" {:accounts #{"705823" "10169"}}
           "skfcc"      {:accounts #{"74071"}}
           "dev"        {:accounts #{"10169"}}}))

(defn- json [s] (.getBytes ^String s StandardCharsets/UTF_8))

(deftest realm-router-files-by-the-config-allow-list
  (reset! router/stores {})
  (let [{:keys [reports reporter]} (ts/errant-reporter)
        {:keys [context]} (ts/sink-context :assignment [(ts/tp "results" 0)] :reporter reporter)
        props (ts/props {"connector.factory"     "examples.realm-router-sink/connector"
                         "name"                  "router"
                         "realms"                realms
                         "errors.tolerance"      "all"
                         "content-type.results"  "application/json"})
        ^ISinkTask state (vthread/sink-task props nil)]
    (.initialize state context)
    (.start state props)
    (.put state [(ts/sink-record "results" 0 0 (json "{\"account\":\"705823\",\"n\":1}"))
                               (ts/sink-record "results" 0 1 (json "{\"account\":\"74071\",\"n\":2}"))
                               (ts/sink-record "results" 0 2 (json "{\"account\":\"10169\",\"n\":3}"))
                               (ts/sink-record "results" 0 3 (json "{\"account\":\"99999\",\"n\":4}"))])
    (is (ts/wait-until 2000 #(= {(ts/tp "results" 0) (OffsetAndMetadata. 4)}
                                (into {} (.preCommit state (HashMap. {(ts/tp "results" 0) (OffsetAndMetadata. 4)}))))))
    (is (= [{:account "705823" :n 1}] @(get @router/stores "production")))
    (is (= [{:account "74071" :n 2}] @(get @router/stores "skfcc")))
    (testing "ambiguous and unknown accounts go to the dead letter queue"
      (is (= [[2 "Account is ambiguous"] [3 "Account is unrouted"]]
             (map (fn [[^SinkRecord r e]] [(.kafkaOffset r) (ex-message e)]) @reports))))
    (.stop state)))

(deftest realm-router-validates-its-allow-list
  (let [props  (ts/props {"realms" "{\"dev\" {}}"})
        errors (->> (.validate ^ISinkConnector (router/connector props nil) props)
                    (.configValues)
                    (mapcat (fn [^org.apache.kafka.common.config.ConfigValue cv]
                              (map #(str (.name cv) ": " %) (.errorMessages cv)))))]
    (is (= ["realms: dev.accounts: missing required key"] errors))))

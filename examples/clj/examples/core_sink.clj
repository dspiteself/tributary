;; Copyright 2026 Tyler Tallman
;; SPDX-License-Identifier: Apache-2.0

(ns examples.core-sink
  "A sink written directly against the interfaces: plain reify, no adapter,
  no threads. It decodes each record value explicitly and appends it to an
  in-memory store named by its config.

  Connector config: connector.factory=examples.core-sink/connector"
  (:require [tributary.codec :as codec]
            [tributary.config :as config]
            [tributary.task-configs :as task-configs])
  (:import (io.github.dspiteself.delegating ISinkConnector ISinkTask)
           (org.apache.kafka.connect.sink SinkRecord)))

(defonce stores (atom {}))

(def spec
  (config/spec [:map
                [:store.name {:doc "In-memory store the decoded values are appended to." :importance :high}
                 [:string {:min 1}]]
                [:value.content.type {:doc "Content type of the record values." :default "application/edn"}
                 [:enum "application/edn" "application/json" "text/plain"]]]
               {:validate (fn [config]
                            (when (= "reserved" (:store.name config))
                              {:store.name ["is reserved"]}))}))

(defn connector
  "Connector factory. The existing instance is reused after a reconfigure."
  [_props existing]
  (or existing
      (let [props (atom nil)]
        (reify ISinkConnector
          (version [_] "0.1.0")
          (config [_] (config/config-def spec))
          (validate [_ p] (config/validate spec p))
          (start [_ p]
            (config/parse! spec p)
            (reset! props (into {} p)))
          (taskFactory [_] "examples.core-sink/task")
          (taskConfigs [_ max-tasks] (task-configs/copies @props max-tasks))
          (stop [_])))))

(defn task
  "Task factory."
  [_props _existing]
  (let [state (atom nil)]
    (reify ISinkTask
      (version [_] "0.1.0")
      (start [_ p]
        (let [config (config/parse! spec p)]
          (reset! state {:store (:store.name config)
                         :codec (codec/for-content-type (:value.content.type config))})))
      (put [_ records]
        (let [{:keys [store codec]} @state]
          (doseq [^SinkRecord r records]
            (swap! stores update store (fnil conj []) (codec/decode codec (.value r))))))
      (stop [_]))))

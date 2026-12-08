;; Copyright 2026 Tyler Tallman
;; SPDX-License-Identifier: Apache-2.0

(ns examples.echo-sink
  "A virtual-thread sink that decodes each record value as EDN, explicitly,
  and emits it, tagged, to its :result output."
  (:require [tributary.codec :as codec]
            [tributary.vthread :as vthread])
  (:import (org.apache.kafka.connect.sink SinkRecord)))

(def ^:private edn (codec/edn))

(def connector
  (vthread/sink
   {:version "0.1.0"
    :config  [:map [:echo.tag {:doc "Value stored under :tag in every echoed record." :default "echo"} :string]]
    :outputs #{:result}
    :process (fn [{:keys [config]} ^SinkRecord record]
               (let [value (codec/decode edn (.value record))]
                 [{:output :result
                   :value  (assoc value
                                  :tag (:echo.tag config)
                                  :source {:topic (.topic record) :offset (.kafkaOffset record)})}]))}))

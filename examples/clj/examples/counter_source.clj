;; Copyright 2026 Tyler Tallman
;; SPDX-License-Identifier: Apache-2.0

(ns examples.counter-source
  "A virtual-thread source with one counter per unit. Each counter resumes
  from its stored offset and stops at counter.limit."
  (:require [tributary.vthread :as vthread])
  (:import (org.apache.kafka.connect.data Schema)
           (org.apache.kafka.connect.source SourceRecord)))

(defonce acks (atom []))

(def connector
  (vthread/source
   {:version   "0.1.0"
    :config    [:map
                [:counter.topic {:doc "Topic the counters write to." :importance :high} [:string {:min 1}]]
                [:counter.units {:doc "One counter per unit." :default ["a"]} [:vector :string]]
                [:counter.limit {:doc "Last value of each counter." :default 10} [:int {:min 0}]]]
    :units     (fn [config] (:counter.units config))
    :open-unit (fn [_ctx _unit offset]
                 {:n (if offset (long (get offset "n")) 0)})
    :poll-unit (fn [{:keys [config source-partition]} unit {:keys [n] :as unit-state}]
                 (if (>= n (:counter.limit config))
                   {:records [] :state unit-state}
                   (let [i (inc n)]
                     {:records [(SourceRecord. (source-partition unit) {"n" i}
                                               (:counter.topic config) nil
                                               nil nil
                                               Schema/STRING_SCHEMA (str unit "-" i))]
                      :state   {:n i}})))
    :ack       (fn [_ctx unit unit-state ^SourceRecord record metadata]
                 (swap! acks conj [unit (.value record) (some? metadata)])
                 unit-state)}))

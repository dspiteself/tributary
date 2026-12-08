;; Copyright 2026 Tyler Tallman
;; SPDX-License-Identifier: Apache-2.0

(ns tributary.converters
  "Codec factories behind the Java converter shells in
  tributary.converters. Each takes the converter's parsed
  ConfigDef values (string keys) and returns {:decode (fn [bytes])
  :encode (fn [value])}."
  (:require [tributary.codec :as codec])
  (:import (org.apache.kafka.common.config ConfigException)))

(defn var-map
  "The map held by the var named at config key `k`, or nil when `k` is unset.
  Throws ConfigException when the var cannot be resolved or holds no map."
  [config k]
  (when-some [var-name (get config k)]
    (let [v (try
              (requiring-resolve (symbol var-name))
              (catch Exception e
                (throw (doto (ConfigException. k var-name (str "Cannot resolve var: " (ex-message e)))
                         (.initCause e)))))]
      (when-not v
        (throw (ConfigException. k var-name "Var not found")))
      (let [m @v]
        (when-not (map? m)
          (throw (ConfigException. k var-name (str "Var must hold a map, not " (some-> m class .getName)))))
        m))))

(defn- fns [c]
  {:decode #(codec/decode c %)
   :encode #(codec/encode c %)})

(defn edn-codec [config]
  (fns (codec/edn (cond-> {:readers       (var-map config "edn.readers")
                           :data-readers? (boolean (get config "edn.data.readers"))}
                    (= "error" (get config "edn.unknown.tags")) (assoc :default nil)))))

(defn json-codec [config]
  (fns (codec/json {:key-fn  (when (boolean (get config "json.keywordize.keys")) keyword)
                    :bigdec? (boolean (get config "json.bigdec"))})))

(defn transit-codec [config]
  (fns (codec/transit {:format         (keyword (get config "transit.format"))
                       :read-handlers  (var-map config "transit.read.handlers")
                       :write-handlers (var-map config "transit.write.handlers")})))

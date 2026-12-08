;; Copyright 2026 Tyler Tallman
;; SPDX-License-Identifier: Apache-2.0

(ns tributary.headers
  "Reading and writing Connect record headers.

  The default SimpleHeaderConverter infers types from header bytes, so a
  header written as the string \"42\" arrives as a Long. Use `string` to read
  such a header as text regardless of the inferred type."
  (:refer-clojure :exclude [with])
  (:import (java.nio.charset StandardCharsets)
           (org.apache.kafka.connect.header ConnectHeaders Header Headers)))

(set! *warn-on-reflection* true)

(defn value
  "The value of the last header named `k`, as the header converter produced it."
  [^Headers headers ^String k]
  (some-> headers (.lastWithName k) .value))

(defn- ->string [k v]
  (cond
    (nil? v) nil
    (string? v) v
    (bytes? v) (String. ^bytes v StandardCharsets/UTF_8)
    (or (number? v) (boolean? v)) (str v)
    :else (throw (ex-info (str "Header " k " is a " (.getName (class v)) ", not text") {:header k}))))

(defn string
  "The last header named `k` as a String. Numbers and booleans inferred by
  SimpleHeaderConverter are printed back; byte arrays are read as UTF-8."
  [headers k]
  (->string k (value headers k)))

(defn ->map
  "A map of header name to the value of its last header.

  Options:
    :values  :raw (default) keeps converter values, :string reads each as `string`"
  ([headers] (->map headers nil))
  ([^Headers headers {:keys [values] :or {values :raw}}]
   (reduce (fn [acc ^Header h]
             (assoc acc (.key h) (if (= :string values) (->string (.key h) (.value h)) (.value h))))
           {}
           (or headers []))))

(defn with
  "Adds the entries of map `m` to `headers` (a fresh ConnectHeaders when nil)
  and returns them. Values must be String, byte[], Long, Integer, Double,
  Boolean or nil."
  (^Headers [m] (with nil m))
  (^Headers [^Headers headers m]
   (let [^Headers headers (or headers (ConnectHeaders.))]
     (doseq [[k v] m
             :let [k (if (keyword? k) (subs (str k) 1) (str k))]]
       (cond
         (nil? v) (.addString headers k nil)
         (string? v) (.addString headers k ^String v)
         (bytes? v) (.addBytes headers k ^bytes v)
         (instance? Long v) (.addLong headers k (long v))
         (instance? Integer v) (.addInt headers k (int v))
         (instance? Double v) (.addDouble headers k (double v))
         (boolean? v) (.addBoolean headers k (boolean v))
         :else (throw (ex-info (str "Header " k " cannot hold a " (.getName (class v))) {:header k}))))
     headers)))

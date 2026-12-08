;; Copyright 2026 Tyler Tallman
;; SPDX-License-Identifier: Apache-2.0

(ns tributary.codec
  "Byte codecs: EDN, JSON, Transit, text and raw bytes. Text is always UTF-8.

  Nothing calls these implicitly. A connector that receives bytes (from
  ByteArrayConverter) or strings (from StringConverter) decodes them itself:

    (def edn-codec (codec/edn))
    (codec/decode edn-codec (.value record))

  A failed decode throws ex-info with :kafka.connect/codec and never returns
  partial data."
  (:refer-clojure :exclude [bytes])
  (:require [clojure.data.json :as json]
            [clojure.edn :as edn]
            [cognitect.transit :as transit])
  (:import (clojure.lang Named)
           (java.io ByteArrayInputStream ByteArrayOutputStream)
           (java.nio ByteBuffer)
           (java.nio.charset StandardCharsets)))

(set! *warn-on-reflection* true)

(defrecord Codec [content-type decode-fn encode-fn])

(defn- ->bytes ^bytes [codec x]
  (cond
    (bytes? x) x
    (instance? ByteBuffer x) (let [bb (.duplicate ^ByteBuffer x)
                                   out (byte-array (.remaining bb))]
                               (.get bb out)
                               out)
    (string? x) (.getBytes ^String x StandardCharsets/UTF_8)
    :else (throw (ex-info (str "Cannot decode " (:content-type codec) " from a " (.getName (class x))
                               "; expected byte[], ByteBuffer or String")
                          {:kafka.connect/codec (:content-type codec)}))))

(defn decode
  "Decodes `x` (byte[], ByteBuffer or String) with `codec`. nil decodes to nil,
  so tombstones stay tombstones."
  [codec x]
  (when (some? x)
    (let [b (->bytes codec x)]
      (try
        ((:decode-fn codec) b)
        (catch Exception e
          (throw (ex-info (str "Failed to decode " (:content-type codec) ": " (ex-message e))
                          {:kafka.connect/codec (:content-type codec)}
                          e)))))))

(defn encode
  "Encodes `v` to a byte array with `codec`. nil encodes to nil."
  ^bytes [codec v]
  (when (some? v)
    (try
      ((:encode-fn codec) v)
      (catch Exception e
        (throw (ex-info (str "Failed to encode " (:content-type codec) ": " (ex-message e))
                        {:kafka.connect/codec (:content-type codec)}
                        e))))))

(defn- utf8 ^String [^bytes b]
  (String. b StandardCharsets/UTF_8))

(defn edn
  "UTF-8 EDN.

  Options:
    :readers        map of tag symbol to reader fn
    :data-readers?  also use *data-readers* (data_readers.clj), default true
    :default        fn of [tag value] for tags without a reader, default
                    tagged-literal, which encodes back unchanged; nil makes an
                    unknown tag a decode error"
  ([] (edn nil))
  ([{:keys [readers data-readers?] :or {data-readers? true} :as opts}]
   (let [read-opts {:readers (merge (when data-readers? *data-readers*) readers)
                    :default (if (contains? opts :default) (:default opts) tagged-literal)
                    :eof     nil}]
     (->Codec "application/edn"
              (fn [b] (edn/read-string read-opts (utf8 b)))
              (fn [v]
                (let [s (binding [*print-length*         nil
                                  *print-level*          nil
                                  *print-meta*           false
                                  *print-namespace-maps* false
                                  *print-dup*            false
                                  *print-readably*       true]
                          (pr-str v))]
                  (.getBytes ^String s StandardCharsets/UTF_8)))))))

(defn- json-key [k]
  (if (instance? Named k)
    (if-some [ns (namespace k)]
      (str ns "/" (name k))
      (name k))
    (str k)))

(defn json
  "UTF-8 JSON with clojure.data.json.

  Options:
    :key-fn   applied to object keys when decoding, default keyword; nil keeps strings
    :bigdec?  decode decimals as BigDecimal, default false

  Keyword and symbol keys keep their namespace when encoding (:order/id
  writes \"order/id\")."
  ([] (json nil))
  ([opts]
   (let [key-fn  (if (contains? opts :key-fn) (:key-fn opts) keyword)
         bigdec? (boolean (:bigdec? opts))]
     (->Codec "application/json"
              (fn [b] (json/read-str (utf8 b) :key-fn (or key-fn identity) :bigdec bigdec? :eof-error? false))
              (fn [v] (.getBytes ^String (json/write-str v :key-fn json-key :escape-slash false)
                                 StandardCharsets/UTF_8))))))

(defn transit
  "Transit with transit-clj.

  Options:
    :format          :json (default), :json-verbose or :msgpack
    :read-handlers   map of tag to read handler
    :write-handlers  map of class to write handler"
  ([] (transit nil))
  ([{:keys [format read-handlers write-handlers] :or {format :json}}]
   (let [read-opts  {:handlers (transit/read-handler-map read-handlers)}
         write-opts {:handlers (transit/write-handler-map write-handlers)}]
     (->Codec (if (= :msgpack format) "application/transit+msgpack" "application/transit+json")
              (fn [^bytes b] (transit/read (transit/reader (ByteArrayInputStream. b) format read-opts)))
              (fn [v]
                (let [out (ByteArrayOutputStream.)]
                  (transit/write (transit/writer out format write-opts) v)
                  (.toByteArray out)))))))

(def text
  "UTF-8 text: decodes to a String, encodes a String."
  (->Codec "text/plain"
           utf8
           (fn [v]
             (if (string? v)
               (.getBytes ^String v StandardCharsets/UTF_8)
               (throw (ex-info (str "text/plain encodes strings, got " (.getName (class v))) {}))))))

(def bytes
  "Raw bytes: decodes to a byte array, encodes a byte array."
  (->Codec "application/octet-stream"
           identity
           (fn [v]
             (if (bytes? v)
               v
               (throw (ex-info (str "application/octet-stream encodes byte arrays, got "
                                    (.getName (class v))) {}))))))

(defn for-content-type
  "The codec for a content type. `opts` holds per-format options under :edn,
  :json and :transit."
  ([content-type] (for-content-type content-type nil))
  ([content-type opts]
   (case content-type
     "application/edn" (edn (:edn opts))
     "application/json" (json (:json opts))
     "text/plain" text
     "application/transit+json" (transit (merge (:transit opts) {:format :json}))
     "application/transit+msgpack" (transit (merge (:transit opts) {:format :msgpack}))
     "application/octet-stream" bytes
     (throw (ex-info (str "Unknown content type " (pr-str content-type))
                     {:kafka.connect/codec content-type})))))

(def ^:private content-type-prefix "content-type.")

(defn topic-codecs
  "Codecs per topic from `content-type.<topic>` config keys.

  `props` is the raw props map (string keys) or a parsed config (keyword keys).
  Topics without a key use `(:default opts)`, which defaults to EDN. Returns {:default codec :topics {topic codec}}; look one up with
  `topic-codec`."
  ([props] (topic-codecs props nil))
  ([props opts]
   {:default (or (:default opts) (edn (:edn opts)))
    :topics  (into {}
                   (keep (fn [[k v]]
                           (let [k (if (keyword? k) (subs (str k) 1) (str k))]
                             (when (.startsWith ^String k content-type-prefix)
                               [(subs k (count content-type-prefix)) (for-content-type v opts)]))))
                   props)}))

(defn topic-codec
  "The codec for `topic` in a `topic-codecs` result."
  [codecs topic]
  (get (:topics codecs) topic (:default codecs)))

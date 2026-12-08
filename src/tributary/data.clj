;; Copyright 2026 Tyler Tallman
;; SPDX-License-Identifier: Apache-2.0

(ns tributary.data
  "Explicit conversion between Kafka Connect data and Clojure data.

  When a worker converter produces Connect data (a Struct from a schemaful
  JsonConverter, Avro or Protobuf; a java.util.Map from a schemaless
  JsonConverter), the connector converts it itself:

    (data/connect->clj (.valueSchema record) (.value record))

  Logical types map to java.time and BigDecimal:
    Decimal -> BigDecimal, Date -> LocalDate, Time -> LocalTime,
    Timestamp -> Instant.

  The other direction builds Connect data for a schemaful converter:

    (data/clj->connect (data/malli->schema Order) order)

  Conversions are strict. A value of the wrong type, a lossy number, a missing
  required field or a key the schema does not know is a DataException naming
  the path; nothing is dropped or coerced silently."
  (:require [malli.core :as m]
            [malli.error :as me])
  (:import (java.math BigDecimal BigInteger RoundingMode)
           (java.nio ByteBuffer)
           (java.time Instant LocalDate LocalTime ZoneOffset)
           (java.util ArrayList HashMap List Map)
           (org.apache.kafka.connect.data Decimal Field Schema Schema$Type SchemaBuilder Struct Time Timestamp)
           (org.apache.kafka.connect.errors DataException)))

(set! *warn-on-reflection* true)

(def ^:private date-logical "org.apache.kafka.connect.data.Date")

(defn- bytes-of [v]
  (if (instance? ByteBuffer v)
    (let [bb  (.duplicate ^ByteBuffer v)
          out (byte-array (.remaining bb))]
      (.get bb out)
      out)
    v))

(defn key->name
  "Field or map-key name for a Clojure key: :a -> \"a\", :a/b -> \"a/b\"."
  [k]
  (if (keyword? k) (subs (str k) 1) (str k)))

;; Connect -> Clojure

(def ^:private clj-defaults {:key-fn keyword :omit-nil? true})

(declare connect->clj*)

(defn- convert-key [k opts]
  (if (string? k) ((:key-fn opts) k) k))

(defn- schemaless->clj [v opts]
  (cond
    (instance? Struct v) (connect->clj* (.schema ^Struct v) v opts)
    (instance? Map v) (persistent!
                       (reduce (fn [acc [k val]]
                                 (assoc! acc (convert-key k opts) (schemaless->clj val opts)))
                               (transient {})
                               v))
    (instance? List v) (mapv #(schemaless->clj % opts) v)
    :else (bytes-of v)))

(defn- logical->clj [^Schema schema v]
  (condp = (.name schema)
    Decimal/LOGICAL_NAME v
    date-logical (LocalDate/ofInstant (.toInstant ^java.util.Date v) ZoneOffset/UTC)
    Time/LOGICAL_NAME (LocalTime/ofNanoOfDay (* 1000000 (.getTime ^java.util.Date v)))
    Timestamp/LOGICAL_NAME (.toInstant ^java.util.Date v)
    ::not-logical))

(defn- struct->clj [^Struct s opts]
  (reduce (fn [acc ^Field f]
            (let [v (connect->clj* (.schema f) (.get s f) opts)]
              (if (and (nil? v) (:omit-nil? opts))
                acc
                (assoc acc ((:key-fn opts) (.name f)) v))))
          {}
          (.fields (.schema s))))

(defn- connect->clj* [^Schema schema value opts]
  (cond
    (nil? value) nil
    (nil? schema) (schemaless->clj value opts)
    :else
    (let [logical (if (.name schema) (logical->clj schema value) ::not-logical)]
      (if-not (= ::not-logical logical)
        logical
        (condp = (.type schema)
          Schema$Type/STRUCT (struct->clj value opts)
          Schema$Type/ARRAY (mapv #(connect->clj* (.valueSchema schema) % opts) value)
          Schema$Type/MAP (persistent!
                           (reduce (fn [acc [k v]]
                                     (assoc! acc
                                             (convert-key (connect->clj* (.keySchema schema) k opts) opts)
                                             (connect->clj* (.valueSchema schema) v opts)))
                                   (transient {})
                                   value))
          Schema$Type/BYTES (bytes-of value)
          value)))))

(defn connect->clj
  "Converts a Connect value, with its schema or nil for schemaless data, to
  Clojure data.

  Options:
    :key-fn     applied to struct field names and string map keys, default keyword
    :omit-nil?  leave null struct fields out of the map, default true"
  ([schema value] (connect->clj schema value nil))
  ([schema value opts]
   (connect->clj* schema value (merge clj-defaults opts))))

(defn struct->map
  "Converts a Struct to a map; see connect->clj for options."
  ([s] (struct->map s nil))
  ([^Struct s opts]
   (connect->clj (.schema s) s opts)))

;; Clojure -> Connect

(def ^:private connect-defaults {:field-key keyword})

(defn- fail [path message]
  (throw (DataException. (str (if (seq path) (str "at " (pr-str path) ": ") "") message))))

(defn- type-name [v]
  (if (nil? v) "nil" (.getName (class v))))

(declare clj->connect*)

(defn- check-integer [path v]
  (when-not (integer? v)
    (fail path (str "expected an integer, got " (type-name v)))))

(defn- ranged [path f v]
  (check-integer path v)
  (try
    (f v)
    (catch IllegalArgumentException _
      (fail path "integer out of range for the schema type"))))

(defn- ->decimal [path ^Schema schema v]
  (let [scale (Integer/parseInt (get (.parameters schema) Decimal/SCALE_FIELD))
        ^BigDecimal d (cond
                        (decimal? v) v
                        (integer? v) (BigDecimal. (biginteger v))
                        :else (fail path (str "expected a BigDecimal, got " (type-name v))))]
    (try
      (.setScale d scale RoundingMode/UNNECESSARY)
      (catch ArithmeticException _
        (fail path (str "decimal does not fit scale " scale " without rounding"))))))

(defn- logical->connect [path ^Schema schema v]
  (condp = (.name schema)
    Decimal/LOGICAL_NAME (->decimal path schema v)
    date-logical (cond
                   (instance? LocalDate v) (java.util.Date. (* 86400000 (.toEpochDay ^LocalDate v)))
                   (instance? java.util.Date v) v
                   :else (fail path (str "expected a LocalDate, got " (type-name v))))
    Time/LOGICAL_NAME (cond
                        (instance? LocalTime v) (java.util.Date. (quot (.toNanoOfDay ^LocalTime v) 1000000))
                        (instance? java.util.Date v) v
                        :else (fail path (str "expected a LocalTime, got " (type-name v))))
    Timestamp/LOGICAL_NAME (cond
                             (instance? Instant v) (java.util.Date/from v)
                             (instance? java.util.Date v) v
                             :else (fail path (str "expected an Instant, got " (type-name v))))
    ::not-logical))

(defn- ->struct [path ^Schema schema v opts]
  (when-not (map? v)
    (fail path (str "expected a map for struct " (or (.name schema) "") ", got " (type-name v))))
  (let [field-key (:field-key opts)
        known     (into #{} (map #(field-key (.name ^Field %))) (.fields schema))
        unknown   (remove known (keys v))]
    (when (seq unknown)
      (fail path (str "keys not in the schema: " (pr-str (vec unknown)))))
    (let [s (Struct. schema)]
      (doseq [^Field f (.fields schema)]
        (.put s f (clj->connect* (conj path (.name f)) (.schema f) (get v (field-key (.name f))) opts)))
      (.validate s)
      s)))

(defn- schemaless [path v]
  (cond
    (nil? v) nil
    (map? v) (let [out (HashMap.)]
               (doseq [[k val] v]
                 (.put out (key->name k) (schemaless (conj path k) val)))
               out)
    (or (sequential? v) (set? v)) (ArrayList. ^java.util.Collection (map-indexed #(schemaless (conj path %1) %2) v))
    (or (string? v) (number? v) (boolean? v) (bytes? v)) v
    :else (fail path (str "schemaless Connect data cannot hold a " (type-name v)))))

(defn- clj->connect* [path ^Schema schema v opts]
  (cond
    (nil? schema) (schemaless path v)
    (nil? v) (if (or (.isOptional schema) (some? (.defaultValue schema)))
               nil
               (fail path "required value is nil"))
    :else
    (let [logical (if (.name schema) (logical->connect path schema v) ::not-logical)]
      (if-not (= ::not-logical logical)
        logical
        (condp = (.type schema)
          Schema$Type/INT8 (ranged path byte v)
          Schema$Type/INT16 (ranged path short v)
          Schema$Type/INT32 (ranged path int v)
          Schema$Type/INT64 (ranged path long v)
          Schema$Type/FLOAT32 (if (number? v) (float v) (fail path (str "expected a number, got " (type-name v))))
          Schema$Type/FLOAT64 (if (number? v) (double v) (fail path (str "expected a number, got " (type-name v))))
          Schema$Type/BOOLEAN (if (boolean? v) v (fail path (str "expected a boolean, got " (type-name v))))
          Schema$Type/STRING (if (string? v) v (fail path (str "expected a string, got " (type-name v))))
          Schema$Type/BYTES (cond
                              (bytes? v) v
                              (instance? ByteBuffer v) (bytes-of v)
                              :else (fail path (str "expected bytes, got " (type-name v))))
          Schema$Type/ARRAY (if (and (coll? v) (not (map? v)))
                              (ArrayList. ^java.util.Collection
                                          (map-indexed #(clj->connect* (conj path %1) (.valueSchema schema) %2 opts) v))
                              (fail path (str "expected a collection, got " (type-name v))))
          Schema$Type/MAP (if (map? v)
                            (let [out          (HashMap.)
                                  string-keys? (= Schema$Type/STRING (.type (.keySchema schema)))]
                              (doseq [[k val] v]
                                (.put out
                                      (clj->connect* (conj path k) (.keySchema schema)
                                                     (if (and string-keys? (keyword? k)) (key->name k) k)
                                                     opts)
                                      (clj->connect* (conj path k) (.valueSchema schema) val opts)))
                              out)
                            (fail path (str "expected a map, got " (type-name v))))
          Schema$Type/STRUCT (->struct path schema v opts))))))

(defn clj->connect
  "Converts Clojure data to a Connect value for `schema`, or to schemaless
  Connect data (string-keyed java.util.Map, java.util.List, primitives) when
  `schema` is nil.

  Struct fields are read from the map with (:field-key opts), default keyword,
  so field \"order_id\" reads :order_id. Throws DataException on any mismatch."
  ([schema v] (clj->connect schema v nil))
  ([schema v opts]
   (clj->connect* [] schema v (merge connect-defaults opts))))

;; malli -> Connect Schema

(defn- primitive-builder ^SchemaBuilder [connect-type]
  (case connect-type
    :int8 (SchemaBuilder/int8)
    :int16 (SchemaBuilder/int16)
    :int32 (SchemaBuilder/int32)
    :int64 (SchemaBuilder/int64)
    :float32 (SchemaBuilder/float32)
    :float64 (SchemaBuilder/float64)
    :boolean (SchemaBuilder/bool)
    :string (SchemaBuilder/string)
    :bytes (SchemaBuilder/bytes)))

(declare schema-builder)

(defn- build ^Schema [s optional? opts]
  (let [^SchemaBuilder b (schema-builder s opts)
        props            (m/properties s)]
    (when-let [n (:connect/name props)] (.name b ^String n))
    (when-let [d (or (:doc props) (:description props))] (.doc b ^String d))
    (when optional? (.optional b))
    (.build b)))

(defn- schema-builder ^SchemaBuilder [s opts]
  (let [t        (m/type s)
        props    (m/properties s)
        children (m/children s)
        override (:connect/type props)]
    (cond
      (= :maybe t) (doto (schema-builder (first children) opts) (.optional))
      (= :and t) (schema-builder (first children) opts)
      (= :map t) (let [b (SchemaBuilder/struct)]
                   (doseq [[k entry-props child] children]
                     (.field b (key->name k) (build child (boolean (:optional entry-props)) opts)))
                   b)
      (= :map-of t) (SchemaBuilder/map (build (first children) false opts) (build (second children) false opts))
      (#{:vector :sequential :set} t) (SchemaBuilder/array (build (first children) false opts))
      (#{'inst? :time/instant} t) (Timestamp/builder)
      (= :time/local-date t) (org.apache.kafka.connect.data.Date/builder)
      (= :time/local-time t) (Time/builder)
      (= 'decimal? t) (if-let [scale (:connect/scale props)]
                        (Decimal/builder (int scale))
                        (throw (ex-info "decimal? needs a :connect/scale property" {:schema (m/form s)})))
      (= 'bytes? t) (SchemaBuilder/bytes)
      override (primitive-builder override)
      (= :string t) (SchemaBuilder/string)
      (= :int t) (SchemaBuilder/int64)
      (= :double t) (SchemaBuilder/float64)
      (= :boolean t) (SchemaBuilder/bool)
      (and (= :enum t) (every? string? children)) (SchemaBuilder/string)
      :else (throw (ex-info (str "No Connect schema for malli type " (pr-str t)
                                 "; convert the value explicitly and use a supported type")
                            {:schema (m/form s)})))))

(defn malli->schema
  "Builds a Connect Schema from a malli schema.

  Supported: :map (struct; optional entries become optional fields),
  :map-of, :vector/:sequential/:set (array), :maybe (optional), :and (its
  first child), :string, :int (int64), :double (float64), :boolean, inst?
  and :time/instant (Timestamp), :time/local-date (Date), :time/local-time
  (Time), string :enum (string), bytes? and decimal? with a :connect/scale
  property. Properties: :connect/name names the schema,
  :connect/type (:int8 :int16 :int32 :int64 :float32 :float64 ...) overrides
  a primitive, :doc documents it. Anything else throws, rather than guessing."
  [?schema]
  (build (m/schema ?schema) false nil))

(defn coerce!
  "Validates `value` against a malli schema, decoding it first with
  `transformer` when given. Returns the value or throws ex-info with
  :kafka.connect/error :invalid-data and humanized :errors."
  ([schema value] (coerce! schema value nil))
  ([schema value transformer]
   (let [s (m/schema schema)
         v (if transformer (m/decode s value transformer) value)]
     (if-let [explained (m/explain s v)]
       (let [errors (me/humanize explained)]
         (throw (ex-info (str "Invalid data: " (pr-str errors))
                         {:kafka.connect/error :invalid-data :errors errors})))
       v))))

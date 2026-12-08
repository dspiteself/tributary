;; Copyright 2026 Tyler Tallman
;; SPDX-License-Identifier: Apache-2.0

(ns tributary.config
  "Connector config described by one malli map schema.

  The schema is the single source for three things:
  - the Kafka Connect ConfigDef (types, defaults, docs, groups, recommenders),
    so the worker's REST API documents and validates the keys;
  - parsing the string props into a typed Clojure map;
  - validation messages, attached to the key they belong to.

  Each map entry is one config key. The key keeps its Connect name:
  `:target.url` is the config key \"target.url\", `:pedestal/context` is
  \"pedestal/context\". Entry properties:

    :doc           documentation (falls back to :description)
    :default       default value; makes the key optional
    :optional      true for an optional key without a default
    :importance    :high, :medium (default) or :low
    :group         group name shown by Connect UIs
    :display       display name
    :width         :none, :short, :medium or :long
    :dependents    keys whose visibility depends on this one
    :connect/type  overrides the inferred ConfigDef type, e.g. :password

  A key typed `:connect/type :password` is validated as a string but kept as an
  org.apache.kafka.common.config.types.Password in the parsed map, so it prints
  as [hidden]. Call (.value password) where the secret is needed.

  A connector implementation builds a `spec` once and uses it for
  IConnector.config(), IConnector.validate() and, in start, `parse!`:

    (def spec (config/spec [:map [:target.url :string]]
                           {:validate (fn [config] {})}))
    (reify ISinkConnector
      (config [_] (config/config-def spec))
      (validate [_ props] (config/validate spec props))
      (start [_ props] (let [config (config/parse! spec props)] ...))
      ...)"
  (:require [clojure.edn :as edn]
            [clojure.string :as str]
            [malli.core :as m]
            [malli.error :as me]
            [malli.transform :as mt])
  (:import (java.time Duration)
           (java.util ArrayList List Map)
           (org.apache.kafka.common.config Config ConfigDef ConfigDef$Importance ConfigDef$Recommender
                                           ConfigDef$Type ConfigDef$ValidString ConfigDef$Validator
                                           ConfigDef$Width ConfigValue)
           (org.apache.kafka.common.config.types Password)
           (org.apache.kafka.connect.errors ConnectException)))

(def duration
  "Schema for a java.time.Duration, written in config as ISO-8601 (\"PT5M\")."
  (m/-simple-schema
   {:type            :connect/duration
    :pred            #(instance? Duration %)
    :type-properties {:error/message         "should be an ISO-8601 duration such as PT5M"
                      :decode/connect-config (fn [x]
                                               (if (string? x)
                                                 (try (Duration/parse x) (catch Exception _ x))
                                                 x))}}))

(defn edn-of
  "Schema for a config value written as an EDN string and validated as `schema`
  once read, e.g. (edn-of [:map-of :string :int])."
  [schema]
  (m/schema [:and {:decode/connect-config (fn [x]
                                          (if (string? x)
                                            (try (edn/read-string x) (catch Exception _ x))
                                            x))}
             schema]))

(def ^:private transformer
  (mt/transformer {:name :connect-config} mt/string-transformer))

(defn key->name
  "The Connect config name of a schema key."
  [k]
  (if (keyword? k) (subs (str k) 1) (str k)))

(defn- importance [k]
  (case (or k :medium)
    :high ConfigDef$Importance/HIGH
    :medium ConfigDef$Importance/MEDIUM
    :low ConfigDef$Importance/LOW))

(defn- width [k]
  (case (or k :none)
    :none ConfigDef$Width/NONE
    :short ConfigDef$Width/SHORT
    :medium ConfigDef$Width/MEDIUM
    :long ConfigDef$Width/LONG))

(defn- unwrap-maybe [schema]
  (if (= :maybe (m/type schema)) (first (m/children schema)) schema))

(defn- string-enum? [schema]
  (and (= :enum (m/type schema)) (every? string? (m/children schema))))

(defn- list-of-strings? [schema]
  (and (#{:vector :sequential} (m/type schema))
       (= :string (m/type (first (m/children schema))))))

(defn- connect-type
  "The ConfigDef type for a map entry's schema and properties."
  [schema props]
  (let [schema (unwrap-maybe schema)]
    (case (:connect/type props)
      :password ConfigDef$Type/PASSWORD
      :list ConfigDef$Type/LIST
      :class ConfigDef$Type/CLASS
      :int ConfigDef$Type/INT
      :short ConfigDef$Type/SHORT
      :long ConfigDef$Type/LONG
      :double ConfigDef$Type/DOUBLE
      :boolean ConfigDef$Type/BOOLEAN
      :string ConfigDef$Type/STRING
      nil (cond
            (= :int (m/type schema)) ConfigDef$Type/LONG
            (= :double (m/type schema)) ConfigDef$Type/DOUBLE
            (= :boolean (m/type schema)) ConfigDef$Type/BOOLEAN
            (list-of-strings? schema) ConfigDef$Type/LIST
            :else ConfigDef$Type/STRING))))

(defn- default->config
  "The ConfigDef form of a malli default value."
  [^ConfigDef$Type type v]
  (condp = type
    ConfigDef$Type/LIST (if (string? v) v (ArrayList. ^java.util.Collection (mapv str v)))
    ConfigDef$Type/LONG (long v)
    ConfigDef$Type/INT (int v)
    ConfigDef$Type/SHORT (short v)
    ConfigDef$Type/DOUBLE (double v)
    ConfigDef$Type/BOOLEAN (boolean v)
    (cond
      (string? v) v
      (keyword? v) (subs (str v) 1)
      (or (symbol? v) (instance? Duration v) (uuid? v)) (str v)
      :else (pr-str v))))

(defn- recommender [values]
  (let [values (vec values)]
    (reify ConfigDef$Recommender
      (validValues [_ _ _] values)
      (visible [_ _ _] true))))

(defn- entries [schema]
  (let [schema (m/schema schema)]
    (when-not (= :map (m/type schema))
      (throw (ex-info "Connector config schema must be a malli :map schema" {:type (m/type schema)})))
    (m/children schema)))

(defn define!
  "Adds every key of the malli map `schema` to `config-def` and returns it."
  ^ConfigDef [^ConfigDef config-def schema]
  (let [orders (volatile! {})]
    (doseq [[k props child] (entries schema)]
      (let [type     (connect-type child props)
            enum     (when (string-enum? (unwrap-maybe child)) (m/children (unwrap-maybe child)))
            default  (cond
                       (contains? props :default) (default->config type (:default props))
                       (:optional props) nil
                       :else ConfigDef/NO_DEFAULT_VALUE)
            group    (:group props)
            order    (get (vswap! orders update group (fnil inc 0)) group)]
        (.define config-def
                 ^String (key->name k)
                 type
                 default
                 ^ConfigDef$Validator (when enum (ConfigDef$ValidString/in (into-array String enum)))
                 (importance (:importance props))
                 ^String (or (:doc props) (:description props) "")
                 ^String group
                 (int order)
                 (width (:width props))
                 ^String (or (:display props) (key->name k))
                 ^List (mapv key->name (:dependents props))
                 ^ConfigDef$Recommender (when enum (recommender enum)))))
    config-def))

(defn ->config-def
  "A new ConfigDef holding the keys of the malli map `schema`."
  ^ConfigDef [schema]
  (define! (ConfigDef.) schema))

(defn- password-keys [schema]
  (into #{} (keep (fn [[k props]] (when (= :password (:connect/type props)) k))) (entries schema)))

(defn- clj-value [v]
  (cond
    (instance? Password v) (.value ^Password v)
    (instance? List v) (vec v)
    :else v))

(defn- add-errors!
  "Adds `messages` to the ConfigValue named `config-name`, creating it if absent."
  [values config-name messages]
  (let [^ConfigValue cv (or (get @values config-name)
                            (let [cv (ConfigValue. config-name)]
                              (vswap! values assoc config-name cv)
                              cv))]
    (doseq [msg messages]
      (.addErrorMessage cv (str msg)))))

(defn- flatten-messages
  "Turns a humanized malli error value into a flat seq of message strings."
  [path err]
  (cond
    (string? err) [(if (seq path) (str (str/join "." path) ": " err) err)]
    (map? err) (mapcat (fn [[k v]] (flatten-messages (conj path (key->name k)) v)) err)
    (sequential? err) (mapcat (fn [[i v]] (if (string? v)
                                            (flatten-messages path v)
                                            (flatten-messages (conj path (str i)) v)))
                              (map-indexed vector err))
    :else [(str err)]))

(defn evaluate
  "Validates `props` (a Map of config name to string) against `config-def` and
  the malli map `schema`, then runs `cross-validate` on a fully valid config.

  Returns {:values  ordered map of config name -> ConfigValue (for validate())
           :config  the parsed Clojure config, only when there are no errors
           :errors  {config-name [message ...]}}."
  [^ConfigDef config-def schema ^Map props cross-validate]
  (let [values     (volatile! (into (array-map)
                                    (map (fn [^ConfigValue cv] [(.name cv) cv]))
                                    (.validate config-def props)))
        errored?   (fn [config-name]
                     (when-let [^ConfigValue cv (get @values config-name)]
                       (seq (.errorMessages cv))))
        schema-ks  (map first (entries schema))
        passwords  (password-keys schema)
        candidate  (into {}
                         (keep (fn [k]
                                 (let [n (key->name k)
                                       ^ConfigValue cv (get @values n)]
                                   (when (and cv (not (errored? n)) (some? (.value cv)))
                                     [k (clj-value (.value cv))]))))
                         schema-ks)
        decoded    (m/decode schema candidate transformer)
        explained  (m/explain schema decoded)
        parsed     (reduce (fn [m k] (if (contains? m k) (update m k #(Password. %)) m))
                           decoded
                           passwords)
        errors     #(into {}
                          (keep (fn [[n ^ConfigValue cv]]
                                  (when (seq (.errorMessages cv)) [n (vec (.errorMessages cv))])))
                          @values)]
    (when explained
      (doseq [[k err] (me/humanize explained)
              :let [n (key->name k)]
              :when (not (errored? n))]
        (add-errors! values n (flatten-messages [] err))))
    (when (and cross-validate (empty? (errors)))
      (doseq [[k messages] (cross-validate parsed)
              :when (seq messages)]
        (add-errors! values (key->name k) messages)))
    (let [errors (errors)]
      (cond-> {:values @values :errors errors}
        (empty? errors) (assoc :config parsed)))))

(defn ->config
  "A Kafka Connect Config holding the ConfigValues of an evaluate result."
  ^Config [{:keys [values]}]
  (Config. (ArrayList. ^java.util.Collection (vals values))))

(defn errors->message
  "One line describing every config error, never including a value."
  [errors]
  (str/join "; " (for [[n messages] errors
                       msg messages]
                   (str n ": " msg))))

(defn spec
  "A config spec: the malli map schema of a connector's keys, plus an optional
  :validate fn of the parsed config returning {config-key [message ...]},
  run once every key is valid."
  ([schema] (spec schema nil))
  ([schema {:keys [validate]}]
   (let [schema (m/schema schema)]
     (->config-def schema)
     {:schema schema :validate validate})))

(defn config-def
  "A new ConfigDef for the spec, for IConnector.config()."
  ^ConfigDef [spec]
  (->config-def (:schema spec)))

(defn validate
  "Checks `props` against the spec, for IConnector.validate(). Pure: it does
  no I/O and keeps nothing."
  ^Config [spec ^Map props]
  (->config (evaluate (config-def spec) (:schema spec) props (:validate spec))))

(defn parse!
  "The typed config for `props`, or a ConnectException listing every invalid
  key with the same messages validate reports."
  [spec ^Map props]
  (let [{:keys [errors config]} (evaluate (config-def spec) (:schema spec) props (:validate spec))]
    (when (seq errors)
      (throw (ConnectException. (str "Invalid configuration: " (errors->message errors)))))
    config))

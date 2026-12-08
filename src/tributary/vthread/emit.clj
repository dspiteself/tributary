;; Copyright 2026 Tyler Tallman
;; SPDX-License-Identifier: Apache-2.0

(ns tributary.vthread.emit
  "Records a sink emits to Kafka through logical outputs.

  Each output declared by the definition (:outputs #{:result}) has config:
    output.<name>.topic                topic to write to (required)
    output.<name>.converter            Converter class for values,
                                       default the EdnConverter
    output.<name>.converter.*          that converter's settings
    output.<name>.key.converter        Converter class for keys, default the
                                       value converter's class
    output.<name>.key.converter.*      the key converter's settings
  and the task's producer is configured by output.producer.* (with
  bootstrap.servers falling back to the connector's bootstrap.servers).

  An emit is {:output :result :value v :value-schema s :key k :key-schema s
  :headers {\"name\" \"text\" or bytes} :partition n :timestamp ms}. The value
  and schema are handed to the output's Converter as given: Clojure data for
  the EdnConverter, Connect data (see tributary.data) for a
  schemaful converter."
  (:import (java.nio.charset StandardCharsets)
           (java.time Duration)
           (java.util HashMap Map)
           (java.util.concurrent Future)
           (org.apache.kafka.clients.producer KafkaProducer Producer ProducerConfig ProducerRecord)
           (org.apache.kafka.common.header Headers)
           (org.apache.kafka.common.header.internals RecordHeader RecordHeaders)
           (org.apache.kafka.common.serialization ByteArraySerializer)
           (org.apache.kafka.connect.storage Converter)))

(set! *warn-on-reflection* true)

(def default-converter "io.github.dspiteself.tributary.converters.EdnConverter")

(defn- output-key [output suffix]
  (keyword (str "output." (name output) "." suffix)))

(defn config-entries
  "Config schema entries for the declared outputs."
  [outputs]
  (when (seq outputs)
    (into [[:output.producer.bootstrap.servers
            {:optional true
             :group    "Outputs"
             :doc      "Kafka bootstrap servers for emitted records. Defaults to bootstrap.servers."}
            :string]
           [:bootstrap.servers
            {:optional true
             :group    "Outputs"
             :doc      "Kafka bootstrap servers, used for emitted records when output.producer.bootstrap.servers is unset."}
            :string]]
          (mapcat (fn [output]
                    [[(output-key output "topic")
                      {:group "Outputs" :importance :high
                       :doc   (str "Topic the " (name output) " output writes to.")}
                      [:string {:min 1}]]
                     [(output-key output "converter")
                      {:group "Outputs" :default default-converter
                       :doc   (str "Converter class for " (name output) " values.")}
                      [:string {:min 1}]]
                     [(output-key output "key.converter")
                      {:group "Outputs" :optional true
                       :doc   (str "Converter class for " (name output) " keys. Defaults to the value converter class.")}
                      [:string {:min 1}]]]))
          (sort-by name outputs))))

(defn validate
  "Cross-field checks for the outputs."
  [outputs config]
  (when (and (seq outputs)
             (not (or (:output.producer.bootstrap.servers config) (:bootstrap.servers config))))
    {:output.producer.bootstrap.servers ["is required to emit records (or set bootstrap.servers)"]}))

(defn- prefixed [props prefix]
  (into {}
        (keep (fn [[k v]]
                (when (.startsWith ^String k prefix) [(subs k (count prefix)) v])))
        props))

(defn- converter ^Converter [class-name props prefix key?]
  (let [cls (Class/forName class-name true (.getContextClassLoader (Thread/currentThread)))
        ^Converter c (.newInstance (.getDeclaredConstructor cls (make-array Class 0)) (object-array 0))]
    (.configure c (prefixed props prefix) (boolean key?))
    c))

(defn producer-props
  "Producer settings from output.producer.*, with defaults for safe delivery."
  ^Map [props config client-id]
  (doto (HashMap. ^Map (prefixed props "output.producer."))
    (.putIfAbsent ProducerConfig/BOOTSTRAP_SERVERS_CONFIG (:bootstrap.servers config))
    (.putIfAbsent ProducerConfig/ACKS_CONFIG "all")
    (.putIfAbsent ProducerConfig/ENABLE_IDEMPOTENCE_CONFIG "true")
    (.putIfAbsent ProducerConfig/CLIENT_ID_CONFIG client-id)
    (.put ProducerConfig/KEY_SERIALIZER_CLASS_CONFIG (.getName ByteArraySerializer))
    (.put ProducerConfig/VALUE_SERIALIZER_CLASS_CONFIG (.getName ByteArraySerializer))))

(defn emitter
  "Creates the producer and converters for `outputs`, or nil when there are
  none. `producer-factory` (fn [props] Producer) replaces KafkaProducer in tests."
  [{:keys [outputs props config client-id producer-factory]}]
  (when (seq outputs)
    {:producer (let [pprops (producer-props props config client-id)]
                 (if producer-factory
                   (producer-factory pprops)
                   (KafkaProducer. ^Map pprops)))
     :outputs  (into {}
                     (map (fn [output]
                            (let [value-class (get config (output-key output "converter"))]
                              [output {:topic           (get config (output-key output "topic"))
                                       :value-converter (converter value-class props
                                                                   (str "output." (name output) ".converter.") false)
                                       :key-converter   (converter (or (get config (output-key output "key.converter"))
                                                                       value-class)
                                                                   props
                                                                   (str "output." (name output) ".key.converter.") true)}])))
                     outputs)}))

(defn- record-headers ^Headers [m]
  (let [headers (RecordHeaders.)]
    (doseq [[k v] m
            :let [^String k (if (keyword? k) (subs (str k) 1) (str k))
                  ^bytes value (cond
                                 (nil? v) nil
                                 (string? v) (.getBytes ^String v StandardCharsets/UTF_8)
                                 (bytes? v) v
                                 :else (throw (ex-info (str "Header " k " must be a String or bytes, got "
                                                            (.getName (class v)))
                                                       {:header k})))]]
      (.add headers (RecordHeader. k value)))
    headers))

(defn- ->producer-record ^ProducerRecord [emitter emit]
  (let [{:keys [output key key-schema value value-schema headers partition timestamp]} emit
        {:keys [topic ^Converter key-converter ^Converter value-converter]}
        (or (get-in emitter [:outputs output])
            (throw (ex-info (str "Unknown output " (pr-str output) "; declared outputs are "
                                 (pr-str (sort (keys (:outputs emitter)))))
                            {:output output})))
        headers (record-headers headers)]
    (ProducerRecord. ^String topic
                     (some-> partition int)
                     (some-> timestamp long)
                     (.fromConnectData key-converter topic headers key-schema key)
                     (.fromConnectData value-converter topic headers value-schema value)
                     headers)))

(defn send-all!
  "Sends `emits` and blocks until the broker has acknowledged every one.
  Returns the RecordMetadata of each, in order. Throws the first send failure."
  [emitter emits]
  (when (seq emits)
    (when-not emitter
      (throw (ex-info "The definition emitted records but declares no :outputs" {})))
    (let [^Producer producer (:producer emitter)
          futures            (mapv #(.send producer (->producer-record emitter %)) emits)]
      (mapv (fn [^Future f]
              (try
                (.get f)
                (catch java.util.concurrent.ExecutionException e
                  (throw (or (.getCause e) e)))))
            futures))))

(defn close!
  "Closes the producer, waiting up to `timeout-ms` for in-flight sends."
  [emitter timeout-ms]
  (when-let [^Producer producer (:producer emitter)]
    (.close producer (Duration/ofMillis timeout-ms))))

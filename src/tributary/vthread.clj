;; Copyright 2026 Tyler Tallman
;; SPDX-License-Identifier: Apache-2.0

(ns tributary.vthread
  "The virtual-thread adapter. `sink` and `source` turn a definition map into
  a connector factory: a fn of [props existing] returning an ISinkConnector
  or ISourceConnector, ready to be named by connector.factory.

    (def connector (vthread/sink {...}))

  Its tasks are built by the library's own task factories, `sink-task` and
  `source-task`, which find the definition through the task config's
  connector.factory key. So a connector is one var.

  The adapter owns threads, offsets, retries, emits and shutdown. It never
  converts record data: :process gets the raw SinkRecord, and a source's
  :poll-unit returns SourceRecords it built itself.

  Sink definition:
    :config         malli map schema of the connector's own keys
    :validate       (fn [config] {config-key [message ...]})
    :start          (fn [ctx] resources); ctx is {:context :props :config
                    :definition-name}
    :process        (fn [ctx record] emits), or
    :process-batch  (fn [ctx records] emits), records of one lane
    :on-error       (fn [ctx record-or-records exception] emits), optional
    :lane-key       (fn [record] key), optional; same key, same lane
    :outputs        #{:result ...}, logical outputs emits may name
    :stop           (fn [ctx resources])
    :thread         :virtual (default) or :platform for CPU-heavy/JNI work
    :alter-offsets  (fn [config offsets] boolean), optional

  Source definition:
    :config, :validate, :start, :stop, :thread, :alter-offsets as above
    :units          (fn [config] [unit-id ...]), default [:default]; read by
                    the connector and re-read every
                    vthread.units.refresh.interval.ms
    :open-unit      (fn [ctx unit stored-offset] unit-state)
    :poll-unit      (fn [ctx unit unit-state]
                      {:records [SourceRecord ...] :state unit-state
                       :next-poll ms-or-Duration})
    :ack            (fn [ctx unit unit-state record metadata] unit-state),
                    runs on the unit's thread after commitRecord
    :close-unit     (fn [ctx unit unit-state])
    :source-partition (fn [unit] partition-map), default {\"unit\" (pr-str unit)};
                    the task ctx holds it as :source-partition
    :exactly-once-support, :transaction-boundaries
                    (fn [config] :supported or :unsupported), optional

  Emits, errors, lanes and threads are described in
  tributary.vthread.sink and .source."
  (:require [tributary.config :as config]
            [tributary.task-configs :as task-configs]
            [tributary.vthread.emit :as emit]
            [tributary.vthread.monitor :as monitor]
            [tributary.vthread.sink :as sink]
            [tributary.vthread.source :as source]
            [malli.core :as m]
            [malli.error :as me]
            [malli.util :as mu])
  (:import (io.github.dspiteself.delegating DelegatingConfig ISinkConnector ISinkTask ISourceConnector ISourceTask)
           (java.util Map)
           (org.apache.kafka.connect.source ConnectorTransactionBoundaries ExactlyOnceSupport)))

(set! *warn-on-reflection* true)

(def ^:private SinkDefinition
  (m/schema
   [:and
    [:map {:closed true}
     [:version {:optional true} :string]
     [:config {:optional true} some?]
     [:validate {:optional true} ifn?]
     [:start {:optional true} ifn?]
     [:stop {:optional true} ifn?]
     [:process {:optional true} ifn?]
     [:process-batch {:optional true} ifn?]
     [:on-error {:optional true} ifn?]
     [:lane-key {:optional true} ifn?]
     [:outputs {:optional true} [:set :keyword]]
     [:thread {:optional true} [:enum :virtual :platform]]
     [:producer-factory {:optional true} ifn?]
     [:alter-offsets {:optional true} ifn?]]
    [:fn {:error/message "needs exactly one of :process and :process-batch"}
     #(= 1 (count (select-keys % [:process :process-batch])))]]))

(def ^:private SourceDefinition
  (m/schema
   [:map {:closed true}
    [:version {:optional true} :string]
    [:config {:optional true} some?]
    [:validate {:optional true} ifn?]
    [:start {:optional true} ifn?]
    [:stop {:optional true} ifn?]
    [:units {:optional true} ifn?]
    [:open-unit {:optional true} ifn?]
    [:poll-unit ifn?]
    [:ack {:optional true} ifn?]
    [:close-unit {:optional true} ifn?]
    [:source-partition {:optional true} ifn?]
    [:thread {:optional true} [:enum :virtual :platform]]
    [:alter-offsets {:optional true} ifn?]
    [:exactly-once-support {:optional true} ifn?]
    [:transaction-boundaries {:optional true} ifn?]]))

(defn- check! [schema kind definition]
  (when-let [explained (m/explain schema definition)]
    (throw (ex-info (str "Invalid vthread " kind " definition: " (pr-str (me/humanize explained)))
                    {:errors (me/humanize explained)})))
  definition)

(defn- merged-spec
  "The adapter's keys plus the definition's; the definition wins, so it can
  change a default."
  [entries user-config validate-fns]
  (let [validate-fns (remove nil? validate-fns)]
    (config/spec (cond-> (into [:map] entries)
                   user-config (mu/merge user-config))
                 {:validate (when (seq validate-fns)
                              (fn [config] (apply merge-with into (map #(% config) validate-fns))))})))

(defn- version [definition]
  (or (:version definition) "unknown"))

(defn- task-ctx [context ^Map props config]
  {:context         context
   :props           (into {} props)
   :config          config
   :definition-name (.get props DelegatingConfig/CONNECTOR_FACTORY)})

(defn- support [x]
  (case x
    :supported ExactlyOnceSupport/SUPPORTED
    :unsupported ExactlyOnceSupport/UNSUPPORTED
    x))

(defn- boundaries [x]
  (case x
    :supported ConnectorTransactionBoundaries/SUPPORTED
    :unsupported ConnectorTransactionBoundaries/UNSUPPORTED
    x))

;; Sink

(deftype SinkFactory [definition spec]
  clojure.lang.IFn
  (invoke [_ _props _existing]
    (let [state (atom nil)]
      (reify ISinkConnector
        (version [_] (version definition))
        (config [_] (config/config-def spec))
        (validate [_ props] (config/validate spec props))
        (start [_ props]
          (config/parse! spec props)
          (reset! state {:props (into {} props)}))
        (taskFactory [_] "tributary.vthread/sink-task")
        (taskConfigs [_ max-tasks]
          (task-configs/copies (:props @state) max-tasks))
        (stop [_])
        (alterOffsets [_ props offsets]
          (if-let [f (:alter-offsets definition)]
            (boolean (f (config/parse! spec props) offsets))
            false)))))
  (applyTo [this args]
    (clojure.lang.AFn/applyToHelper this args)))

(defn sink
  "A connector factory running `definition` as a sink on virtual threads."
  [definition]
  (check! SinkDefinition "sink" definition)
  (let [outputs (:outputs definition)]
    (SinkFactory. definition
                   (merged-spec (concat sink/config-entries (emit/config-entries outputs))
                                (:config definition)
                                [#(emit/validate outputs %) (:validate definition)]))))

(defn- connector-factory
  "The factory record named by the task config's connector.factory."
  [^Map props factory-class]
  (let [var-name (.get props DelegatingConfig/CONNECTOR_FACTORY)
        v        (some-> var-name symbol requiring-resolve)]
    (when-not (and v (instance? factory-class @v))
      (throw (ex-info (str "connector.factory " (pr-str var-name) " does not name a "
                           (.getSimpleName ^Class factory-class))
                      {:connector.factory var-name})))
    @v))

(defn sink-task
  "Task factory for vthread sinks."
  [props _existing]
  (let [^SinkFactory factory (connector-factory props SinkFactory)
        definition           (.-definition factory)
        spec                 (.-spec factory)
        context              (atom nil)
        state                (atom nil)]
    (reify
      ISinkTask
      (version [_] (version definition))
      (initialize [_ ctx] (reset! context ctx))
      (start [_ props]
        (let [config (config/parse! spec props)]
          (reset! state (sink/start definition (task-ctx @context props config) config))))
      (put [_ records] (sink/put! @state records))
      (preCommit [_ offsets] (sink/pre-commit! @state offsets))
      (open [_ partitions] (sink/open! @state partitions))
      (close [_ partitions] (sink/close! @state partitions))
      (stop [_] (sink/stop! @state))

      clojure.lang.IDeref
      (deref [_] @state))))

;; Source

(deftype SourceFactory [definition spec]
  clojure.lang.IFn
  (invoke [_ _props _existing]
    (let [state   (atom nil)
          context (atom nil)]
      (reify ISourceConnector
        (version [_] (version definition))
        (config [_] (config/config-def spec))
        (validate [_ props] (config/validate spec props))
        (initialize [_ ctx] (reset! context ctx))
        (start [_ props]
          (let [config (config/parse! spec props)]
            (reset! state {:props   (into {} props)
                           :monitor (monitor/start {:units-fn    (or (:units definition) (constantly [:default]))
                                                    :config      config
                                                    :interval-ms (:vthread.units.refresh.interval.ms config)
                                                    :context     @context
                                                    :name        (get props "name")})})))
        (taskFactory [_] "tributary.vthread/source-task")
        (taskConfigs [_ max-tasks]
          (monitor/task-configs (:monitor @state) (:props @state) max-tasks))
        (stop [_] (monitor/stop! (:monitor @state)))
        (exactlyOnceSupport [_ props]
          (when-let [f (:exactly-once-support definition)]
            (support (f (config/parse! spec props)))))
        (canDefineTransactionBoundaries [_ props]
          (if-let [f (:transaction-boundaries definition)]
            (boundaries (f (config/parse! spec props)))
            ConnectorTransactionBoundaries/UNSUPPORTED))
        (alterOffsets [_ props offsets]
          (if-let [f (:alter-offsets definition)]
            (boolean (f (config/parse! spec props) offsets))
            false)))))
  (applyTo [this args]
    (clojure.lang.AFn/applyToHelper this args)))

(defn source
  "A connector factory running `definition` as a source on virtual threads."
  [definition]
  (check! SourceDefinition "source" definition)
  (SourceFactory. definition
                   (merged-spec source/config-entries (:config definition) [(:validate definition)])))

(defn source-task
  "Task factory for vthread sources."
  [props _existing]
  (let [^SourceFactory factory (connector-factory props SourceFactory)
        definition             (.-definition factory)
        spec                   (.-spec factory)
        context                (atom nil)
        state                  (atom nil)]
    (reify
      ISourceTask
      (version [_] (version definition))
      (initialize [_ ctx] (reset! context ctx))
      (start [_ props]
        (let [config (config/parse! spec props)]
          (reset! state (source/start definition (task-ctx @context props config) config))))
      (poll [_] (source/poll! @state))
      (commitRecord [_ record metadata] (source/commit-record! @state record metadata))
      (stop [_] (source/stop! @state))

      clojure.lang.IDeref
      (deref [_] @state))))

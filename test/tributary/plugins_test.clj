;; Copyright 2026 Tyler Tallman
;; SPDX-License-Identifier: Apache-2.0

(ns tributary.plugins-test
  "The dispatching plugins: factory resolution, validation, task configs."
  (:require [clojure.test :refer [deftest is testing]]
            [tributary.test-support :as ts]
            [examples.core-sink :as core-sink])
  (:import (io.github.dspiteself.delegating DelegatingConfig DelegatingSinkConnector DelegatingSinkTask DelegatingSourceConnector
                                        DelegatingSourceTask ISinkConnector ISinkTask ISourceConnector ISourceTask)
           (examples EchoSinkConnector)
           (java.nio.charset StandardCharsets)
           (org.apache.kafka.clients.consumer OffsetAndMetadata)
           (org.apache.kafka.common.config Config ConfigDef ConfigDef$Importance ConfigDef$Type ConfigValue)
           (org.apache.kafka.connect.errors ConnectException)
           (org.apache.kafka.connect.source SourceRecord)))

(defn- errors-by-key [^Config config]
  (into {}
        (keep (fn [^ConfigValue cv]
                (when (seq (.errorMessages cv)) [(.name cv) (vec (.errorMessages cv))])))
        (.configValues config)))

(defn- edn-bytes [v]
  (.getBytes (pr-str v) StandardCharsets/UTF_8))

(deftest core-sink-runs-through-the-plugins
  (reset! core-sink/stores {})
  (let [connector (doto (DelegatingSinkConnector.) (.initialize (:context (ts/connector-context))))]
    (.start connector (ts/props {"connector.factory" "examples.core-sink/connector"
                                 "store.name"        "s1"
                                 "topics"            "orders"}))
    (let [task-configs (.taskConfigs connector 3)]
      (testing "task configs honor tasks.max and carry the plugin layer"
        (is (= 3 (count task-configs)))
        (is (every? #(= "examples.core-sink/task" (get % "task.factory")) task-configs))
        (is (every? #(= "examples.core-sink/connector" (get % "connector.factory")) task-configs))
        (is (= ["0" "1" "2"] (map #(get % "task.index") task-configs))))
      (let [task (doto (DelegatingSinkTask.) (.initialize (:context (ts/sink-context))))]
        (.start task (first task-configs))
        (.put task [(ts/sink-record "orders" 0 5 (edn-bytes {:id 1}))
                    (ts/sink-record "orders" 0 6 (edn-bytes {:id 2 :name "Zoë"}))])
        (is (= [{:id 1} {:id 2 :name "Zoë"}] (get @core-sink/stores "s1")))
        (testing "the interface's default preCommit commits the worker's offsets"
          (let [offsets {(ts/tp "orders" 0) (OffsetAndMetadata. 7)}]
            (is (= offsets (.preCommit task offsets)))))
        (.stop task)))
    (.stop connector)))

(deftest validate-reports-errors-on-the-right-keys
  (let [connector (DelegatingSinkConnector.)
        errors    #(errors-by-key (.validate connector (ts/props %)))]
    (is (empty? (errors {"connector.factory" "examples.core-sink/connector" "store.name" "s1"})))
    (testing "missing and invalid keys"
      (let [e (errors {"connector.factory" "examples.core-sink/connector" "value.content.type" "application/xml"})]
        (is (contains? e "store.name"))
        (is (contains? e "value.content.type"))))
    (testing "malli constraints beyond the ConfigDef type"
      (is (= ["should be at least 1 character"]
             (get (errors {"connector.factory" "examples.core-sink/connector" "store.name" ""}) "store.name"))))
    (testing "cross-field validation runs on an otherwise valid config"
      (is (= {"store.name" ["is reserved"]}
             (errors {"connector.factory" "examples.core-sink/connector" "store.name" "reserved"}))))
    (testing "factory problems are errors on connector.factory, not failed requests"
      (is (re-find #"Missing required" (first (get (errors {}) "connector.factory"))))
      (is (re-find #"Factory var examples.core-sink/nope not found"
                   (first (get (errors {"connector.factory" "examples.core-sink/nope"}) "connector.factory"))))
      (is (re-find #"Cannot load factory examples.no-such-ns/connector"
                   (first (get (errors {"connector.factory" "examples.no-such-ns/connector"}) "connector.factory"))))
      (is (re-find #"failed: factory boom"
                   (first (get (errors {"connector.factory" "tributary.plugins-test/throwing"})
                               "connector.factory"))))
      (is (re-find #"not a io.github.dspiteself.delegating.ISinkConnector"
                   (first (get (errors {"connector.factory" "tributary.plugins-test/source-connector"})
                               "connector.factory"))))
      (is (re-find #"must hold a fn of \[props existing\]"
                   (first (get (errors {"connector.factory" "tributary.plugins-test/old-style-map"})
                               "connector.factory")))))))

(deftest start-fails-with-the-same-messages-as-validate
  (let [connector (doto (DelegatingSinkConnector.) (.initialize (:context (ts/connector-context))))]
    (is (thrown-with-msg? ConnectException #"store.name: is reserved"
                          (.start connector (ts/props {"connector.factory" "examples.core-sink/connector"
                                                       "store.name"        "reserved"}))))))

(defn throwing [_ _]
  (throw (ex-info "factory boom" {})))

(def old-style-map
  {:type :sink :task {:put (fn [_ _])}})

(def factory-calls (atom []))

(defn recording-connector
  "Records each call's existing instance and returns a fresh connector."
  [_props existing]
  (let [instance (reify ISinkConnector
                   (version [_] "1")
                   (config [_] (org.apache.kafka.common.config.ConfigDef.))
                   (start [_ _])
                   (taskFactory [_] "examples.core-sink/task")
                   (taskConfigs [_ _] [])
                   (stop [_]))]
    (swap! factory-calls conj [existing instance])
    instance))

(deftest reconfigure-hands-the-previous-instance-to-the-factory
  (reset! factory-calls [])
  (let [connector (doto (DelegatingSinkConnector.) (.initialize (:context (ts/connector-context))))
        props     (ts/props {"connector.factory" "tributary.plugins-test/recording-connector"})]
    (.start connector props)
    (.reconfigure connector props)
    (let [[[first-existing first-instance] [second-existing _]] @factory-calls]
      (is (nil? first-existing))
      (is (identical? first-instance second-existing)))))

(deftest named-plugins
  (let [connector (EchoSinkConnector.)]
    (testing "config() documents both layers and defaults connector.factory"
      (let [keys (.configKeys (.config connector))]
        (is (contains? keys "echo.tag"))
        (is (contains? keys "vthread.max.in.flight"))
        (is (= "examples.echo-sink/connector" (.defaultValue (get keys "connector.factory"))))
        (is (not-any? #(contains? keys %) ["task.factory" "task.index" "task.units"]))))
    (testing "validate needs no connector.factory"
      (is (empty? (errors-by-key (.validate connector (ts/props {"output.result.topic" "out"
                                                                 "bootstrap.servers"   "localhost:1"}))))))
    (testing "a conflicting connector.factory is an error"
      (is (seq (get (errors-by-key (.validate connector (ts/props {"connector.factory" "examples.core-sink/connector"})))
                    "connector.factory"))))
    (testing "task configs name the plugin's factory even though the props did not"
      (doto connector
        (.initialize (:context (ts/connector-context)))
        (.start (ts/props {"output.result.topic" "out" "bootstrap.servers" "localhost:1" "name" "echo"})))
      (let [[config] (.taskConfigs connector 1)]
        (is (= "examples.echo-sink/connector" (get config "connector.factory")))
        (is (= "tributary.vthread/sink-task" (get config "task.factory")))
        (is (= "0" (get config "task.index"))))
      (.stop connector))))

(defn null-pre-commit [_ _]
  (reify ISinkTask
    (version [_] "1")
    (start [_ _])
    (put [_ _])
    (preCommit [_ _] nil)
    (stop [_])))

(deftest a-null-pre-commit-fails-clearly
  (let [task (doto (DelegatingSinkTask.) (.initialize (:context (ts/sink-context))))]
    (.start task (ts/props {"connector.factory" "examples.core-sink/connector"
                            "task.factory"      "tributary.plugins-test/null-pre-commit"
                            "task.index"        "0"}))
    (is (thrown-with-msg? ConnectException #"preCommit returned null"
                          (.preCommit task {(ts/tp "t" 0) (OffsetAndMetadata. 1)})))))

(defn source-connector [_ _]
  (reify ISourceConnector
    (version [_] "1")
    (config [_] (org.apache.kafka.common.config.ConfigDef.))
    (start [_ _])
    (taskFactory [_] "tributary.plugins-test/source-task")
    (taskConfigs [_ _] [{"shard" "a"} {"shard" "b"}])
    (stop [_])
    (exactlyOnceSupport [_ _] org.apache.kafka.connect.source.ExactlyOnceSupport/SUPPORTED)))

(defn source-task [_ _]
  (let [n (atom 0)]
    (reify ISourceTask
      (version [_] "1")
      (start [_ _])
      (poll [_]
        (let [i (swap! n inc)]
          [(SourceRecord. {"p" "x"} {"o" i} "out" nil (str i))]))
      (stop [_]))))

(deftest source-plugins
  (let [connector (doto (DelegatingSourceConnector.) (.initialize (:context (ts/connector-context))))
        props     (ts/props {"connector.factory" "tributary.plugins-test/source-connector"})]
    (.start connector props)
    (let [configs (.taskConfigs connector 5)]
      (is (= [{"shard"             "a"
               "connector.factory" "tributary.plugins-test/source-connector"
               "task.factory"      "tributary.plugins-test/source-task"
               "task.index"        "0"}
              {"shard"             "b"
               "connector.factory" "tributary.plugins-test/source-connector"
               "task.factory"      "tributary.plugins-test/source-task"
               "task.index"        "1"}]
             (map #(into {} %) configs)))
      (is (= "SUPPORTED" (str (.exactlyOnceSupport connector props))))
      (let [task (doto (DelegatingSourceTask.) (.initialize (ts/source-context)))]
        (.start task (first configs))
        (is (= ["1"] (map #(.value ^SourceRecord %) (.poll task))))
        (is (= ["2"] (map #(.value ^SourceRecord %) (.poll task))))
        (.stop task)))
    (.stop connector)))

(defn keyword-config [_ _]
  (reify ISinkConnector
    (version [_] "1")
    (config [_] (org.apache.kafka.common.config.ConfigDef.))
    (start [_ _])
    (taskFactory [_] "examples.core-sink/task")
    (taskConfigs [_ _] [{:store.name "x"}])
    (stop [_])))

(deftest task-configs-must-be-string-maps
  (let [connector (doto (DelegatingSinkConnector.) (.initialize (:context (ts/connector-context))))]
    (.start connector (ts/props {"connector.factory" "tributary.plugins-test/keyword-config"}))
    (is (thrown-with-msg? ConnectException #"must map a String to a String"
                          (.taskConfigs connector 1)))))

;; The plugin layer

(defn- sink-connector
  "A minimal ISinkConnector whose config() is `config-def` and whose
  taskConfigs are `task-configs`."
  [config-def task-configs]
  (reify ISinkConnector
    (version [_] "1")
    (config [_] config-def)
    (start [_ _])
    (taskFactory [_] "examples.core-sink/task")
    (taskConfigs [_ _] task-configs)
    (stop [_])))

(defn defines-task-index [_ _]
  (sink-connector (doto (ConfigDef.) (.define "task.index" ConfigDef$Type/INT ConfigDef$Importance/LOW "mine"))
                  []))

(defn sets-task-index [_ _]
  (sink-connector (ConfigDef.) [{"task.index" "7"}]))

(defn assigns-units [_ _]
  (sink-connector (ConfigDef.) [{"task.units" "[\"a\"]"} {"task.units" "[\"b\"]"}]))

(deftest the-plugin-layer
  (testing "DelegatingConfig is the one definition of the plugin keys"
    (is (= #{"connector.factory" "task.factory" "task.index" "task.units"} (set DelegatingConfig/KEYS)))
    (is (= #{"connector.factory"} (set (keys (.configKeys (DelegatingConfig/connectorConfigDef nil))))))
    (is (= DelegatingConfig/KEYS (set (keys (.configKeys (DelegatingConfig/taskConfigDef)))))))
  (testing "the generic plugin's config() is the plugin layer's connector side"
    (is (= #{"connector.factory"} (set (keys (.configKeys (.config (DelegatingSinkConnector.)))))))
    (is (= #{"connector.factory"} (set (keys (.configKeys (.config (DelegatingSourceConnector.))))))))
  (let [connector (DelegatingSinkConnector.)
        errors    #(errors-by-key (.validate connector (ts/props %)))]
    (testing "a connector config must not set task keys; the rest still validates"
      (let [e (errors {"connector.factory" "examples.core-sink/connector"
                       "task.units"        "[1]"
                       "task.index"        "3"})]
        (is (re-find #"written into task configs by the plugin" (first (get e "task.units"))))
        (is (re-find #"written into task configs by the plugin" (first (get e "task.index"))))
        (is (contains? e "store.name"))
        (is (not (contains? e "connector.factory")))))
    (testing "an implementation that defines a plugin key is an error on connector.factory"
      (is (re-find #"must not define task.index; the plugin owns it"
                   (first (get (errors {"connector.factory" "tributary.plugins-test/defines-task-index"})
                               "connector.factory"))))))
  (testing "start fails on a task key in the connector config"
    (let [connector (doto (DelegatingSinkConnector.) (.initialize (:context (ts/connector-context))))]
      (is (thrown-with-msg? ConnectException #"task.factory is written into task configs by the plugin"
                            (.start connector (ts/props {"connector.factory" "examples.core-sink/connector"
                                                         "store.name"        "s1"
                                                         "task.factory"      "examples.core-sink/task"}))))))
  (testing "taskConfigs keeps task.units and may not change a key the plugin writes"
    (let [start #(doto (DelegatingSinkConnector.)
                   (.initialize (:context (ts/connector-context)))
                   (.start (ts/props {"connector.factory" %})))]
      (is (= [["[\"a\"]" "0"] ["[\"b\"]" "1"]]
             (map (juxt #(get % "task.units") #(get % "task.index"))
                  (.taskConfigs ^DelegatingSinkConnector (start "tributary.plugins-test/assigns-units") 4))))
      (is (thrown-with-msg? ConnectException #"set task.index to 7; the plugin writes task.index itself"
                            (.taskConfigs ^DelegatingSinkConnector (start "tributary.plugins-test/sets-task-index") 1)))))
  (testing "a task start checks the plugin layer before the factory runs"
    (let [start #(.start (doto (DelegatingSinkTask.) (.initialize (:context (ts/sink-context)))) (ts/props %))
          full  {"connector.factory" "examples.core-sink/connector"
                 "task.factory"      "examples.core-sink/task"
                 "task.index"        "0"}]
      (is (thrown-with-msg? ConnectException #"Invalid task config: .*task.factory"
                            (start (dissoc full "task.factory"))))
      (is (thrown-with-msg? ConnectException #"Invalid task config: .*task.index"
                            (start (assoc full "task.index" "-1"))))))
  (testing "a named plugin's config() rejects an implementation that defines a plugin key"
    (is (thrown-with-msg? ConnectException #"must not define task.index"
                          (.config ^DelegatingSinkConnector
                                   (proxy [DelegatingSinkConnector] ["tributary.plugins-test/defines-task-index"]))))))

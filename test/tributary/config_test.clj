;; Copyright 2026 Tyler Tallman
;; SPDX-License-Identifier: Apache-2.0

(ns tributary.config-test
  (:require [clojure.test :refer [deftest is testing]]
            [tributary.config :as config]
            [tributary.test-support :as ts])
  (:import (java.time Duration)
           (org.apache.kafka.common.config Config ConfigDef$Type ConfigValue)
           (org.apache.kafka.common.config.types Password)
           (org.apache.kafka.connect.errors ConnectException)))

(defn- errors-by-key [^Config config]
  (into {}
        (keep (fn [^ConfigValue cv]
                (when (seq (.errorMessages cv)) [(.name cv) (vec (.errorMessages cv))])))
        (.configValues config)))

(def spec
  (config/spec [:map
                [:target.password {:connect/type :password :doc "Secret"} [:string {:min 4}]]
                [:batch.size {:default 100} [:int {:min 1}]]
                [:mode {:default "append"} [:enum "append" "upsert"]]
                [:hosts {:optional true} [:vector :string]]
                [:poll.interval {:default "PT5M"} config/duration]
                [:routes {:optional true} (config/edn-of [:map-of :string :int])]]
               {:validate (fn [c] (when (and (= "upsert" (:mode c)) (not (:hosts c)))
                                    {:hosts ["is required in upsert mode"]}))}))

(deftest config-def-types-and-defaults
  (let [keys (.configKeys (config/config-def spec))]
    (is (= ConfigDef$Type/PASSWORD (.type (get keys "target.password"))))
    (is (= ConfigDef$Type/LONG (.type (get keys "batch.size"))))
    (is (= 100 (.defaultValue (get keys "batch.size"))))
    (is (= ConfigDef$Type/LIST (.type (get keys "hosts"))))
    (is (= ["append" "upsert"] (.validValues (.recommender (get keys "mode")) "mode" {})))))

(deftest parse-types-values-and-hides-passwords
  (let [parsed (config/parse! spec (ts/props {"target.password" "hunter22" "hosts" "a,b" "routes" "{\"x\" 1}"}))]
    (is (instance? Password (:target.password parsed)))
    (is (= "[hidden]" (str (:target.password parsed))))
    (is (= "hunter22" (.value ^Password (:target.password parsed))))
    (is (= 100 (:batch.size parsed)))
    (is (= ["a" "b"] (:hosts parsed)))
    (is (= "append" (:mode parsed)))
    (is (= (Duration/ofMinutes 5) (:poll.interval parsed)))
    (is (= {"x" 1} (:routes parsed)))))

(deftest validate-and-parse-agree
  (let [props  (ts/props {"target.password" "abc" "mode" "upsert" "poll.interval" "soon"})
        errors (errors-by-key (config/validate spec props))]
    (is (= ["should be at least 4 characters"] (get errors "target.password")))
    (is (re-find #"ISO-8601" (first (get errors "poll.interval"))))
    (is (not-any? #(re-find #"abc" %) (mapcat val errors)) "messages never include values")
    (is (thrown-with-msg? ConnectException #"target.password: should be at least 4 characters"
                          (config/parse! spec props))))
  (testing "cross-field checks run once every key is valid"
    (is (= {"hosts" ["is required in upsert mode"]}
           (errors-by-key (config/validate spec (ts/props {"target.password" "hunter22" "mode" "upsert"})))))))

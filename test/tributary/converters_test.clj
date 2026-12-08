;; Copyright 2026 Tyler Tallman
;; SPDX-License-Identifier: Apache-2.0

(ns tributary.converters-test
  (:require [clojure.test :refer [deftest is testing]])
  (:import (io.github.dspiteself.tributary.converters ClojureJsonConverter EdnConverter TransitConverter)
           (java.nio.charset StandardCharsets)
           (org.apache.kafka.common.config ConfigException)
           (org.apache.kafka.connect.data Schema SchemaAndValue SchemaBuilder Struct)
           (org.apache.kafka.connect.errors DataException)))

(def readers {'money (fn [[amount currency]] {:amount amount :currency currency})})

(deftest edn-converter
  (let [c (doto (EdnConverter.) (.configure {} false))
        v {:id 1 :name "Zoë" :tags #{:a :b}}]
    (is (= v (.value (.toConnectData c "t" (.fromConnectData c "t" nil v)))))
    (is (= SchemaAndValue/NULL (.toConnectData c "t" nil)))
    (is (= SchemaAndValue/NULL (.toConnectData c "t" (byte-array 0))))
    (is (nil? (.fromConnectData c "t" nil nil))))
  (testing "configured readers"
    (let [c (doto (EdnConverter.) (.configure {"edn.readers" "tributary.converters-test/readers"} false))]
      (is (= {:amount 5 :currency "USD"}
             (.value (.toConnectData c "t" (.getBytes "#money [5 \"USD\"]" StandardCharsets/UTF_8)))))))
  (testing "unknown tags as errors"
    (let [c (doto (EdnConverter.) (.configure {"edn.unknown.tags" "error"} false))]
      (is (thrown? DataException (.toConnectData c "t" (.getBytes "#nope 1" StandardCharsets/UTF_8))))))
  (testing "a bad readers var is a ConfigException"
    (is (thrown? ConfigException (.configure (EdnConverter.) {"edn.readers" "no.such/var"} false)))))

(deftest structs-must-be-converted-explicitly
  (let [schema (-> (SchemaBuilder/struct) (.field "a" Schema/STRING_SCHEMA) (.build))
        c      (doto (EdnConverter.) (.configure {} false))]
    (is (thrown-with-msg? DataException #"struct->map"
                          (.fromConnectData c "t" schema (doto (Struct. schema) (.put "a" "x")))))))

(deftest transit-and-json-converters
  (doseq [fmt ["json" "json-verbose" "msgpack"]]
    (let [c (doto (TransitConverter.) (.configure {"transit.format" fmt} false))
          v {:id 1 :at #inst "2026-10-22T00:00:00.000-00:00"}]
      (is (= v (.value (.toConnectData c "t" (.fromConnectData c "t" nil v)))))))
  (let [c (doto (ClojureJsonConverter.) (.configure {} false))]
    (is (= {:a {:b [1 2]}} (.value (.toConnectData c "t" (.fromConnectData c "t" nil {:a {:b [1 2]}}))))))
  (let [c (doto (ClojureJsonConverter.) (.configure {"json.keywordize.keys" "false"} false))]
    (is (= {"a" 1} (.value (.toConnectData c "t" (.getBytes "{\"a\":1}" StandardCharsets/UTF_8)))))))

(deftest header-converter
  (let [c (doto (EdnConverter.) (.configure {"converter.type" "header"}))]
    (is (= [:realm "dev"] (.value (.toConnectHeader c "t" "h" (.fromConnectHeader c "t" "h" nil [:realm "dev"])))))))

(deftest converter-config-defs-validate
  (is (= #{"converter.type" "transit.format" "transit.read.handlers" "transit.write.handlers"}
         (set (keys (.configKeys (.config (TransitConverter.)))))))
  (is (thrown? ConfigException (.configure (TransitConverter.) {"transit.format" "xml"} false))))

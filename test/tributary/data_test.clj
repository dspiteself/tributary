;; Copyright 2026 Tyler Tallman
;; SPDX-License-Identifier: Apache-2.0

(ns tributary.data-test
  (:require [clojure.test :refer [deftest is testing]]
            [tributary.data :as data]
            [malli.transform :as mt])
  (:import (java.nio.charset StandardCharsets)
           (java.time Instant LocalDate LocalTime)
           (org.apache.kafka.connect.data Decimal Schema SchemaBuilder Struct Time Timestamp)
           (org.apache.kafka.connect.errors DataException)
           (org.apache.kafka.connect.json JsonConverter)))

(def address-schema
  (-> (SchemaBuilder/struct) (.name "Address")
      (.field "city" Schema/STRING_SCHEMA)
      (.field "zip" Schema/OPTIONAL_STRING_SCHEMA)
      (.build)))

(def order-schema
  (-> (SchemaBuilder/struct) (.name "Order")
      (.field "id" Schema/INT64_SCHEMA)
      (.field "total" (.build (Decimal/builder 2)))
      (.field "placed" (.build (Timestamp/builder)))
      (.field "due" (.build (org.apache.kafka.connect.data.Date/builder)))
      (.field "at" (.build (Time/builder)))
      (.field "tags" (.build (SchemaBuilder/array Schema/STRING_SCHEMA)))
      (.field "counts" (.build (SchemaBuilder/map Schema/STRING_SCHEMA Schema/INT32_SCHEMA)))
      (.field "address" address-schema)
      (.build)))

(def order
  {:id      42
   :total   12.50M
   :placed  (Instant/parse "2026-10-22T10:15:30Z")
   :due     (LocalDate/parse "2026-11-01")
   :at      (LocalTime/parse "09:30:15")
   :tags    ["a" "b"]
   :counts  {:x 1 :y 2}
   :address {:city "Lafayette"}})

(deftest clj-connect-round-trip
  (let [^Struct s (data/clj->connect order-schema order)]
    (is (instance? Struct s))
    (is (= 1250 (.unscaledValue ^BigDecimal (.get s "total"))))
    (is (= order (data/struct->map s)))
    (testing "keep nil optional fields when asked"
      (is (= {:city "Lafayette" :zip nil} (:address (data/struct->map s {:omit-nil? false})))))
    (testing "string keys"
      (is (= "Lafayette" (get-in (data/struct->map s {:key-fn identity}) ["address" "city"]))))))

(deftest schemaful-json-converter-round-trip
  (let [schema    (data/malli->schema [:map {:connect/name "Order"}
                                       [:id :int]
                                       [:note {:optional true} :string]
                                       [:placed inst?]
                                       [:lines [:vector [:map [:sku :string] [:qty [:int {:connect/type :int32}]]]]]])
        converter (doto (JsonConverter.) (.configure {"schemas.enable" "true"} false))
        value     {:id 7 :placed (Instant/parse "2026-10-22T00:00:00Z") :lines [{:sku "A1" :qty 3}]}
        bytes     (.fromConnectData converter "orders" schema (data/clj->connect schema value))
        back      (.toConnectData converter "orders" bytes)]
    (is (re-find #"\"schema\"" (String. bytes StandardCharsets/UTF_8)))
    (is (= value (data/connect->clj (.schema back) (.value back))))))

(deftest schemaless-data
  (testing "a schemaless JsonConverter map"
    (let [converter (doto (JsonConverter.) (.configure {"schemas.enable" "false"} false))
          back      (.toConnectData converter "t" (.getBytes "{\"a\":{\"b\":[1,2]},\"c\":null}" StandardCharsets/UTF_8))]
      (is (= {:a {:b [1 2]} :c nil} (data/connect->clj nil (.value back))))))
  (testing "Clojure to schemaless Connect data"
    (is (= {"a" {"b" [1 2]} "ns/k" "v"} (data/clj->connect nil {:a {:b [1 2]} :ns/k "v"}))))
  (testing "values JSON cannot carry are rejected, not stringified"
    (is (thrown-with-msg? DataException #"cannot hold a clojure.lang.Keyword"
                          (data/clj->connect nil {:a :keyword})))))

(deftest strict-conversion
  (is (thrown-with-msg? DataException #"keys not in the schema: \[:extra\]"
                        (data/clj->connect address-schema {:city "x" :extra 1})))
  (is (thrown-with-msg? DataException #"at \[\"city\"\]: required value is nil"
                        (data/clj->connect address-schema {})))
  (is (thrown-with-msg? DataException #"expected a string"
                        (data/clj->connect address-schema {:city :lafayette})))
  (is (thrown-with-msg? DataException #"out of range"
                        (data/clj->connect Schema/INT8_SCHEMA 300)))
  (is (thrown-with-msg? DataException #"expected an integer"
                        (data/clj->connect Schema/INT64_SCHEMA 1.5)))
  (is (thrown-with-msg? DataException #"does not fit scale 2"
                        (data/clj->connect (.build (Decimal/builder 2)) 1.005M)))
  (is (thrown? clojure.lang.ExceptionInfo (data/malli->schema :keyword))))

(deftest coerce
  (is (= {:a 1} (data/coerce! [:map [:a :int]] {:a 1})))
  (is (= {:a 1} (data/coerce! [:map [:a :int]] {:a "1"} (mt/string-transformer))))
  (let [e (try (data/coerce! [:map [:a :int]] {:a "x"}) (catch clojure.lang.ExceptionInfo e e))]
    (is (= :invalid-data (:kafka.connect/error (ex-data e))))
    (is (= {:a ["should be an integer"]} (:errors (ex-data e))))))

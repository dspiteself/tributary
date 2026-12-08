;; Copyright 2026 Tyler Tallman
;; SPDX-License-Identifier: Apache-2.0

(ns tributary.codec-test
  (:require [clojure.test :refer [deftest is testing]]
            [clojure.test.check.clojure-test :refer [defspec]]
            [clojure.test.check.generators :as gen]
            [clojure.test.check.properties :as prop]
            [tributary.codec :as codec])
  (:import (java.net URI)
           (java.nio ByteBuffer)
           (java.nio.charset StandardCharsets)))

(def edn-data
  (gen/recursive-gen (fn [inner] (gen/one-of [(gen/vector inner) (gen/map gen/keyword inner) (gen/set inner)]))
                     (gen/one-of [gen/small-integer gen/string gen/keyword gen/boolean gen/uuid
                                  (gen/return nil)])))

(defspec edn-round-trips 100
  (prop/for-all [v edn-data]
    (let [c (codec/edn)]
      (= v (codec/decode c (codec/encode c v))))))

(defspec transit-round-trips 100
  (prop/for-all [v edn-data fmt (gen/elements [:json :json-verbose :msgpack])]
    (let [c (codec/transit {:format fmt})]
      (= v (codec/decode c (codec/encode c v))))))

(def json-data
  (gen/recursive-gen (fn [inner] (gen/one-of [(gen/vector inner) (gen/map gen/keyword-ns inner)]))
                     (gen/one-of [gen/small-integer gen/string gen/boolean (gen/return nil)])))

(defspec json-round-trips 100
  (prop/for-all [v json-data]
    (let [c (codec/json)]
      (= v (codec/decode c (codec/encode c v))))))

(deftest text-is-utf8
  (let [s "Zoë – 東京 – 🙂"]
    (is (= s (codec/decode codec/text (.getBytes s StandardCharsets/UTF_8))))
    (is (= s (codec/decode codec/text (codec/encode codec/text s))))
    (is (= {:name s} (codec/decode (codec/json) (.getBytes (str "{\"name\":\"" s "\"}") StandardCharsets/UTF_8))))
    (is (= {:name s} (codec/decode (codec/edn) (.getBytes (pr-str {:name s}) StandardCharsets/UTF_8))))))

(deftest edn-tags
  (testing "unknown tags decode to tagged literals and encode back unchanged"
    (let [c     (codec/edn)
          bytes (.getBytes "{:uri #URI \"http://x\" :d #datom [1 2 3]}" StandardCharsets/UTF_8)
          v     (codec/decode c bytes)]
      (is (= (tagged-literal 'URI "http://x") (:uri v)))
      (is (= "{:uri #URI \"http://x\", :d #datom [1 2 3]}" (String. (codec/encode c v) StandardCharsets/UTF_8)))))
  (testing "readers are explicit"
    (let [c (codec/edn {:readers {'URI #(URI. %)}})]
      (is (= (URI. "http://x") (:uri (codec/decode c "{:uri #URI \"http://x\"}"))))))
  (testing "unknown tags can be an error"
    (is (thrown-with-msg? clojure.lang.ExceptionInfo #"Failed to decode application/edn"
                          (codec/decode (codec/edn {:default nil}) "#nope 1")))))

(deftest decode-inputs
  (is (nil? (codec/decode (codec/edn) nil)))
  (is (= {:a 1} (codec/decode (codec/edn) (ByteBuffer/wrap (.getBytes "{:a 1}" StandardCharsets/UTF_8)))))
  (is (= {:a 1} (codec/decode (codec/edn) "{:a 1}")))
  (is (thrown-with-msg? clojure.lang.ExceptionInfo #"expected byte\[\], ByteBuffer or String"
                        (codec/decode (codec/edn) {:already :decoded})))
  (is (thrown-with-msg? clojure.lang.ExceptionInfo #"Failed to decode application/json"
                        (codec/decode (codec/json) "{\"a\": "))))

(deftest topic-codecs-from-content-type-keys
  (let [codecs (codec/topic-codecs {"content-type.orders" "application/json"
                                    "content-type.notes"  "text/plain"
                                    "topics"              "orders,notes,events"})]
    (is (= "application/json" (:content-type (codec/topic-codec codecs "orders"))))
    (is (= "text/plain" (:content-type (codec/topic-codec codecs "notes"))))
    (is (= "application/edn" (:content-type (codec/topic-codec codecs "events")))))
  (testing "parsed configs with keyword keys work too"
    (is (= "application/transit+msgpack"
           (:content-type (codec/topic-codec (codec/topic-codecs {:content-type.x "application/transit+msgpack"}) "x")))))
  (is (thrown-with-msg? clojure.lang.ExceptionInfo #"Unknown content type"
                        (codec/topic-codecs {"content-type.x" "application/xml"}))))

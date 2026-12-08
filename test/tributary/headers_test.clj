;; Copyright 2026 Tyler Tallman
;; SPDX-License-Identifier: Apache-2.0

(ns tributary.headers-test
  (:require [clojure.test :refer [deftest is]]
            [tributary.headers :as headers])
  (:import (java.nio.charset StandardCharsets)
           (org.apache.kafka.connect.header ConnectHeaders)
           (org.apache.kafka.connect.storage SimpleHeaderConverter)))

(deftest simple-header-converter-inference
  (let [converter (doto (SimpleHeaderConverter.) (.configure {}))
        inferred  (fn [s] (.toConnectHeader converter "t" "h" (.getBytes ^String s StandardCharsets/UTF_8)))
        h         (doto (ConnectHeaders.)
                    (.add "id" ^org.apache.kafka.connect.data.SchemaAndValue (inferred "4294967296"))
                    (.add "realm" ^org.apache.kafka.connect.data.SchemaAndValue (inferred "production"))
                    (.addBytes "raw" (.getBytes "abc" StandardCharsets/UTF_8)))]
    (is (instance? Long (headers/value h "id")))
    (is (= "4294967296" (headers/string h "id")))
    (is (= "production" (headers/string h "realm")))
    (is (= "abc" (headers/string h "raw")))
    (is (= {"id" "4294967296" "realm" "production" "raw" "abc"} (headers/->map h {:values :string})))
    (is (nil? (headers/string h "missing")))))

(deftest building-headers
  (let [h (headers/with {"realm" "dev" :id 42 "flag" true})]
    (is (= {"realm" "dev" "id" 42 "flag" true} (headers/->map h))))
  (is (thrown-with-msg? clojure.lang.ExceptionInfo #"cannot hold a clojure.lang.Keyword"
                        (headers/with {"x" :nope}))))

;; Copyright 2026 Tyler Tallman
;; SPDX-License-Identifier: Apache-2.0

(ns tributary.realm-test
  (:require [clojure.test :refer [deftest is testing]]
            [tributary.realm :as realm]))

(deftest routing-index
  (let [source (realm/static-realm-source
                {"production" {:location-identifiers {"org-1" "705823" "org-2" "10169"}}
                 "skfcc"      {:location-identifiers {"org-9" "74071"}}
                 "dev"        {:location-identifiers {"org-3" "10169"}}})
        idx    (realm/index (realm/snapshot source) #(vals (:location-identifiers %)))]
    (is (= {:realm "production"} (realm/route idx "705823")))
    (is (= {:realm "skfcc"} (realm/route idx "74071")))
    (testing "a key claimed by two realms routes nowhere"
      (is (= {:error :ambiguous :realms #{"production" "dev"}} (realm/route idx "10169")))
      (is (not (contains? (:routes idx) "10169"))))
    (is (= {:error :unrouted} (realm/route idx "99999")))))

(defn- test-pool [clock & {:as opts}]
  (let [events (atom [])
        n      (atom 0)]
    {:events events
     :pool   (realm/resource-pool (merge {:open     (fn [k] (swap! events conj [:open k]) {:k k :n (swap! n inc)})
                                          :close    (fn [k r] (swap! events conj [:close k (:n r)]))
                                          :max-idle 1000
                                          :max-age  10000
                                          :now      #(deref clock)}
                                         opts))}))

(deftest resource-pool-lifecycle
  (let [clock (atom 0)
        {:keys [pool events]} (test-pool clock)]
    (is (= 1 (realm/with-resource pool ["dev" "sftp"] :n)))
    (is (= 1 (realm/with-resource pool ["dev" "sftp"] :n)) "reused while fresh")
    (testing "a failure retires the resource"
      (is (thrown? RuntimeException (realm/with-resource pool ["dev" "sftp"] (fn [_] (throw (RuntimeException. "boom"))))))
      (is (= [:close ["dev" "sftp"] 1] (last @events)))
      (is (= 2 (realm/with-resource pool ["dev" "sftp"] :n))))
    (testing "idle resources are retired"
      (reset! clock 5000)
      (realm/retire-idle! pool)
      (is (= [:close ["dev" "sftp"] 2] (last @events)))
      (is (empty? (realm/open-keys pool))))
    (testing "old resources are replaced on acquire"
      (is (= 3 (realm/with-resource pool ["dev" "sftp"] :n)))
      (reset! clock 20000)
      (is (= 4 (realm/with-resource pool ["dev" "sftp"] :n))))
    (testing "an in-use resource closes only when returned"
      (let [inside (promise)
            release (promise)
            f (future (realm/with-resource pool ["prod" "sftp"] (fn [r] (deliver inside r) @release)))]
        @inside
        (realm/close-all! pool)
        (is (not-any? #(= [:close ["prod" "sftp"] 5] %) @events))
        (deliver release :done)
        @f
        (is (some #(= [:close ["prod" "sftp"] 5] %) @events))))))

(deftest unhealthy-resources-are-reopened
  (let [clock (atom 0)
        healthy (atom true)
        {:keys [pool]} (test-pool clock :healthy? (fn [_ _] @healthy))]
    (is (= 1 (realm/with-resource pool :k :n)))
    (reset! healthy false)
    (is (= 2 (realm/with-resource pool :k :n)))))

(deftest open-failures-are-not-cached
  (let [attempts (atom 0)
        pool     (realm/resource-pool {:open (fn [_] (when (= 1 (swap! attempts inc)) (throw (ex-info "down" {}))) :ok)})]
    (is (thrown? clojure.lang.ExceptionInfo (realm/with-resource pool :k identity)))
    (is (= :ok (realm/with-resource pool :k identity)))))

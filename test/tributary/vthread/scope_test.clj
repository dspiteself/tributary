;; Copyright 2026 Tyler Tallman
;; SPDX-License-Identifier: Apache-2.0

(ns tributary.vthread.scope-test
  (:require [clojure.test :refer [deftest is testing]]
            [tributary.mdc :as mdc]
            [tributary.vthread.scope :as scope])
  (:import (java.util.concurrent.atomic AtomicInteger)
           (org.slf4j MDC)))

(def ^:dynamic *request* nil)

(deftest forks-carry-bindings-and-mdc
  (binding [*request* :r1]
    (mdc/with-fields {"connector.context" "[orders|task-0] "}
      (let [[seen] (scope/run {} (fn [s] [(scope/fork s (fn [] [*request* (MDC/get "connector.context")
                                                                (.isVirtual (Thread/currentThread))]))]))]
        (is (= [:r1 "[orders|task-0] " true] @seen))))))

(deftest failures-and-timeouts
  (testing "the first failure is rethrown as is and cancels the siblings"
    (let [interrupted (promise)
          e (try
              (scope/run {} (fn [s]
                              (scope/fork s #(try (Thread/sleep 10000) (catch InterruptedException _ (deliver interrupted true))))
                              (scope/fork s #(throw (ex-info "boom" {:x 1})))))
              (catch clojure.lang.ExceptionInfo e e))]
      (is (= {:x 1} (ex-data e)))
      (is (true? (deref interrupted 2000 false)))))
  (testing "a timeout interrupts the work"
    (let [e (try (scope/call {:timeout 50} #(Thread/sleep 10000)) (catch clojure.lang.ExceptionInfo e e))]
      (is (= :timeout (:kafka.connect/error (ex-data e))))))
  (testing "call returns the value"
    (is (= 42 (scope/call {} (constantly 42))))))

(deftest pmap-bounded-caps-parallelism
  (let [running (AtomicInteger.)
        peak    (AtomicInteger.)
        result  (scope/pmap-bounded {} 3 (fn [x]
                                           (let [n (.incrementAndGet running)]
                                             (.accumulateAndGet peak n max)
                                             (Thread/sleep 20)
                                             (.decrementAndGet running)
                                             (* 2 x)))
                                    (range 12))]
    (is (= (mapv #(* 2 %) (range 12)) result))
    (is (<= (.get peak) 3))))

(deftest supervisor-stop
  (testing "work that finishes when asked stops cleanly"
    (let [sup  (scope/supervisor {:name "t-clean"})
          stop (promise)
          ran  (promise)]
      @(scope/submit! sup #(do (deliver ran true) @stop))
      (is (true? (deref ran 1000 false)))
      (deliver stop true)
      (is (= :stopped (scope/stop! sup 1000)))))
  (testing "work that hangs is interrupted after the timeout"
    (let [sup         (scope/supervisor {:name "t-hang"})
          interrupted (promise)
          started     (System/currentTimeMillis)]
      @(scope/submit! sup #(try (Thread/sleep 60000) (catch InterruptedException _ (deliver interrupted true))))
      (is (= :stopped (scope/stop! sup 200)))
      (is (true? (deref interrupted 1000 false)))
      (is (< (- (System/currentTimeMillis) started) 3000))))
  (testing "a failing fn does not stop the others"
    (let [sup  (scope/supervisor {:name "t-iso"})
          stop (promise)
          ok   (promise)]
      @(scope/submit! sup #(throw (RuntimeException. "lane failed")))
      @(scope/submit! sup #(do (deliver ok true) @stop))
      (is (true? (deref ok 1000 false)))
      (deliver stop true)
      (is (= :stopped (scope/stop! sup 1000))))))

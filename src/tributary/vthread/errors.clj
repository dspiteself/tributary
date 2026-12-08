;; Copyright 2026 Tyler Tallman
;; SPDX-License-Identifier: Apache-2.0

(ns tributary.vthread.errors
  "Retry with backoff, and Connect's errors.tolerance."
  (:import (java.util.concurrent ThreadLocalRandom)
           (org.apache.kafka.connect.errors RetriableException)))

(set! *warn-on-reflection* true)

(defn retriable?
  "True for a Connect RetriableException or an ex-info carrying
  :kafka.connect/retriable true."
  [e]
  (boolean (or (instance? RetriableException e)
               (:kafka.connect/retriable (ex-data e)))))

(defn backoff-delay
  "Exponential backoff for `attempt` (0-based), capped at `max-ms`, with
  jitter between half and the full delay."
  [initial-ms max-ms attempt]
  (let [ceiling (min (long max-ms) (* (long initial-ms) (bit-shift-left 1 (min 30 (long attempt)))))]
    (+ (quot ceiling 2) (.nextLong (ThreadLocalRandom/current) (inc (quot ceiling 2))))))

(defn with-retry
  "Calls (f) until it returns. A retriable failure is retried after a backoff
  until `timeout-ms` has passed since the first attempt; then, or for any
  other failure, the exception is rethrown.

  Options: :timeout-ms, :backoff-ms (first delay), :backoff-max-ms,
  :now (fn [] ms), :sleep (fn [ms])."
  [{:keys [timeout-ms backoff-ms backoff-max-ms now sleep]
    :or   {now   #(System/currentTimeMillis)
           sleep #(Thread/sleep (long %))}}
   f]
  (let [started (now)]
    (loop [attempt 0]
      (let [result (try
                     {:value (f)}
                     (catch InterruptedException e (throw e))
                     (catch Exception e
                       (if (and (retriable? e) (< (- (now) started) timeout-ms))
                         {:retry e}
                         (throw e))))]
        (if (contains? result :value)
          (:value result)
          (do (sleep (backoff-delay backoff-ms backoff-max-ms attempt))
              (recur (inc attempt))))))))

(defn tolerance
  "Connect's errors.tolerance from the raw props: :all or :none (the default)."
  [props]
  (if (= "all" (get props "errors.tolerance")) :all :none))

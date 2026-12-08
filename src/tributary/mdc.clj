;; Copyright 2026 Tyler Tallman
;; SPDX-License-Identifier: Apache-2.0

(ns tributary.mdc
  "SLF4J MDC fields, and carrying them (with Clojure bindings) onto other
  threads.

  A new virtual thread starts with an empty MDC, so the worker's
  connector.context field and the lineage fields below would be lost on
  every forked thread. Wrap work handed to another thread with `convey`.

  Field names for data lineage: connector_name, kafka_topic,
  kafka_partition, kafka_offset, source_partition, source_offset,
  output_topic, realm, unit."
  (:import (java.util Map)
           (org.slf4j MDC)))

(set! *warn-on-reflection* true)

(defn- restore! [^Map saved]
  (if saved (MDC/setContextMap saved) (MDC/clear)))

(defn put-all!
  "Puts each entry of `fields` in the MDC; a nil value removes the field."
  [fields]
  (doseq [[k v] fields
          :let [k (if (keyword? k) (name k) (str k))]]
    (if (some? v)
      (MDC/put k (str v))
      (MDC/remove k))))

(defmacro with-fields
  "Runs body with `fields` added to the MDC, restoring the previous MDC after."
  [fields & body]
  `(let [saved# (MDC/getCopyOfContextMap)]
     (try
       (put-all! ~fields)
       ~@body
       (finally
         (#'restore! saved#)))))

(defn convey
  "Returns a fn that calls `f` with the calling thread's dynamic bindings and
  MDC, for running `f` on another thread."
  [f]
  (let [bound (bound-fn* f)
        mdc   (MDC/getCopyOfContextMap)]
    (fn [& args]
      (let [saved (MDC/getCopyOfContextMap)]
        (restore! mdc)
        (try
          (apply bound args)
          (finally
            (restore! saved)))))))

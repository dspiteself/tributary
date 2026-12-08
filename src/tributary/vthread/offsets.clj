;; Copyright 2026 Tyler Tallman
;; SPDX-License-Identifier: Apache-2.0

(ns tributary.vthread.offsets
  "Tracks which sink records are still being processed, per TopicPartition,
  so the task commits an offset only once every record before it is done.
  Records may complete out of order."
  (:import (java.util HashMap Map)
           (org.apache.kafka.clients.consumer OffsetAndMetadata)
           (org.apache.kafka.common TopicPartition)))

(set! *warn-on-reflection* true)

(defn tracker []
  (atom {}))

(defn dispatched!
  "Records that `offset` of `tp` was handed to a lane."
  [t tp offset]
  (swap! t update tp (fn [e] (-> (or e {:pending (sorted-set)})
                                 (update :pending conj offset)))))

(defn completed!
  "Records that `offset` of `tp` is done. Ignores partitions no longer tracked."
  [t tp offset]
  (swap! t (fn [m] (if (contains? m tp) (update-in m [tp :pending] disj offset) m))))

(defn drop!
  "Stops tracking `tps`, e.g. after they are revoked."
  [t tps]
  (swap! t #(apply dissoc % tps)))

(defn pending-count [t tp]
  (count (get-in @t [tp :pending])))

(defn total-pending [t]
  (reduce + (map (comp count :pending) (vals @t))))

(defn committable
  "The offsets safe to commit, given the worker's `current` offsets (a Map of
  TopicPartition to OffsetAndMetadata). A partition with unfinished records
  commits its oldest unfinished offset; one without commits the worker's
  offset, which also covers records a transformation filtered out."
  ^Map [t ^Map current]
  (let [state @t
        out   (HashMap.)]
    (doseq [[^TopicPartition tp ^OffsetAndMetadata om] current]
      (if-let [oldest (first (get-in state [tp :pending]))]
        (when (< (long oldest) (.offset om))
          (.put out tp (OffsetAndMetadata. (long oldest) (.metadata om))))
        (.put out tp om)))
    out))

;; Copyright 2026 Tyler Tallman
;; SPDX-License-Identifier: Apache-2.0

(ns tributary.vthread.source
  "Source task runtime of the virtual-thread adapter.

  The connector splits work units (realms, services, [realm service] pairs)
  across tasks. Each task runs one unit loop per assigned unit on a virtual
  thread forked by the task's supervisor. A unit loop opens the unit with its
  stored offset, polls it on its own schedule and puts the SourceRecords it
  returns on a bounded queue, which the worker drains through poll.

  A unit that fails backs off on its own; the task's other units keep
  running.

  The worker calls commitRecord on the producer's callback thread once a
  record is written (metadata non-nil), filtered by a transformation or
  dropped under errors.tolerance=all (metadata nil). The record is routed to
  the unit loop that produced it, which runs the definition's :ack there, so
  effects such as deleting a source file never run on the producer thread."
  (:require [clojure.tools.logging :as log]
            [tributary.mdc :as mdc]
            [tributary.task-configs :as task-configs]
            [tributary.vthread.errors :as errors]
            [tributary.vthread.scope :as scope])
  (:import (java.time Duration)
           (java.util ArrayList Map)
           (java.util.concurrent ConcurrentHashMap LinkedBlockingQueue TimeUnit)
           (org.apache.kafka.connect.source SourceRecord SourceTaskContext)
           (org.apache.kafka.connect.storage OffsetStorageReader)))

(set! *warn-on-reflection* true)

(def config-entries
  [[:vthread.queue.capacity
    {:default 1000 :group "Virtual threads"
     :doc     "Records the unit loops may queue before they wait for the worker to poll."}
    [:int {:min 1}]]
   [:vthread.poll.timeout.ms
    {:default 1000 :group "Virtual threads"
     :doc     "Longest time a worker poll waits for the first record."}
    [:int {:min 1}]]
   [:vthread.poll.batch.max
    {:default 500 :group "Virtual threads" :doc "Most records returned by one worker poll."}
    [:int {:min 1}]]
   [:vthread.unit.poll.interval.ms
    {:default 1000 :group "Virtual threads"
     :doc     "Delay before polling a unit again after it returned no records, unless it returned :next-poll."}
    [:int {:min 0}]]
   [:vthread.unit.backoff.ms
    {:default 5000 :group "Virtual threads" :doc "First delay after a unit fails to open or poll."}
    [:int {:min 1}]]
   [:vthread.unit.backoff.max.ms
    {:default 300000 :group "Virtual threads" :doc "Longest delay after repeated unit failures."}
    [:int {:min 1}]]
   [:vthread.units.refresh.interval.ms
    {:default 300000 :group "Virtual threads"
     :doc     "How often the connector re-reads its units and reconfigures tasks on a change; 0 disables."}
    [:int {:min 0}]]
   [:vthread.shutdown.timeout.ms
    {:default 4000 :group "Virtual threads"
     :doc     "Time unit loops get to finish when the task stops, before they are interrupted."}
    [:int {:min 0}]]])

(defn default-source-partition
  "The source partition of a unit: {\"unit\" (pr-str unit)}."
  [unit]
  {"unit" (pr-str unit)})

(deftype ^:private IdentityKey [o]
  Object
  (equals [_ other]
    (and (instance? IdentityKey other) (identical? o (.-o ^IdentityKey other))))
  (hashCode [_]
    (System/identityHashCode o)))

(defn- ->ms [t]
  (if (instance? Duration t) (.toMillis ^Duration t) (long t)))

(defn- wait-for-wake [^LinkedBlockingQueue wake ms]
  (when (pos? ms)
    (.poll wake (long ms) TimeUnit/MILLISECONDS)))

(defn- offer-record! [state ^SourceRecord record]
  (let [^LinkedBlockingQueue queue (:queue state)]
    (loop []
      (cond
        @(:stopping state) false
        (.offer queue record 100 TimeUnit/MILLISECONDS) true
        :else (recur)))))

(defn- run-unit [state unit-loop]
  (let [{:keys [definition ctx settings stopping]} state
        {:keys [open-unit poll-unit ack close-unit]} definition
        unit                                         (:unit unit-loop)
        partition                                    ((:source-partition ctx) unit)
        ^OffsetStorageReader reader                  (.offsetStorageReader ^SourceTaskContext (:context ctx))
        ^LinkedBlockingQueue acks                    (:acks unit-loop)
        ^LinkedBlockingQueue wake                    (:wake unit-loop)
        current                                      (volatile! ::closed)
        backoff                                      #(errors/backoff-delay (:backoff-ms settings) (:backoff-max-ms settings) %)]
    (mdc/with-fields {"unit" (pr-str unit) "source_partition" (pr-str partition)}
      (try
        (loop [failures 0 next-poll-at 0]
          (when-not @stopping
            (if (= ::closed @current)
              (let [opened (try
                             {:state (when open-unit (open-unit ctx unit (.offset reader ^Map partition)))}
                             (catch InterruptedException e (throw e))
                             (catch Exception e
                               (log/warn e "Opening a source unit failed; retrying after a backoff")
                               nil))]
                (if opened
                  (do (vreset! current (:state opened))
                      (recur 0 0))
                  (do (wait-for-wake wake (backoff failures))
                      (recur (inc failures) 0))))
              (do
                (when ack
                  (let [pending (ArrayList.)]
                    (.drainTo acks pending)
                    (doseq [[record metadata] pending]
                      (try
                        (vswap! current #(ack ctx unit % record metadata))
                        (catch InterruptedException e (throw e))
                        (catch Exception e
                          (log/warn e "Acknowledging a source record failed"))))))
                (let [now (System/currentTimeMillis)]
                  (if (< now next-poll-at)
                    (do (wait-for-wake wake (- next-poll-at now))
                        (recur failures next-poll-at))
                    (let [result (try
                                   {:ok (poll-unit ctx unit @current)}
                                   (catch InterruptedException e (throw e))
                                   (catch Exception e {:error e}))]
                      (if-let [e (:error result)]
                        (do (log/warn e "Polling a source unit failed; retrying after a backoff")
                            (recur (inc failures) (long (+ now (backoff failures)))))
                        (let [{:keys [records next-poll] :as polled} (:ok result)]
                          (vreset! current (:state polled))
                          (doseq [^SourceRecord r records]
                            (.put ^ConcurrentHashMap (:routes state) (IdentityKey. r) unit-loop)
                            (when-not (offer-record! state r)
                              (.remove ^ConcurrentHashMap (:routes state) (IdentityKey. r))))
                          (recur 0 (long (+ (System/currentTimeMillis)
                                            (cond
                                              (some? next-poll) (->ms next-poll)
                                              (seq records) 0
                                              :else (:unit-poll-interval-ms settings))))))))))))))
        (catch InterruptedException _ nil)
        (catch Throwable t
          (log/error t "Source unit loop failed"))
        (finally
          (when (and close-unit (not= ::closed @current))
            (try
              (close-unit ctx unit @current)
              (catch Exception e
                (log/warn e "Closing a source unit failed"))))
          (deliver (:done unit-loop) true))))))

;; Task fns. stop runs on another thread than poll; commit-record runs on the
;; producer's callback thread.

(defn start [definition ctx config]
  (let [props     (:props ctx)
        resources (when-let [f (:start definition)] (f ctx))
        ctx       (assoc ctx
                         :resources resources
                         :source-partition (:source-partition definition default-source-partition))
        units     (task-configs/task-units props)
        state     {:definition definition
                   :ctx        ctx
                   :settings   {:poll-timeout-ms       (:vthread.poll.timeout.ms config)
                                :poll-batch-max        (:vthread.poll.batch.max config)
                                :unit-poll-interval-ms (:vthread.unit.poll.interval.ms config)
                                :backoff-ms            (:vthread.unit.backoff.ms config)
                                :backoff-max-ms        (:vthread.unit.backoff.max.ms config)
                                :shutdown-timeout-ms   (:vthread.shutdown.timeout.ms config)}
                   :queue      (LinkedBlockingQueue. (int (:vthread.queue.capacity config)))
                   :routes     (ConcurrentHashMap.)
                   :stopping   (atom false)
                   :units      (into {}
                                     (map (fn [unit]
                                            [unit {:unit unit
                                                   :acks (LinkedBlockingQueue.)
                                                   :wake (LinkedBlockingQueue.)
                                                   :done (promise)}]))
                                     units)
                   :supervisor (scope/supervisor {:name   (str "kc-" (get props "name") "-" (get props task-configs/index-key))
                                                  :thread (:thread definition :virtual)})}]
    (doseq [unit-loop (vals (:units state))]
      (scope/submit! (:supervisor state) #(run-unit state unit-loop)))
    state))

(defn poll! [state]
  (let [{:keys [poll-timeout-ms poll-batch-max]} (:settings state)
        ^LinkedBlockingQueue queue                (:queue state)]
    (when-let [first-record (.poll queue (long poll-timeout-ms) TimeUnit/MILLISECONDS)]
      (let [batch (ArrayList.)]
        (.add batch first-record)
        (.drainTo queue batch (int (dec poll-batch-max)))
        batch))))

(defn commit-record! [state record metadata]
  (when-let [unit-loop (.remove ^ConcurrentHashMap (:routes state) (IdentityKey. record))]
    (.put ^LinkedBlockingQueue (:acks unit-loop) [record metadata])
    (.offer ^LinkedBlockingQueue (:wake unit-loop) ::ack)))

(defn stop! [state]
  (when state
    (reset! (:stopping state) true)
    (doseq [unit-loop (vals (:units state))]
      (.offer ^LinkedBlockingQueue (:wake unit-loop) ::stop))
    (when (= :abandoned (scope/stop-within! (:supervisor state) (get-in state [:settings :shutdown-timeout-ms])))
      (log/warn "Source unit loops ignored interruption and were abandoned; the task stopped without them"))
    (when-let [f (get-in state [:definition :stop])]
      (f (:ctx state) (get-in state [:ctx :resources])))))

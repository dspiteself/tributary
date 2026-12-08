;; Copyright 2026 Tyler Tallman
;; SPDX-License-Identifier: Apache-2.0

(ns tributary.vthread.monitor
  "Connector-level unit discovery. The connector reads its work units at
  start, then a monitor re-reads them on an interval and asks the worker to
  reconfigure tasks when the set changes.

  Reconfiguration restarts every task of the connector, so a unit must be
  safe to stop and reopen from its stored offset."
  (:require [clojure.tools.logging :as log]
            [tributary.task-configs :as task-configs]
            [tributary.vthread.scope :as scope])
  (:import (org.apache.kafka.connect.connector ConnectorContext)))

(set! *warn-on-reflection* true)

(defn- read-units [units-fn config timeout-ms]
  (set (scope/call {:timeout timeout-ms :name "kc-units"} #(units-fn config))))

(defn- run-monitor [{:keys [units-fn config interval-ms current stopping on-change]}]
  (try
    (loop []
      (when-not (or @stopping (try (Thread/sleep (long interval-ms)) false (catch InterruptedException _ true)))
        (try
          (let [units (read-units units-fn config interval-ms)]
            (when (not= units @current)
              (reset! current units)
              (log/info "Connector units changed; requesting task reconfiguration")
              (on-change units)))
          (catch InterruptedException e (throw e))
          (catch Exception e
            (log/warn e "Reading connector units failed; keeping the last known units")))
        (recur)))
    (catch InterruptedException _ nil)))

(defn start
  "Reads units with (units-fn config) and, when `interval-ms` is positive,
  starts a monitor that re-reads them. If the first read fails the connector
  starts with no tasks and the monitor retries; with no monitor the failure
  is rethrown."
  [{:keys [units-fn config interval-ms ^ConnectorContext context name]}]
  (let [initial (try
                  (read-units units-fn config (max interval-ms 60000))
                  (catch Exception e
                    (when-not (pos? interval-ms)
                      (throw e))
                    (log/error e "Reading connector units failed; starting with no tasks until the monitor succeeds")
                    nil))
        current  (atom initial)
        stopping (atom false)]
    {:current    current
     :stopping   stopping
     :supervisor (when (pos? interval-ms)
                   (doto (scope/supervisor {:name (str "kc-" name "-monitor")})
                     (scope/submit! #(run-monitor {:units-fn    units-fn
                                                   :config      config
                                                   :interval-ms interval-ms
                                                   :current     current
                                                   :stopping    stopping
                                                   :on-change   (fn [_] (.requestTaskReconfiguration context))}))))}))

(defn task-configs
  "Task configs splitting the current units across `max-tasks`."
  [monitor props max-tasks]
  (task-configs/group-units props (or @(:current monitor) []) max-tasks))

(defn stop! [monitor]
  (when monitor
    (reset! (:stopping monitor) true)
    (when-let [sup (:supervisor monitor)]
      (scope/stop! sup 0))))

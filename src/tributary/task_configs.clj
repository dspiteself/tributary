;; Copyright 2026 Tyler Tallman
;; SPDX-License-Identifier: Apache-2.0

(ns tributary.task-configs
  "Helpers for an IConnector's taskConfigs.

  The plugin writes the plugin layer into every task config:
  connector.factory, task.factory and task.index. taskConfigs returns only
  the implementation's keys, plus task.units when it assigns work units.

  Task configs are stored in Connect's config topic and shown on the REST
  API, so they carry ids only. A task resolves settings and secrets for its
  ids itself, at start."
  (:require [clojure.edn :as edn])
  (:import (io.github.dspiteself.delegating DelegatingConfig)
           (java.util List)
           (org.apache.kafka.connect.util ConnectorUtils)))

(def units-key
  "Task config key holding the EDN vector of work-unit ids assigned to a task."
  DelegatingConfig/TASK_UNITS)

(def index-key
  "Task config key holding the task's position among its connector's tasks,
  written by the plugin."
  DelegatingConfig/TASK_INDEX)

(defn copies
  "`max-tasks` copies of the connector props, Connect's usual default."
  [props max-tasks]
  (vec (repeat max-tasks (into {} props))))

(defn group-units
  "Splits work-unit ids across at most `max-tasks` tasks. Each task config is
  the connector props plus the task's ids, as EDN, under task.units.

  Ids are any EDN values: realm names, [realm service] pairs. They are sorted
  by their printed form, so the same set always gives the same assignment.
  Returns no task configs when there are no units."
  [props units max-tasks]
  (let [units (vec (sort-by pr-str (set units)))]
    (if (empty? units)
      []
      (mapv (fn [group]
              (assoc (into {} props) units-key (pr-str (vec group))))
            (ConnectorUtils/groupPartitions ^List units (int (min max-tasks (count units))))))))

(defn task-units
  "The work-unit ids assigned to a task, read from its props."
  [props]
  (if-some [s (get props units-key)]
    (edn/read-string s)
    []))

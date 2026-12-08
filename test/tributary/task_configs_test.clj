;; Copyright 2026 Tyler Tallman
;; SPDX-License-Identifier: Apache-2.0

(ns tributary.task-configs-test
  (:require [clojure.test :refer [deftest is]]
            [tributary.task-configs :as task-configs]))

(deftest group-units-carries-ids-only
  (let [props   {"topics" "x"}
        configs (task-configs/group-units props [["prod" "sftp-a"] ["dev" "sftp-a"] ["prod" "sftp-b"]] 2)]
    (is (= 2 (count configs)))
    (is (= #{["prod" "sftp-a"] ["dev" "sftp-a"] ["prod" "sftp-b"]}
           (set (mapcat task-configs/task-units configs))))
    (is (every? #(= "x" (get % "topics")) configs))
    (is (= configs (task-configs/group-units props (reverse [["prod" "sftp-a"] ["dev" "sftp-a"] ["prod" "sftp-b"]]) 2))
        "assignment does not depend on input order"))
  (is (= 1 (count (task-configs/group-units {} ["a"] 4))))
  (is (= [] (task-configs/group-units {} [] 4)))
  (is (= [] (task-configs/task-units {}))))

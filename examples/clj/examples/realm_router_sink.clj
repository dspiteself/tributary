;; Copyright 2026 Tyler Tallman
;; SPDX-License-Identifier: Apache-2.0

(ns examples.realm-router-sink
  "A virtual-thread sink that files each record into exactly one realm.

  The routing allow-list comes from the connector's own admin-controlled
  config (the realms key), never from the records. A record whose account
  belongs to no realm, or to more than one, fails, and errors.tolerance
  decides whether it goes to the dead letter queue or fails the task."
  (:require [tributary.codec :as codec]
            [tributary.config :as config]
            [tributary.realm :as realm]
            [tributary.vthread :as vthread])
  (:import (org.apache.kafka.connect.sink SinkRecord)))

(defonce stores (atom {}))

(def connector
  (vthread/sink
   {:version "0.1.0"
    :config  [:map
              [:realms {:doc        "EDN map of realm id to settings; :accounts lists the accounts routed to that realm."
                        :importance :high}
               (config/edn-of [:map-of :string [:map [:accounts [:set :string]]]])]]
    :start   (fn [{:keys [config props]}]
               {:index  (realm/index (realm/snapshot (realm/static-realm-source (:realms config))) :accounts)
                :codecs (codec/topic-codecs props)
                :pool   (realm/resource-pool {:open (fn [[realm-id _]]
                                                      (get (swap! stores update realm-id #(or % (atom []))) realm-id))})})
    :process (fn [{{:keys [index codecs pool]} :resources} ^SinkRecord record]
               (let [value  (codec/decode (codec/topic-codec codecs (.topic record)) (.value record))
                     routed (realm/route index (:account value))]
                 (if-let [realm-id (:realm routed)]
                   (realm/with-resource pool [realm-id :store] #(swap! % conj value))
                   (throw (ex-info (str "Account is " (name (:error routed))) {:route (:error routed)})))
                 nil))
    :stop    (fn [_ctx {:keys [pool]}]
               (realm/close-all! pool))}))

;; Copyright 2026 Tyler Tallman
;; SPDX-License-Identifier: Apache-2.0

(ns tributary.realm
  "Building blocks for connectors that serve many realms (tenants).

  - RealmSource: where realms and their settings come from. It must be an
    admin-controlled source (such as an accounts database), read fresh on every
    snapshot.
  - index/route: maps a routing key found in a record (a customer account
    number, a phone number) to exactly one realm, using allow-lists held in those
    settings.
  - resource-pool: per [realm service] resources such as connections and
    sessions, opened lazily, retired when idle, old or failed, and closed
    together.

  Routing rule: build routes only from admin-controlled settings, never from
  data a realm's users can edit. If routes came from realm data, anyone who
  can edit records in one realm could claim another realm's key and
  receive its records, or make the key ambiguous so its records stop arriving.")

(defprotocol RealmSource
  (-snapshot [this]
    "Returns {realm-id settings} as of now. Implementations read their source
    on every call; callers decide how often to call."))

(defn snapshot
  "The current {realm-id settings} of `source`."
  [source]
  (-snapshot source))

(defn static-realm-source
  "A RealmSource over a fixed map of realm id to settings, for tests and for
  connectors whose realms are listed in their own config."
  [realms]
  (reify RealmSource
    (-snapshot [_] realms)))

(defn index
  "Builds a routing index from a snapshot. `keys-fn` returns the routing keys
  a realm's settings allow, for example
  #(keys (:location-identifiers %)).

  A key allowed by more than one realm is left out of :routes and listed under
  :ambiguous, so its records are never filed into the wrong realm. Returns
  {:routes {key realm-id} :ambiguous {key #{realm-id ...}}}."
  [snapshot keys-fn]
  (let [claims (reduce-kv (fn [acc realm settings]
                            (reduce (fn [acc k] (update acc k (fnil conj #{}) realm))
                                    acc
                                    (keys-fn settings)))
                          {}
                          snapshot)]
    {:routes    (into {} (keep (fn [[k realms]] (when (= 1 (count realms)) [k (first realms)]))) claims)
     :ambiguous (into {} (filter (fn [[_ realms]] (< 1 (count realms)))) claims)}))

(defn route
  "Looks up `k` in an index. Returns {:realm realm-id}, or
  {:error :ambiguous :realms #{...}} or {:error :unrouted}."
  [idx k]
  (if-some [realm (get (:routes idx) k)]
    {:realm realm}
    (if-some [realms (get (:ambiguous idx) k)]
      {:error :ambiguous :realms realms}
      {:error :unrouted})))

;; Resource pool

(defn resource-pool
  "A pool of resources keyed by [realm service] (or any key).

  Options:
    :open      (fn [k] resource), called lazily on first use of a key
    :close     (fn [k resource]), called once a retired resource is unused
    :healthy?  (fn [k resource] boolean), checked on acquire; default always true
    :max-idle  ms a resource may sit unused before retire-idle! closes it
    :max-age   ms after which a resource is replaced on its next acquire
    :now       (fn [] ms), default System/currentTimeMillis

  Use `with-resource` to borrow one. A retired resource is closed when its
  last borrower returns it."
  [{:keys [open close healthy? max-idle max-age now]
    :or   {healthy? (constantly true)
           now      #(System/currentTimeMillis)}}]
  {:open     open
   :close    close
   :healthy? healthy?
   :max-idle max-idle
   :max-age  max-age
   :now      now
   :entries  (atom {})})

(defn- new-entry [pool k]
  {:key      k
   :resource (delay ((:open pool) k))
   :created  ((:now pool))
   :state    (atom {:users 0 :retired? false :last-used ((:now pool))})})

(defn- close-entry! [pool entry]
  (let [r (:resource entry)]
    (when (and (realized? r) (:close pool))
      (try
        ((:close pool) (:key entry) @r)
        (catch Exception _ nil)))))

(defn- retire! [pool entry]
  (swap! (:entries pool) (fn [m] (if (identical? (get m (:key entry)) entry) (dissoc m (:key entry)) m)))
  (let [[old _] (swap-vals! (:state entry) assoc :retired? true)]
    (when (and (not (:retired? old)) (zero? (:users old)))
      (close-entry! pool entry))))

(defn- stale? [pool entry]
  (let [{:keys [max-age healthy? now]} pool]
    (or (and max-age (< max-age (- (now) (:created entry))))
        (and (realized? (:resource entry))
             (not (try (healthy? (:key entry) @(:resource entry)) (catch Exception _ false)))))))

(defn- checkout! [pool k]
  (loop []
    (let [entry (get (swap! (:entries pool) (fn [m] (if (contains? m k) m (assoc m k (new-entry pool k))))) k)]
      (if (stale? pool entry)
        (do (retire! pool entry) (recur))
        (let [state (swap! (:state entry) update :users inc)]
          (if (:retired? state)
            (do (swap! (:state entry) update :users dec) (recur))
            entry))))))

(defn- checkin! [pool entry]
  (let [state (swap! (:state entry) (fn [s] (-> s (update :users dec) (assoc :last-used ((:now pool))))))]
    (when (and (:retired? state) (zero? (:users state)))
      (close-entry! pool entry))))

(defn with-resource
  "Calls (f resource) with the resource for `k`, opening it if needed. If
  opening or `f` throws, the resource is retired so the next call opens a
  fresh one, and the exception is rethrown."
  [pool k f]
  (let [entry (checkout! pool k)]
    (try
      (f @(:resource entry))
      (catch Throwable t
        (retire! pool entry)
        (throw t))
      (finally
        (checkin! pool entry)))))

(defn retire-idle!
  "Retires every resource unused for longer than :max-idle. Call it
  periodically, for example between polls."
  [pool]
  (when-let [max-idle (:max-idle pool)]
    (let [cutoff (- ((:now pool)) max-idle)]
      (doseq [entry (vals @(:entries pool))
              :let [{:keys [users last-used]} @(:state entry)]
              :when (and (zero? users) (< last-used cutoff))]
        (retire! pool entry)))))

(defn close-all!
  "Retires every resource. In-use ones close when returned."
  [pool]
  (doseq [entry (vals @(:entries pool))]
    (retire! pool entry)))

(defn open-keys
  "Keys with a live (not retired) entry."
  [pool]
  (set (keys @(:entries pool))))

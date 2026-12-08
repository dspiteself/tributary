;; Copyright 2026 Tyler Tallman
;; SPDX-License-Identifier: Apache-2.0

(ns tributary.vthread.scope
  "Structured concurrency on virtual threads.

  This is the only namespace that touches java.util.concurrent.StructuredTaskScope,
  the JDK 25 preview API (JEP 505). The API changed between JDK 21, 25 and 26;
  when it moves again, only this file changes.

  - `run`: open a scope, fork bounded work into it, join, close.
  - `pmap-bounded`: a parallel map with a parallelism cap.
  - `supervisor`: a long-lived scope owned by one virtual thread, for work
    whose lifetime spans Kafka Connect callbacks that arrive on other threads
    (a task's lanes, a source's unit loops, a connector's monitor).

  Forked work carries the caller's Clojure bindings and SLF4J MDC."
  (:require [tributary.mdc :as mdc])
  (:import (java.time Duration)
           (java.util.concurrent Callable LinkedBlockingQueue Semaphore ThreadFactory)
           (java.util.function Function)))

(set! *warn-on-reflection* true)

(when-not (try
            (Class/forName "java.util.concurrent.StructuredTaskScope$Joiner")
            (catch ClassNotFoundException _ nil))
  (throw (ex-info (str "tributary.vthread needs the JDK 25 StructuredTaskScope API"
                       " (JEP 505); this JVM is " (System/getProperty "java.version"))
                  {:java.version (System/getProperty "java.version")})))

(defn thread-factory
  "A ThreadFactory naming threads <prefix><n>. `thread` is :virtual (default)
  or :platform, the opt-out for CPU-heavy or native (JNI) work that would pin
  a carrier thread."
  (^ThreadFactory [prefix] (thread-factory prefix :virtual))
  (^ThreadFactory [^String prefix thread]
   (case thread
     :virtual (-> (Thread/ofVirtual) (.name prefix 0) (.factory))
     :platform (-> (Thread/ofPlatform) (.name prefix 0) (.daemon true) (.factory)))))

(defn- ->duration ^Duration [t]
  (if (instance? Duration t) t (Duration/ofMillis (long t))))

(defn- joiner ^java.util.concurrent.StructuredTaskScope$Joiner [k]
  (case (or k :all-or-throw)
    :all-or-throw (java.util.concurrent.StructuredTaskScope$Joiner/awaitAllSuccessfulOrThrow)
    :await-all (java.util.concurrent.StructuredTaskScope$Joiner/awaitAll)))

(defn- configure ^Function [{:keys [name timeout thread-factory]}]
  (reify Function
    (apply [_ c]
      (let [^java.util.concurrent.StructuredTaskScope$Configuration c c]
        (cond-> c
          name (.withName ^String name)
          timeout (.withTimeout (->duration timeout))
          thread-factory (.withThreadFactory ^ThreadFactory thread-factory))))))

(defn- open ^java.util.concurrent.StructuredTaskScope [opts]
  (java.util.concurrent.StructuredTaskScope/open (joiner (:joiner opts)) (configure opts)))

(defn fork
  "Forks (f) into scope `s`, with the caller's bindings and MDC. Only the
  scope's owner may fork. Returns a subtask that derefs to f's result once the
  scope has joined."
  [s f]
  (let [subtask (.fork ^java.util.concurrent.StructuredTaskScope s ^Callable (mdc/convey f))]
    (reify clojure.lang.IDeref
      (deref [_] (.get ^java.util.concurrent.StructuredTaskScope$Subtask subtask)))))

(defn run
  "Opens a scope, calls (f scope) to fork subtasks into it, joins them and
  closes the scope. Returns what `f` returned; subtasks from `fork` can be
  deref'd once `run` returns.

  Options:
    :joiner          :all-or-throw (default): the first failure cancels the
                     other subtasks and is rethrown as is; :await-all waits for
                     every subtask whatever happens
    :timeout         ms or Duration; on expiry the subtasks are interrupted and
                     ex-info with :kafka.connect/error :timeout is thrown
    :name            scope name, shown in thread dumps
    :thread-factory  see thread-factory"
  [opts f]
  (try
    (with-open [s (open opts)]
      (let [result (f s)]
        (.join s)
        result))
    (catch java.util.concurrent.StructuredTaskScope$FailedException e
      (throw (.getCause e)))
    (catch java.util.concurrent.StructuredTaskScope$TimeoutException e
      (throw (ex-info (str "Timed out after " (.toMillis (->duration (:timeout opts))) " ms")
                      {:kafka.connect/error :timeout}
                      e)))))

(defn call
  "Runs (f) on a forked virtual thread inside its own scope and returns its
  result, so `:timeout` can interrupt it. Options as for `run`."
  [opts f]
  @(run opts (fn [s] (fork s f))))

(defn pmap-bounded
  "Maps `f` over `coll` on virtual threads, at most `parallelism` at a time.
  Returns a vector of results in order. The first failure cancels the rest
  and is rethrown. Options as for `run`."
  [opts parallelism f coll]
  (let [permits (Semaphore. (int parallelism))]
    (mapv deref
          (run opts
               (fn [s]
                 (mapv (fn [x]
                         (.acquire permits)
                         (fork s #(try (f x) (finally (.release permits)))))
                       coll))))))

;; Supervisor

(defn supervisor
  "Starts a virtual thread that owns a long-lived :await-all scope. Any thread
  can hand it work with `submit!`; the supervisor forks each fn into its
  scope, so the work ends when the supervisor does. A failed fn does not
  affect the others; handle errors inside it.

  Options: :name (thread and scope name), :thread (:virtual or :platform, for
  the forked work)."
  [{:keys [name thread] :or {name "kc-supervisor" thread :virtual}}]
  (let [commands (LinkedBlockingQueue.)
        done     (promise)
        body     (fn []
                   (try
                     (with-open [s (open {:joiner         :await-all
                                          :name           name
                                          :thread-factory (thread-factory (str name "-") thread)})]
                       (loop []
                         (let [{:keys [op f started]} (.take commands)]
                           (when (= op :fork)
                             (try
                               (.fork s ^Callable f)
                               (deliver started true)
                               (catch Throwable t (deliver started t)))
                             (recur))))
                       (.join s))
                     (catch Throwable _ nil)
                     (finally
                       (deliver done true))))]
    {:commands commands
     :done     done
     :thread   (.start (.name (Thread/ofVirtual) ^String name) ^Runnable (mdc/convey body))}))

(defn submit!
  "Hands (f) to a supervisor. Returns a promise that is true once f has been
  forked, or holds the exception if it could not be."
  [sup f]
  (let [started (promise)]
    (.put ^LinkedBlockingQueue (:commands sup) {:op :fork :f (mdc/convey f) :started started})
    started))

(defn grace-ms
  "The part of a shutdown budget kept for interrupted work to exit: a
  quarter, at most one second."
  [budget-ms]
  (min 1000 (quot budget-ms 4)))

(defn stop!
  "Asks a supervisor to finish: it stops taking work and waits for its forked
  fns to return. Callers first tell those fns to finish. After `timeout-ms`
  the supervisor is interrupted, which interrupts every fn still running.
  Returns :stopped, or :abandoned if fns ignored the interrupt for a further
  `grace-ms` (they keep running, but stop! does not wait for them)."
  ([sup timeout-ms] (stop! sup timeout-ms 1000))
  ([sup timeout-ms grace-ms]
   (.put ^LinkedBlockingQueue (:commands sup) {:op :stop})
   (if (true? (deref (:done sup) timeout-ms nil))
     :stopped
     (do (.interrupt ^Thread (:thread sup))
         (if (true? (deref (:done sup) grace-ms nil)) :stopped :abandoned)))))

(defn stop-within!
  "stop!, spending at most `budget-ms` in total: the fns get three quarters
  of it to finish, and the rest to exit once interrupted."
  [sup budget-ms]
  (let [grace (grace-ms budget-ms)]
    (stop! sup (- budget-ms grace) grace)))

;;
;; Copyright (c) Huahai Yang. All rights reserved.
;; The use and distribution terms for this software are covered by the
;; Eclipse Public License 2.0 (https://opensource.org/license/epl-2-0)
;; which can be found in the file LICENSE at the root of this distribution.
;; By using this software in any fashion, you are agreeing to be bound by
;; the terms of this license.
;; You must not remove this notice, or any other, from this software.
;;
(ns ^:no-doc datalevin.query.parallel
  "Execute independent read partitions and drain them before releasing a query."
  (:require
   [datalevin.client.request :as request]
   [datalevin.lmdb :as lmdb]
   [datalevin.query.snapshot :as snapshot]
   [datalevin.timeout :as timeout]
   [datalevin.util :as u])
  (:import
   [java.util ArrayList]
   [java.util.concurrent Callable ForkJoinPool ForkJoinWorkerThread Future]))

(def ^:dynamic *failure* nil)

(defn- common-pool-slots
  "Common-pool workers free to help the current thread, which occupies one
  of them when it is itself a common-pool worker."
  ^long []
  (let [^ForkJoinPool pool (ForkJoinPool/commonPool)
        ^Thread thread     (Thread/currentThread)
        parallelism        (long (.getParallelism pool))]
    (if (and (instance? ForkJoinWorkerThread thread)
             (identical? pool (.getPool ^ForkJoinWorkerThread thread)))
      (max 0 (dec parallelism))
      parallelism)))

(defn participant-capacity
  "Participants, including the caller, for `n` units of work split into
  chunks of `target-size`, given the CPU count and free pool workers."
  ^long [^long n ^long cpu-count ^long pool-slots ^long target-size]
  (let [cpu-capacity      (max 1 cpu-count)
        executor-capacity (inc (max 0 pool-slots))
        useful-work       (max 1 (quot (+ n (dec target-size)) target-size))]
    (long (min cpu-capacity executor-capacity useful-work))))

(defn participant-count
  "`participant-capacity` for this machine and the current thread."
  ^long [^long n ^long target-size]
  (participant-capacity n (.availableProcessors (Runtime/getRuntime))
                        (common-pool-slots) target-size))

(defn check!
  "Cooperatively stop sibling work after failure, cancellation, or timeout."
  []
  (when (or (u/interrupted?)
            (and *failure*
                 @*failure*))
    (throw (InterruptedException. "Parallel query interrupted")))
  (timeout/assert-time-left)
  (request/check! :request))

(defn snapshot-id
  ^long [rtx]
  (snapshot/snapshot-id rtx))

(defn map-read
  "Run f once per input with a private thread reader matching snapshot-id.
  A nil result means a snapshot mismatch, allowing the caller to fall back.
  All submitted work finishes before this returns or throws; cancellation never
  releases a database while a sibling still owns a cursor."
  [lmdb snapshot-id f inputs]
  (let [active             (snapshot/current)
        failure            (atom nil)
        bindings           (assoc (get-thread-bindings) #'*failure* failure)
        run
        (fn [input]
          (with-bindings bindings
            (try
              (check!)
              (lmdb/with-read-txn [rtx lmdb :reader]
                (when (snapshot/matches? rtx snapshot-id)
                  (snapshot/on-worker active #(f input) (constantly nil))))
              (catch Throwable error
                (compare-and-set! failure nil error)
                nil))))
        ^ForkJoinPool pool (ForkJoinPool/commonPool)
        futures            (ArrayList.)
        interrupted?       (volatile! false)
        result             (volatile! [])]
    (try
      (doseq [input (rest inputs)]
        (.add futures (.submit pool ^Callable (fn [] (run input)))))
      (when (seq inputs) (vswap! result conj (run (first inputs))))
      (catch Throwable error (compare-and-set! failure nil error))
      (finally
        ;; Future.cancel can complete before its task releases native resources.
        ;; Signal through failure and join every submitted task instead.
        (doseq [^Future future futures]
          (loop []
            (let [finished?
                  (try
                    (vswap! result conj (.get future))
                    true
                    (catch InterruptedException error
                      (vreset! interrupted? true)
                      (compare-and-set! failure nil error)
                      false)
                    (catch Throwable error
                      (compare-and-set! failure nil error)
                      true))]
              (when-not finished? (recur)))))
        (when @interrupted? (.interrupt (Thread/currentThread)))))
    (if-let [error @failure] (throw error) @result)))

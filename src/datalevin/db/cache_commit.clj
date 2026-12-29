;;
;; Copyright (c) Huahai Yang. All rights reserved.
;; The use and distribution terms for this software are covered by the
;; Eclipse Public License 2.0 (https://opensource.org/license/epl-2-0)
;; which can be found in the file LICENSE at the root of this distribution.
;; By using this software in any fashion, you are agreeing to be bound by
;; the terms of this license.
;; You must not remove this notice, or any other, from this software.
;;
(ns ^:no-doc datalevin.db.cache-commit
  "Coordinate cache publication with native data and schema commits."
  (:require
   [datalevin.inline :as inl]
   [datalevin.interface :as i]
   [datalevin.lmdb :as l])
  (:import
   [datalevin.utl LRUCache]
   [java.util.concurrent ConcurrentHashMap]
   [org.eclipse.collections.impl.list.mutable FastList]))

(set! *warn-on-reflection* true)
(set! *unchecked-math* :warn-on-boxed)

(defonce caches (ConcurrentHashMap.))

(defn with-current-cache
  "Serialize replacement and native commit without taking the entry monitor."
  [cache-dir f]
  (loop []
    (if-let [^LRUCache cache (.get ^ConcurrentHashMap caches cache-dir)]
      (let [result (locking (.publicationLock cache)
                     (if (identical? cache (.get ^ConcurrentHashMap caches
                                                 cache-dir))
                       (f cache)
                       ::retry))]
        (if (identical? result ::retry) (recur) result))
      (let [result (locking caches
                     (if (.get ^ConcurrentHashMap caches cache-dir)
                       ::retry
                       (f nil)))]
        (if (identical? result ::retry) (recur) result)))))

(deftype ^:private ReadCacheCommit
    [cache-dir store invalidate! ^objects pending]
  l/ITransactionState
  (restore-transaction-state! [_ _] nil)
  l/ITransactionCommitBoundary
  (commit-with-publication! [_ commit!]
    (with-current-cache
      cache-dir
      (fn [^LRUCache cache]
        (if cache
          (do
            (locking cache
              (let [batches (aget pending 3)
                    datoms  (if batches
                              (eduction cat batches)
                              (aget pending 0))]
                (if invalidate!
                  (invalidate! store cache datoms (aget pending 1)
                               (aget pending 2))
                  (do
                    (.beginInvalidation cache (long (aget pending 1)))
                    (.clear cache))))
              (.beginCommit cache))
            (try (commit!) (finally (.endCommit cache))))
          (commit!))))))

(defn- pending-changes
  ^objects [rtx cache-dir store invalidate!]
  ;; Each native writer has one boundary. The first staged change installs
  ;; it, then all data and schema changes contribute to the same batch.
  (let [^ReadCacheCommit boundary
        (or (l/transaction-commit-boundary rtx)
            (let [pending  (inl/array nil 0 0 nil)
                  boundary (ReadCacheCommit. cache-dir store invalidate!
                                            pending)]
              (l/enlist-commit-boundary! rtx boundary)
              boundary))]
    (.-pending boundary)))

(defn- record! [^objects pending tx-data target n limit]
  (let [before (long (aget pending 2))
        total  (+ before (long n))]
    (aset pending 1 (Long/valueOf (max (long (aget pending 1))
                                       (long (or target 0)))))
    (aset pending 2 (Long/valueOf total))
    (when (pos? (long n))
      (if (and tx-data
               (< total (long limit)))
        (if-let [^FastList batches (aget pending 3)]
          (.add batches tx-data)
          (if (zero? before)
            (aset pending 0 tx-data)
            (when-let [first-batch (aget pending 0)]
              (let [batches (FastList. (int 2))]
                (.add batches first-batch)
                (.add batches tx-data)
                (aset pending 0 nil)
                (aset pending 3 batches)))))
        ;; Once precise invalidation has been abandoned, keep only the count.
        (do (aset pending 0 nil)
            (aset pending 3 nil))))))

(defn stage! [store invalidate! tx-data target n limit]
  (let [rtx @(l/write-txn store)]
    (record! (pending-changes rtx (i/dir store) store invalidate!)
             tx-data target n limit)))

(defn stage-schema!
  "A schema change supersedes all precise invalidations in this writer."
  [lmdb target]
  (let [rtx @(l/write-txn lmdb)]
    (record! (pending-changes rtx (i/env-dir lmdb) nil nil)
             nil target 1 0)))

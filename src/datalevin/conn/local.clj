;;
;; Copyright (c) Huahai Yang. All rights reserved.
;; The use and distribution terms for this software are covered by the
;; Eclipse Public License 2.0 (https://opensource.org/license/epl-2-0)
;; which can be found in the file LICENSE at the root of this distribution.
;; By using this software in any fashion, you are agreeing to be bound by
;; the terms of this license.
;; You must not remove this notice, or any other, from this software.
;;
(ns ^:no-doc datalevin.conn.local
  "Local Datalog write admission and execution under the native writer."
  (:require
   [datalevin.conn.transaction :as transaction]
   [datalevin.constants :as c]
   [datalevin.db :as db]
   [datalevin.db.tx.admission :as tx]
   [datalevin.db.tx.common :as txcommon]
   [datalevin.db.tx.compile :as txcompile]
   [datalevin.db.tx.execute :as txexec]
   [datalevin.lmdb :as l]
   [datalevin.storage :as s])
  (:import
   [datalevin.db DB]
   [datalevin.storage Store]))

(defn holds-store-write-lock?
  [store]
  (boolean
    (or
      (when-let [write-lock (l/write-txn store)]
        (Thread/holdsLock write-lock))
      (when (instance? Store store)
        (when-let [lmdb-write-lock (l/write-txn (.-lmdb ^Store store))]
          (Thread/holdsLock lmdb-write-lock))))))

(defn standalone-transact-mode
  "Return :direct or :wal for a standalone write, or nil for scoped execution."
  [store]
  (when (instance? Store store)
    (let [lmdb (.-lmdb ^Store store)]
      (when-not (l/writing? lmdb)
        (if (true? (:wal? (l/read-env-opts lmdb)))
          (when-not (holds-store-write-lock? store) :wal)
          :direct)))))

(defn owned-compile-eligible?
  [conn]
  (let [store (.-store ^DB @conn)]
    (and (instance? Store store)
         (l/writing? (.-lmdb ^Store store))
         ;; Inspect the Store mutex without borrowing the native writer: that
         ;; borrow may drain pending rows or reject a foreign/stale view. The
         ;; existing transaction entry still performs native validation.
         (Thread/holdsLock (l/write-txn store))
         ;; Keep the nested watchdog when a global timeout is enabled.
         ;; An explicit outer timeout is still enforced by its owner.
         (nil? (l/explicit-transaction-timeout)))))

(defn guarded-request?
  [conn]
  (let [store (.-store ^DB @conn)]
      (when (and (instance? Store store)
                 (l/writing? (.-lmdb ^Store store))
                 (Thread/holdsLock (l/write-txn store))
                 (some? (l/explicit-transaction-timeout)))
        ;; Compilation stays inside the existing guarded scope. The request's
        ;; structural decision can still be carried into that scope.
        true)))

(defn commit-writing-report!
  [db report ordered? path independent-scalar? fused? observe!]
  (let [proof       (::txexec/staged-resolver-trace report)
        staged?     (and proof
                         (txexec/staged-resolver-trace? report))
        report      (if proof
                      (dissoc report ::txexec/staged-resolver-trace)
                      report)
        preparation txcommon/*batch-prepare*
        no-op-db    (volatile! nil)
        ;; Add-only native batches already select ordered index passes. Avoid
        ;; forcing eager encoding when the collector can freeze ordinary datoms.
        ordered?    (and ordered?
                         (nil? preparation))]
    ;; General execution and many-valued blind inserts already materialized
    ;; the sorted indexes. Scalar batches defer replay to the next request.
    (when (and preparation
               (not fused?)
               (not staged?)
               (txcommon/retain-pending-index? preparation))
      (txcommon/stage-batch-datoms!
        (:db-after report) (:tx-data report) preparation))
    (let [committed
          (if (and (= s/*enforce-blind-unique-inserts?* fused?)
                   (= c/*ordered-datom-writes?* ordered?))
            (db/commit-prepared-tx-data!
              (:db-after report) (:tx-data report) report
              independent-scalar?)
            (binding [s/*enforce-blind-unique-inserts?* fused?
                      c/*ordered-datom-writes?*         ordered?]
              (db/commit-prepared-tx-data!
                (:db-after report) (:tx-data report) report
                independent-scalar?)))]
      ;; A no-op keeps the prior transaction ID in the published view.
      (when (empty? (:tx-data report))
        (vreset! no-op-db committed)))
    ;; Publish resolver state only after conditional native inserts succeed.
    (when (and preparation
               fused?)
      (if (txcommon/retain-pending-index? preparation)
        (txcommon/stage-batch-datoms!
          (:db-after report) (:tx-data report) preparation)
        ;; The eager conditional put also drained preceding frozen writes.
        ;; Subsequent simple requests can read LMDB without rebuilding hashes.
        (txcommon/discard-scalar-pending! preparation)))
    (when observe! (observe! path))
    (cond-> report
      (::txexec/encoded-inserts report) (dissoc ::txexec/encoded-inserts)
      (not (identical? (:db-before report) db)) (assoc :db-before db)
      @no-op-db (assoc :db-after @no-op-db))))

(defn- with-direct-writer
  "Run write! with refreshed writer counters and a stamped report commit
  function. The native transaction ends before the report is published."
  [conn write!]
  (transaction/run-report!
    conn :native
    (fn [before]
      (let [store ^Store (:store before)]
        (l/with-transaction-kv [writer (.-lmdb store)]
          (let [database (-> before
                             (db/transfer (s/transfer store writer))
                             db/refresh-writer-counters)
                commit!  (fn [report ordered? fused?]
                           (commit-writing-report!
                             database report ordered? nil false fused? nil))]
            (write! database commit!)))))))

(defn direct-blind-transact!
  [conn prepared tx-meta]
  (let [fused? (boolean (:fuse-unique-inserts? prepared))]
    (try
      (with-direct-writer
        conn
        (fn [db commit!]
          (when-let [report (tx/stamp-direct-blind-insert db prepared tx-meta
                                                          fused?)]
            (commit! report true fused?))))
      (catch clojure.lang.ExceptionInfo e
        (if (l/blind-unique-collision? e)
          nil
          (throw e))))))

(defn direct-identity-transact!
  [conn prepared tx-meta]
  (let [upsert? (volatile! false)]
    (when-let [report
               (with-direct-writer
                 conn
                 (fn [db commit!]
                   (when-let [[report identity-upsert?]
                              (tx/stamp-direct-blind-upsert
                                db prepared tx-meta)]
                     (vreset! upsert? identity-upsert?)
                     (commit! report (not identity-upsert?) false))))]
      [report @upsert?])))

(defn direct-patch-idoc-transact!
  [conn prepared tx-meta]
  (with-direct-writer
    conn
    (fn [db commit!]
      (when-let [report (tx/stamp-prepared-request db prepared tx-meta)]
        (commit! report c/*ordered-datom-writes?*
                 s/*enforce-blind-unique-inserts?*)))))

(defn direct-scalar-update!
  "Resolve a scalar plan through the compiler hook and commit in one native
  writer."
  [conn prepared tx-meta tx-data]
  (with-direct-writer
    conn
    (fn [db commit!]
      (when-let [report (tx/prepare-local-tx-data
                          db tx-data tx-meta (System/currentTimeMillis) prepared
                          nil
                          {:stage? false :owned-max-eid (:max-eid db)
                           :request-route :scalar-update})]
        (commit! report c/*ordered-datom-writes?*
                 s/*enforce-blind-unique-inserts?*)))))

(defn commit-blind-insert!
  [db prepared tx-meta fuse-unique? observe!]
  (let [fused? (boolean (and fuse-unique?
                             (:fuse-unique-inserts? prepared)))]
    (try
      (when-let [report (tx/stamp-direct-blind-insert db prepared tx-meta
                                                      fused?)]
        (commit-writing-report!
          db report true :blind-insert
          (and (not fused?)
               (false? (:has-many? prepared))) fused? observe!))
      (catch Exception e
        (when-not (and fused?
                       (l/blind-unique-collision? e)
                       (:unique-inserts-rolled-back? (ex-data e)))
          (throw e))))))

(defn- execute-local-request!
  [^DB db tx-data tx-meta route outcome fuse-unique? request-shape
   identity-upsert? observe!]
  (or (when (and (identical? :blind-insert route)
                 fuse-unique?
                 (:fuse-unique-inserts? outcome))
        (commit-blind-insert! db outcome tx-meta true observe!))
      (let [after        (if (or outcome txcommon/*batch-prepare*)
                           db (db/transfer db (.-store db)))
            report       (tx/prepare-local-tx-data
                           after tx-data tx-meta (System/currentTimeMillis)
                           outcome
                           (db/->TxReport db after [] {} tx-meta)
                           {:stage?           false
                            :route?           true
                            :retain-staging?  (some? txcommon/*batch-prepare*)
                            :owned-max-eid    (:max-eid db)
                            :request-shape    request-shape
                            :request-route    route
                            :identity-upsert? identity-upsert?})
            route        (tx/compiled-request-route report)
            independent? (tx/request-storage-independent? report)
            report       (tx/clear-compiled-request-route report)]
        (commit-writing-report! db report (= route :blind-insert)
                                (if (= route :compiled-scalar)
                                  :scalar-update
                                  route)
                                (boolean independent?) false observe!))))

(defn transact-in-write-txn!
  "Execute with the caller's request shape. A nil shape is valid for a
  prepared plan or mutable input requiring a writer snapshot."
  [db tx-data tx-meta kind outcome request-shape
   identity-upsert? patch-idoc? observe!]
  (let [fuse-unique? (and (not (:client-op/id tx-meta))
                          (or txcommon/*batch-prepare*
                              (s/current-write-group
                                (.-lmdb ^Store (:store db)))))
        outcome      (tx/admit db tx-data :owned
                               {:outcome outcome
                                :kind (or kind request-shape)
                                :request-shape request-shape
                                :fuse-unique? fuse-unique?
                                :patch-idoc? patch-idoc?})
        route        (txcompile/request-route outcome identity-upsert?)]
    (execute-local-request!
      db tx-data tx-meta route outcome fuse-unique? request-shape
      identity-upsert? observe!)))

(defn transact-in-native-txn!
  [conn tx-data tx-meta kind outcome request-shape transact-in-writer!]
  ;; Resolve old values and allocate new IDs after acquiring the writer, just
  ;; as for nested requests. Other forms use the dynamic compiler driver
  ;; inside that transaction, preserving ordered resolution and rollback.
  (with-direct-writer
    conn
    (fn [db _]
      ;; The writer hook handles its own staging and commit.
      (transact-in-writer! db tx-data tx-meta kind outcome request-shape))))

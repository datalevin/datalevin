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
   [datalevin.constants :as c]
   [datalevin.db :as db]
   [datalevin.db.tx.common :as txcommon]
   [datalevin.db.tx.compile :as txcompile]
   [datalevin.db.tx.execute :as txexec]
   [datalevin.interface :as i]
   [datalevin.lmdb :as l]
   [datalevin.storage :as s])
  (:import
   [datalevin.db DB]
   [datalevin.storage Store]))

(defn with-isolated-tx-cache
  "Prepare against fresh mutable EAV/AVE overlays so readers of the currently
  published DB value cannot observe transaction-local mutations."
  ([db tx-data tx-meta simulated?]
   (with-isolated-tx-cache db tx-data tx-meta simulated? nil))
  ([db tx-data tx-meta simulated? request-shape]
   (with-isolated-tx-cache db tx-data tx-meta simulated? request-shape nil))
  ([^DB db tx-data tx-meta simulated? request-shape outcome]
   (db/transact-tx-data
     (db/->TxReport db (db/transfer db (.-store db)) [] {} tx-meta)
     tx-data simulated? nil request-shape outcome)))

(defn holds-store-write-lock?
  [store]
  (boolean
    (or
      (when-let [write-lock (l/write-txn store)]
        (Thread/holdsLock write-lock))
      (when (instance? Store store)
        (when-let [lmdb-write-lock (l/write-txn (.-lmdb ^Store store))]
          (Thread/holdsLock lmdb-write-lock))))))

(defn direct-transact-eligible?
  [conn]
  (let [store (.-store ^DB @conn)]
    (and (instance? Store store)
         (let [lmdb (.-lmdb ^Store store)]
           ;; In WAL mode, route through with-transaction-kv so transaction
           ;; boundaries are explicitly anchored to LMDB write transactions.
           (and (not (true? (:wal? (l/read-env-opts lmdb))))
                (not (l/writing? lmdb)))))))

(defn wal-transact-eligible?
  [conn]
  (let [db    ^DB @conn
        store (.-store db)]
    (and (instance? Store store)
         (let [lmdb (.-lmdb ^Store store)]
           (and (true? (:wal? (l/read-env-opts lmdb)))
                (not (l/writing? lmdb))
                (not (holds-store-write-lock? store)))))))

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
        staged?     (and proof (txexec/staged-resolver-trace? report))
        report      (if proof
                      (dissoc report ::txexec/staged-resolver-trace)
                      report)
        preparation txcommon/*batch-prepare*
        ;; Add-only native batches already select ordered index passes. Avoid
        ;; forcing eager encoding when the collector can freeze ordinary datoms.
        ordered?    (and ordered? (nil? preparation))]
    (when (and preparation (not fused?) (not staged?))
      ;; Scalar preparers already established this for every emitted datom.
      (when-not independent-scalar?
        (let [schema (i/schema (:store db))]
          (when (some #(identical? :db.cardinality/many
                                   (:db/cardinality (schema (:a %))))
                      (:tx-data report))
            (txcommon/materialize-scalar-pending! preparation db))))
      ;; Simple requests build the hash view at the next request boundary.
      ;; General bodies materialize before running and retain sorted indexes.
      (when (txcommon/retain-pending-index? preparation)
        (txcommon/stage-batch-datoms!
          (:db-after report) (:tx-data report) preparation)))
    (if (and (= s/*enforce-blind-unique-inserts?* fused?)
             (= c/*ordered-datom-writes?* ordered?))
      (db/commit-prepared-tx-data!
        (:db-after report) (:tx-data report) report independent-scalar?)
      (binding [s/*enforce-blind-unique-inserts?* fused?
                c/*ordered-datom-writes?*         ordered?]
        (db/commit-prepared-tx-data!
          (:db-after report) (:tx-data report) report independent-scalar?)))
    ;; Publish resolver state only after conditional native inserts succeed.
    (when (and preparation fused?)
      (if (txcommon/retain-pending-index? preparation)
        (txcommon/stage-batch-datoms!
          (:db-after report) (:tx-data report) preparation)
        ;; The eager conditional put also drained preceding frozen writes.
        ;; Subsequent simple requests can read LMDB without rebuilding hashes.
        (txcommon/discard-scalar-pending! preparation)))
    (when observe! (observe! path))
    (if (identical? (:db-before report) db)
      report
      (assoc report :db-before db))))

(defn- with-direct-writer
  "Pass write! the published DB, the current writer DB, and a function to
  commit a stamped report. Publish the resulting report after native commit."
  [conn admit? write!]
  (locking conn
    (let [before ^DB @conn]
      (when (or (nil? admit?) (admit? before))
        (let [store  ^Store (.-store before)
              kv     (.-lmdb store)
              report
              (l/with-transaction-kv [writer kv]
                (let [database (-> before
                                   (db/transfer (s/transfer store writer))
                                   db/refresh-writer-counters)
                      commit!  (fn [report ordered? fused?]
                                 (commit-writing-report!
                                   database report ordered? nil false fused? nil))]
                  (write! before database commit!)))]
          (when report
            (let [after (-> (:db-after report)
                            (db/transfer (s/transfer (:store (:db-after report)) kv))
                            (db/carry-runtime-opts before)
                            (db/adopt-current-db!))]
              (reset! conn after)
              (assoc report :db-after after))))))))

(defn direct-blind-transact!
  [conn prepared tx-meta]
  (let [fused? (boolean (:fuse-unique-inserts? prepared))]
    (try
      (with-direct-writer
        conn nil
        (fn [_ db commit!]
          (when-let [report (db/stamp-direct-blind-insert db prepared tx-meta fused?)]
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
                 conn #(db/blind-local-tx-valid? % prepared)
                 (fn [_ db commit!]
                   (when-let [[report identity-upsert?]
                              (or (db/stamp-blind-local-identity-tx db prepared tx-meta)
                                  (when-let [report (db/stamp-blind-local-upsert-tx
                                                      db prepared tx-meta)]
                                    [report true]))]
                     (vreset! upsert? identity-upsert?)
                     (commit! report (not identity-upsert?) false))))]
      [report @upsert?])))

(defn direct-patch-idoc-transact!
  [conn prepared tx-meta]
  (with-direct-writer
    conn (fn [db]
           (let [store (:store db)
                 ctx   (:ctx prepared)]
             (and (identical? (:schema ctx) (i/schema store))
                  (identical? (:opts ctx) (i/opts store)))))
    (fn [_ db commit!]
      (when-let [report (db/stamp-prepared-request db prepared tx-meta)]
        (commit! report c/*ordered-datom-writes?* s/*enforce-blind-unique-inserts?*)))))

(defn direct-scalar-update!
  "Resolve a scalar plan through the compiler hook and commit in one native writer."
  [conn prepared tx-meta tx-data]
  (with-direct-writer
    conn nil
    (fn [_ db commit!]
      (when-let [report (db/prepare-local-tx-data
                          db tx-data tx-meta (System/currentTimeMillis) prepared nil
                          {:stage? false :owned-max-eid (:max-eid db)
                           :request-route :scalar-update})]
        (commit! report c/*ordered-datom-writes?* s/*enforce-blind-unique-inserts?*)))))

(defn commit-blind-insert!
  [db prepared tx-meta fuse-unique? observe!]
  ;; Recheck the plan before either commit route, including fused writes that
  ;; intentionally defer native-owner probes. Intra-request AVs must be distinct.
  (when (db/blind-local-tx-valid? db prepared)
    (if (and fuse-unique? (:fuse-unique-inserts? prepared))
      (try
        (commit-writing-report!
          db (db/stamp-prepared-request db prepared tx-meta)
          true :blind-insert false true observe!)
        (catch Exception e
          (when-not (and (l/blind-unique-collision? e)
                         (:unique-inserts-rolled-back? (ex-data e)))
            (throw e))))
      (when (db/blind-local-tx-unique-values-absent? db prepared)
        (commit-writing-report!
          db (db/stamp-prepared-request db prepared tx-meta)
          true :blind-insert (false? (:has-many? prepared)) false observe!)))))

(defn- execute-local-request!
  [^DB db tx-data tx-meta route outcome fuse-unique? request-shape
   identity-upsert? observe!]
  (or (when (and (identical? :blind-insert route)
                 fuse-unique? (:fuse-unique-inserts? outcome))
        (commit-blind-insert! db outcome tx-meta true observe!))
      (let [after        (if (or outcome txcommon/*batch-prepare*)
                           db (db/transfer db (.-store db)))
            report       (db/prepare-local-tx-data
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
            route        (db/compiled-request-route report)
            independent? (db/request-storage-independent? report)
            report       (db/clear-compiled-request-route report)]
        (commit-writing-report! db report (= route :blind-insert)
                                (if (= route :compiled-scalar)
                                  :scalar-update
                                  route)
                                (boolean independent?) false observe!))))

(defn transact-in-write-txn!
  "Execute one request through its compiler-selected or caller-bound plan."
  [db tx-data tx-meta kind outcome request-shape
   identity-upsert? patch-idoc? observe!]
  (let [fuse-unique?  (and (not (:client-op/id tx-meta))
                           (or txcommon/*batch-prepare*
                               (s/current-write-group
                                 (.-lmdb ^Store (:store db)))))
        request-shape (or request-shape
                          (when-not outcome
                            (txcompile/stable-request-shape tx-data)))
        kind          (or kind request-shape)
        [route outcome] (db/prepare-owned-request
                          db tx-data outcome kind request-shape fuse-unique?
                          identity-upsert? patch-idoc?)]
    (db/seed-request-storage-attributes! db outcome)
    (execute-local-request!
      db tx-data tx-meta route outcome fuse-unique? request-shape
      identity-upsert? observe!)))

(defn transact-in-native-txn!
  [conn tx-data tx-meta kind outcome request-shape transact-in-writer!]
  ;; Resolve old values and allocate new IDs after acquiring the writer, just
  ;; as for nested requests. Other forms use the dynamic compiler driver
  ;; inside that transaction, preserving ordered resolution and rollback.
  (with-direct-writer
    conn nil
    (fn [before db _]
      ;; The writer hook handles its own staging and commit.
      (assoc (transact-in-writer! db tx-data tx-meta kind outcome request-shape)
             :db-before before))))

(defn transact-in-owned-txn!
  [conn tx-data tx-meta kind outcome request-shape transact-in-writer!]
  (locking conn
    (let [db     ^DB @conn
          report (transact-in-writer!
                   db tx-data tx-meta kind outcome request-shape)
          after  (db/carry-runtime-opts (:db-after report) db)]
      (reset! conn after)
      (assoc report :db-after after))))

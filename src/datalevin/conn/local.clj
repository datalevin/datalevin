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
         (db/cache-disabled? store)
         ;; Keep the nested watchdog when a global timeout is enabled.
         ;; An explicit outer timeout is still enforced by its owner.
         (nil? (l/explicit-transaction-timeout)))))

(defn guarded-request?
  [conn]
  (let [store (.-store ^DB @conn)]
      (when (and (instance? Store store)
                 (l/writing? (.-lmdb ^Store store))
                 (Thread/holdsLock (l/write-txn store))
                 (or (not (db/cache-disabled? store))
                     (some? (l/explicit-transaction-timeout))))
        ;; Compilation stays inside the existing guarded scope. The request's
        ;; structural decision can still be carried into that scope.
        true)))

(defn prepare-classified-blind-tx
  [db tx-data allow-small-unique? check-unique-avs?]
  (db/prepare-classified-blind-request db tx-data
    {:request-shape :blind :allow-small-unique? allow-small-unique?
     :check-unique-avs? check-unique-avs?}))

(defn direct-blind-transact!
  [conn prepared tx-meta]
  (locking conn
    (let [db    ^DB (deref conn)
          store ^Store (.-store db)]
      (when (db/blind-local-tx-valid? db prepared)
        (let [old (db/cache-disabled? store)]
          (db/disable-cache store)
          (try
            (let [kv             (.-lmdb store)
                  prepared-store (volatile! nil)
                  result
                  (l/with-transaction-kv [kv1 kv]
                    (let [store1        ^Store (s/transfer store kv1)
                          stored-max-tx (long (i/max-tx store1))
                          ;; A current DB already carries both allocation maxima.
                          db1
                          ^DB    (cond-> (db/transfer db store1)
                                   (not (== stored-max-tx (long (:max-tx db))))
                                   (assoc :max-eid
                                          (max (long (:max-eid db))
                                               (long (i/init-max-eid store1)))
                                          :max-tx
                                          (max (long (:max-tx db))
                                               stored-max-tx)))
                          fused?        (boolean
                                          (:fuse-unique-inserts? prepared))]
                      (when (and (db/blind-local-tx-valid? db1 prepared)
                                 (or fused?
                                     (db/blind-local-tx-unique-values-absent?
                                       db1 prepared)))
                        (vreset! prepared-store store1)
                        (let [report (db/stamp-prepared-request
                                       db1 prepared tx-meta)]
                          (binding [s/*enforce-blind-unique-inserts?* fused?
                                    c/*ordered-datom-writes?*         true]
                            (db/commit-prepared-tx-data!
                              db1 (:tx-data report) report))
                          report))))]
              (when result
                (let [report    result
                      new-store ^Store (s/transfer
                                         ^Store @prepared-store kv)
                      new-db    (-> (:db-after report)
                                    (db/transfer new-store)
                                    (db/carry-runtime-opts db)
                                    (db/adopt-current-db!))]
                  (reset! conn new-db)
                  (assoc report :db-after @conn))))
            (catch clojure.lang.ExceptionInfo e
              (if (l/blind-unique-collision? e)
                nil
                (throw e)))
            (finally
              (when-not old
                (db/enable-cache (.-store ^DB @conn))))))))))

(defn direct-identity-transact!
  [conn prepared tx-meta]
  (locking conn
    (let [db    ^DB @conn
          store ^Store (.-store db)]
      (when (db/blind-local-tx-valid? db prepared)
        (let [old (db/cache-disabled? store)]
          (db/disable-cache store)
          (try
            (let [kv             (.-lmdb store)
                  prepared-store (volatile! nil)
                  result
                  (l/with-transaction-kv [kv1 kv]
                    (let [store1        ^Store (s/transfer store kv1)
                          stored-max-tx (long (i/max-tx store1))
                          db1
                          ^DB    (cond-> (db/transfer db store1)
                                   (not (== stored-max-tx (long (:max-tx db))))
                                   (assoc
                                     :max-eid
                                     (max (long (:max-eid db))
                                          (long (i/init-max-eid store1)))
                                     :max-tx
                                     (max (long (:max-tx db)) stored-max-tx)))]
                      (when-let [[report upsert? :as result]
                                 (or
                                   (db/stamp-blind-local-identity-tx
                                     db1 prepared tx-meta)
                                   (when-let [report
                                              (db/stamp-blind-local-upsert-tx
                                                db1 prepared tx-meta)]
                                     [report true]))]
                        (vreset! prepared-store store1)
                        (binding [s/*enforce-blind-unique-inserts?* false
                                  c/*ordered-datom-writes?*
                                  (not upsert?)]
                          (db/commit-prepared-tx-data!
                            db1 (:tx-data report) report))
                        result)))]
              (when result
                (let [[report upsert?] result
                      new-store        ^Store (s/transfer
                                                ^Store @prepared-store kv)
                      new-db           (-> (:db-after report)
                                           (db/transfer new-store)
                                           (db/carry-runtime-opts db)
                                           (db/adopt-current-db!))
                      report           (assoc report :db-after new-db)]
                  (reset! conn new-db)
                  [report upsert?])))
            (finally
              (when-not old
                (db/enable-cache (.-store ^DB @conn))))))))))

(defn direct-patch-idoc-transact!
  [conn prepared tx-meta]
  (locking conn
    (let [db    ^DB @conn
          store ^Store (.-store db)]
      (when (and (identical? (:schema (:ctx prepared)) (i/schema (:store db)))
                 (identical? (:opts (:ctx prepared)) (i/opts (:store db))))
        (let [old (db/cache-disabled? store)]
          (db/disable-cache store)
          (try
            (let [kv             (.-lmdb store)
                  prepared-store (volatile! nil)
                  result
                  (l/with-transaction-kv [kv1 kv]
                    (let [store1 ^Store (s/transfer store kv1)
                          db1    ^DB    (db/transfer db store1)]
                      (when-let [report
                                 (db/stamp-prepared-request db1 prepared
                                                            tx-meta)]
                        (vreset! prepared-store store1)
                        (db/commit-prepared-tx-data!
                          db1 (:tx-data report) report)
                        report)))]
              (when result
                (let [report    result
                      new-store ^Store (s/transfer
                                         ^Store @prepared-store kv)
                      new-db    (-> (:db-after report)
                                    (db/transfer new-store)
                                    (db/carry-runtime-opts db)
                                    (db/adopt-current-db!))
                      report    (assoc report :db-after new-db)]
                  (reset! conn new-db)
                  report)))
            (finally
              (when-not old
                (db/enable-cache (.-store ^DB @conn))))))))))

(defn direct-scalar-update!
  "Resolve a scalar plan through the compiler hook and commit in one native writer."
  [conn prepared tx-meta tx-data]
  (locking conn
    (let [db    ^DB (deref conn)
          store ^Store (.-store db)
          old   (db/cache-disabled? store)]
      (db/disable-cache store)
      (try
        (let [kv             (.-lmdb store)
              prepared-store (volatile! nil)
              result
              (l/with-transaction-kv [kv1 kv]
                (let [store1        ^Store (s/transfer store kv1)
                      stored-max-tx (long (i/max-tx store1))
                      ;; Keep both allocation floors current: later blind inserts
                      ;; use the transaction counter to recognize a fresh DB.
                      db1
                      ^DB (cond-> (db/transfer db store1)
                            (not (== stored-max-tx (long (:max-tx db))))
                            (assoc :max-eid
                                   (max (long (:max-eid db))
                                        (long (i/init-max-eid store1)))
                                   :max-tx
                                   (max (long (:max-tx db)) stored-max-tx)))]
                  (when-let [report (db/prepare-local-tx-data
                                      db1 tx-data tx-meta
                                      (System/currentTimeMillis) prepared)]
                    (vreset! prepared-store store1)
                    (db/commit-prepared-tx-data! db1 (:tx-data report) report)
                    report)))]
          (when result
            (let [new-store ^Store (s/transfer ^Store @prepared-store kv)
                  new-db    (-> (:db-after result)
                                (db/transfer new-store)
                                (db/carry-runtime-opts db)
                                (db/adopt-current-db!))]
              (reset! conn new-db)
              (assoc result :db-after @conn))))
        (finally
          (when-not old
            (db/enable-cache (.-store ^DB @conn))))))))

(defn commit-writing-report!
  [db report ordered? path independent-scalar? fused? observe!]
  (let [proof       (::txexec/staged-resolver-trace report)
        staged?     (and proof (txexec/staged-resolver-trace? report))
        report      (if proof (dissoc report ::txexec/staged-resolver-trace) report)
        preparation txcommon/*batch-prepare*
        ;; Add-only native batches already select ordered index passes. Avoid
        ;; forcing eager encoding when the collector can freeze ordinary datoms.
        ordered? (and ordered? (nil? preparation))]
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
        (doseq [datom (:tx-data report)]
          (txcommon/stage-batch-datom! (:db-after report) datom))))
    (if (and preparation
             (not fused?)
             (not s/*enforce-blind-unique-inserts?*)
             (= c/*ordered-datom-writes?* ordered?))
      (db/commit-prepared-tx-data!
        (:db-after report) (:tx-data report) report independent-scalar?)
      (binding [s/*enforce-blind-unique-inserts?* fused?
                c/*ordered-datom-writes?* ordered?]
        (db/commit-prepared-tx-data!
          (:db-after report) (:tx-data report) report independent-scalar?)))
    ;; Publish resolver state only after conditional native inserts succeed.
    (when (and preparation fused?)
      (if (txcommon/retain-pending-index? preparation)
        (doseq [datom (:tx-data report)]
          (txcommon/stage-batch-datom! (:db-after report) datom))
        ;; The eager conditional put also drained preceding frozen writes.
        ;; Subsequent simple requests can read LMDB without rebuilding hashes.
        (txcommon/discard-scalar-pending! preparation)))
    (observe! path)
    (if (identical? (:db-before report) db)
      report
      (assoc report :db-before db))))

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
  [^DB db tx-data tx-meta outcome fuse-unique? request-shape
   identity-upsert? observe!]
  (or (when (and outcome (identical? :blind (:strategy outcome))
                 fuse-unique? (:fuse-unique-inserts? outcome)
                 (not (and identity-upsert?
                           (:identity-upsert-av outcome)))
                 (db/blind-local-tx-valid? db outcome))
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
        outcome
        (or outcome
            (if (identical? kind :blind)
              (prepare-classified-blind-tx
                db tx-data true (not fuse-unique?))
              (db/prepare-compiled-request
                db tx-data {:request-shape request-shape
                            :scalar-admission (when request-shape :owned)}))
            ;; Bind operands at their admitted checkpoint,
            ;; then use the same compiler hook. Implicit-ID and
            ;; correction timing belong to binding, not a second
            ;; execution route.
            (case kind
              :patch
              (when patch-idoc?
                (db/prepare-admitted-request db tx-data {:strategy :patch}))
              nil))
        outcome (db/finish-scalar-admission db tx-data outcome false)]
    (db/seed-request-storage-attributes! db outcome)
    (execute-local-request!
      db tx-data tx-meta outcome fuse-unique? request-shape
      identity-upsert? observe!)))

(defn transact-in-native-txn!
  [conn tx-data tx-meta kind outcome request-shape transact-in-writer!]
  ;; Resolve old values and allocate new IDs after acquiring the writer, just
  ;; as for nested requests. Other forms use the dynamic compiler driver
  ;; inside that transaction, preserving ordered resolution and rollback.
  (locking conn
    (let [before ^DB @conn
          store  ^Store (.-store before)
          old    (db/cache-disabled? store)]
      (db/disable-cache store)
      (try
        (let [kv (.-lmdb store)
              report
              (l/with-transaction-kv [kv1 kv]
                (let [store1   (s/transfer store kv1)
                      database (assoc (db/transfer before store1)
                                      :max-eid
                                      (max (long (:max-eid before))
                                           (long (i/init-max-eid store1)))
                                      :max-tx
                                      (max (long (:max-tx before))
                                           (long (i/max-tx store1))))]
                  (transact-in-writer!
                    database tx-data tx-meta kind outcome request-shape)))
              after
              (-> (:db-after report)
                  (db/transfer (s/transfer (:store (:db-after report)) kv))
                  (db/carry-runtime-opts before)
                  (db/adopt-current-db!))]
          (reset! conn after)
          (assoc report :db-before before :db-after after))
        (finally
          (when-not old
            (db/enable-cache (.-store ^DB @conn))))))))

(defn transact-in-owned-txn!
  [conn tx-data tx-meta kind outcome request-shape transact-in-writer!]
  (locking conn
    (let [db     ^DB @conn
          report (transact-in-writer!
                   db tx-data tx-meta kind outcome request-shape)
          after  (db/carry-runtime-opts (:db-after report) db)]
      (reset! conn after)
      (assoc report :db-after after))))

;;
;; Copyright (c) Huahai Yang. All rights reserved.
;; The use and distribution terms for this software are covered by the
;; Eclipse Public License 2.0 (https://opensource.org/license/epl-2-0)
;; which can be found in the file LICENSE at the root of this distribution.
;; By using this software in any fashion, you are agreeing to be bound by
;; the terms of this license.
;; You must not remove this notice, or any other, from this software.
;;
(ns ^:no-doc datalevin.conn
  "Datalog DB connection"
  (:require
   [datalevin.conn.executor :as executor]
   [datalevin.conn.lifecycle :as lifecycle]
   [datalevin.conn.local :as local]
   [datalevin.conn.transaction :as transaction]
   [datalevin.constants :as c]
   [datalevin.db :as db]
   [datalevin.db.tx.common :as txcommon]
   [datalevin.db.tx.compile :as txcompile]
   [datalevin.db.tx.template :as txtemplate]
   [datalevin.prepare :as prepare]
   [datalevin.prepared :as prepared]
   [datalevin.lmdb :as l]
   [datalevin.storage :as s]
   [datalevin.async :as a]
   [datalevin.remote :as r]
   [datalevin.util :as u :refer [raise]]
   [datalevin.interface :as i]
   [datalevin.kv :as kv]
   [datalevin.tx-group.batch.datalog :as datalog]
   [datalevin.tx-group.compat :as group]
   [datalevin.validate :as vld])
  (:import
   [datalevin.db DB]
   [datalevin.storage Store]
   [datalevin.remote DatalogStore]
   [datalevin.async IAsyncWork IBoundedAsyncWork ICoalescingAsyncWork]
   [org.eclipse.collections.impl.list.mutable FastList]))

(declare close closed? remove-conn shutdown-transact-async-executor!
         shutdown-transact-async-executor-if-idle!)

(defn conn?
  [conn]
  (and (instance? clojure.lang.IDeref conn) (db/db? @conn)))

(defn datalog-kv
  "Return the KV handle backing a Datalog connection or DB."
  [x]
  (let [db    (cond
                (conn? x) @x
                (db/db? x) x
                :else
                (raise "Expected a Datalog connection or DB"
                         {:input x}))
        store (.-store ^DB db)]
    (cond
      (instance? Store store)
      (.-lmdb ^Store store)

      (instance? DatalogStore store)
      (r/datalog-kv store)

      :else
      (raise "Datalog DB does not expose a KV handle"
               {:store store}))))

(deftype ^:private CloseableConn [^clojure.lang.Atom state]
  clojure.lang.IDeref
  (deref [_]
    @state)

  clojure.lang.IAtom2
  (swap [_ f]
    (swap! state f))
  (swap [_ f x]
    (swap! state f x))
  (swap [_ f x y]
    (swap! state f x y))
  (swap [_ f x y args]
    (apply swap! state f x y args))
  (swapVals [_ f]
    (swap-vals! state f))
  (swapVals [_ f x]
    (swap-vals! state f x))
  (swapVals [_ f x y]
    (swap-vals! state f x y))
  (swapVals [_ f x y args]
    (apply swap-vals! state f x y args))
  (compareAndSet [_ oldv newv]
    (compare-and-set! state oldv newv))
  (reset [_ newv]
    (reset! state newv))
  (resetVals [_ newv]
    (reset-vals! state newv))

  clojure.lang.IMeta
  (meta [_]
    (meta state))

  java.io.Closeable
  (close [this]
    (datalevin.conn/close this)))

(defn- conn-state
  [conn]
  (if (instance? CloseableConn conn)
    (.-state ^CloseableConn conn)
    conn))

(defn- wrap-conn
  [state]
  (lifecycle/track-cache-owner! state ::cache-owner)
  (CloseableConn. state))

(defn- alter-conn-meta!
  [conn f & args]
  (apply alter-meta! (conn-state conn) f args))

(defn conn-from-db
  [db]
  {:pre [(db/db? db)]}
  (datalog/attach! db)
  (wrap-conn
   (atom db :meta {:listeners (atom {})
                   :db-listeners (atom {})
                   :runtime-opts (db/runtime-opts db)})))

(defn conn-from-datoms
  ([datoms] (conn-from-db (db/init-db datoms)))
  ([datoms dir] (conn-from-db (db/init-db datoms dir)))
  ([datoms dir schema] (conn-from-db (db/init-db datoms dir schema)))
  ([datoms dir schema opts]
   (conn-from-db (db/init-db datoms dir schema opts))))

(defn create-conn
  ([] (conn-from-db (db/empty-db)))
  ([dir] (conn-from-db (lifecycle/open-db dir nil nil)))
  ([dir schema] (conn-from-db (lifecycle/open-db dir schema nil)))
  ([dir schema opts] (conn-from-db (lifecycle/open-db dir schema opts))))

(defn close
  [conn]
  (when conn
    (let [detached? (volatile! false)]
      (try
        (when-let [listeners (:db-listeners (meta conn))]
          (doseq [[_ stop!] (first (reset-vals! listeners nil))]
            (stop!)))
        (when-not (closed? conn)
          (when-let [store (.-store ^DB @conn)]
            (case (lifecycle/release-shared-local-store! store)
              :detached
              (vreset! detached? true)

              :close
              (do
                (i/close store)
                (when (i/closed? store)
                  (vreset! detached? true))))))
        (finally
          (when (or @detached? (closed? conn))
            ;; Clearing the state releases the current database's cache owner.
            (when (instance? clojure.lang.IAtom conn)
              (reset! conn nil))
            (remove-conn (:dir (meta conn)) conn)
            (when-let [listeners (:listeners (meta conn))]
              (when (instance? clojure.lang.IAtom listeners)
                (reset! listeners {})))
            (alter-conn-meta! conn dissoc :dir :remote-store-opts-cache
                              ::write-templates))
          (shutdown-transact-async-executor-if-idle!)))))
  nil)

(defn closed?
  [conn]
  (or (nil? conn)
      (nil? @conn)
      (i/closed? ^Store (.-store ^DB @conn))))

(defn- active-conn-structural?
  "Cheap transaction-path check that avoids remote cache refreshes.

  `conn?` may call `last-modified` on remote stores to refresh caches, which
  adds an extra round-trip and can stall writes while HA leadership is
  converging. Transaction internals only need to know that the connection
  still derefs to a DB value."
  [conn]
  (and (instance? clojure.lang.IDeref conn)
       (let [db @conn]
         (instance? DB db))))

(defn abort-open-datalog-transaction!
  [store primary]
  (transaction/abort-open-datalog-transaction! store primary))

(defmacro ^:no-doc with-compatibility-transaction
  "Retain the existing transaction implementation for unmigrated callers."
  [[conn orig-conn opts] & body]
  `(transaction/with-compatibility-transaction [~conn ~orig-conn ~opts]
     ~@body))

(defmacro with-transaction
  "Evaluate body within the context of a single new read/write transaction,
  ensuring atomicity of Datalog database operations. Works with synchronous
  `transact!`.

  `conn` is a new identifier of the Datalog database connection with a new
  read/write transaction attached, and `orig-conn` is the original database
  connection.

  `body` should refer to `conn`.

  Synchronous writes through `conn` join the enclosing transaction. Individual
  `transact!` calls do not commit independently; successful completion of the
  outer body commits them together.

  For a remote connection, the body runs on the client. Database calls make
  requests against one server-side write transaction, which remains open until
  the body completes or aborts. The body is not sent to the server for execution.

  In local WAL mode, the outer explicit body is isolated from other queued
  requests, so its abort cannot roll back another caller's writes.

  The binding vector can include an optional opts map. `:timeout-ms` sets a
  timeout for the user body in milliseconds. Nil disables the timeout. A timeout
  interrupts the transaction thread and aborts the transaction when control
  returns to the macro; non-interruptible user code can still run until it
  returns.

  Example:

          (with-transaction [cn conn]
            (let [query  '[:find ?c .
                           :in $ ?e
                           :where [?e :counter ?c]]
                  ^long now (q query @cn 1)]
              (transact! cn [{:db/id 1 :counter (inc now)}])
              (q query @cn 1))) "
  [[conn orig-conn opts] & body]
  `(let [orig-conn# ~orig-conn
         opts# ~opts]
     (if-let [control# (datalog/control orig-conn#)]
       (datalog/with-transaction! control# orig-conn# (fn [~conn] ~@body) opts#)
       (with-compatibility-transaction [~conn orig-conn# opts#] ~@body))))

(defn with
  ([db tx-data] (with db tx-data {} false))
  ([db tx-data tx-meta] (with db tx-data tx-meta false))
  ([db tx-data tx-meta simulated?]
   (db/transact-tx-data (db/->TxReport db db [] {} tx-meta)
                        tx-data simulated?)))

(defn db-with
  [db tx-data]
  (:db-after (with db tx-data)))

(def ^:private with-isolated-tx-cache local/with-isolated-tx-cache)

(defn- direct-local-transact!
  "Resolve and commit a general request under the shared native writer."
  ([conn tx-data tx-meta] (direct-local-transact! conn tx-data tx-meta nil))
  ([conn tx-data tx-meta request-shape]
   (direct-local-transact! conn tx-data tx-meta request-shape nil))
  ([conn tx-data tx-meta request-shape outcome]
   (locking conn
     (let [report
           (with-transaction [tx conn]
             ;; General resolution reads entity state (including CAS).
             ;; Acquiring the writer only during commit lets another
             ;; connection invalidate those reads before they are written.
             ;; This standalone path already owns a fresh writer DB.
             (let [db     ^DB @tx
                   report (db/transact-tx-data
                            (db/->TxReport db db [] {} tx-meta)
                            tx-data false (:max-eid db) request-shape outcome)]
               (reset! tx (db/carry-runtime-opts (:db-after report) db))
               report))
           after @conn]
       (assoc report
              :db-before (db/transfer-report-db (:db-before report) after)
              :db-after after)))))

(def ^:private direct-local-blind-transact! local/direct-blind-transact!)

(def ^:dynamic *local-wal-tx-path-observer* nil)
(def ^:dynamic *local-wal-identity-upsert?* true)
(def ^:dynamic *local-wal-patch-idoc?* true)

(defn- observe-local-wal-tx-path!
  [path]
  (when (fn? *local-wal-tx-path-observer*)
    (*local-wal-tx-path-observer* path)))

(defn- try-direct-local-identity-transact!
  [conn prepared tx-meta]
  (when-let [[report upsert?] (local/direct-identity-transact! conn prepared tx-meta)]
    (observe-local-wal-tx-path! (if upsert? :identity-upsert :blind-insert))
    report))

(defn- try-direct-local-blind-transact!
  [conn prepared tx-meta]
  (or (when-let [report (direct-local-blind-transact! conn prepared tx-meta)]
        (observe-local-wal-tx-path! :blind-insert)
        report)
      (when *local-wal-identity-upsert?*
        (when-let [[report upsert?]
                   (local/direct-identity-transact! conn prepared tx-meta)]
          (observe-local-wal-tx-path! (if upsert?
                                        :identity-upsert
                                        :blind-insert))
          report))))

(declare transact-local-in-native-txn!)

(defn- maybe-direct-local-blind-transact!
  [conn tx-data tx-meta kind]
  (when-let [prepared (local/prepare-classified-blind-tx
                        @conn tx-data false false)]
    (if (#{:mixed :ordered} (:strategy prepared))
      (transact-local-in-native-txn! conn tx-data tx-meta kind prepared)
      (try-direct-local-blind-transact! conn prepared tx-meta))))

(defn- maybe-direct-local-scalar-update!
  [conn tx-data tx-meta]
  (when-let [prepared (db/prepare-admitted-request ^DB @conn tx-data
                                                   {:strategy :scalar})]
    (when-let [report (local/direct-scalar-update!
                        conn prepared tx-meta tx-data)]
      (observe-local-wal-tx-path! :scalar-update)
      report)))

(defn- maybe-direct-local-wal-transact!
  [conn tx-data tx-meta kind]
  (case kind
    (:scalar :scalar-operations :scalar-aliases)
    (maybe-direct-local-scalar-update! conn tx-data tx-meta)
    :patch
    (when *local-wal-patch-idoc?*
      (when-let [prepared (db/prepare-admitted-request @conn tx-data
                                                       {:strategy :patch})]
        (when-let [report (local/direct-patch-idoc-transact!
                            conn prepared tx-meta)]
          (observe-local-wal-tx-path! :patch-idoc)
          report)))
    :blind
    (when-let [prepared (local/prepare-classified-blind-tx @conn tx-data true false)]
      (cond
        (#{:mixed :ordered} (:strategy prepared))
        (transact-local-in-native-txn! conn tx-data tx-meta kind prepared)

        (and *local-wal-identity-upsert?* (:identity-upsert-av prepared))
        (try-direct-local-identity-transact! conn prepared tx-meta)

        :else
        (try-direct-local-blind-transact! conn prepared tx-meta)))
    nil))

(defn- single-identity-entity?
  "Cheap gate for the single-entity identity-upsert specialization: exactly one
   map entity naming a unique-identity attribute. Avoids blind preparation on
   the common write shapes that cannot use the specialization."
  [^DB db tx-data]
  (let [entities (seq tx-data)
        entity   (first entities)]
    (and entities
         (nil? (next entities))
         (map? entity)
         (boolean (some #(db/-is-attr? db % :db.unique/identity)
                        (keys entity))))))

(defn- maybe-direct-local-identity-transact!
  "Try the simple single-entity identity-upsert fast path for a store that is
   not on the WAL direct path. Returns the transaction report, or nil so the
   caller can continue with general resolution."
  [conn tx-data tx-meta]
  (when (and *local-wal-identity-upsert?*
             (single-identity-entity? @conn tx-data))
    (when-let [prepared (local/prepare-classified-blind-tx @conn tx-data true false)]
      (when (:identity-upsert-av prepared)
        (when-let [[report upsert?]
                   (local/direct-identity-transact! conn prepared tx-meta)]
          (observe-local-wal-tx-path!
            (if upsert? :identity-upsert :blind-insert))
          report)))))

(defn- prepared-local-wal-transact!
  [conn tx-data tx-meta request-shape]
  (let [report (direct-local-transact! conn tx-data tx-meta request-shape)]
    (observe-local-wal-tx-path! :general)
    report))

(defn- transact-direct-declined-family!
  [conn tx-data tx-meta decision wal?]
  (let [shape (:request-shape decision)]
    (if (identical? :blind shape)
      (let [database @conn
            identity-only? (and (not wal?) *local-wal-identity-upsert?*
                                (single-identity-entity? database tx-data))
            prepared (db/finish-blind-admission
                       database tx-data decision (or wal? identity-only?) false)]
        (or (case (:strategy prepared)
              :ordered
              (if identity-only?
                (direct-local-transact! conn tx-data tx-meta shape prepared)
                (transact-local-in-native-txn! conn tx-data tx-meta shape prepared))

              :blind
              (cond
                (and *local-wal-identity-upsert?* (:identity-upsert-av prepared))
                (try-direct-local-identity-transact! conn prepared tx-meta)

                (not identity-only?)
                (try-direct-local-blind-transact! conn prepared tx-meta))
              nil)
            (let [fallback (if (txcompile/family-decline? prepared) prepared decision)
                  report (direct-local-transact! conn tx-data tx-meta shape fallback)]
              (when wal? (observe-local-wal-tx-path! :general))
              report)))
      (transact-local-in-native-txn! conn tx-data tx-meta shape decision))))

(defn- standalone-remote-transaction?
  [conn]
  (let [store (.-store ^DB @conn)]
    (and (instance? DatalogStore store) (not (l/writing? store)))))

(defn- direct-remote-transact!
  [conn tx-data tx-meta]
  (locking conn
    (assert (active-conn-structural? conn))
    (let [db     ^DB @conn
          report (with-isolated-tx-cache db tx-data tx-meta false)
          after  (db/carry-runtime-opts (:db-after report) db)]
      (reset! conn after)
      (assoc report :db-after after))))

;; Expose the blind writer entry point to the focused connection regressions.
#_{:clj-kondo/ignore [:unused-private-var]}
(defn- commit-blind-insert!
  [db prepared tx-meta fuse-unique?]
  (local/commit-blind-insert! db prepared tx-meta fuse-unique?
                             observe-local-wal-tx-path!))

(defn- ^:redef transact-local-in-write-txn!
  "Execute one request through its compiler-selected or caller-bound plan."
  ([db tx-data tx-meta]
   (transact-local-in-write-txn! db tx-data tx-meta nil nil))
  ([db tx-data tx-meta kind]
   (transact-local-in-write-txn! db tx-data tx-meta kind nil))
  ([db tx-data tx-meta kind outcome]
   (transact-local-in-write-txn!
     db tx-data tx-meta kind outcome
     (when-not (identical? :general kind) kind)))
  ([db tx-data tx-meta kind outcome request-shape]
   (local/transact-in-write-txn!
     db tx-data tx-meta kind outcome request-shape *local-wal-identity-upsert?*
     *local-wal-patch-idoc?* observe-local-wal-tx-path!)))

(def ^:private local-owned-compile-eligible? local/owned-compile-eligible?)
(def ^:private guarded-local-request? local/guarded-request?)

(defn- transact-local-in-native-txn!
  ([conn tx-data tx-meta kind outcome]
   (transact-local-in-native-txn!
     conn tx-data tx-meta kind outcome
     (when-not (identical? :general kind) kind)))
  ([conn tx-data tx-meta kind outcome request-shape]
   (local/transact-in-native-txn!
     conn tx-data tx-meta kind outcome request-shape #'transact-local-in-write-txn!)))

(defn- transact-local-in-owned-txn!
  ([conn tx-data tx-meta kind outcome]
   (transact-local-in-owned-txn!
     conn tx-data tx-meta kind outcome
     (when-not (identical? :general kind) kind)))
  ([conn tx-data tx-meta kind outcome request-shape]
   (local/transact-in-owned-txn!
     conn tx-data tx-meta kind outcome request-shape #'transact-local-in-write-txn!)))

(defn- -transact!
  ([conn tx-data tx-meta] (-transact! conn tx-data tx-meta nil nil nil))
  ([conn tx-data tx-meta kind]
   (-transact! conn tx-data tx-meta kind nil))
  ([conn tx-data tx-meta kind outcome]
   (-transact! conn tx-data tx-meta kind outcome
               (when-not (identical? :general kind) kind)))
  ([conn tx-data tx-meta kind outcome request-shape]
   ;; A nil kind leaves binding to the owned compiler hook. Standalone direct
   ;; paths retain their caller admission and native commit policies.
   (let [request-shape (or request-shape
                           (when-not outcome
                             (txcompile/stable-request-shape tx-data)))
         kind          (when-not outcome (or kind request-shape))
         direct?       (local/direct-transact-eligible? conn)
         wal?          (and (not direct?) (local/wal-transact-eligible? conn))
         outcome       (if (or direct? wal?)
                         (db/finish-scalar-admission @conn tx-data outcome :direct)
                         outcome)]
     (cond
       (and (or direct? wal?) (txcompile/family-decline? outcome))
       (transact-direct-declined-family! conn tx-data tx-meta outcome wal?)

       (and (or direct? wal?)
            (identical? :scalar-decline (:outcome outcome)))
       (let [report (direct-local-transact! conn tx-data tx-meta request-shape outcome)]
         (when wal? (observe-local-wal-tx-path! :general))
         report)

       (and outcome (or direct? wal?))
       ;; Keep the existing blind commit policies. A stale plan or a declined
       ;; owner/uniqueness proof retries through the authoritative writer hook.
       (or (when (#{:scalar :scalar-operations :scalar-aliases :scalar-map}
                   (:strategy outcome))
             (when-let [report (local/direct-scalar-update!
                                 conn outcome tx-meta tx-data)]
               (observe-local-wal-tx-path! :scalar-update)
               report))
           (when (identical? :blind (:strategy outcome))
             (if (and *local-wal-identity-upsert?*
                      (:identity-upsert-av outcome))
               (try-direct-local-identity-transact! conn outcome tx-meta)
               (try-direct-local-blind-transact! conn outcome tx-meta)))
           (transact-local-in-native-txn!
             conn tx-data tx-meta kind outcome request-shape))

       direct?
       (let [kind (or kind request-shape)]
         (or (case kind
               :blind
               (if (and *local-wal-identity-upsert?*
                        (single-identity-entity? @conn tx-data))
                 (maybe-direct-local-identity-transact! conn tx-data tx-meta)
                 (maybe-direct-local-blind-transact! conn tx-data tx-meta kind))
               (:scalar :scalar-operations :scalar-aliases)
               (maybe-direct-local-scalar-update! conn tx-data tx-meta)
               (:mixed :explicit-additions)
               (transact-local-in-native-txn!
                 conn tx-data tx-meta kind nil request-shape)
               nil)
             (direct-local-transact! conn tx-data tx-meta request-shape)))
       :else
       (if wal?
         (let [kind (or kind request-shape)]
           (or (maybe-direct-local-wal-transact! conn tx-data tx-meta kind)
               (when (#{:mixed :explicit-additions} kind)
                 (transact-local-in-native-txn!
                   conn tx-data tx-meta kind nil request-shape))
               (prepared-local-wal-transact!
                 conn tx-data tx-meta request-shape)))
         (let [store (.-store ^DB @conn)]
           (if (and (instance? Store store)
                    (l/writing? (.-lmdb ^Store store))
                    (Thread/holdsLock (l/write-txn (.-lmdb ^Store store)))
                    ;; Keep the nested watchdog when a global timeout is enabled.
                    ;; An explicit outer timeout is still enforced by its owner.
                    (nil? (l/explicit-transaction-timeout)))
             ;; The owner commits and publishes this request's resulting view.
             (transact-local-in-owned-txn!
               conn tx-data tx-meta kind outcome request-shape)
             (let [report (with-transaction [c conn]
                            (assert (active-conn-structural? c))
                            (let [before ^DB @c
                                  report (if (instance? Store (.-store before))
                                           (transact-local-in-write-txn!
                                             before tx-data tx-meta kind outcome request-shape)
                                           (with before tx-data tx-meta))]
                              (reset! c (db/carry-runtime-opts (:db-after report) before))
                              report))]
               (assoc report :db-after @conn)))))))))

(defn- notify-listeners!
  [conn report]
  (when-not (datalog/defer-listeners! conn report)
    (doseq [[_ callback] (some-> (:listeners (meta conn)) (deref))]
      (callback report))))

(defn- run-transact-now!
  [conn tx-data tx-meta kind outcome request-shape]
  (let [report (-transact! conn tx-data tx-meta kind outcome request-shape)]
    (notify-listeners! conn report)
    report))

(def ^:dynamic *txlog-sync-path-observer* nil)

(defn- observe-txlog-sync-path!
  [path]
  (when (fn? *txlog-sync-path-observer*)
    (*txlog-sync-path-observer* path)))

(defn- embedded-write-group
  [conn]
  (when-not (Thread/holdsLock conn)
    (let [store (.-store ^DB @conn)]
      (when (and (instance? Store store)
                 (not (s/synchronous-secondary-indexing? store)))
        ;; A runner publishes only its owning connection. Connections can share
        ;; the environment while retaining different runtime options.
        (kv/write-group (.-lmdb ^Store store) [:datalog (conn-state conn)])))))

(defn- observe-embedded-path!
  [profile batched?]
  (observe-txlog-sync-path!
   (case profile
     :strict (if batched? :queued-strict :direct-wal-idle-strict)
     :relaxed (if batched? :queued-relaxed :direct-wal-idle-relaxed)
     :extra (if batched? :queued-extra :direct-wal-idle-extra)
     (if batched? :queued-no-wal :direct-no-wal))))

(defn- ensure-group-secondary-safe!
  [store]
  ;; Recheck under the native writer: indexing options can change after queue
  ;; admission. Retry individual requests before any secondary side effects.
  (when (and (> (group/request-count) 1)
             (s/synchronous-secondary-indexing? store))
    (throw (ex-info "Secondary indexing requires individual commits"
                    {:datalevin.tx-group/body-failure true}))))

(defn- transact-embedded-group!
  [g conn tx-data tx-meta kind outcome request-shape]
  (let [lmdb (.-lmdb ^Store (.-store ^DB @conn))
        op   (fn [[tx batched?]]
               (observe-embedded-path! nil batched?)
               (-transact! tx tx-data tx-meta kind outcome request-shape))
        report
        (group/submit!
          g
          (fn [execute]
            (if-not (group/batched?)
              (execute [conn false])
              (locking conn
                (let [before @conn
                      ^objects reports
                      (locking (l/write-txn lmdb)
                        (with-transaction [tx conn]
                          (group/collect! execute)
                          (when (s/synchronous-secondary-indexing?
                                  (.-store ^DB @tx))
                            (group/collect! execute true))
                          (ensure-group-secondary-safe! (.-store ^DB @tx))
                          (:result (db/execute-write-group
                                     tx
                                     #(execute
                                        [% (> (group/request-count) 1)])))))
                      after  @conn
                      store  (.-store ^DB after)]
                  ;; The native writer is closed. Return readable Store views,
                  ;; retaining each request's logical transaction and tempids.
                  (dotimes [idx (alength reports)]
                    (let [report (aget reports idx)]
                      (aset reports idx
                            (assoc report
                                   :db-before
                                   (if (zero? idx)
                                     before
                                     (db/transfer (:db-before report) store))
                                   :db-after after))))
                  reports))))
          op
          (kv/write-batch-delay-nanos lmdb))]
    (notify-listeners! conn report)
    report))

(defn- stamp-compiled-local!
  [control before outcome tx-data tx-meta]
  (when *txlog-sync-path-observer*
    (let [opts (l/read-env-opts (.-lmdb ^Store (:store before)))]
      (observe-embedded-path!
        (:wal-durability-profile opts) (datalog/batched? control))))
  (let [report
        (db/prepare-local-tx-data
          before tx-data tx-meta (System/currentTimeMillis) outcome nil
          {:stage? false :owned-max-eid (:max-eid before)
           :retain-staging? (some? txcommon/*batch-prepare*)})
        independent?
        (db/request-storage-independent? report)
        report
        (if independent? (dissoc report ::db/independent-scalar?) report)]
    ;; Epoch changes can select ordered execution with dependent transitions.
    (local/commit-writing-report!
      before report false :compiled-scalar (boolean independent?) false
      observe-local-wal-tx-path!)))

(defn- transact-compiled-local!
  ([conn tx-data tx-meta outcome]
   (transact-compiled-local! conn tx-data tx-meta outcome (datalog/control conn)))
  ([conn tx-data tx-meta outcome control]
   (let [report
         (if control
           (datalog/run-scalar!
             control conn outcome tx-data tx-meta
             (fn [control before prepared meta]
               (stamp-compiled-local! control before prepared tx-data meta))
             ;; The authoritative hook always resolves or throws in its owned
             ;; scope. It never resubmits a deferred rejection.
             (fn [& _]
               (throw (IllegalStateException.
                        "Compiler request escaped its writer")))
             {:isolated? (:isolated? outcome)})
           (local/direct-scalar-update! conn outcome tx-meta tx-data))
         report (if (::db/independent-scalar? report)
                  (dissoc report ::db/independent-scalar?) report)]
     (notify-listeners! conn report)
     report)))

(defn- automatic-write-registry
  [conn]
  (let [state (conn-state conn)]
    (or (::write-templates (meta state))
        (locking state
          (or (::write-templates (meta state))
              (let [registry (prepared/handle-cache)]
                (alter-meta! state assoc ::write-templates registry)
                registry))))))

(defn- prepare-automatic-request
  [conn forms]
  (let [database @conn]
    ;; Match existing pure caller preparation. Guarded/timed requests retain
    ;; their established writer/watchdog and rejection checkpoints.
    (when (and (instance? Store (:store database))
               (nil? (l/explicit-transaction-timeout))
               (not (guarded-local-request? conn)))
      (when-let [key (txtemplate/automatic-key forms)]
        (when-let [outcome (txtemplate/automatic-plan
                             (automatic-write-registry conn)
                             (prepare/make-prepare-ctx database) forms key)]
          (when db/*tx-compiler-observer*
            (db/*tx-compiler-observer* :prepared outcome))
          outcome)))))

(defn- transact-request!
  ([conn tx-data tx-meta] (transact-request! conn tx-data tx-meta nil))
  ([conn tx-data tx-meta submitted]
   (let [submitted (or submitted (prepare-automatic-request conn tx-data))]
     ;; Remote preparation must run under the server's writer, including when
     ;; callers share a connection. Client-side simulated batching could otherwise
     ;; race transactions submitted by another client between prepare and commit.
     (if (standalone-remote-transaction? conn)
       (let [report (direct-remote-transact! conn tx-data tx-meta)]
         (observe-txlog-sync-path! :direct-remote)
         (notify-listeners! conn report)
         report)
       (let [owned?        (local-owned-compile-eligible? conn)
             request-shape (when-not submitted
                             (txcompile/stable-request-shape tx-data))
             outcome       (or submitted
                               (when-not owned?
                                 (db/prepare-local-compiled-request
                                   @conn tx-data request-shape true)))
             control       (datalog/control conn)
             outcome       (if control
                             (db/finish-scalar-admission @conn tx-data outcome :collected)
                             outcome)
             kind
             (when-not (or outcome
                           (and (not owned?)
                                (guarded-local-request? conn)))
               request-shape)]
         ;; Owned scalar requests retain the enclosing writer's staging and
         ;; failure partition rather than entering the standalone scalar runner.
         (if (and outcome (not owned?)
                  (nil? (l/explicit-transaction-timeout))
                  (#{:scalar :scalar-operations :scalar-aliases :scalar-map}
                    (:strategy outcome)))
           (transact-compiled-local! conn tx-data tx-meta outcome control)
           (if control
             (let [observe!
                   (fn [database]
                     (when *txlog-sync-path-observer*
                       (let [opts (l/read-env-opts
                                    (.-lmdb ^Store (:store database)))]
                         (observe-embedded-path!
                           (:wal-durability-profile opts)
                           (datalog/batched? control)))))
                   opts {:context {:datalog-prepare? true :datalog-fast? true}}
                   report
                   (if (nil? (l/explicit-transaction-timeout))
                     (datalog/transact!
                       control conn
                       (fn [database]
                         (observe! database)
                         (transact-local-in-write-txn!
                           database tx-data tx-meta kind outcome request-shape))
                       opts)
                     (datalog/with-transaction!
                       control conn
                       (fn [tx]
                         (observe! @tx)
                         ;; Preserve the timed runner's nested transaction rules.
                         (if (#{:scalar :scalar-operations :scalar-aliases :scalar-map}
                               (:strategy outcome))
                           (transact-local-in-owned-txn!
                             tx tx-data tx-meta nil outcome request-shape)
                           (-transact! tx tx-data tx-meta kind outcome request-shape)))
                       opts))]
               (notify-listeners! conn report)
               report)
             (if-let [g (embedded-write-group conn)]
               (transact-embedded-group!
                 g conn tx-data tx-meta kind outcome request-shape)
               (do
                 (let [store (.-store ^DB @conn)
                       opts
                       (when (and (instance? Store store)
                                  (not (l/writing? (.-lmdb ^Store store)))
                                  (not (local/holds-store-write-lock?
                                         store)))
                         (l/read-env-opts (.-lmdb ^Store store)))]
                   (observe-embedded-path!
                     (when (:wal? opts)
                       (:wal-durability-profile opts))
                     false))
                 (run-transact-now!
                   conn tx-data tx-meta kind outcome request-shape))))))))))

(defn transact!
  ([conn tx-data] (transact! conn tx-data nil))
  ([conn tx-data tx-meta]
   (if (and datalog/*explicit-body*
            (identical? conn (:connection datalog/*explicit-body*))
            (not= :resolving @(:last-write datalog/*explicit-body*))
            ;; Global watchdogs retain their existing nested transaction scope.
            (nil? (l/explicit-transaction-timeout)))
     (datalog/run-explicit-request! conn tx-data tx-meta transact-request!)
     (transact-request! conn tx-data tx-meta))))

(defn ^:no-doc transact-prepared!
  "Submit pure bound operands through ordinary ownership, timeout, explicit
  transaction, publication and listener paths. Fallback input stays deferred."
  [conn input tx-meta outcome]
  (if (and datalog/*explicit-body*
           (identical? conn (:connection datalog/*explicit-body*))
           (not= :resolving @(:last-write datalog/*explicit-body*))
           (nil? (l/explicit-transaction-timeout)))
    (datalog/run-explicit-request!
      conn input tx-meta #(transact-request! %1 %2 %3 outcome))
    (transact-request! conn input tx-meta outcome)))

(defn ^:no-doc transact-remote-prepared!
  "Use the remote transaction's ordinary report publication and listener path."
  [conn request input tx-meta]
  (let [report (locking conn
                 (assert (active-conn-structural? conn))
                 (let [database ^DB @conn store (:store database)
                       report
                       (db/remote-tx-report
                         (db/->TxReport
                           database (db/transfer database store) [] {} tx-meta)
                         false
                         #(i/tx-data-prepared store request input tx-meta))
                       after
                       (db/carry-runtime-opts (:db-after report) database)]
                   (reset! conn after)
                   (assoc report :db-after after)))]
    (notify-listeners! conn report)
    report))

(defn transact-ack!
  ([conn tx-data] (transact-ack! conn tx-data nil))
  ([conn tx-data tx-meta]
   (if (standalone-remote-transaction? conn)
     (let [report (locking conn
                    (assert (active-conn-structural? conn))
                    (if (seq (some-> (:listeners (meta conn)) deref))
                      (direct-remote-transact! conn tx-data tx-meta)
                      (do (reset! conn (db/transact-ack @conn tx-data))
                          nil)))]
       (observe-txlog-sync-path! :direct-remote)
       (when report (notify-listeners! conn report)))
     ;; Retain local queueing and explicit transaction/watchdog semantics.
     (transact! conn tx-data tx-meta))
   :transacted))

(defn reset-conn!
  ([conn db] (reset-conn! conn db nil))
  ([conn db tx-meta]
   (let [report (db/map->TxReport
                  {:db-before @conn
                   :db-after  db
                   :tx-data   (let [ds (db/-datoms db :eav nil nil nil)]
                                (u/concatv
                                  (mapv #(assoc % :added false) ds)
                                  ds))
                   :tx-meta   tx-meta})]
     (reset! conn db)
     (doseq [[_ callback] (some-> (:listeners (meta conn)) (deref))]
       (callback report))
     db)))

(defn- atom? [a] (instance? clojure.lang.IAtom a))

(defn listen!
  ([conn callback] (listen! conn (rand) callback))
  ([conn key callback]
   {:pre [(conn? conn) (atom? (:listeners (meta conn)))]}
   ;; Registration after an acknowledgement-only transaction begins applies
   ;; to the next transaction, which can fetch a report for this listener.
   (locking conn
     (swap! (:listeners (meta conn)) assoc key callback))
   key))

(defn unlisten!
  [conn key]
  {:pre [(conn? conn) (atom? (:listeners (meta conn)))]}
  (swap! (:listeners (meta conn)) dissoc key))

(defn listen-db!
  ([conn callback] (listen-db! conn (random-uuid) callback))
  ([conn key callback]
   {:pre [(conn? conn) (ifn? callback)]}
   (let [store (.-store ^DB @conn)
         listeners (:db-listeners (meta conn))]
     (when-not (instance? DatalogStore store)
       (raise "Database subscriptions require a remote Datalog connection"
              {:error :notification/remote-required}))
     (when-not (atom? listeners)
       (raise "Connection does not support database subscriptions" {}))
     (let [stop! (r/listen-db store callback)]
       (try
         (let [[before _] (swap-vals!
                           listeners
                           #(if (nil? %)
                              (raise "Connection is closed" {})
                              (assoc % key stop!)))]
           (when-let [previous (get before key)] (previous)))
         (catch Throwable t
           (stop!)
           (throw t))))
     key)))

(defn unlisten-db!
  [conn key]
  (when-let [listeners (:db-listeners (meta conn))]
    (let [[before _] (swap-vals! listeners #(when % (dissoc % key)))]
      (when-let [stop! (get before key)] (stop!))))
  nil)

(defn db
  [conn]
  {:pre [(conn? conn)]}
  @conn)

(defn opts
  [conn]
  (let [store (.-store ^DB @conn)
        opts  (i/opts store)]
    (when (instance? DatalogStore store)
      (alter-conn-meta! conn assoc
                        :remote-store-opts-cache
                        (c/canonicalize-wal-opts opts)))
    opts))

(defn schema
  "Return the schema of Datalog DB"
  [conn]
  {:pre [(conn? conn)]}
  (i/schema ^Store (.-store ^DB @conn)))

(defn schema-snapshot
  "Return the complete schema and its revision from one storage snapshot."
  [conn]
  {:pre [(conn? conn)]}
  (i/schema-snapshot (.-store ^DB (db conn))))

(defn secondary-index-status
  [conn]
  {:pre [(conn? conn)]}
  (db/secondary-index-status ^DB @conn))

(defn process-secondary-index-jobs!
  ([conn]
   (process-secondary-index-jobs! conn nil))
  ([conn opts]
   {:pre [(conn? conn)]}
   (db/process-secondary-index-jobs! ^DB @conn opts)))

(defn wait-for-secondary-index
  ([conn]
   (wait-for-secondary-index conn nil))
  ([conn opts]
   {:pre [(conn? conn)]}
   (db/wait-for-secondary-index ^DB @conn opts)))

(defn update-schema
  ([conn schema-update]
   (update-schema conn schema-update nil nil))
  ([conn schema-update del-attrs]
   (update-schema conn schema-update del-attrs nil))
  ([conn schema-update del-attrs rename-map]
   {:pre [(conn? conn)]}
   (vld/validate-schema-update schema-update)
   (let [^DB db       (db conn)
         ^Store store (.-store db)
         result       (i/set-schema store schema-update del-attrs rename-map)]
     ;; A value-type update can re-encode stored datoms without going through
     ;; the normal Datalog transaction cache invalidation path.
     (db/refresh-cache store)
     result)))

(defn update-schema-if-revision
  ([conn revision schema-update]
   (update-schema-if-revision conn revision schema-update nil nil))
  ([conn revision schema-update del-attrs]
   (update-schema-if-revision conn revision schema-update del-attrs nil))
  ([conn revision schema-update del-attrs rename-map]
   {:pre [(conn? conn)]}
   (when-not (and (int? revision) (not (neg? (long revision))))
     (raise "Expected schema revision must be a nonnegative long"
            {:error :schema/validation :revision revision}))
   (vld/validate-schema-update schema-update)
   (let [store  (.-store ^DB (db conn))
         result (i/set-schema
                  store schema-update del-attrs rename-map (long revision))]
     (db/refresh-cache store)
     result)))

(defn index-attr
  [conn attr]
  {:pre [(conn? conn)]}
  (locking conn
    (let [store (.-store ^DB (db conn))
          result (i/index-attr store attr)]
      (db/refresh-cache store)
      result)))

(defonce ^:private connections (atom {}))
(defn- add-conn [dir conn] (swap! connections assoc dir conn))

(defn- remove-conn
  [dir conn]
  (when dir
    (swap! connections
           (fn [m]
             (if (identical? (get m dir) conn)
               (dissoc m dir)
               m))))
  nil)

(defn- new-conn
  [dir schema opts]
  (let [conn (create-conn dir schema opts)]
    (alter-conn-meta! conn assoc :dir dir)
    (add-conn dir conn)
    conn))

(defn ^:no-doc shutdown-transact-async-executor!
  []
  (executor/shutdown!))

(defn ^:no-doc shutdown-transact-async-executor-if-idle!
  []
  (executor/shutdown-if-idle!))

(defn get-conn
  ([dir]
   (get-conn dir nil nil))
  ([dir schema]
   (get-conn dir schema nil))
  ([dir schema opts]
   (if (and (map? opts) (contains? opts :runtime-opts))
     (create-conn dir schema opts)
     (if-let [c (get @connections dir)]
       (if (closed? c) (new-conn dir schema opts) c)
       (new-conn dir schema opts)))))

(defmacro with-conn
  "Evaluate body in the context of an connection to the Datalog database.

  If the database does not exist, this will create it. If it is closed,
  this will open it. However, the connection will be closed in the end of
  this call. If a database needs to be kept open, use `create-conn` and
  hold onto the returned connection. See also [[create-conn]] and [[get-conn]]

  `spec` is a vector of an identifier of new database connection, a path or
  dtlv URI string, a schema map and a option map. The last two are optional.

  Example:

          (with-conn [conn \"my-data-path\"]
            ;; body)

          (with-conn [conn \"my-data-path\" {:likes {:db/cardinality :db.cardinality/many}}]
            ;; body)
  "
  [spec & body]
  `(let [r#      (list ~@(rest spec))
         dir#    (first r#)
         schema# (second r#)
         opts#   (second (rest r#))
         conn#   (get-conn dir# schema# opts#)]
     (try
       (let [~(first spec) conn#] ~@body)
       (finally (close conn#)))))

(declare dl-tx-combine)

(defn ^:no-doc dl-work-key [db-name] (->> db-name hash (str "tx") keyword))
(defn- tx-data-size
  ^long [tx-data]
  (if (instance? java.util.Collection tx-data)
    (.size ^java.util.Collection tx-data)
    (count tx-data)))

(deftype ^:no-doc AsyncDLTx [conn tx-data tx-meta cb]
  IAsyncWork
  (work-key [_] (->> (.-store ^DB @conn) i/db-name dl-work-key))
  ;; Async transact stays at the API layer and delegates execution to transact!.
  (do-work [_]
    (transact! conn tx-data tx-meta))
  (combine [_] dl-tx-combine)
  (callback [_] cb)
  IBoundedAsyncWork
  (batch-weight [_] (tx-data-size tx-data))
  (max-batch-weight [_] c/*datalog-async-batch-max-forms*)
  ICoalescingAsyncWork
  (coalesce-window-ms [_] c/*datalog-async-coalesce-ms*))

(defn- add-combined-tx-data!
  [^FastList out tx-data]
  (if (instance? java.util.Collection tx-data)
    (.addAll out ^java.util.Collection tx-data)
    (doseq [tx tx-data]
      (.add out tx)))
  out)

(defn- dl-tx-combine
  [coll]
  (let [^AsyncDLTx fw (first coll)]
    (if (nil? (next coll))
      fw
      (let [capacity (reduce (fn [^long n ^AsyncDLTx work]
                               (+ n (tx-data-size (.-tx-data work))))
                             0
                             coll)
            ^FastList out (FastList. (int capacity))]
        (doseq [^AsyncDLTx work coll]
          (add-combined-tx-data! out (.-tx-data work)))
        (->AsyncDLTx (.-conn fw)
                     out
                     (.-tx-meta fw)
                     (.-cb fw))))))

(defn transact-async
  ([conn tx-data] (transact-async conn tx-data nil))
  ([conn tx-data tx-meta] (transact-async conn tx-data tx-meta nil))
  ([conn tx-data tx-meta callback]
   (a/exec (executor/get-executor)
           (->AsyncDLTx conn tx-data tx-meta callback))))

(defn transact
  ([conn tx-data] (transact conn tx-data nil))
  ([conn tx-data tx-meta]
   {:pre [(conn? conn)]}
   (let [fut (transact-async conn tx-data tx-meta)]
     @fut
     fut)))

(defn open-kv
  "it's here to access remote ns"
  ([dir]
   (open-kv dir nil))
  ([dir opts]
   (if (u/dtlv-uri? dir)
     (r/open-kv dir opts)
     ((requiring-resolve 'datalevin.tx-group.batch.embedded/attach!)
      (l/open-kv dir opts)))))

(defmacro with-kv
  "Evaluate body with an opened KV database, then close it.

  If the KV database does not exist, this will create it. The KV handle is
  closed at the end of this call. If a KV database needs to be kept open, use
  `open-kv` and hold onto the returned handle. See also [[open-kv]].

  `spec` is a vector of an identifier of the KV handle, a path or dtlv URI
  string, and an optional option map.

  Example:

          (with-kv [db \"my-data-path\"]
            ;; body)

          (with-kv [db \"my-data-path\" {:wal? true}]
            ;; body)
  "
  [spec & body]
  `(let [r#    (list ~@(rest spec))
         dir#  (first r#)
         opts# (second r#)
         db#   (open-kv dir# opts#)]
     (try
       (let [~(first spec) db#] ~@body)
       (finally (i/close-kv db#)))))

(defn clear
  "Close the Datalog database, then clear all data, including schema."
  [conn]
  (let [store (.-store ^DB @conn)
        dir   (i/dir store)]
    ;; Store shutdown waits for in-flight sampling before freeing native state.
    ;; Clearing through the live LMDB handle bypasses that coordination.
    (close conn)
    (when (instance? Store store)
      ;; Clear invalidates every handle to this database, including aliases
      ;; whose references kept the shared store open after closing conn.
      (s/retire-shared-local-store! dir))
    (let [lmdb (open-kv dir)]
      (try
        (doseq [dbi [c/eav c/ave c/giants c/ha-client-ops c/schema c/meta]]
          (i/clear-dbi lmdb dbi))
        (finally
          (db/remove-cache store)
          (i/close-kv lmdb))))))

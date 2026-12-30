;;
;; Copyright (c) Huahai Yang. All rights reserved.
;; The use and distribution terms for this software are covered by the
;; Eclipse Public License 2.0 (https://opensource.org/license/epl-2.0)
;; which can be found in the file LICENSE at the root of this distribution.
;; By using this software in any fashion, you are agreeing to be bound by
;; the terms of this license.
;; You must not remove this notice, or any other, from this software.
;;
(ns ^:no-doc datalevin.command
  "Wire command properties shared by HA admission and server dispatch.

  Every server handler must have an explicit entry in `properties`. Database
  writes require HA admission, commit fencing, and replica protection. Local
  administration is protected on read-only replicas but remains available on
  HA followers (for example, membership changes and retention floor reports).
  Session, store lifecycle, and read commands do not require these write gates.
  Transport replay safety is separate: only read-only commands or writes with
  supported client operation metadata may be resent after an ambiguous
  failure."
  (:require
   [datalevin.constants :as c]))

(def ^:private unguarded
  {:ha-write? false :replica-write? false :read-only? true})

(def ^:private live-read
  ;; Replayable, but the pinned reader cannot freeze files or server state.
  (assoc unguarded :live-state? true))

(def ^:private unguarded-write
  (assoc unguarded :read-only? false))

(def ^:private db-write
  {:ha-write? true :replica-write? true :read-only? false})

(def ^:private client-op-write
  ;; These handlers persist client operation IDs and their results atomically
  ;; with the mutation. Metadata on other commands does not enable
  ;; deduplication.
  (assoc db-write :client-op? true))

(def ^:private local-write
  {:ha-write? false :replica-write? true :read-only? false})

(def ^:private datalog-read (assoc unguarded :db-type c/db-store-datalog))
(def ^:private datalog-write (assoc db-write :db-type c/db-store-datalog))
(def ^:private datalog-local-write
  (assoc local-write :db-type c/db-store-datalog))
(def ^:private datalog-unguarded-write
  (assoc unguarded-write :db-type c/db-store-datalog))
(def ^:private datalog-client-op-write
  (assoc client-op-write :db-type c/db-store-datalog))

(def ^:private kv-write (assoc db-write :db-type c/db-store-kv))
(def ^:private kv-client-op-write
  (assoc client-op-write :db-type c/db-store-kv))

(def ^:private index-open
  ;; The handler first attempts an existing-only open. Creation and legacy
  ;; migration run through write admission before touching persistent state.
  (assoc kv-write :deferred-write? true))

(def ^:private search-read (assoc unguarded :db-type "engine"))
(def ^:private search-write (assoc db-write :db-type "engine"))
(def ^:private vector-read (assoc unguarded :db-type "index"))
(def ^:private vector-write (assoc db-write :db-type "index"))

(def dbi-open-in-transaction
  "A DBI open needs its own native writer, even for an existing DBI."
  {:type     :error-response
   :message  "Open DBIs before starting a write transaction"
   :err-data {:error :dbi/write-transaction-open :retryable? false}})

(def ^:private runtime-managed
  ;; Open/close handlers take the runtime-store write lock themselves. Copy
  ;; holds a narrower read lock only during the snapshot, not file transfer.
  (assoc unguarded :runtime-read-access-exempt? true))

(def ^:private runtime-write
  (assoc runtime-managed :read-only? false))

(def properties
  "Command classifications. Keep entries in server handler-table order so
  additions can be reviewed together. Set :db-type when an HA retry needs
  to open a specific store or index on the target endpoint."
  {:authentication unguarded-write
   ;; Long polling must release the runtime-store lock while it waits.
   :db-changes (assoc runtime-managed :db-type c/db-store-datalog)
   :disconnect unguarded-write
   :set-client-id unguarded-write
   :create-user unguarded-write
   :reset-password unguarded-write
   :drop-user unguarded-write
   :list-users live-read
   :create-role unguarded-write
   :drop-role unguarded-write
   :list-roles live-read
   :create-database unguarded-write
   :close-database runtime-write
   :drop-database (assoc local-write :runtime-read-access-exempt? true)
   :list-databases runtime-managed
   :list-databases-in-use live-read
   :admin-status runtime-managed
   :assign-role unguarded-write
   :withdraw-role unguarded-write
   :list-user-roles live-read
   :grant-permission unguarded-write
   :revoke-permission unguarded-write
   :list-role-permissions live-read
   :list-user-permissions live-read
   :query-system live-read
   :show-clients live-read
   :disconnect-client unguarded-write
   :open runtime-write
   :close unguarded-write
   :closed? datalog-read
   :opts datalog-read
   :assoc-opt datalog-local-write
   :assoc-opts datalog-local-write
   :last-modified datalog-read
   :schema datalog-read
   :schema-snapshot datalog-read
   :rschema datalog-read
   :set-schema datalog-write
   :index-attr datalog-write
   :datalog-register-type datalog-write
   :init-max-eid datalog-read
   :max-tx datalog-read
   :swap-attr db-write
   :del-attr datalog-write
   :rename-attr datalog-write
   :datom-count datalog-read
   :load-datoms datalog-write
   :tx-data datalog-client-op-write
   :db-info datalog-read
   :tx-data+db-info datalog-client-op-write
   :tx-data-prepared datalog-client-op-write
   :tx-data-ack datalog-client-op-write
   :open-read-transaction unguarded-write
   :close-read-transaction unguarded-write
   :open-transact (assoc datalog-write :transaction :open)
   :close-transact (assoc datalog-write :transaction :close)
   ;; Aborts must remain available after demotion to release the transaction.
   :abort-transact (assoc datalog-write :transaction :abort)
   :set-env-flags db-write
   :get-env-flags unguarded
   :sync local-write
   :ha-watermark live-read
   :ha-update-membership! local-write
   :txlog-watermarks live-read
   :open-tx-log live-read
   :open-tx-log-rows live-read
   :open-tx-log-batch (assoc live-read :db-type c/db-store-kv)
   :read-commit-marker live-read
   :verify-commit-marker! live-read
   :force-txlog-sync! local-write
   :force-lmdb-sync! local-write
   :create-snapshot! local-write
   :list-snapshots live-read
   :snapshot-scheduler-state live-read
   :txlog-retention-state live-read
   :gc-txlog-segments! (assoc local-write :runtime-read-access-exempt? true)
   :txlog-update-snapshot-floor! local-write
   :txlog-clear-snapshot-floor! local-write
   :txlog-update-replica-floor! local-write
   :txlog-clear-replica-floor! local-write
   :txlog-pin-backup-floor! local-write
   :txlog-unpin-backup-floor! local-write
   :replica-status live-read
   :fetch datalog-read
   :populated? datalog-read
   :size datalog-read
   :a-size datalog-read
   :e-size datalog-read
   :av-size datalog-read
   :v-size datalog-read
   :head datalog-read
   :tail datalog-read
   :slice datalog-read
   :rslice datalog-read
   :start-sampling datalog-unguarded-write
   :stop-sampling datalog-unguarded-write
   ;; Keep the existing admission policy for explicit analysis.
   :analyze datalog-write
   :e-datoms datalog-read
   :e-first-datom datalog-read
   :av-datoms datalog-read
   :av-first-datom datalog-read
   :av-first-e datalog-read
   :ea-first-datom datalog-read
   :ea-first-v datalog-read
   :v-datoms datalog-read
   :size-filter datalog-read
   :head-filter datalog-read
   :tail-filter datalog-read
   :slice-filter datalog-read
   :rslice-filter datalog-read
   :open-kv runtime-write
   :close-kv unguarded-write
   :closed-kv? unguarded
   :open-dbi kv-write
   :register-type kv-write
   :clear-dbi kv-write
   :drop-dbi kv-write
   :list-dbis unguarded
   :copy runtime-managed
   :stat unguarded
   :kv-read-cache-token unguarded
   :entries unguarded
   :open-transact-kv (assoc kv-write :transaction :open)
   :close-transact-kv (assoc kv-write :transaction :close)
   :abort-transact-kv (assoc kv-write :transaction :abort)
   :transact-kv kv-client-op-write
   :update-kv kv-client-op-write
   :batch-kv unguarded
   :visit-key-range unguarded
   :get-some unguarded
   :range-filter unguarded
   :range-keep unguarded
   :range-some unguarded
   :range-filter-count unguarded
   :visit unguarded
   :list-dbi? unguarded
   :visit-list unguarded
   :list-range-filter unguarded
   :list-range-some unguarded
   :list-range-keep unguarded
   :list-range-filter-count unguarded
   :visit-list-range unguarded
   :q datalog-read
   :pull datalog-read
   :pull-many datalog-read
   :explain datalog-read
   :fulltext-datoms datalog-read
   :new-search-engine index-open
   :add-doc search-write
   :remove-doc search-write
   :clear-docs search-write
   :doc-indexed? search-read
   :doc-count search-read
   :search search-read
   :search-re-index search-write
   :new-vector-index index-open
   :add-vec vector-write
   :remove-vec vector-write
   :persist-vecs vector-write
   ;; Closing a vector index checkpoints it to LMDB.
   :close-vecs vector-write
   :clear-vecs vector-write
   :vecs-info vector-read
   :vec-indexed? vector-read
   :search-vec vector-read
   :vec-re-index vector-write
   :kv-re-index kv-write
   :datalog-re-index datalog-write
   :get-value unguarded
   :get-rank unguarded
   :get-by-rank unguarded
   :sample-kv unguarded
   :get-first unguarded
   :get-first-n unguarded
   :get-range unguarded
   :key-range unguarded
   :key-range-count unguarded
   :key-range-list-count unguarded
   :range-count unguarded
   :get-list unguarded
   :list-count unguarded
   :in-list? unguarded
   :list-range unguarded
   :list-range-count unguarded
   :list-range-first unguarded
   :list-range-first-n unguarded
   :custom-range-page unguarded})

(defn ha-write?
  "Whether a command requires HA write admission and commit guards."
  [type]
  (true? (:ha-write? (properties type))))

(defn replica-write?
  "Whether a command is forbidden on a read-only replica."
  [type]
  (true? (:replica-write? (properties type))))

(defn read-only?
  "Whether a command can be replayed after transport failure without
  deduplication. Unknown commands are not assumed to be safe."
  [type]
  (true? (:read-only? (properties type))))

(defn transaction-control
  "Return :open, :close, or :abort for transaction control commands."
  [type]
  (:transaction (properties type)))

(defn snapshot-read?
  "Exclude live operational state from reads on a leased connection."
  [type]
  (let [props (properties type)]
    (and (true? (:read-only? props))
         (not (:runtime-read-access-exempt? props))
         (not (:live-state? props)))))

(defn supports-client-op?
  "Whether the handler deduplicates writes carrying client operation metadata."
  [type]
  (true? (:client-op? (properties type))))

(defn deferred-write?
  "Whether the handler admits writes only when an existing-only open fails."
  [type]
  (true? (:deferred-write? (properties type))))

(defn db-type
  "Database/index type a retry endpoint must open for this command, if known."
  [type]
  (:db-type (properties type)))

(defn runtime-read-access-exempt?
  "Whether the handler manages its own runtime-store lock."
  [type]
  (true? (:runtime-read-access-exempt? (properties type))))

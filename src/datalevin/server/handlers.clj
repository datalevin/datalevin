;;
;; Copyright (c) Huahai Yang. All rights reserved.
;; The use and distribution terms for this software are covered by the
;; Eclipse Public License 2.0 (https://opensource.org/license/epl-2.0)
;; which can be found in the file LICENSE at the root of this distribution.
;; By using this software in any fashion, you are agreeing to be bound by
;; the terms of this license.
;; You must not remove this notice, or any other, from this software.
;;
(ns ^:no-doc datalevin.server.handlers
  "Server handler dependencies and wire command dispatch."
  (:require
   [datalevin.bits :as b]
   [datalevin.constants :as c]
   [datalevin.db :as db]
   [datalevin.interface :as i]
   [datalevin.kv :as kv]
   [datalevin.server.api :as sapi :refer [write-or-copy-result! write-result!]]
   [datalevin.server.auth :as auth :refer [database-obj view-act]]
   [datalevin.server.connection :as connection]
   [datalevin.server.handlers.admin :as admin]
   [datalevin.server.handlers.common
    :refer [db-alter-permission! db-state dt-store skey-state sys-conn
            with-client-permissions! with-direct-db-transaction-slot
            with-permission! with-privileged-server-options-permission!
            write-complete!]]
   [datalevin.server.handlers.datalog :as dt]
   [datalevin.server.handlers.kv :as kvh :refer [kv-handler]]
   [datalevin.server.handlers.maintenance :as maintenance]
   [datalevin.server.handlers.membership :as membership]
   [datalevin.server.handlers.read
    :refer [ha-runtime-read-state? with-ha-read-floor]]
   [datalevin.server.handlers.transaction :as txn]
   [datalevin.server.notifications :as notifications]
   [datalevin.tx-group.batch.embedded :as embedded]
   [datalevin.util :refer [raise]])
  (:import
   [java.nio.channels SelectionKey]))

(def handler-deps-contract
  "Every callback `datalevin.server` must inject for the wire handlers.
  Validated when the server dependency map is built."
  {:callbacks
   #{:add-store :apply-assoc-opts! :authenticate
     :client-display :clients :copy-options
     :current-runtime-opts :db-dir :db-exists?
     :db-in-use? :db-state :db-store :dbs :detach-client-store!
     :disconnect-client* :disconnect-user :get-client :get-db :get-kv-store
     :get-lock :get-store :halt-run :in-use-dbs :lmdb :new-runtime-db
     :open-server-store :open-write-txn-with-retry
     :remove-client :remove-store :root :acquire-transaction-slot!
     :search-engine
     :store :store->db-name :store-closed?
     :sys-conn
     :update-cached-permission :update-cached-role :update-client :update-db
     :vector-index :with-db-lifecycle-access :with-db-lifecycle-write-access
     :with-db-runtime-store-read-access :with-maintenance-source :write-message
     :with-index-write-admission :write-txn-runner
     :transaction-lock-timeout-ms}})

(defn db-changes
  [deps server skey {:keys [args writing?]}]
  (let [[db-name token timeout-ms] args]
    (when (or (not (string? db-name)) writing?
              (not (or (nil? token) (uuid? token)))
              (not (and (integer? timeout-ms)
                        (<= 0 timeout-ms 1000))))
      (raise "Invalid database notification request"
             {:error :notification/invalid-request}))
    (with-permission!
      deps server skey view-act database-obj
      (auth/db-eid (sys-conn deps server) db-name)
      "Don't have permission to subscribe to the database"
      (fn []
        (when-not ((:get-store deps) server db-name)
          (raise "Notification database is not open"
                 {:error :notification/database-closed :db-name db-name}))
        (let [topic  (or (:notifications (db-state deps server db-name))
                         (:notifications
                          ((:update-db deps) server db-name
                           #(if (:notifications %) %
                                (assoc % :notifications
                                       (notifications/topic))))))
              result (notifications/await-change topic token timeout-ms)]
          ;; Permissions may have changed while this connection was waiting.
          (with-permission!
            deps server skey view-act database-obj
            (auth/db-eid (sys-conn deps server) db-name)
            "Don't have permission to subscribe to the database"
            (fn []
              (when-not ((:get-store deps) server db-name)
                (raise "Notification database is not open"
                       {:error :notification/database-closed :db-name db-name}))
              (write-result! deps skey (assoc result :db-name db-name)))))))))

(defn- with-function-arg
  "Decode the function at wire argument 2 after any permission checks."
  [handler]
  (fn [deps server skey {:keys [args] :as message}]
    (let [decoded (assoc (vec args) 2 (b/deserialize (nth args 2)))]
      (handler deps server skey (assoc message :args decoded)))))

(defn- dt-handler [op & {:keys [copy? direct-write?]}]
  (let [respond! (if copy? write-or-copy-result! write-result!)]
    (fn [deps server skey {:keys [args writing?] :as message}]
      (let [db-name (nth args 0)
            store   (dt-store deps server skey db-name writing?)]
        (with-ha-read-floor deps server db-name writing? message store
          (fn []
            (respond! deps skey
                      (if direct-write?
                        (with-direct-db-transaction-slot
                          deps server db-name writing?
                          #(apply op store (rest args)))
                        (apply op store (rest args))))))))))

(defn- require-db-alter [handler]
  (fn [deps server skey {:keys [args] :as message}]
    (db-alter-permission!
      deps server skey (first args)
      "Don't have permission to alter the database"
      #(handler deps server skey message))))

(defn open
  [deps server skey message]
  ((:open-server-store deps) server skey message c/dl-type))

(defn close
  [deps server skey {:keys [args]}]
  ((:detach-client-store! deps) server skey (nth args 0))
  (write-complete! deps skey))

(defn closed?
  [deps server skey {:keys [args writing?]}]
  (let [db-name (nth args 0)
        res     (if-let [s (dt-store deps server skey db-name writing?)]
                  ((:store-closed? deps) s)
                  true)]
    (write-result! deps skey res)))

(defn assoc-opts
  [deps server skey {:keys [args writing?]}]
  (let [db-name (nth args 0)
        store   (dt-store deps server skey db-name writing?)
        kvs     (nth args 1)]
    (when-not (map? kvs)
      (raise "assoc-opts expects a map of option mutations"
               {:error :server/invalid-request
                :db-name db-name
                :value kvs}))
    (db-alter-permission!
     deps server skey db-name
     "Don't have permission to alter the database"
     (fn []
       (with-privileged-server-options-permission!
         deps server skey (keys kvs)
         (fn []
           (write-result!
            deps
            skey
            (with-direct-db-transaction-slot
              deps server db-name writing?
              (fn []
                ((:apply-assoc-opts! deps)
                 server db-name store writing? kvs))))))))))

(defn assoc-opt
  [deps server skey {:keys [args] :as message}]
  (let [[db-name k v] args]
    (assoc-opts deps server skey (assoc message :args [db-name {k v}]))))

(defn- query-handler [handler]
  (fn [deps server skey {:keys [args writing?] :as message}]
    (let [db-name (nth args 0)
          store   (dt-store deps server skey db-name writing?)]
      (with-ha-read-floor deps server db-name writing? message store
        #(handler deps server skey message)))))

(def q (query-handler sapi/q))
(def pull (query-handler sapi/pull))
(def pull-many (query-handler sapi/pull-many))
(def explain (query-handler sapi/explain))
(def fulltext-datoms (query-handler sapi/fulltext-datoms))

(defn new-search-engine
  "Open the store's shared engine for this session. A session that is gone
  must reconnect first: the engine would be recorded for nobody, and every
  later call would ask for it to be reopened again."
  [deps server ^SelectionKey skey message]
  (with-client-permissions!
    deps server skey
    (fn [_]
      (sapi/new-search-engine deps server skey (:client-id @(skey-state skey))
                       message))))

(def add-doc (sapi/index-handler :search-engine i/add-doc))
(def remove-doc (sapi/index-handler :search-engine i/remove-doc))
(def clear-docs (sapi/index-handler :search-engine i/clear-docs))
(def doc-indexed? (sapi/index-handler :search-engine i/doc-indexed?))
(def doc-count (sapi/index-handler :search-engine i/doc-count))
(def search (sapi/index-handler :search-engine i/search))

(defn- re-index-handler [handler]
  (fn [deps server skey {:keys [args writing?] :as message}]
    (with-direct-db-transaction-slot
      deps server (first args) writing? #(handler deps server skey message))))

(def search-re-index (re-index-handler sapi/search-re-index))

(defn new-vector-index
  "Open the store's shared index for this session, which must still exist.
  See `new-search-engine`."
  [deps server ^SelectionKey skey message]
  (with-client-permissions!
    deps server skey
    (fn [_]
      (sapi/new-vector-index deps server skey (:client-id @(skey-state skey))
                       message))))

(def add-vec (sapi/index-handler :vector-index i/add-vec))
(def remove-vec (sapi/index-handler :vector-index i/remove-vec))
(def persist-vecs (sapi/index-handler :vector-index i/persist-vecs))
(def close-vecs (sapi/index-handler :vector-index i/close-vecs))
(def clear-vecs (sapi/index-handler :vector-index i/clear-vecs))
(def vec-indexed? (sapi/index-handler :vector-index i/vec-indexed?))
(def vecs-info (sapi/index-handler :vector-index i/vecs-info))
(def search-vec (sapi/index-handler :vector-index i/search-vec))
(def vec-re-index (re-index-handler sapi/vec-re-index))
(def kv-re-index (re-index-handler sapi/kv-re-index))

(defn datalog-re-index
  [deps server skey {:keys [args writing?] :as _message}]
  (let [db-name (nth args 0)]
    (with-direct-db-transaction-slot
      deps server db-name writing?
      (fn []
        ;; Re-index closes/drains the old environment before opening the new
        ;; one. Its temporary local connection must not install an embedded
        ;; collector: server-write-control attaches the replacement with the
        ;; server semaphore and publication hooks on its first write.
        (binding [embedded/*defer-attachment?* true]
          (sapi/datalog-re-index deps server skey {:args args}))))))

(defn- acknowledge-legacy-sampling
  ;; Older clients may send :stop-sampling after the store has closed.
  [deps _server skey _message]
  (write-result! deps skey nil))

(def ^:private base-handler-map
  {:authentication admin/authentication
   :db-changes db-changes
   :disconnect admin/disconnect
   :set-client-id admin/set-client-id
   :create-user admin/create-user
   :reset-password admin/reset-password
   :drop-user admin/drop-user
   :list-users admin/list-users
   :create-role admin/create-role
   :drop-role admin/drop-role
   :list-roles admin/list-roles
   :create-database admin/create-database
   :close-database admin/close-database
   :drop-database admin/drop-database
   :list-databases admin/list-databases
   :list-databases-in-use admin/list-databases-in-use
   :admin-status admin/admin-status
   :assign-role admin/assign-role
   :withdraw-role admin/withdraw-role
   :list-user-roles admin/list-user-roles
   :grant-permission admin/grant-permission
   :revoke-permission admin/revoke-permission
   :list-role-permissions admin/list-role-permissions
   :list-user-permissions admin/list-user-permissions
   :query-system admin/query-system
   :show-clients admin/show-clients
   :disconnect-client admin/disconnect-client
   :open open
   :close close
   :closed? closed?
   :opts (dt-handler i/opts)
   :assoc-opt assoc-opt
   :assoc-opts assoc-opts
   :last-modified (dt-handler i/last-modified)
   :schema (dt-handler i/schema)
   :schema-snapshot (dt-handler i/schema-snapshot)
   :rschema (dt-handler i/rschema)
   :set-schema dt/set-schema
   :index-attr dt/index-attr
   :datalog-register-type kvh/register-type
   :init-max-eid (dt-handler i/init-max-eid)
   :max-tx (dt-handler i/max-tx)
   :swap-attr
   (require-db-alter (with-function-arg
                       (dt-handler i/swap-attr :direct-write? true)))
   :del-attr (require-db-alter (dt-handler i/del-attr :direct-write? true))
   :rename-attr
   (require-db-alter (dt-handler i/rename-attr :direct-write? true))
   :datom-count (dt-handler i/datom-count)
   :load-datoms dt/load-datoms
   :tx-data dt/tx-data
   :db-info dt/db-info
   :tx-data+db-info dt/tx-data+db-info
   :tx-data-prepared dt/tx-data-prepared
   :tx-data-ack dt/tx-data-ack
   :open-read-transaction txn/open-read-transaction
   :close-read-transaction txn/missing-read-transaction
   :open-transact txn/open-transact
   :close-transact txn/close-transact
   :abort-transact txn/abort-transact
   :set-env-flags
   (require-db-alter (kv-handler i/set-env-flags :direct-write? true))
   :get-env-flags (kv-handler i/get-env-flags)
   :sync kvh/sync
   :ha-watermark maintenance/ha-watermark
   :ha-update-membership! membership/ha-update-membership!
   :txlog-watermarks (kv-handler kv/txlog-watermarks)
   :open-tx-log (kv-handler kv/open-tx-log)
   :open-tx-log-rows (kv-handler kv/open-tx-log-rows)
   :open-tx-log-batch (kv-handler kv/open-tx-log-batch)
   :read-commit-marker (kv-handler kv/read-commit-marker)
   :verify-commit-marker! (kv-handler kv/verify-commit-marker!)
   :force-txlog-sync! maintenance/force-txlog-sync!
   :force-lmdb-sync! maintenance/force-lmdb-sync!
   :create-snapshot! maintenance/create-snapshot!
   :list-snapshots (kv-handler kv/list-snapshots)
   :snapshot-scheduler-state (kv-handler kv/snapshot-scheduler-state)
   :txlog-retention-state (kv-handler kv/txlog-retention-state)
   :gc-txlog-segments! maintenance/gc-txlog-segments!
   :txlog-update-snapshot-floor! maintenance/txlog-update-snapshot-floor!
   :txlog-clear-snapshot-floor! maintenance/txlog-clear-snapshot-floor!
   :txlog-update-replica-floor! maintenance/txlog-update-replica-floor!
   :txlog-clear-replica-floor! maintenance/txlog-clear-replica-floor!
   :txlog-pin-backup-floor! maintenance/txlog-pin-backup-floor!
   :txlog-unpin-backup-floor! maintenance/txlog-unpin-backup-floor!
   :replica-status admin/replica-status
   :fetch (dt-handler i/fetch)
   :populated? (dt-handler i/populated?)
   :size (dt-handler i/size)
   :a-size (dt-handler i/a-size)
   :e-size (dt-handler i/e-size)
   :av-size (dt-handler i/av-size)
   :v-size (dt-handler i/v-size)
   :head (dt-handler i/head)
   :tail (dt-handler i/tail)
   :slice (dt-handler i/slice :copy? true)
   :rslice (dt-handler i/rslice :copy? true)
   :start-sampling acknowledge-legacy-sampling
   :stop-sampling acknowledge-legacy-sampling
   :analyze (dt-handler db/analyze-store :direct-write? true)
   :e-datoms (dt-handler i/e-datoms :copy? true)
   :e-first-datom (dt-handler i/e-first-datom)
   :av-datoms (dt-handler i/av-datoms :copy? true)
   :av-first-datom (dt-handler i/av-first-datom)
   :av-first-e (dt-handler i/av-first-e)
   :ea-first-datom (dt-handler i/ea-first-datom)
   :ea-first-v (dt-handler i/ea-first-v)
   :v-datoms (dt-handler i/v-datoms :copy? true)
   :size-filter (with-function-arg (dt-handler i/size-filter))
   :head-filter (with-function-arg (dt-handler i/head-filter))
   :tail-filter (with-function-arg (dt-handler i/tail-filter))
   :slice-filter (with-function-arg (dt-handler i/slice-filter :copy? true))
   :rslice-filter (with-function-arg (dt-handler i/rslice-filter :copy? true))
   :open-kv kvh/open-kv
   :close-kv close
   :closed-kv? (kv-handler i/closed-kv?)
   :open-dbi kvh/open-dbi
   :register-type kvh/register-type
   :clear-dbi (require-db-alter kvh/clear-dbi)
   :drop-dbi (require-db-alter kvh/drop-dbi)
   :copy kvh/copy
   :open-transact-kv txn/open-transact-kv
   :close-transact-kv txn/close-transact-kv
   :abort-transact-kv txn/abort-transact-kv
   :transact-kv kvh/transact-kv
   :update-kv kvh/update-kv
   :q q
   :pull pull
   :pull-many pull-many
   :explain explain
   :fulltext-datoms fulltext-datoms
   :new-search-engine new-search-engine
   :add-doc add-doc
   :remove-doc remove-doc
   :clear-docs clear-docs
   :search-re-index search-re-index
   :new-vector-index new-vector-index
   :add-vec add-vec
   :remove-vec remove-vec
   :persist-vecs persist-vecs
   :close-vecs close-vecs
   :clear-vecs clear-vecs
   :vec-re-index vec-re-index
   :kv-re-index kv-re-index
   :datalog-re-index datalog-re-index})

(def ^:private kv-read-handlers
  {:list-dbis kvh/list-dbis
   :stat kvh/stat
   :kv-read-cache-token kvh/kv-read-cache-token
   :entries (kv-handler i/entries)
   :batch-kv kvh/batch-kv
   :visit-key-range (with-function-arg (kv-handler i/visit-key-range))
   :get-some (with-function-arg (kv-handler i/get-some))
   :range-filter (with-function-arg (kv-handler i/range-filter :copy? true))
   :range-keep (with-function-arg (kv-handler i/range-keep :copy? true))
   :range-some (with-function-arg (kv-handler i/range-some))
   :range-filter-count (with-function-arg (kv-handler i/range-filter-count))
   :visit (with-function-arg (kv-handler i/visit))
   :visit-list (with-function-arg (kv-handler i/visit-list))
   :list-range-filter
   (with-function-arg (kv-handler i/list-range-filter :copy? true))
   :list-range-some (with-function-arg (kv-handler i/list-range-some))
   :list-range-keep
   (with-function-arg (kv-handler i/list-range-keep :copy? true))
   :list-range-filter-count
   (with-function-arg (kv-handler i/list-range-filter-count))
   :visit-list-range (with-function-arg (kv-handler i/visit-list-range))
   :doc-indexed? doc-indexed?
   :doc-count doc-count
   :search search
   :vecs-info vecs-info
   :vec-indexed? vec-indexed?
   :search-vec search-vec})

(defn- guard-kv-read [handler]
  ;; Replication probes, log transfers and maintenance remain available on
  ;; followers. Only application data reads need leader admission.
  (fn [deps server skey {:keys [args writing?] :as message}]
    (let [name (first args)]
      (if (and (not writing?)
               (nil? connection/*read-db*)
               (:db-state deps)
               (ha-runtime-read-state? (db-state deps server name)))
        ;; Admit against the runtime store. The handler checks the session's
        ;; KV or index handle and requests the matching reopen if needed.
        (with-ha-read-floor deps server name false message
          ((:get-store deps) server name)
          #(handler deps server skey message))
        (handler deps server skey message)))))

(def handler-map
  (let [reads (reduce-kv (fn [m op impl]
                           (assoc m op (kvh/kv-read-handler op impl)))
                         kv-read-handlers kvh/kv-ops)]
    (reduce-kv (fn [m op handler] (assoc m op (guard-kv-read handler)))
               base-handler-map reads)))

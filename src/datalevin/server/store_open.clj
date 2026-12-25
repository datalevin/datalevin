;;
;; Copyright (c) Huahai Yang. All rights reserved.
;; The use and distribution terms for this software are covered by the
;; Eclipse Public License 2.0 (https://opensource.org/license/epl-2-0)
;; which can be found in the file LICENSE at the root of this distribution.
;; By using this software in any fashion, you are agreeing to be bound by
;; the terms of this license.
;; You must not remove this notice, or any other, from this software.
;;
(ns ^:no-doc datalevin.server.store-open
  "Restore, reuse and open server stores under database lifecycle locks."
  (:require
   [clojure.string :as s]
   [datalevin.constants :as c]
   [datalevin.core :as d]
   [datalevin.ha :as dha]
   [datalevin.interface :as i]
   [datalevin.kv :as kv]
   [datalevin.lmdb :as l]
   [datalevin.replica :as replica]
   [datalevin.server.auth :as auth]
   [datalevin.server.connection :as connection]
   [datalevin.server.resources :as resources]
   [datalevin.storage :as st]
   [datalevin.storage.options :as store-opts]
   [datalevin.storage.schema :as store-schema]
   [datalevin.tx-state.protocol :as lease]
   [datalevin.util :as u :refer [raise]])
  (:import
   [datalevin.db DB]
   [datalevin.interface ILMDB IStore]
   [datalevin.storage Store]))

(defn close-store
  [store]
  (cond
    (instance? IStore store) (i/close store)
    (instance? ILMDB store)  (i/close-kv store)
    :else                    (raise "Unknown store" {})))

(defn open-owned-store [dir schema opts]
  (binding [lease/*exclusive-native-open?* true] (st/open dir schema opts)))

(defn open-owned-kv [dir opts]
  (binding [lease/*exclusive-native-open?* true] (l/open-kv dir opts)))

(defn ensure-ha-client-op-dbi-open!
  [lmdb]
  (try
    (i/get-dbi lmdb c/ha-client-ops false)
    (catch Exception _
      (i/open-dbi lmdb c/ha-client-ops)))
  lmdb)

(defn usable-store
  [store]
  (when-not
    (try
      (cond
        (nil? store) true
        (instance? IStore store) (i/closed? store)
        (instance? ILMDB store) (i/closed-kv? store)
        :else true)
      (catch Throwable _
        true))
    store))

(defn runtime-db-store
  [dt-db]
  (when (instance? DB dt-db)
    (usable-store (.-store ^DB dt-db))))

(defn db-dir
  "translate from db-name to server db path"
  [root db-name]
  (str root u/+separator+ (u/hexify-string db-name)))

(defn store-closed?
  [store]
  (cond
    (nil? store)             true
    (instance? IStore store) (i/closed? store)
    (instance? ILMDB store)  (i/closed-kv? store)
    :else                    (raise "Unknown store type" {})))

(defn open-store
  [root db-name dbis datalog?]
  (let [dir (db-dir root db-name)]
    (if datalog?
      (do
        (dha/recover-ha-local-store-dir-if-needed! dir)
        (open-owned-store dir nil nil))
      (resources/with-acquired
        (fn [own!]
          (let [lmdb (own! (open-owned-kv dir {}) i/close-kv)]
            (ensure-ha-client-op-dbi-open! lmdb)
            (doseq [dbi dbis :when (i/dbi-opts lmdb dbi)]
              (i/get-dbi lmdb dbi false))
            lmdb))))))

(defn- cleared-store? [^Store store]
  (let [lmdb (kv/raw-lmdb (.-lmdb store))]
    (and (nil? (i/get-value lmdb c/meta :last-modified :attr :long))
         (empty? (i/get-range lmdb c/schema [:all] :attr :data)))))

(defn- reusable-open-store
  [store schema opts]
  (cond
    (instance? Store store)
    (when-not (i/closed? store)
      (if (cleared-store? store)
        ;; `conn/clear` can wipe DBIs via a raw KV handle while the server
        ;; still holds an open Datalog Store. Reopen from disk so runtime
        ;; schema/meta state matches the cleared LMDB contents.
        (let [env-dir (i/dir store)]
          (close-store store)
          (dha/recover-ha-local-store-dir-if-needed! env-dir)
          (open-owned-store env-dir schema opts))
        (do
          ;; Preserve the legacy remote open-with-schema behavior for plain
          ;; stores, but never synthesize follower-local schema rows on HA
          ;; databases.
          (when (and schema
                     (nil? (:ha-mode (i/opts store))))
            (i/set-schema store schema))
          store)))

    (some? store)
    (when-not (i/closed-kv? store)
      (ensure-ha-client-op-dbi-open! store)
      store)

    :else
    nil))

(defn- effective-db-type
  [sys-conn db-name requested-db-type]
  (or (some-> (auth/pull-db sys-conn db-name)
              :database/type)
      requested-db-type))

(defn- activate-runtime-on-open?
  [requested-db-type actual-db-type]
  (not (and (= requested-db-type c/kv-type)
            (= actual-db-type c/dl-type))))

(defn- reusable-store-for-db-type
  [store schema opts db-type]
  (case db-type
    :datalog
    (when (instance? Store store)
      (reusable-open-store store schema opts))

    (reusable-open-store store schema opts)))

(defn- multiple-lmdb-open-error?
  [e]
  (s/includes? (or (ex-message e) "")
               "Please do not open multiple LMDB connections"))

(defn- await-reusable-store
  [get-store server db-name schema opts db-type]
  (loop [attempts 40]
    (if-let [store (some-> (get-store server db-name)
                           (reusable-store-for-db-type schema opts db-type))]
      store
      (when (pos? attempts)
        (Thread/sleep (long 25))
        (recur (dec attempts))))))

(defn- reopen-store-options!
  [{:keys [sys-conn get-store apply-assoc-opts!]} server db-name
   permissions store opts]
  (let [visible-opts (fn [opts]
                       (cond-> (-> opts store-opts/store-visible-opts
                                   c/canonicalize-wal-opts)
                         (map? (:ha-control-plane opts))
                         (update :ha-control-plane dissoc :local-peer-id
                                 :raft-dir)))
        current      (visible-opts (i/opts store))
        mutations    (into {}
                           (remove (fn [[k v]]
                                     (and (contains? current k)
                                          (= (get current k) v))))
                           ;; The client adds :db-name to every non-nil option
                           ;; map, including maps containing only client opts.
                           ;; A cached open must retain the store's identity.
                           (dissoc (visible-opts opts) :db-name))]
    (when (seq mutations)
      (when-not (auth/has-permission?
                  :datalevin.server/alter :datalevin.server/database
                  (auth/db-eid (sys-conn server) db-name)
                  permissions)
        (raise "Don't have permission to alter database options while reopening"
               {:db-name db-name :options (vec (keys mutations))}))
      (apply-assoc-opts! server db-name store false mutations))
    (get-store server db-name)))

(defn check-maintenance-identity!
  [db-name catalog {:keys [expected-db-id expected-db-type existing-only?]
                    :as message}]
  (when (or existing-only? (contains? message :admin-required-capabilities)
            (contains? message :expected-db-id)
            (contains? message :expected-db-type))
    (when-not (:db/id catalog)
      (raise "Maintenance database does not exist"
             {:error :admin/database-not-found :db-name db-name}))
    (when-not (and (integer? expected-db-id)
                   (#{:datalog :key-value} expected-db-type)
                   (= expected-db-id (:db/id catalog))
                   (= expected-db-type (:database/type catalog)))
      (raise "Database identity changed before maintenance"
             {:error :admin/identity-mismatch :db-name db-name
              :expected {:db-id expected-db-id :db-type expected-db-type}
              :actual {:db-id (:db/id catalog)
                       :db-type (:database/type catalog)}}))))

(defn- check-read-only-open-schema! [store requested]
  (let [installed (i/schema store)
        effective (store-schema/prepare-schema-update installed requested)]
    (when (store-schema/schema-update-required? installed effective)
      (raise "Don't have permission to alter the database schema" {}))))

(defn- attach-client-store!
  [{:keys [consensus-ha-opts update-client]} server client-id db-name
   store activate-runtime?]
  (let [datalog? (instance? Store store)
        entry    {:datalog? datalog? :dbis #{}
                  :consensus-ha? (and datalog?
                                      (some? (consensus-ha-opts store)))}]
    (update-client
      server client-id
      #(cond-> (assoc-in % [:stores db-name] entry)
         (and datalog?
              activate-runtime?)
         (update :dt-dbs conj db-name)))))

(defn- reply-open!
  [{:keys [fresh-runtime-db-info]} skey
   {:keys [return-db-info? respond?] :or {respond? true}} store]
  (let [info (when (and return-db-info?
                        (instance? Store store))
               ;; A writer can commit while a new client attaches.
               (d/with-read-transaction [_ (.-lmdb ^Store store)]
                 (let [{:keys [schema revision]} (i/schema-snapshot store)]
                   (assoc (fresh-runtime-db-info store)
                          :opts (i/opts store)
                          :schema schema
                          :schema-revision revision))))]
    (when respond?
      (connection/write-message!
        skey (cond-> {:type :command-complete}
               info (assoc :result info))))
    info))

(defn- shareable-store
  "Return a live store and its session mode if no initialization is needed."
  [{:keys [db-state db-exists? sys-conn]} server db-name requested-type]
  (let [state   (db-state server db-name)
        store   (usable-store (:store state))
        db-type (:database/type (auth/pull-db (sys-conn server) db-name))]
    (when (and store
               (db-exists? server db-name)
               (or (= db-type requested-type)
                   (= requested-type c/kv-type))
               (case db-type
                 :datalog
                 (and (instance? Store store)
                      (or (identical? store (runtime-db-store (:dt-db state)))
                          (and (= requested-type c/kv-type)
                               (nil? (:dt-db state))))
                      (not (u/file-exists
                             (dha/ha-snapshot-install-marker-path
                               (i/dir store))))
                      (not (cleared-store? store)))
                 :key-value
                 (and (not (instance? Store store))
                      (i/dbi-opts store c/ha-client-ops))
                 false))
      [store (activate-runtime-on-open? requested-type db-type)])))

(defn- with-store-open
  "Release shared access before taking the exclusive lock for creation,
  recovery or reconfiguration. An attachment can succeed and return nil."
  [{:keys [db-state with-store-read with-store-swap] :as deps}
   server db-name requested-type attach! open!]
  (let [attached
        (when (and attach!
                   (db-state server db-name))
          (with-store-read server db-name
            (fn []
              (when-let [[store activate?]
                         (shareable-store deps server db-name requested-type)]
                [(attach! store activate?)]))))]
    (if attached
      (first attached)
      (with-store-swap server db-name open!))))

(defn- open-or-reuse
  [get-store server db-name dir schema opts db-type]
  (or (some-> (get-store server db-name)
              (reusable-store-for-db-type schema opts db-type))
      (try
        (case db-type
          :datalog
          (do
            (dha/recover-ha-local-store-dir-if-needed! dir)
            (open-owned-store dir schema opts))
          :key-value
          (ensure-ha-client-op-dbi-open! (open-owned-kv dir opts)))
        (catch Exception e
          (if (multiple-lmdb-open-error? e)
            (or (await-reusable-store get-store server db-name schema opts
                                      db-type)
                (throw e))
            (throw e))))))

(defn- initialize-store!
  [{:keys [db-exists? get-client get-store sys-conn root add-store
           update-client] :as deps}
   server skey {:keys [schema opts existing-only? ha-peer-open?] :as message}
   requested-type {:keys [db-name client-id username permissions guarded?]}]
  (let [existing? (db-exists? server db-name)
        sys-conn  (sys-conn server)]
    (when (and ha-peer-open?
               (not (and existing?
                         (auth/db-eid sys-conn db-name))))
      (raise "HA peer database has not been provisioned"
             {:error :ha/peer-database-not-found :db-name db-name}))
    (when existing-only?
      (when-not (auth/has-permission?
                  :datalevin.server/view :datalevin.server/database
                  (auth/db-eid sys-conn db-name)
                  (:permissions (get-client server client-id)))
        (raise "Don't have permission to open the maintenance database"
               {:error :admin/permission-denied :db-name db-name})))
    (when guarded?
      (check-maintenance-identity! db-name (auth/pull-db sys-conn db-name)
                                   message))
    (let [dir           (db-dir (root server) db-name)
          local-opts    (replica/local-open-opts opts)
          check-schema? (and existing?
                             (some? schema)
                             (not (auth/has-permission?
                                    :datalevin.server/alter
                                    :datalevin.server/database
                                    (auth/db-eid sys-conn db-name)
                                    (:permissions
                                      (get-client server client-id)))))
          open-schema   (when-not check-schema? schema)
          bootstrap     (when (and (replica/enabled? opts)
                                   (not existing?))
                          (replica/bootstrap-copy-if-needed! db-name dir opts))
          runtime-opts  (cond-> opts
                          bootstrap (assoc :replica/bootstrap-meta bootstrap))
          db-type       (effective-db-type sys-conn db-name requested-type)]
      (when (and (= requested-type c/dl-type)
                 (not= db-type c/dl-type))
        (raise "Datalog open requires a Datalog database"
               {:error :db/type-mismatch :db-name db-name
                :expected c/dl-type :actual db-type}))
      (let [activate? (activate-runtime-on-open? requested-type db-type)
            store     (open-or-reuse get-store server db-name dir open-schema
                                     local-opts db-type)
            store     (if (and (= requested-type c/dl-type)
                               (instance? Store store)
                               (identical? store (get-store server db-name)))
                        (reopen-store-options! deps server db-name permissions
                                               store local-opts)
                        store)
            store     (try
                        (when (and check-schema?
                                   (instance? Store store))
                          (check-read-only-open-schema! store schema))
                        (add-store server db-name store activate? runtime-opts)
                        (catch Throwable t
                          (when (and (some? store)
                                     (not (store-closed? store)))
                            (close-store store))
                          (throw t)))]
        (when guarded?
          (check-maintenance-identity! db-name (auth/pull-db sys-conn db-name)
                                       message))
        (attach-client-store! deps server client-id db-name store activate?)
        (when-not existing?
          (auth/transact-new-db sys-conn username db-type db-name)
          (update-client server client-id
                         #(assoc % :permissions
                                 (auth/user-permissions sys-conn username))))
        (reply-open! deps skey message store)))))

(defn open-authorized!
  "Attach a client to a live store or initialize it under exclusive access.
  The caller holds the database open lock after checking permissions."
  [{:keys [default-runtime?] :as deps} server skey
   {:keys [schema opts ha-peer-open?] :as message} requested-type
   {:keys [db-name client-id existing-db? guarded?] :as access}]
  (with-store-open
    deps server db-name requested-type
    (when (and existing-db?
               (not guarded?)
               (not ha-peer-open?)
               (empty? schema)
               (empty? (dissoc opts :db-name))
               (default-runtime? server))
      (fn [store activate?]
        (attach-client-store! deps server client-id db-name store activate?)
        (reply-open! deps skey message store)))
    #(initialize-store! deps server skey message requested-type access)))

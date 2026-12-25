;;
;; Copyright (c) Huahai Yang. All rights reserved.
;; The use and distribution terms for this software are covered by the
;; Eclipse Public License 2.0 (https://opensource.org/license/epl-2.0)
;; which can be found in the file LICENSE at the root of this distribution.
;; By using this software in any fashion, you are agreeing to be bound by
;; the terms of this license.
;; You must not remove this notice, or any other, from this software.
;;
(ns ^:no-doc datalevin.server.handlers.admin
  "Authentication, users, roles, permissions, and database administration."
  (:require
   [clojure.string :as s]
   [datalevin.constants :as c]
   [datalevin.core :as d]
   [datalevin.kv :as kv]
   [datalevin.protocol :as p]
   [datalevin.server.api :refer [write-result!]]
   [datalevin.server.auth :as auth
    :refer [alter-act control-act create-act database-obj role-obj server-obj
            user-obj view-act]]
   [datalevin.server.connection :as connection]
   [datalevin.server.handlers.common
    :refer [db-state skey-state sys-conn visible-stat with-client-permissions!
            with-permission! write-complete!]]
   [datalevin.util :as u :refer [raise]])
  (:import
   [datalevin.storage Store]
   [java.nio.channels SelectionKey]))

(defn authentication
  [deps server skey message]
  (if-let [client-id ((:authenticate deps) server skey message)]
    (try
      (connection/authenticated! skey)
      ((:write-message deps) skey
       {:type :authentication-ok :client-id client-id})
      (catch Throwable t
        (try ((:remove-client deps) server client-id)
             (catch Throwable cleanup-error
               (when-not (identical? t cleanup-error)
                 (.addSuppressed t cleanup-error))))
        (throw t)))
    (raise "Failed to authenticate" {})))

(defn disconnect
  [deps server ^SelectionKey skey _]
  (let [{:keys [client-id]} @(skey-state skey)]
    ((:disconnect-client* deps) server client-id)))

(defn set-client-id
  [deps server ^SelectionKey skey message]
  (let [client-id         (:client-id message)
        wire-capabilities (:wire-capabilities message)
        authenticated?    (some? ((:get-client deps) server client-id))
        wire-opts         (assoc (if authenticated?
                                  (p/negotiate-wire-opts wire-capabilities)
                                  (p/default-wire-opts))
                                 :max-message-size
                                 (p/message-size-limit
                                   (:wire-opts @(skey-state skey))))]
    ;; Preserve the registration reply for expired sessions so the next
    ;; request can trigger normal client renewal. An invented ID cannot
    ;; enable compression or escape anonymous admission or its deadline.
    (when authenticated?
      (connection/authenticated! skey))
    ((:write-message deps) skey
     {:type              :set-client-id-ok
      :wire-capabilities (p/local-wire-capabilities wire-opts)})
    (vswap! (skey-state skey)
            #(-> % (dissoc :prepared-handles)
                 (assoc :client-id client-id :wire-opts wire-opts)))))

(defn create-user
  [deps server skey {:keys [args]}]
  (let [sys-conn            (sys-conn deps server)
        [username password] args
        username            (u/lisp-case username)]
    (with-permission!
      deps server skey create-act user-obj nil
      "Don't have permission to create user"
      (fn []
        (if (s/blank? password)
          (raise "Password is required when creating user." {})
          (do
            (auth/transact-new-user sys-conn username password)
            ((:write-message deps) skey
             {:type :command-complete :username username})))))))

(defn reset-password
  [deps server skey {:keys [args]}]
  (let [sys-conn            (sys-conn deps server)
        [username password] args
        uid                 (auth/user-eid sys-conn username)]
    (if uid
      (with-permission!
        deps server skey alter-act user-obj uid
        (str "Don't have permission to reset password of " username)
        (fn []
          (if (s/blank? password)
            (raise "New password is required when resetting password" {})
            (do
              (auth/transact-new-password sys-conn username password)
              (write-complete! deps skey)))))
      (raise "User does not exist" {:username username}))))

(defn drop-user
  [deps server skey {:keys [args]}]
  (let [sys-conn   (sys-conn deps server)
        [username] args
        uid        (auth/user-eid sys-conn username)]
    (if (= username c/default-username)
      (raise "Default user cannot be dropped." {})
      (if uid
        (with-permission!
          deps server skey create-act user-obj uid
          "Don't have permission to drop the user"
          (fn []
            ((:disconnect-user deps) server username)
            (auth/transact-drop-user sys-conn uid username)
            (write-complete! deps skey)))
        (raise "User does not exist." {:user username})))))

(defn list-users
  [deps server skey _]
  (with-permission!
    deps server skey view-act user-obj nil
    "Don't have permission to list users"
    (fn []
      (write-result! deps skey (auth/query-users (sys-conn deps server))))))

(defn create-role
  [deps server skey {:keys [args]}]
  (let [[role-key] args]
    (with-permission!
      deps server skey create-act role-obj nil
      "Don't have permission to create role"
      (fn []
        (auth/transact-new-role (sys-conn deps server) role-key)
        (write-complete! deps skey)))))

(defn drop-role
  [deps server skey {:keys [args]}]
  (let [sys-conn   (sys-conn deps server)
        [role-key] args
        rid        (auth/role-eid sys-conn role-key)]
    (if rid
      (if (auth/user-role-key? sys-conn role-key)
        (raise "Cannot drop default role of an active user" {})
        (with-permission!
          deps server skey create-act role-obj rid
          "Don't have permission to drop the role"
          (fn []
            (auth/transact-drop-role sys-conn rid)
            ((:update-cached-permission deps) server role-key)
            (write-complete! deps skey))))
      (raise "Role does not exist." {:role role-key}))))

(defn list-roles
  [deps server skey _]
  (with-permission!
    deps server skey view-act role-obj nil
    "Don't have permission to list roles"
    (fn []
      (write-result! deps skey (auth/query-roles (sys-conn deps server))))))

(defn create-database
  [deps server skey {:keys [args]}]
  (let [[db-name db-type] args
        db-name           (u/lisp-case db-name)]
    (with-permission!
      deps server skey create-act database-obj nil
      "Don't have permission to create database"
      (fn []
        (if ((:db-exists? deps) server db-name)
          (raise "Database already exists." {:db db-name})
          (do
            ((:open-server-store deps) server skey
             {:db-name db-name :respond? false}
             db-type)
            nil))
        (write-complete! deps skey)))))

(defn close-database
  [deps server ^SelectionKey skey {:keys [args]}]
  (let [sys-conn            (sys-conn deps server)
        [db-name]           args
        {:keys [client-id]} @(skey-state skey)
        did                 (auth/db-eid sys-conn db-name)]
    (if did
      (if ((:get-store deps) server db-name)
        (with-permission!
          deps server skey create-act database-obj did
          "Don't have permission to close the database"
          (fn []
            (doseq [[cid {:keys [stores]}] ((:clients deps) server)
                    :when                  (get stores db-name)]
              (when (not= client-id cid)
                ((:disconnect-client* deps) server cid)))
            ((:remove-store deps) server db-name)
            (write-complete! deps skey)))
        (raise "Database is closed already." {}))
      (raise "Database doe snot exist." {}))))

(defn drop-database
  [deps server skey {:keys [args]}]
  (let [db-name (u/lisp-case (first args))]
    (when-not (auth/db-eid (sys-conn deps server) db-name)
      (raise "Database does not exist." {}))
    ((:with-db-lifecycle-write-access deps)
     server db-name
     (fn []
       (let [sys-conn (sys-conn deps server)
             did      (auth/db-eid sys-conn db-name)]
         (if did
           (with-permission!
             deps server skey create-act database-obj did
             "Don't have permission to drop the database"
             (fn []
               (if ((:db-in-use? deps) server db-name)
                 (raise "Cannot drop a database currently in use." {})
                 (do
                   (auth/transact-drop-db sys-conn did)
                   (u/delete-files
                    ((:db-dir deps) ((:root deps) server) db-name))
                   (write-complete! deps skey)))))
           (raise "Database does not exist." {})))))))

(declare admin-catalog)

(defn list-databases
  [deps server skey {:keys [args]}]
  (if (:admin? (first args))
    (admin-catalog deps server skey (first args))
    (with-permission!
      deps server skey create-act database-obj nil
      "Don't have permission to list databases"
      (fn []
        (write-result!
          deps skey (auth/query-databases (sys-conn deps server)))))))

(defn list-databases-in-use
  [deps server skey _]
  (with-permission!
    deps server skey create-act database-obj nil
    "Don't have permission to list databases in use"
    (fn []
      (write-result! deps skey ((:in-use-dbs deps) server)))))

(defn assign-role
  [deps server skey {:keys [args]}]
  (let [sys-conn            (sys-conn deps server)
        [role-key username] args
        rid                 (auth/role-eid sys-conn role-key)]
    (if rid
      (with-permission!
        deps server skey alter-act role-obj rid
        "Don't have permission to assign the role to user"
        (fn []
          (auth/transact-user-role sys-conn rid username)
          ((:update-cached-role deps) server username)
          (write-complete! deps skey)))
      (raise "Role does not exist." {}))))

(defn withdraw-role
  [deps server skey {:keys [args]}]
  (let [sys-conn            (sys-conn deps server)
        [role-key username] args
        rid                 (auth/role-eid sys-conn role-key)]
    (if rid
      (if (auth/user-role-key? sys-conn role-key username)
        (raise "Cannot withdraw the default role of a user" {})
        (with-permission!
          deps server skey alter-act role-obj rid
          "Don't have permission to withdraw the role from user"
          (fn []
            (auth/transact-withdraw-role sys-conn rid username)
            ((:update-cached-role deps) server username)
            (write-complete! deps skey))))
      (raise "Role does not exist." {}))))

(defn list-user-roles
  [deps server skey {:keys [args]}]
  (let [sys-conn   (sys-conn deps server)
        [username] args
        uid        (auth/user-eid sys-conn username)]
    (if uid
      (with-permission!
        deps server skey view-act user-obj uid
        "Don't have permission to view the user's roles"
        (fn []
          (write-result! deps skey (auth/user-roles sys-conn username))))
      (raise "User does not exist." {}))))

(defn grant-permission
  [deps server skey {:keys [args]}]
  (let [sys-conn                              (sys-conn deps server)
        [role-key perm-act perm-obj perm-tgt] args
        rid                                   (auth/role-eid sys-conn role-key)]
    (if rid
      (with-permission!
        deps server skey alter-act role-obj rid
        "Don't have permission to grant permission to the role"
        (fn []
          (if (and (auth/permission-actions perm-act)
                   (auth/permission-objects perm-obj))
            (auth/transact-role-permission
             sys-conn rid perm-act perm-obj perm-tgt)
            (raise "Unknown permission action or object." {}))
          ((:update-cached-permission deps) server role-key)
          (write-complete! deps skey)))
      (raise "Role does not exist." {}))))

(defn revoke-permission
  [deps server skey {:keys [args]}]
  (let [sys-conn                              (sys-conn deps server)
        [role-key perm-act perm-obj perm-tgt] args
        rid                                   (auth/role-eid sys-conn role-key)]
    (if rid
      (with-permission!
        deps server skey alter-act role-obj rid
        "Don't have permission to revoke permission from the role"
        (fn []
          (auth/transact-revoke-permission
           sys-conn rid perm-act perm-obj perm-tgt)
          ((:update-cached-permission deps) server role-key)
          (write-complete! deps skey)))
      (raise "Role does not exist." {}))))

(defn list-role-permissions
  [deps server skey {:keys [args]}]
  (let [sys-conn   (sys-conn deps server)
        [role-key] args
        rid        (auth/role-eid sys-conn role-key)]
    (if rid
      (with-permission!
        deps server skey view-act role-obj rid
        "Don't have permission to list permissions of the role"
        (fn []
          (write-result!
            deps skey (auth/role-permissions sys-conn role-key))))
      (raise "Role does not exist." {}))))

(defn list-user-permissions
  [deps server skey {:keys [args]}]
  (let [sys-conn   (sys-conn deps server)
        [username] args
        uid        (auth/user-eid sys-conn username)]
    (if uid
      (with-permission!
        deps server skey view-act user-obj uid
        "Don't have permission to list permission of the user"
        (fn []
          (write-result!
            deps skey (auth/user-permissions sys-conn username))))
      (raise "User does not exist." {}))))

(defn query-system
  [deps server skey {:keys [args]}]
  (let [[query arguments] args]
    (with-permission!
      deps server skey view-act server-obj nil
      "Don't have permission to query system."
      (fn []
        (write-result! deps skey
                       (apply d/q query @(sys-conn deps server)
                              arguments))))))

(defn show-clients
  [deps server skey _]
  (with-permission!
    deps server skey view-act server-obj nil
    "Don't have permission to show clients."
    (fn []
      (write-result!
        deps
        skey
        (->> ((:clients deps) server)
             (map (partial (:client-display deps) server))
             (into {}))))))

(defn disconnect-client
  [deps server skey {:keys [args]}]
  (let [[cid] args]
    (with-permission!
      deps server skey control-act server-obj nil
      "Don't have permission to disconnect a client"
      (fn []
        ((:disconnect-client* deps) server cid)
        (write-complete! deps skey)))))

(defn- replica-status-value
  [db-name state]
  (assoc (select-keys state
                     [:replica/read-only? :replica/source :replica/id
                      :replica/poll-ms :replica/report-ms :replica/batch-records
                      :replica-applied-lsn :replica-source-durable-lsn
                      :replica-source-committed-lsn :replica-lag-lsn
                      :replica-last-sync-ms :replica-last-status-ms
                      :replica-last-floor-report-ms
                      :replica-last-floor-reported-lsn
                      :replica-degraded-reason :replica-last-error])
         :db-name db-name
         :replica-running?
         (boolean (some-> ^java.util.concurrent.atomic.AtomicBoolean
                          (:replica-loop-running? state) .get))))

(defn- admin-status-value
  [deps server db-name catalog runtime?]
  (let [identity {:db-name db-name :db-type (:database/type catalog)
                  :db-id (:db/id catalog)
                  :admin-capabilities #{:guarded-maintenance :wal-gc-dry-run
                                        :standalone-copy}}]
    (if-not runtime?
      identity
      (try
        (let [store ((:get-store deps) server db-name)
              raw   (when store
                      (if (instance? Store store) (.-lmdb ^Store store) store))]
          (kv/with-metadata-reader raw
            #(assoc identity :open? (boolean store)
                    :stat (when raw (visible-stat raw nil))
                    :replica (when store
                               (replica-status-value
                                 db-name (db-state deps server db-name)))
                    :watermarks (when raw (kv/txlog-watermarks raw)))))
        (catch Exception e
          ;; A diagnostic must never trigger the client's implicit open.
          (throw (ex-info "Unable to read database status"
                          {:error :admin/runtime-read-failed
                           :db-name db-name
                           :cause-data (dissoc (ex-data e) :type)} e)))))))

(defn admin-catalog
  "Return identities and optional per-database status in one catalog pass.
  Enumeration requires global database create and server view permissions."
  [deps server ^SelectionKey skey {:keys [runtime?] :or {runtime? true}}]
  (with-client-permissions!
    deps server skey
    (fn [permissions]
      (when-not (auth/has-permission? create-act database-obj nil permissions)
        (raise "Don't have permission to list databases" {}))
      (when-not (auth/has-permission? view-act server-obj nil permissions)
        (raise "Don't have permission to query system." {}))
      (let [{:keys [client-id]}
            @(skey-state skey)
            ;; These global grants imply view access to every database. Check
            ;; that this request's authorization is still current before each
            ;; runtime read and publication, without rescanning grants N times.
            check-permissions! (fn []
                                 (when-not (identical? permissions
                                             (:permissions ((:get-client deps)
                                                             server client-id)))
                                   (raise "Permissions changed during "
                                          "catalog inspection"
                                          {:error :admin/permissions-changed})))
            catalog            (d/q '[:find ?name ?type ?id
                                      :where [?id :database/name ?name]
                                             [?id :database/type ?type]]
                                    @(sys-conn deps server))
            rows
            (mapv
              (fn [[db-name db-type db-id]]
                (check-permissions!)
                (let [target {:db-name db-name :db-type db-type :db-id db-id}]
                  (if-not runtime?
                    target
                    (merge target
                      (try
                        {:result
                         ((:with-db-lifecycle-access deps)
                          server db-name
                          (fn []
                            (check-permissions!)
                            (let [current (auth/pull-db (sys-conn deps server)
                                                        db-name)]
                              (when-not (= [db-id db-type]
                                           [(:db/id current)
                                            (:database/type current)])
                                (raise
                                  "Database identity changed during discovery"
                                  {:error (if current :admin/identity-mismatch
                                              :admin/database-not-found)
                                   :db-name db-name}))
                              (admin-status-value deps server db-name current
                                                  true))))}
                        (catch Exception e
                          {:error {:message (ex-message e)
                                   :data (ex-data e)}}))))))
              (sort-by first catalog))]
        (check-permissions!)
        (write-result! deps skey {:admin-statuses rows})))))

(defn admin-status
  "Inspect catalog identity and an existing runtime without opening a store."
  [deps server skey {:keys [args]}]
  (let [[db-name {:keys [runtime?] :or {runtime? true}}]
        args
        db-name        (u/lisp-case db-name)
        did            (auth/db-eid (sys-conn deps server) db-name)
        denied-message "Don't have permission to view database status"
        require-db!    (fn [did]
                         (when-not did
                           (raise "Database does not exist"
                                  {:error :admin/database-not-found
                                   :db-name db-name})))]
    ;; A nil target requires global view permission. Authorize before revealing
    ;; absence, while avoiding permanent lifecycle locks for nonexistent names.
    (with-permission!
      deps server skey view-act database-obj did denied-message
      (fn []
        (require-db! did)
        ((:with-db-lifecycle-access deps)
         server db-name
         (fn []
           (let [catalog (auth/pull-db (sys-conn deps server) db-name)
                 did     (:db/id catalog)]
             ;; The catalog or permissions may have changed while acquiring
             ;; lifecycle access, including a drop or replacement of this name.
             (with-permission!
               deps server skey view-act database-obj did denied-message
               (fn []
                 (require-db! did)
                 (write-result! deps skey
                                (admin-status-value deps server db-name catalog
                                                    runtime?)))))))))))

(defn replica-status
  [deps server skey {:keys [args] :as _message}]
  (let [db-name (u/lisp-case (nth args 0 nil))
        m       ((:db-state deps) server db-name)]
    (if m
      (write-result! deps skey (replica-status-value db-name m))
      (raise "Database is not open" {:db-name db-name}))))

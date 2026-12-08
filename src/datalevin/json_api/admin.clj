;;
;; Copyright (c) Huahai Yang. All rights reserved.
;; The use and distribution terms for this software are covered by the
;; Eclipse Public License 2.0 (https://opensource.org/license/epl-2-0)
;; which can be found in the file LICENSE at the root of this distribution.
;; By using this software in any fashion, you are agreeing to be bound by
;; the terms of this license.
;; You must not remove this notice, or any other, from this software.
;;
(ns ^:no-doc datalevin.json-api.admin
  "JSON API client lifecycle and remote administrative operations."
  (:require
   [datalevin.client :as dc]
   [datalevin.constants :as c]
   [datalevin.json-api.handles :as handles]
   [datalevin.json-api.request :as request]
   [datalevin.util :refer [raise]]))

(defn- normalize-db-store-type
  [x field]
  (case x
    ("datalog" :datalog)              c/db-store-datalog
    ("kv" "key-value" :kv :key-value) c/db-store-kv
    ("engine" :engine)                "engine"
    (raise (str field " must be one of datalog, kv, or engine.")
           {:code  :invalid-request
            :field field
            :value x})))

(defn- normalize-db-type
  [x field]
  (case x
    ("datalog" :datalog)              c/dl-type
    ("kv" "key-value" :kv :key-value) c/kv-type
    (raise (str field " must be one of datalog or kv.")
           {:code  :invalid-request
            :field field
            :value x})))

(defn- resolve-client
  [{:keys [session]} h]
  (handles/resolve-typed-handle session h :client))

(defn- handle-new-client
  [args {:keys [session]}]
  (handles/register! session "client" :client
    (if (contains? args "opts")
      (dc/new-client (request/require-string (get args "uri") "uri")
                     (get args "opts"))
      (dc/new-client (request/require-string (get args "uri") "uri")))))

(defn- handle-close-client
  [args {:keys [session] :as context}]
  (let [h (get args "client")]
    (resolve-client context h)
    (handles/release! session h)))

(defn- handle-disconnected?
  [args context]
  (dc/disconnected? (resolve-client context (get args "client"))))

(defn- handle-client-id
  [args context]
  (dc/get-id (resolve-client context (get args "client"))))

(defn- handle-open-database
  [args context]
  (dc/open-database (resolve-client context (get args "client"))
                    (request/require-string (get args "db-name") "db-name")
                    (normalize-db-store-type (get args "db-type") "db-type")
                    (get args "schema")
                    (get args "opts")
                    (boolean (get args "return-db-info?" false))))

(defn- handle-close-database
  [args context]
  (dc/close-database (resolve-client context (get args "client"))
                     (request/require-string (get args "db-name") "db-name"))
  true)

(defn- handle-create-database
  [args context]
  (dc/create-database (resolve-client context (get args "client"))
                      (request/require-string (get args "db-name") "db-name")
                      (normalize-db-type (get args "db-type") "db-type"))
  true)

(defn- handle-drop-database
  [args context]
  (dc/drop-database (resolve-client context (get args "client"))
                    (request/require-string (get args "db-name") "db-name"))
  true)

(defn- handle-list-databases
  [args context]
  (dc/list-databases (resolve-client context (get args "client"))))

(defn- handle-list-databases-in-use
  [args context]
  (dc/list-databases-in-use (resolve-client context (get args "client"))))

(defn- handle-create-user
  [args context]
  (dc/create-user (resolve-client context (get args "client"))
                  (request/require-string (get args "username") "username")
                  (request/require-string (get args "password") "password"))
  true)

(defn- handle-drop-user
  [args context]
  (dc/drop-user (resolve-client context (get args "client"))
                (request/require-string (get args "username") "username"))
  true)

(defn- handle-reset-password
  [args context]
  (dc/reset-password (resolve-client context (get args "client"))
                     (request/require-string (get args "username") "username")
                     (request/require-string (get args "password") "password"))
  true)

(defn- handle-list-users
  [args context]
  (dc/list-users (resolve-client context (get args "client"))))

(defn- handle-create-role
  [args context]
  (dc/create-role (resolve-client context (get args "client"))
                  (request/require-keyword (get args "role") "role"))
  true)

(defn- handle-drop-role
  [args context]
  (dc/drop-role (resolve-client context (get args "client"))
                (request/require-keyword (get args "role") "role"))
  true)

(defn- handle-list-roles
  [args context]
  (dc/list-roles (resolve-client context (get args "client"))))

(defn- handle-assign-role
  [args context]
  (dc/assign-role (resolve-client context (get args "client"))
                  (request/require-keyword (get args "role") "role")
                  (request/require-string (get args "username") "username"))
  true)

(defn- handle-withdraw-role
  [args context]
  (dc/withdraw-role (resolve-client context (get args "client"))
                    (request/require-keyword (get args "role") "role")
                    (request/require-string (get args "username") "username"))
  true)

(defn- handle-list-user-roles
  [args context]
  (dc/list-user-roles (resolve-client context (get args "client"))
                      (request/require-string (get args "username")
                                              "username")))

(defn- handle-grant-permission
  [args context]
  (dc/grant-permission (resolve-client context (get args "client"))
                       (request/require-keyword (get args "role") "role")
                       (request/require-keyword (get args "act") "act")
                       (request/require-keyword (get args "obj") "obj")
                       (get args "tgt"))
  true)

(defn- handle-revoke-permission
  [args context]
  (dc/revoke-permission (resolve-client context (get args "client"))
                        (request/require-keyword (get args "role") "role")
                        (request/require-keyword (get args "act") "act")
                        (request/require-keyword (get args "obj") "obj")
                        (get args "tgt"))
  true)

(defn- handle-list-role-permissions
  [args context]
  (dc/list-role-permissions (resolve-client context (get args "client"))
                            (request/require-keyword (get args "role") "role")))

(defn- handle-list-user-permissions
  [args context]
  (dc/list-user-permissions (resolve-client context (get args "client"))
                            (request/require-string (get args "username")
                                                    "username")))

(defn- handle-query-system
  [args context]
  (apply dc/query-system
         (resolve-client context (get args "client"))
         (request/read-edn-string "query" (get args "query"))
         (request/require-vector (get args "args" []) "args")))

(defn- handle-show-clients
  [args context]
  (dc/show-clients (resolve-client context (get args "client"))))

(defn- handle-disconnect-client
  [args context]
  (dc/disconnect-client (resolve-client context (get args "client"))
                        (request/require-uuid (get args "client-id")
                                              "client-id"))
  true)

(def ops
  {"new-client"             handle-new-client
   "close-client"           handle-close-client
   "disconnect"             handle-close-client
   "disconnected?"          handle-disconnected?
   "client-id"              handle-client-id
   "get-id"                 handle-client-id
   "open-database"          handle-open-database
   "close-database"         handle-close-database
   "create-database"        handle-create-database
   "drop-database"          handle-drop-database
   "list-databases"         handle-list-databases
   "list-databases-in-use"  handle-list-databases-in-use
   "create-user"            handle-create-user
   "drop-user"              handle-drop-user
   "reset-password"         handle-reset-password
   "list-users"             handle-list-users
   "create-role"            handle-create-role
   "drop-role"              handle-drop-role
   "list-roles"             handle-list-roles
   "assign-role"            handle-assign-role
   "withdraw-role"          handle-withdraw-role
   "list-user-roles"        handle-list-user-roles
   "grant-permission"       handle-grant-permission
   "revoke-permission"      handle-revoke-permission
   "list-role-permissions"  handle-list-role-permissions
   "list-user-permissions"  handle-list-user-permissions
   "query-system"           handle-query-system
   "show-clients"           handle-show-clients
   "disconnect-client"      handle-disconnect-client})

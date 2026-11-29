;;
;; Copyright (c) Huahai Yang. All rights reserved.
;; The use and distribution terms for this software are covered by the
;; Eclipse Public License 2.0 (https://opensource.org/license/epl-2-0)
;; which can be found in the file LICENSE at the root of this distribution.
;; By using this software in any fashion, you are agreeing to be bound by
;; the terms of this license.
;; You must not remove this notice, or any other, from this software.
;;
(ns datalevin.client
  "Datalevin client to Datalevin server, blocking API, with a connection pool"
  (:require
   [clojure.string :as s]
   [datalevin.client.copy :as file-copy]
   [datalevin.client.request :as cr]
   [datalevin.client.response :as response]
   [datalevin.constants :as c]
   [datalevin.protocol :as p]
   [datalevin.remote-cache :as read-cache]
   [datalevin.udf :as udf]
   [datalevin.util :as u :refer [raise]])
  (:import
   [java.net URI]
   [java.util Map UUID]
   [java.util.concurrent ConcurrentHashMap]
   [java.util.concurrent.atomic AtomicLong AtomicReference]))

(alias 'client 'datalevin.client)

;; The implementation is loaded in dependency order under this namespace, so
;; protocol Vars and generated classes keep their existing names.
(load "client/connection")
(load "client/pool")
(load "client/session")
(load "client/routing")

(import '[datalevin.client Client ClientState ConnectionPool])

(defn ^:no-doc decode-tx-response
  "Decode an inline or copy-out transaction response into a transaction result.
  Normalize datoms and tempid entries, retaining database and schema metadata
  within the result so callers can safely discard the wire response envelope."
  [response]
  (response/decode-tx-response response))

(defn reset-client-state!
  "Clear the process-local client and HA endpoint caches. Intended for tests
  that need a clean slate or that exercise reconnect/retry behavior."
  []
  (doseq [^AtomicReference options (.values client/connection-wire-opts)]
    (.set options (p/default-wire-opts)))
  (.clear client/connection-wire-opts)
  (locking client/client-state-refs
    (doseq [^ClientState state (.keySet client/client-state-refs)]
      (.set ^AtomicReference (.-readers state) nil)
      (.set ^AtomicReference (.-admin-support state) nil)
      (when-let [caches (.get ^AtomicReference (.-read-caches state))]
        (.clear ^ConcurrentHashMap caches))
      (.clear ^ConcurrentHashMap (.-read-endpoints state))
      (.set ^AtomicReference (.-retry-settings state) nil)
      (.set ^AtomicReference (.-endpoint state) nil)))
  (doseq [^Map m [client/fallback-client-states client/ha-retry-clients
                  client/ha-known-db-endpoints client/ha-retry-open-targets
                  client/ha-retry-disabled-clients client/ha-write-retry-settings
                  client/index-open-options]]
    (.clear m))
  nil)

(defn ^:no-doc parse-user-info
  [^URI uri]
  (when-let [user-info (.getUserInfo uri)]
    (let [idx (.indexOf user-info ":")]
      (when (and (pos? idx) (< idx (dec (count user-info))))
        {:username (subs user-info 0 idx)
         :password (subs user-info (inc idx))}))))

(def ^:dynamic *default-port*
  c/default-port)

(defn ^:no-doc parse-port
  [^URI uri]
  (let [p (.getPort uri)] (if (= -1 p) *default-port* p)))

(defn ^:no-doc parse-db
  "Extract the identifier of database from URI. A database is uniquely
  identified by its name (after being converted to its kebab case)."
  [^URI uri]
  (let [path (.getPath uri)]
    (when-not (or (s/blank? path) (= path "/"))
      (u/lisp-case (subs path 1)))))

(defn ^:no-doc parse-query
  [^URI uri]
  (when-let [query (.getQuery uri)]
    (->> (s/split query #"&")
         (map #(s/split % #"="))
         (into {}))))

(defn- admin-session
  [client]
  (when (instance? Client client)
    (let [pool (client/get-pool client)]
      [(.-host ^Client client) (.-port ^Client client) (client/get-id client)
       (when (instance? ConnectionPool pool)
         (.get ^AtomicLong (.-generation ^ConnectionPool pool)))
       pool])))

(defn- remember-admin-support!
  [client session result]
  (when (and session (= session (admin-session client))
             (set? (:admin-capabilities result)))
    (.set ^AtomicReference (.-admin-support (client/client-state client))
          {:session session :capabilities (:admin-capabilities result)})))

(defn- admin-support-for-pool?
  [client req pool]
  (let [{:keys [session capabilities]}
        (.get ^AtomicReference (.-admin-support (client/client-state client)))]
    (and session (identical? pool (peek session))
         (= session (admin-session client))
         (every? #(contains? capabilities %)
                 (:admin-required-capabilities req)))))

(defn- ensure-admin-support!
  [client req]
  (loop []
    (if (and (instance? Client client)
             (admin-support-for-pool? client req (client/get-pool client)))
      true
      (let [session  (admin-session client)
            db-name  (or (:db-name req) (first (:args req)))
            response (client/request client {:type     :admin-status
                                             :args     [db-name {:runtime? false}]
                                             :writing? false})
            result   (:result response)]
        (when (and (= :error-response (:type response))
                   (not (s/includes? (or (:message response) "")
                                     "Unknown message type :admin-status")))
          (raise (:message response)
                 {:error          (get-in response [:err-data :error])
                  :err-data       (:err-data response)
                  :server-message (:message response)}))
        (when-not (and (= :command-complete (:type response))
                       (set? (:admin-capabilities result))
                       (every? #(contains? (:admin-capabilities result) %)
                               (:admin-required-capabilities req)))
          (raise "Server does not support the required administration capabilities"
                 {:error    :admin/unsupported-server
                  :required (:admin-required-capabilities req)}))
        (remember-admin-support! client session result)
        (if (and session (not= session (admin-session client))) (recur) true)))))

(defn open-database
  "Open a database on server. `db-type` can be \"datalog\", \"kv\",
  \"engine\", or \"index\""
  ([client db-name db-type]
   (open-database client db-name db-type nil nil false))
  ([client db-name db-type opts]
   (open-database client db-name db-type nil opts false))
  ([client db-name db-type schema opts]
   (open-database client db-name db-type schema opts false))
  ([client db-name db-type schema opts return-db-info?]
   (open-database client db-name db-type schema opts return-db-info? nil))
  ([client db-name db-type schema opts return-db-info? maintenance]
   (let [state (client/client-state client)
         cache-options (merge (.get ^AtomicReference (.-read-cache-options state))
                              (:client-opts opts))

         _ (when-let [registry (get-in opts [:runtime-opts :udf-registry])]
             (.put (client/native-reader-cache client) db-name
                   (udf/native-value-reader registry)))

         ;; Runtime handles belong to the caller and must never cross the wire.
         opts (dissoc (or opts (get (.get client/index-open-options client)
                                    [db-name db-type]))
                      :runtime-opts :client-opts)
         {:keys [type message result err-data]}
         (client/request
           client
           (merge maintenance
                  (cond
                    (= db-type c/db-store-kv)
                    {:type :open-kv :db-name db-name :opts opts}
                    (= db-type c/db-store-datalog)
                    (cond-> {:type :open :db-name db-name}
                      schema          (assoc :schema schema)
                      opts            (assoc :opts (assoc opts :db-name db-name))
                      return-db-info? (assoc :return-db-info? true))
                    :else
                    {:type (if (= db-type "index")
                             :new-vector-index :new-search-engine)
                     :args [db-name opts]})))]
     (when (= type :error-response)
       (raise "Unable to open database:" db-name " " message
              (cond-> {:db-type db-type}
                maintenance (assoc :err-data err-data :error (:error err-data)
                                   :server-message message))))
     (when (#{c/db-store-kv c/db-store-datalog} db-type)
       (.putIfAbsent (client/client-read-caches client) db-name
                     (read-cache/read-cache
                       (or (:read-cache-limit cache-options)
                           (:cache-limit opts) 512)
                       (:read-cache-check-interval-ms cache-options))))
     (when (#{"engine" "index"} db-type)
       (client/remember-index-options! client
                                (if (= db-type "index")
                                  :new-vector-index :new-search-engine)
                                [db-name opts]))
     (client/cache-known-ha-db-endpoints!
       client db-name
       (concat
         (or (map :endpoint (:ha-members opts)) [])
         (or (map :endpoint (get-in result [:opts :ha-members]))
             [])
         (or (:ha-retry-endpoints result) [])
         (when-let [endpoint
                    (:ha-authoritative-leader-endpoint
                     result)]
           [endpoint])))
     (when return-db-info?
       result))))

(defn new-client
  "Create a new client that maintains pooled connections to a remote
  Datalevin database server. This operation takes at least 0.5 seconds
  in order to perform a secure password hashing that defeats cracking.

  Fields in the `uri-str` should be properly URL encoded, e.g. user and
  password need to be URL encoded if they contain special characters.

  The following can be set in the optional map:
  * `:pool-size` determines number of connections maintained in the connection
  pool, default is 3.
  * `:time-out` bounds request transport and coordination waits, default 60000 ms.
  Checkout, registration, renewal, reopening and retries of retryable
  `:server/busy` responses share its remaining budget, including without HA.
  Synchronous DNS and codec callbacks cannot be preempted, but their elapsed time
  consumes the budget and an overrun prevents further network work.
  * `:wire-compression` selects `:none` (default) or `:zstd`, in both directions.
  * `:wire-compression-threshold` sets the minimum serialized payload bytes.
  * `:wire-compression-level` sets the Zstd level (default 3).
  * `:max-message-size` limits received payloads before and after decompression
  (default 64 MiB, excluding the five-byte frame header).
  * `:read-cache-limit` bounds cached KV and schema results per database
  (default 512; 0 disables retention).
  * `:read-cache-check-interval-ms` allows cached KV and schema reads to reuse
  their last freshness check for this interval. When omitted, uses
  `constants/*remote-db-last-modified-check-interval-ms*` (default 0).
  These settings are captured at creation and retained when connections reconnect.
  * `:ha-write-retry-timeout-ms` bounds extra HA failover retry time after a
  retryable write rejection. By default it is derived from HA lease/promotion
  timing and capped by `:time-out`.
  * `:ha-write-retry-delay-ms` sleeps between HA failover retry rounds,
  default is 100."
  ([uri-str]
   (new-client uri-str {:pool-size c/default-connection-pool-size
                        :time-out  c/default-connection-timeout}))
  ([uri-str {:keys [pool-size time-out]
             :as   opts
             :or   {pool-size c/default-connection-pool-size
                    time-out  c/default-connection-timeout}}]
   (let [wire-options                (p/client-wire-opts opts)
         uri                         (URI. uri-str)
         {:keys [username password]} (parse-user-info uri)

         host      (.getHost uri)
         port      (parse-port uri)
         client-id (client/authenticate host port username password time-out)
         pool      (client/new-connectionpool host port client-id pool-size time-out
                                       wire-options)]
     (client/initialize-client!
       pool
       #(client/->Client username password host port pool-size time-out client-id pool)
       (fn [client]
         (.set ^AtomicReference (.-read-cache-options (client/client-state client))
               (select-keys opts [:read-cache-limit
                                  :read-cache-check-interval-ms]))
         (client/set-client-ha-write-retry-settings! client time-out opts))))))

(defn ^:no-doc wire-client-options
  "Connection policy expressed as client options, for derived clients."
  [client]
  (when (instance? Client client)
    (let [opts    (client/pool-wire-options (client/get-pool client))
          maximum (p/message-size-limit opts)]
      (cond-> {:wire-compression (or (:compression opts) :none)
               :wire-compression-threshold (:compression-threshold opts)
               :wire-compression-level (:compression-level opts)}
        (not= maximum (p/message-size-limit nil))
        (assoc :max-message-size maximum)))))

(defn close-client
  "Close a remote client and release its connection pool. Safe to call more
  than once."
  [client]
  (when-not (client/disconnected? client)
    (client/disconnect client)))

(defn ^:no-doc dedicated-transaction-client
  "Keep explicit transactions off the ordinary request pool, including a
  one-connection pool. Its slot is returned between transaction commands, so
  sharing it would let unrelated callers use the transaction owner's socket."
  [client]
  (if (instance? Client client)
    (let [^Client client client
          username  (.-username client)
          password  (.-password client)
          host      (.-host client)
          port      (.-port client)
          time-out  (.-time-out client)
          ha-settings (client/client-ha-write-retry-settings client)
          client-id (client/authenticate host port username password time-out)
          pool      (client/new-connectionpool
                      host port client-id 1 time-out
                      (client/pool-wire-options (client/get-pool client)))]
      (client/initialize-client!
        pool
        #(client/->Client username password host port 1 time-out client-id pool)
        #(-> %
             (client/set-client-ha-write-retry-settings! time-out ha-settings)
             (client/inherit-native-readers! client)
             (client/inherit-index-options! client)
             (as-> tx-client (client/sync-ha-routing! client tx-client)))))
    client))

;; we do input validation and normalization in the server, as
;; 3rd party clients may be written

(defn create-user
  "Create a user that can login. `username` will be converted to Kebab case
  (i.e. all lower case and words connected with dashes)."
  [client username password]
  (client/normal-request client :create-user [username password]))

(defn reset-password
  "Reset a user's password."
  [client username password]
  (client/normal-request client :reset-password [username password]))

(defn drop-user
  "Delete a user."
  [client username]
  (client/normal-request client :drop-user [username]))

(defn list-users
  "List all users."
  [client]
  (client/normal-request client :list-users []))

(defn create-role
  "Create a role. `role-key` is a keyword."
  [client role-key]
  (client/normal-request client :create-role [role-key]))

(defn drop-role
  "Delete a role. `role-key` is a keyword."
  [client role-key]
  (client/normal-request client :drop-role [role-key]))

(defn list-roles
  "List all roles."
  [client]
  (client/normal-request client :list-roles []))

(defn create-database
  "Create a database. `db-type` can be `:datalog` or `:key-value`.
  `db-name` will be converted to Kebab case (i.e. all lower case and
  words connected with dashes)."
  [client db-name db-type]
  (client/normal-request client :create-database [db-name db-type]))

(defn close-database
  "Force close a database. Connected clients that are using it
  will be disconnected.

  See [[disconnect-client]]"
  [client db-name]
  (client/normal-request client :close-database [db-name]))

(defn drop-database
  "Delete a database. May not be successful if currently in use.

  See [[close-database]]"
  [client db-name]
  (client/normal-request client :drop-database [db-name]))

(defn list-databases
  "List all databases."
  [client]
  (client/normal-request client :list-databases []))

(defn replica-status
  "Return async read-replica status for an open database."
  [client db-name]
  (client/normal-request client :replica-status [db-name]))

(defn ha-update-membership!
  "Operator-driven consensus HA membership update for an open database.

  `spec` may include `:ha-members`, `:ha-control-plane {:voters [...]}`,
  `:ha-control-plane-voters`, `:expected-membership-hash`, `:clear-leases?`,
  `:replace-voters?`, and `:timeout-ms`."
  [client db-name spec]
  (client/normal-request client :ha-update-membership! [db-name spec]))

(defn list-databases-in-use
  "List databases that are in use."
  [client]
  (client/normal-request client :list-databases-in-use []))

(defn ^:no-doc endpoint-request
  "Use this client's endpoint, without HA discovery or routing."
  ([client call args]
   (endpoint-request client {:type call :args args :writing? false}))
  ([client req]
   (let [session                                (admin-session client)
         {:keys [type message result err-data]} (client/request client req)]
     (if (= type :error-response)
       (client/raise-normal-request-error req message err-data nil)
       (do
         (when (= :admin-status (:type req))
           (remember-admin-support! client session result))
         result)))))

(defn admin-status
  "Inspect a named database on the contacted endpoint without opening it.
  Set :runtime? false for catalog identity and supported admin capabilities only."
  ([client db-name] (admin-status client db-name {}))
  ([client db-name opts]
   (endpoint-request client :admin-status [(u/lisp-case db-name) opts])))

(defn admin-gc!
  "Collect WAL segments on the contacted endpoint, preserving discovered catalog
  identity through retries and existing-only opens. Capability discovery has its
  own initial budget; session rechecks share the maintenance request's budget."
  [client {:keys [db-name db-id db-type]} {:keys [dry-run?] :as opts}]
  (let [req {:type                        :gc-txlog-segments!
             :args                        [db-name nil opts]
             :writing?                    false
             :expected-db-id              db-id
             :expected-db-type            db-type
             :admin-required-capabilities (cond-> #{:guarded-maintenance}
                                            dry-run? (conj :wal-gc-dry-run))}]
    (ensure-admin-support! client req)
    (client/call-with-request
      client req
      #(try (endpoint-request client req)
            (catch Exception e
              (throw
                (ex-info (ex-message e)
                         (assoc (ex-data e) :admin/maintenance-sent?
                                (cr/exchanged?)) e)))))))

(defn copy-to-file
  "Receive an LMDB payload into an explicit incomplete file using bounded memory.
  The parent directory must exist. Destination bytes may be truncated on a
  pre-header retry; after a header, failures never replay the transfer.

  Options: :compact?, :require-binary?, :sink-factory (Path -> owned
  SeekableByteChannel), and :version-file (defaults to VERSION beside the data
  file; nil skips it). VERSION uses the server's :copy-meta :storage-version,
  which must be present and valid. It is written only after integrity validation
  and successful sink close. Legacy base64 is retained for ordinary callers.
  :standalone? requires guarded standalone-copy support before any copy request."
  ([client db-name file] (copy-to-file client db-name file {}))
  ([client db-name file {:keys [compact? writing? standalone?] :as opts}]
   (let [req
         (cond->
             (merge (select-keys opts [:expected-db-id :expected-db-type
                                       :admin-required-capabilities])
                    {:type :copy :mode :request :writing? (boolean writing?)
                     :args [(u/lisp-case db-name) (boolean compact?)]})
           standalone? (assoc :standalone? true
                              :admin-required-capabilities
                              #{:guarded-maintenance :standalone-copy}))
         file (.toAbsolutePath (file-copy/path file))
         version-file
         (if (contains? opts :version-file)
           (:version-file opts)
           (.resolve (.getParent file) ^String c/version-file-name))]
     (when (:admin-required-capabilities req)
       (ensure-admin-support! client req))
     (client/call-with-request
       client req
       (fn []
         (file-copy/receive-file-response!
           req file version-file opts #(client/request client %)))))))

(defn admin-backup!
  "Receive a guarded standalone copy of the discovered database into an
  incomplete file. Preserve catalog identity through reconnects and opens."
  [client {:keys [db-name db-id db-type]} file]
  (copy-to-file client db-name file {:standalone?      true
                                     :expected-db-id   db-id
                                     :expected-db-type db-type}))

(defn assign-role
  "Assign a role to a user. "
  [client role-key username]
  (client/normal-request client :assign-role [role-key username]))

(defn withdraw-role
  "Withdraw a role from a user. "
  [client role-key username]
  (client/normal-request client :withdraw-role [role-key username]))

(defn list-user-roles
  "List the roles assigned to a user. "
  [client username]
  (client/normal-request client :list-user-roles [username]))

(defn grant-permission
  "Grant a permission to a role.

  `perm-act` indicates the permitted action. It can be one of
  `:datalevin.server/view`, `:datalevin.server/alter`,
  `:datalevin.server/create`, or `:datalevin.server/control`, with each
  subsumes the former.

  `perm-obj` indicates the object type of the securable. It can be one of
  `:datalevin.server/database`, `:datalevin.server/user`,
  `:datalevin.server/role`, or `:datalevin.server/server`, where the last one
  subsumes all the others.

  `perm-tgt` indicate the concrete securable target. It can be a database name,
  a username, or a role key, depending on `perm-obj`. If it is `nil`, the
  permission applies to all securables in that object type."
  [client role-key perm-act perm-obj perm-tgt]
  (client/normal-request client :grant-permission
                  [role-key perm-act perm-obj perm-tgt]))

(defn revoke-permission
  "Revoke a permission from a role.

  See [[grant-permission]]."
  [client role-key perm-act perm-obj perm-tgt]
  (client/normal-request client :revoke-permission
                  [role-key perm-act perm-obj perm-tgt]))

(defn list-role-permissions
  "List the permissions granted to a role.

  See [[grant-permission]]."
  [client role-key]
  (client/normal-request client :list-role-permissions [role-key]))

(defn list-user-permissions
  "List the permissions granted to a user through the roles assigned."
  [client username]
  (client/normal-request client :list-user-permissions [username]))

(defn query-system
  "Issue arbitrary Datalog query to the system database on the server.
  Note that unlike `q` function, the arguments here should NOT include db,
  as the server will supply it."
  [client query & arguments]
  (client/normal-request client :query-system [query arguments]))

(defn show-clients
  "Show information about the currently connected clients on the server."
  [client]
  (client/normal-request client :show-clients []))

(defn disconnect-client
  "Force disconnect a client from the server."
  [client client-id]
  (assert (instance? UUID client-id) "")
  (client/normal-request client :disconnect-client [client-id]))

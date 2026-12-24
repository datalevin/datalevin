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
  "Wire/message handlers for the Datalevin server."
  (:refer-clojure :exclude [sync])
  (:require
   [datalevin.inline :as inl]
   [clojure.string :as s]
   [datalevin.bits :as b]
   [datalevin.binding.cpp :as cpp]
   [datalevin.client-op :as cop]
   [datalevin.command :as cmd]
   [datalevin.constants :as c]
   [datalevin.core :as d]
   [datalevin.db :as db]
   [datalevin.db.read-cache :as cache]
   [datalevin.db.tx.compile :as txcompile]
   [datalevin.db.tx.template :as template]
   [datalevin.prepare :as prepare]
   [datalevin.ha :as dha]
   [datalevin.ha.authority :as ha-auth]
   [datalevin.ha.control :as ctrl]
   [datalevin.interface :as i]
   [datalevin.kv :as kv]
   [datalevin.query.snapshot :as snapshot]
   [datalevin.kv.txlog :as kvtx]
   [datalevin.lmdb :as l]
   [datalevin.protocol :as p]
   [datalevin.read-encode :as enc]
   [datalevin.server.client-op-cache :as op-cache]
   [datalevin.server.api :as sapi :refer [write-result! write-or-copy-result!]]
   [datalevin.server.connection :as connection]
   [datalevin.server.capture :as capture]
   [datalevin.server.copy :as scopy]
   [datalevin.server.ha :as sha]
   [datalevin.server.prepared :as prepared]
   [datalevin.server.auth :as auth
    :refer [view-act alter-act create-act control-act database-obj user-obj
            role-obj server-obj privileged-server-option-keys]]
   [datalevin.server.notifications :as notifications]
   [datalevin.storage :as st]
   [datalevin.storage.metadata :as metadata]
   [datalevin.tx-group.compat :as group]
   [datalevin.tx-group.batch :as batch]
   [datalevin.tx-group.batch.datalog :as datalog]
   [datalevin.tx-group.batch.embedded :as embedded]
   [datalevin.util :as u :refer [raise]]
   [datalevin.validate :as vld]
   [taoensso.timbre :as log])
  (:import
   [java.nio.channels SelectionKey]
   [java.nio.file Files Paths]
   [java.nio.file.attribute FileAttribute PosixFilePermissions]
   [java.util Collections Map UUID WeakHashMap]
   [java.util.concurrent ConcurrentHashMap Semaphore TimeUnit]
   [datalevin.db.tx.plan TxPlan]
   [datalevin.storage Store]))

(def ^:private transient-runtime-store-max-attempts 8)
(def ^:private transient-runtime-store-retry-sleep-ms 25)
(def ^:private client-op-await-timeout-ms 30000)

(def handler-deps-contract
  "Every callback `datalevin.server` must inject for the handlers in this
  namespace. Validated when the server dependency map is built."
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

(defn- skey-state
  ^clojure.lang.Volatile [^SelectionKey skey]
  (.attachment skey))

(defn- db-lock
  ^Semaphore [deps server db-name]
  ((:get-lock deps) server db-name))

(defn- cleanup-failed-open-transaction!
  [deps server db-name runner kv-store ^Semaphore lock]
  (let [owned? (or (nil? runner)
                   (identical?
                     runner (get-in ((:dbs deps) server) [db-name :runner])))]
    (when owned?
      (try
        (when kv-store
          (try
            (i/abort-transact-kv kv-store)
            (i/close-transact-kv kv-store)
            (catch Throwable cleanup-error
              (log/warn
                "Failed to clean up remote transaction after open error"
                {:db-name db-name
                 :error-class (.getName ^Class (class cleanup-error))
                 :message (ex-message cleanup-error)}))))
        (when runner
          ((:halt-run deps) runner)
          ((:update-db deps) server db-name
           (fn [m]
             (if (identical? runner (:runner m))
               (dissoc m :runner :runner-skey :wlmdb :wstore :wdt-db
                        :notification-dirty?)
               m))))
        (finally (.release lock))))))

(defn- with-client-permissions!
  [deps server ^SelectionKey skey f]
  (let [{:keys [client-id write-bf wire-opts]} @(skey-state skey)
        {:keys [permissions]}                  ((:get-client deps)
                                                 server client-id)]
    (if permissions
      (f permissions)
      (do
        ((:remove-client deps) server client-id)
        (connection/write-message skey write-bf {:type :reconnect}
                                  wire-opts)))))

(defn- with-permission!
  [deps server skey req-act req-obj req-tgt denied-message f]
  (with-client-permissions!
    deps server skey
    (fn [permissions]
      (if (auth/has-permission? req-act req-obj req-tgt permissions)
        (f)
        (raise denied-message {})))))

(defn- privileged-server-option-key?
  [k]
  (contains? privileged-server-option-keys (c/canonical-wal-option-key k)))

(defn- with-privileged-server-options-permission!
  [deps server skey ks f]
  (if (some privileged-server-option-key? ks)
    (with-permission!
      deps server skey control-act server-obj nil
      (clojure.core/str
        "Server control permission is required to configure consensus HA or "
        "server-local options")
      f)
    (f)))

(defn- sys-conn
  [deps server]
  ((:sys-conn deps) server))

(defn- db-state
  [deps server db-name]
  ((:db-state deps) server db-name))

(defn- dt-store
  [deps server skey db-name writing?]
  ((:store deps) server skey db-name writing?))

(defn- ha-read-min-tx
  [message]
  (when-let [tx (:ha-read-min-tx message)]
    (when (integer? tx)
      (long tx))))

(defn- durable-dt-store-max-tx ^long
  [dt-store]
  (long
   (or (when (and connection/*read-db*
                  (instance? Store dt-store))
         (i/max-tx dt-store))
       (when (instance? Store dt-store)
         (try
           (when-let [durable-max-tx
                      (i/get-value (kv/raw-lmdb (.-lmdb ^Store dt-store))
                                   c/meta
                                   :max-tx
                                   :attr
                                   :long)]
             (try
               (st/sync-max-tx-floor! dt-store durable-max-tx)
               (catch Throwable _
                 nil))
             durable-max-tx)
           (catch Throwable _
             nil)))
       (try
         (i/max-tx dt-store)
         (catch Throwable _
           nil))
       0)))

(defn- dt-store-max-tx ^long
  [dt-store]
  (long
   (or (try
         (i/max-tx dt-store)
         (catch Throwable _
           nil))
       0)))

(defn- ha-read-retry-endpoints
  [db-state]
  (let [owner-node-id  (:ha-authority-owner-node-id db-state)
        owner-endpoint (or (get-in db-state
                                   [:ha-authority-lease :leader-endpoint])
                           (some->> (:ha-members db-state)
                                    (filter #(= owner-node-id (:node-id %)))
                                    first
                                    :endpoint))]
    (->> (cond-> []
           (and (string? owner-endpoint)
                (not (s/blank? owner-endpoint)))
           (conj owner-endpoint)
           :always
           (into (keep :endpoint (:ha-members db-state))))
         (remove s/blank?)
         distinct
         vec)))

(defn- ha-runtime-read-state?
  [state]
  (or (:ha-authority state)
      (:ha-role state)
      (:replica/read-only? state)))

(defn- ha-read-lease-error
  [state now-ms]
  (let [deadline-nanos (:ha-lease-local-deadline-nanos state)
        deadline-ms    (:ha-lease-local-deadline-ms state)
        now-nanos      (when (integer? deadline-nanos) (System/nanoTime))]
    (when (if (some? now-nanos)
            (>= (long now-nanos) (long deadline-nanos))
            (and (integer? deadline-ms)
                 (>= (long now-ms) (long deadline-ms))))
      {:reason                     :lease-expired
       :lease-until-ms             (:ha-lease-until-ms state)
       :lease-local-deadline-ms    deadline-ms
       :lease-local-deadline-nanos deadline-nanos
       :ha-authority-now-ms        (:ha-authority-now-ms state)
       :now-ms                     now-ms
       :now-nanos                  (or now-nanos (System/nanoTime))})))

(defn- ha-read-admission-error
  [db-name state follower?]
  (when (:ha-authority state)
    (let [role (:ha-role state)
          details
          (if (or (= :leader role) follower?)
            (let [now-ms (System/currentTimeMillis)]
              (cond
                (not (ha-auth/ha-authority-read-fresh? state now-ms))
                (ha-auth/ha-authority-read-failure-details state now-ms)

                (not (integer? (:ha-last-authority-refresh-ms state)))
                {:reason :authority-read-stale}

                (not (or (integer? (:ha-lease-local-deadline-nanos state))
                         (integer? (:ha-lease-local-deadline-ms state))))
                {:reason :lease-deadline-missing}

                (:ha-db-identity-mismatch? state)
                {:reason :db-identity-mismatch}

                (:ha-membership-mismatch? state)
                {:reason :membership-mismatch}

                (true? (:ha-clock-skew-paused? state))
                {:reason :clock-skew-paused
                 :ha-clock-skew-last-result (:ha-clock-skew-last-result state)}

                (and (not follower?)
                     (not= (:ha-node-id state)
                           (:ha-authority-owner-node-id state)))
                {:reason :owner-mismatch}

                :else (ha-read-lease-error state now-ms)))
            {:reason :not-leader})]
      (when details
        (merge {:error :ha/read-rejected
                :db-name db-name
                :ha-role role
                :ha-node-id (:ha-node-id state)
                :ha-authoritative-leader-node-id (:ha-authority-owner-node-id
                                                   state)
                :ha-authoritative-leader-endpoint (get-in state
                                                          [:ha-authority-lease
                                                            :leader-endpoint])
                :ha-retry-endpoints (ha-read-retry-endpoints state)
                :retryable? true}
               details)))))

(defn- follower-read? [state min-lsn]
  (and (some? min-lsn)
       (= :follower (:ha-role state))))

(defn- requested-read-lsn [message]
  (when (= :open-read-transaction (:type message))
    (:ha-min-lsn message)))

(defn- ensure-ha-read-floor!
  [deps server db-name writing? message dt-store]
  (when-not writing?
    (when-let [state (db-state deps server db-name)]
      (when-let [err (ha-read-admission-error
                       db-name state
                       (follower-read? state (requested-read-lsn message)))]
        (raise "HA read admission rejected" err))
      (when-let [min-tx (ha-read-min-tx message)]
        (let [min-tx       (long min-tx)
              max-tx       (durable-dt-store-max-tx dt-store)
              store-max-tx (dt-store-max-tx dt-store)]
          (when (< max-tx min-tx)
            (raise "HA read floor not satisfied"
                     {:error :ha/read-rejected
                      :reason :read-floor-not-satisfied
                      :retryable? true
                      :indeterminate? true
                      :db-name db-name
                      :ha-read-min-tx min-tx
                      :ha-local-max-tx max-tx
                      :ha-local-store-max-tx store-max-tx
                      :ha-role (:ha-role state)
                      :ha-node-id (:ha-node-id state)
                      :ha-authoritative-leader-node-id
                      (:ha-authority-owner-node-id state)
                      :ha-authoritative-leader-endpoint
                      (get-in state [:ha-authority-lease :leader-endpoint])
                      :ha-retry-endpoints
                      (ha-read-retry-endpoints state)}))))
      (when (and (instance? datalevin.interface.IStore dt-store)
                 (ha-runtime-read-state? state))
        (cache/refresh-cache-if-stale dt-store))
      (when (:ha-authority state) state))))

(defn- payload-lsn ^long [^Store store]
  (long (or (i/get-value (kv/raw-lmdb (.-lmdb store)) c/kv-info
                         c/wal-local-payload-lsn :keyword :data)
            0)))

(defn- synced-follower? [state lease ^long local]
  ;; A former leader can have a private tail. Require a successful replay
  ;; from this term covering the payload, even if the LSN alone looks fresh.
  (and (= :follower (:ha-role state))
       (not (:ha-follower-degraded? state))
       (nil? (:ha-follower-last-error state))
       (= (:ha-follower-last-applied-term state) (:term lease))
       (= (:ha-follower-leader-endpoint state) (:leader-endpoint lease))
       (some? (:leader-endpoint lease))
       (not= (:ha-node-id state) (:leader-node-id lease))
       (<= local (long (or (:ha-local-last-applied-lsn state) 0)))
       (< local (long (or (:ha-follower-next-lsn state) 0)))))

(defn- check-publication! [deps server db-name expected local min-lsn]
  ;; Data stays pinned. Authority must still be live before every frame.
  (let [state     (get ((:dbs deps) server) db-name)
        lease     (:ha-authority-lease state)
        confirmed (:leader-last-applied-lsn lease)
        follower? (follower-read? expected min-lsn)]
    (when-let [err (ha-read-admission-error db-name state follower?)]
      (raise "HA read admission rejected" err))
    (when-not (and (sha/same-ha-runtime-state?
                     state expected :ha-renew-loop-running?)
                   (some? (:db-identity lease))
                   (= (:ha-db-identity state) (:db-identity lease))
                   (some? (:ha-node-id state))
                   (some? (:leader-node-id lease))
                   (= (:ha-authority-owner-node-id state)
                      (:ha-authority-owner-node-id expected)
                      (:leader-node-id lease))
                   (integer? (:term lease))
                   (= (:ha-authority-term expected)
                      (:ha-authority-term state) (:term lease))
                   (if follower?
                     (and (synced-follower? expected lease local)
                          (synced-follower? state lease local))
                     (= (:ha-leader-term expected) (:ha-leader-term state)
                        (:term lease)))
                   (integer? confirmed)
                   (<= (long local) (long confirmed)))
      (raise "HA read includes data without authority confirmation"
             {:error :ha/read-rejected :reason :unconfirmed-read
              :retryable? true :db-name db-name
              :ha-local-payload-lsn local :ha-confirmed-lsn confirmed
              :ha-retry-endpoints (ha-read-retry-endpoints state)}))))

(defn- check-ha-read-publication! [deps server db-name expected store]
  (check-publication! deps server db-name expected (payload-lsn store) nil))

(defn- admitted-read [deps server db-name message store f]
  (let [state   (ensure-ha-read-floor! deps server db-name false message store)
        minimum (requested-read-lsn message)]
    (when (and minimum
               (not (and state
                         (instance? Store store))))
      (raise "An LSN floor requires a consensus HA database"
             {:error :ha/read-unsupported :db-name db-name}))
    (if (and state
             (instance? Store store))
      (let [local (payload-lsn store)]
        (when (and minimum
                   (< local (long minimum)))
          (raise "HA snapshot is behind the requested LSN"
                 {:error :ha/read-rejected :reason :read-lsn-not-satisfied
                  :retryable? true :db-name db-name :ha-min-lsn minimum
                  :ha-local-payload-lsn local}))
        (binding [connection/*before-response-send*
                  #(check-publication! deps server db-name state local minimum)]
          (f local)))
      (f nil))))

(defn- with-pinned-read [deps server db-name message store f]
  ;; Resolve the HA view first. Resolving it invalidates the thread reader.
  ;; A KV-only open can leave the Datalog runtime inactive.
  (let [db     (when (and (instance? Store store)
                          (:get-db deps))
                 ((:get-db deps) server db-name false))
        source (or db (if (instance? Store store) (.-lmdb ^Store store) store))]
    (d/with-read-transaction [view source]
      (binding [connection/*read-view* (when db view)
                connection/*read-db*   db-name]
        (admitted-read deps server db-name message store f)))))

(defn- with-ha-read-floor
  [deps server db-name writing? message store f]
  (cond
    ;; Explicit scopes already check their own snapshot on every frame.
    (or writing? connection/*read-db*) (f)

    (and (instance? Store store)
         (cmd/read-only? (:type message))
         (ha-runtime-read-state? (db-state deps server db-name)))
    (with-pinned-read deps server db-name message store (fn [_] (f)))

    :else
    (do (ensure-ha-read-floor! deps server db-name false message store)
        (f))))

(defn- kv-store
  [deps server skey db-name writing?]
  ((:lmdb deps) server skey db-name writing?))

(defn- write-complete!
  [deps skey]
  ((:write-message deps) skey {:type :command-complete}))

(defn- database-changed!
  [deps server db-name writing?]
  (let [state (db-state deps server db-name)]
    (if writing?
      (when-let [dirty? (:notification-dirty? state)]
        (vreset! dirty? true))
      (when-let [topic (:notifications state)]
        (notifications/publish! topic)))))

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

(defn- wire-safe-diagnostic
  [x]
  (cond
    (nil? x) nil
    (or (string? x)
        (keyword? x)
        (symbol? x)
        (number? x)
        (boolean? x)
        (uuid? x))
    x

    (instance? Throwable x)
    {:class (some-> x class .getName)
     :message (ex-message x)
     :data (wire-safe-diagnostic (ex-data x))}

    (map? x)
    (into {}
          (map (fn [[k v]]
                 [(wire-safe-diagnostic k)
                  (wire-safe-diagnostic v)]))
          x)

    (instance? java.util.Map x)
    (wire-safe-diagnostic (into {} x))

    (vector? x)
    (mapv wire-safe-diagnostic x)

    (set? x)
    (into #{} (map wire-safe-diagnostic) x)

    (sequential? x)
    (mapv wire-safe-diagnostic x)

    (instance? java.util.Collection x)
    (mapv wire-safe-diagnostic x)

    :else
    (str x)))

(defn- ha-rejoin-unconfirmed-local-tail
  [db-state txlog-watermarks txlog-lsn]
  (let [role               (:ha-role db-state)
        local-node-id      (:ha-node-id db-state)
        authority-owner-id (:ha-authority-owner-node-id db-state)
        authority-lsn*     (get-in db-state
                                   [:ha-authority-lease
                                    :leader-last-applied-lsn])
        authority-lsn      (long (or authority-lsn* 0))
        txlog-lsn          (long (or txlog-lsn 0))
        committed-lsn      (long (or (:last-committed-lsn txlog-watermarks)
                                     txlog-lsn
                                     0))
        durable-lsn        (long (or (:last-durable-lsn txlog-watermarks)
                                     txlog-lsn
                                     0))
        applied-lsn        (long (or (:last-applied-lsn txlog-watermarks)
                                     txlog-lsn
                                     0))
        max-local-lsn      (max committed-lsn durable-lsn applied-lsn)
        count-from-authority
        (fn [lsn]
          (long (max 0 (- (long lsn) authority-lsn))))
        rejoining-follower?
        (and (= :follower role)
             (integer? local-node-id)
             (integer? authority-owner-id)
             (not= (long local-node-id) (long authority-owner-id))
             (integer? authority-lsn*))
        ^long upper-bound  (count-from-authority max-local-lsn)]
    (when (and rejoining-follower?
               (< 0 upper-bound))
      {:ha-rejoin-unconfirmed-local-tail? true
       :ha-rejoin-unconfirmed-local-tail-lsn-count upper-bound
       :ha-rejoin-unconfirmed-local-committed-lsn-count
       (count-from-authority committed-lsn)
       :ha-rejoin-unconfirmed-local-durable-lsn-count
       (count-from-authority durable-lsn)
       :ha-rejoin-unconfirmed-local-applied-lsn-count
       (count-from-authority applied-lsn)
       :ha-rejoin-authority-confirmed-lsn authority-lsn
       :ha-rejoin-local-committed-lsn committed-lsn
       :ha-rejoin-local-durable-lsn durable-lsn
       :ha-rejoin-local-applied-lsn applied-lsn})))

(defn- internal-kv-dbi?
  [dbi-name]
  (= c/ha-client-ops dbi-name))

(defn- internal-kv-dbi-open?
  [kv dbi-name]
  (try
    (some? (i/get-dbi kv dbi-name false))
    (catch Exception _
      false)))

(defn- tx-response-count
  ^long [res]
  (+ (count (:tx-data res)) (count (:tempids res))))

(defn- write-tx-response!
  [deps skey res]
  (if (< (tx-response-count res) ^long c/+wire-datom-batch-size+)
    (write-result! deps skey res)
    (let [{:keys [tx-data tempids]} res
          response-meta             (dissoc res :tx-data :tempids)]
      ((:copy-out deps scopy/copy-out)
        skey (into (vec tx-data) tempids)
        c/+wire-datom-batch-size+ nil response-meta))))

(defn- with-runtime-store-read-access
  [deps server db-name f]
  (if-let [with-read-access (:with-db-runtime-store-read-access deps)]
    (with-read-access server db-name f)
    (f)))

(defn- with-best-effort-db-transaction-slot
  [deps server db-name f]
  (let [^Semaphore lock ((:get-lock deps) server db-name)]
    (if (.tryAcquire lock)
      (try
        (binding [kv/*server-write-slot-held?* true] (f))
        (finally
          (.release lock)))
      {:ok? false
       :skipped? true
       :reason :write-transaction-open
       :db-name db-name})))

(defn- acquire-db-transaction-slot!
  [deps server db-name ^Semaphore lock]
  (let [timeout-ms (long ((:transaction-lock-timeout-ms deps) server))]
    (when-not (.tryAcquire lock timeout-ms TimeUnit/MILLISECONDS)
      (raise "Database writer is busy; retry the request later"
             {:error :server/busy :reason :write-transaction-open
              :retryable? true :db-name db-name :timeout-ms timeout-ms}))))

(defn- with-direct-db-transaction-slot
  [deps server db-name writing? f]
  (if writing?
    (f)
    (group/with-confirmation
      (fn []
        (let [^Semaphore lock (db-lock deps server db-name)]
          (acquire-db-transaction-slot! deps server db-name lock)
          (try
            (binding [kv/*server-write-slot-held?* true] (f))
            (finally
              (.release lock))))))))

(defn- transient-runtime-store-error?
  [e]
  (boolean
    (some
      (fn [cause]
        (let [message   (or (ex-message cause) "")
              data      (or (ex-data cause) {})
              err-data  (or (:err-data data) {})
              cause-msg (or (:cause data) (:cause err-data) "")]
          (or (s/includes? message
                           "Please do not open multiple LMDB connections")
              (s/includes? message "LMDB env is closed")
              (s/includes? message "Invalid argument")
              (and (string? cause-msg)
                   (s/includes? cause-msg "Invalid argument")))))
      (take-while some? (iterate ex-cause e)))))

(defn- with-transient-runtime-store-retry
  [f]
  (loop [attempt 0]
    (let [outcome (try
                    {:ok? true
                     :value (f)}
                    (catch Throwable e
                      {:ok? false
                       :error e}))]
      (if (:ok? outcome)
        (:value outcome)
        (let [e       (:error outcome)
              attempt (long attempt)]
          (if (and (< attempt (long transient-runtime-store-max-attempts))
                   (transient-runtime-store-error? e))
            (let [attempt' (unchecked-inc attempt)]
              (Thread/sleep
               (unchecked-multiply
                (long transient-runtime-store-retry-sleep-ms)
                (long attempt')))
              (recur attempt'))
            (throw e)))))))

(defn- with-transient-runtime-store-skip
  [db-name op f]
  (try
    (with-transient-runtime-store-retry f)
    (catch Throwable e
      (if (transient-runtime-store-error? e)
        {:ok? false
         :skipped? true
         :reason :transient-runtime-store
         :operation op
         :db-name db-name}
        (throw e)))))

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

(defn- kv-handler [op & {:keys [copy? direct-write?]}]
  (let [respond! (if copy? write-or-copy-result! write-result!)]
    (fn [deps server skey {:keys [args writing?]}]
      (let [db-name (nth args 0)
            run     #(apply op (kv-store deps server skey db-name writing?)
                            (rest args))]
        (respond! deps skey
                  (if direct-write?
                    (with-direct-db-transaction-slot
                      deps server db-name writing? run)
                    (run)))))))

(defn- db-alter-permission!
  [deps server skey db-name denied-message f]
  (with-permission!
    deps
    server
    skey
    alter-act
    database-obj
    (auth/db-eid (sys-conn deps server) db-name)
    denied-message
    f))

(defn- require-db-alter [handler]
  (fn [deps server skey {:keys [args] :as message}]
    (db-alter-permission!
      deps server skey (first args)
      "Don't have permission to alter the database"
      #(handler deps server skey message))))

(defn- client-op-request
  [{:keys [client-op-id client-op-hash client-op-response-kind type]}]
  (let [present-keys (keep (fn [[k v]] (when (some? v) k))
                           [[:client-op-id client-op-id]
                            [:client-op-hash client-op-hash]
                            [:client-op-response-kind
                             client-op-response-kind]])]
    (cond
      (empty? present-keys)
      nil

      (= 3 (count present-keys))
      {:client-op-id  client-op-id
       :request-type  type
       :request-hash  client-op-hash
       :response-kind client-op-response-kind}

      :else
      (raise "Incomplete HA client op metadata"
               {:message-type type
                :present-keys present-keys
                :error        :ha/client-op-invalid-request}))))

(defn- client-op-cache
  [deps server db-name]
  (op-cache/prune!
    (or (:ha-client-op-cache (db-state deps server db-name))
        (:ha-client-op-cache
         ((:update-db deps) server db-name
          (fn [m]
            (if (:ha-client-op-cache m)
              m
              (assoc m :ha-client-op-cache (op-cache/create)))))))))

(defn- ^:redef read-committed-client-op-record
  [deps server skey db-name writing? client-op-id]
  (let [store (kv-store deps server skey db-name writing?)]
    (i/get-value store
                 c/ha-client-ops
                 (cop/kv-info-key client-op-id)
                 :string
                 :data)))

(defn- validate-client-op-record!
  [{:keys [client-op-id request-type request-hash response-kind]}
   record]
  (when (or (not= request-type (:request-type record))
            (not= request-hash (:request-hash record))
            (not= response-kind (:response-kind record)))
    (raise "HA client op id reused for a different request"
             {:error              :ha/client-op-conflict
              :client-op-id       client-op-id
              :request-type       request-type
              :request-hash       request-hash
              :response-kind      response-kind
              :existing-record    (select-keys record
                                               [:request-type
                                                :request-hash
                                                :response-kind])}))
  record)

(defn- await-pending-client-op!
  [client-op-id result-promise]
  (let [result (deref result-promise client-op-await-timeout-ms ::timeout)]
    (if (= ::timeout result)
      (raise "Timed out waiting for HA client op replay"
               {:error        :ha/client-op-timeout
                :client-op-id client-op-id
                :timeout-ms   client-op-await-timeout-ms})
      result)))

(defn- confirm-client-op-replay!
  [deps server skey db-name writing?]
  (when (and (not writing?)
             kvtx/*after-txlog-append-fn*
             (ha-runtime-read-state? (db-state deps server db-name)))
    ;; A locally committed record can be visible while its original caller is
    ;; still confirming. Cover the applied watermark read AFTER the record;
    ;; presence in LMDB alone is not sufficient to acknowledge a replay.
    (let [store (kv-store deps server skey db-name false)
          lsn   (kv/txlog-last-applied-lsn store)]
      (kvtx/*after-txlog-append-fn*
        {:operation :client-op-replay :txlog-lsn lsn}))))

(defn- with-idempotent-client-op
  [deps server skey db-name writing? message exec-fn]
  (if-let [request (client-op-request message)]
    (let [{:keys [client-op-id response-kind]}
          request
          cache                          (client-op-cache deps server db-name)
          ^ConcurrentHashMap pending-map (:pending cache)]
      (if-let [record (some->> client-op-id
                               (read-committed-client-op-record
                                deps server skey db-name writing?)
                               (validate-client-op-record! request))]
        (do
          (confirm-client-op-replay! deps server skey db-name writing?)
          {:replay?       true
           :response-kind response-kind
           :response      (cop/record-response record)})
        (let [result-promise (promise)
              pending-entry  {:request request
                              :result-promise result-promise}
              existing       (.putIfAbsent pending-map client-op-id
                                           pending-entry)]
          (if existing
            (let [_ (validate-client-op-record! request (:request existing))
                  {:keys [status response-kind response exception]}
                  (await-pending-client-op! client-op-id
                                            (:result-promise existing))]
              (case status
                :ok    {:replay?       true
                        :response-kind response-kind
                        :response      response}
                :error (throw exception)
                (raise "Unexpected pending HA client op state"
                         {:client-op-id client-op-id
                          :status       status})))
            (try
              (let [response (exec-fn request)]
                (op-cache/complete! cache pending-entry
                                    {:status        :ok
                                     :response-kind response-kind
                                     :response      response})
                {:replay?       false
                 :response-kind response-kind
                 :response      response})
              (catch Throwable t
                (op-cache/fail! cache pending-entry t)
                (throw t)))))))
    {:replay? false
     :response (exec-fn nil)}))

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

(def ^:private ha-membership-update-spec-keys
  #{:ha-members
    :ha-control-plane
    :ha-control-plane-voters
    :expected-membership-hash
    :clear-leases?
    :replace-voters?
    :timeout-ms})

(defn- merge-ha-control-plane-opts
  [base overlay]
  (let [base    (or base {})
        overlay (or overlay {})]
    (cond-> (merge base overlay)
      (or (contains? base :ha-control-plane)
          (contains? overlay :ha-control-plane))
      (assoc :ha-control-plane
             (merge (:ha-control-plane base)
                    (:ha-control-plane overlay))))))

(defn- validate-ha-membership-update-spec!
  [spec]
  (when-not (map? spec)
    (raise "HA membership update expects a map"
             {:error :ha/membership-update-invalid-request
              :spec spec}))
  (when-let [unknown (seq (remove ha-membership-update-spec-keys (keys spec)))]
    (raise "HA membership update contains unknown keys"
             {:error :ha/membership-update-invalid-request
              :unknown-keys (vec unknown)}))
  (when (and (contains? spec :ha-control-plane)
             (not (map? (:ha-control-plane spec))))
    (raise "HA membership update :ha-control-plane expects a map"
             {:error :ha/membership-update-invalid-request
              :ha-control-plane (:ha-control-plane spec)}))
  (when-let [extra-cp-keys
             (seq (remove #{:voters}
                          (keys (:ha-control-plane spec))))]
    (raise "HA membership update can only change :ha-control-plane :voters"
             {:error :ha/membership-update-invalid-request
              :unsupported-control-plane-keys (vec extra-cp-keys)}))
  spec)

(defn- ha-update-voters
  [old-control-plane spec]
  (cond
    (contains? spec :ha-control-plane-voters)
    (:ha-control-plane-voters spec)

    (contains? (:ha-control-plane spec) :voters)
    (get-in spec [:ha-control-plane :voters])

    :else
    (:voters old-control-plane)))

(defn- persistable-ha-control-plane
  [cp]
  (apply dissoc cp [:local-peer-id :raft-dir]))

(defn- ha-voter-peer-ids
  [voters]
  (mapv :peer-id voters))

(defn- same-peer-ids?
  [a b]
  (= (vec (sort a))
     (vec (sort b))))

(defn- rollback-ha-membership-local-opts!
  [store old-kvs]
  (try
    (i/assoc-opts store old-kvs)
    (catch Throwable e
      (log/error e "Failed to roll back local HA membership options"))))

(defn- ha-membership-update-plan
  [deps store db-state spec]
  (let [old-opts        (i/opts store)
        runtime-opts    ((:current-runtime-opts deps) db-state)
        base-opts       (merge-ha-control-plane-opts old-opts runtime-opts)
        old-control     (:ha-control-plane old-opts)
        runtime-control (:ha-control-plane base-opts)
        new-members     (if (contains? spec :ha-members)
                          (:ha-members spec)
                          (:ha-members old-opts))
        new-voters      (ha-update-voters old-control spec)
        validation-cp   (assoc runtime-control :voters new-voters)
        persist-cp      (persistable-ha-control-plane
                         (assoc old-control :voters new-voters))
        validation-opts (-> base-opts
                            (assoc :ha-members new-members
                                   :ha-control-plane validation-cp)
                            (dissoc :ha-membership-hash))
        new-hash        (vld/derive-ha-membership-hash validation-opts)
        validation-opts (assoc validation-opts
                               :ha-membership-hash new-hash)
        persist-kvs     {:ha-members new-members
                         :ha-control-plane persist-cp
                         :ha-membership-hash new-hash}
        old-kvs         {:ha-members (:ha-members old-opts)
                         :ha-control-plane old-control
                         :ha-membership-hash
                         (:ha-membership-hash old-opts)}]
    (vld/validate-ha-store-opts validation-opts)
    {:old-opts old-opts
     :old-kvs old-kvs
     :persist-kvs persist-kvs
     :runtime-opts validation-opts
     :membership-hash new-hash
     :voter-peer-ids (ha-voter-peer-ids new-voters)}))

(defn ha-update-membership!
  [deps server skey {:keys [args writing?]}]
  (let [db-name (u/lisp-case (nth args 0 nil))
        spec    (validate-ha-membership-update-spec! (nth args 1))]
    (when writing?
      (raise "HA membership update must be issued outside with-transaction"
               {:error :ha/membership-update-invalid-request
                :db-name db-name}))
    (db-alter-permission!
     deps server skey db-name
     "Don't have permission to alter the database"
     (fn []
       (with-permission!
         deps server skey control-act server-obj nil
         "Server control permission is required to update HA membership"
         (fn []
           (with-direct-db-transaction-slot
             deps server db-name false
             (fn []
               (let [store     (dt-store deps server skey db-name false)
                     db-state  (db-state deps server db-name)
                     authority (:ha-authority db-state)]
                 (when-not authority
                   (raise "Database is not running consensus HA"
                            {:error :ha/not-enabled
                             :db-name db-name}))
                 (let [{:keys [old-kvs persist-kvs runtime-opts
                               membership-hash voter-peer-ids]}
                       (ha-membership-update-plan deps store db-state spec)
                       current-hash  (ctrl/read-membership-hash authority)
                       expected-hash (or (:expected-membership-hash spec)
                                         current-hash)]
                   (when-not (= current-hash expected-hash)
                     (raise "HA membership update expected hash does not "
                            "match authority"
                              {:error :ha/membership-hash-mismatch
                               :db-name db-name
                               :expected expected-hash
                               :membership-hash current-hash
                               :requested-membership-hash membership-hash}))
                   (let [replace-voters? (not (false? (:replace-voters? spec)))
                         current-voters  (ctrl/read-voters authority)
                         voters-changed? (not (same-peer-ids?
                                               current-voters
                                               voter-peer-ids))]
                     (i/assoc-opts store persist-kvs)
                     (let [voters-result
                           (try
                             (when (and replace-voters?
                                        voters-changed?)
                               (ctrl/replace-voters!
                                authority
                                (vec voter-peer-ids)))
                             (catch Throwable t
                               (rollback-ha-membership-local-opts!
                                store old-kvs)
                               (throw t)))
                           update-result
                           (try
                             (ctrl/update-membership-hash!
                              authority
                              {:expected-membership-hash expected-hash
                               :membership-hash membership-hash
                               :clear-leases? (not (false?
                                                    (:clear-leases? spec)))
                               :timeout-ms (:timeout-ms spec)})
                             (catch Throwable t
                               (rollback-ha-membership-local-opts!
                                store old-kvs)
                               (throw t)))]
                       (when-not (:ok? update-result)
                         (rollback-ha-membership-local-opts! store old-kvs)
                         (raise "HA membership update was rejected by the "
                                "control plane"
                                  {:error :ha/membership-update-rejected
                                   :db-name db-name
                                   :result update-result}))
                       ((:add-store deps) server db-name store true
                                          runtime-opts)
                       (write-result!
                        deps
                        skey
                        (wire-safe-diagnostic
                         (cond-> {:ok? true
                                  :db-name db-name
                                  :membership-hash membership-hash
                                  :previous-membership-hash
                                  (:previous-membership-hash update-result)
                                  :cleared-leases
                                  (:cleared-leases update-result)
                                  :voters voter-peer-ids
                                  :voters-changed? voters-changed?
                                  :membership-updated?
                                  (:updated? update-result)}
                           voters-result
                           (assoc :voter-update voters-result))))))))))))))))

(defn set-schema
  [deps server skey {:keys [args writing?]}]
  (let [db-name (nth args 0)
        store   (dt-store deps server skey db-name writing?)
        db-name ((:store->db-name deps) server store)]
    (db-alter-permission!
      deps server skey db-name
      "Don't have permission to alter the database"
      (fn []
        (write-result!
          deps
          skey
          (with-direct-db-transaction-slot
            deps server db-name writing?
            (fn []
              (let [result (apply i/set-schema store (rest args))]
                (cache/refresh-cache store)
                result))))))))

(defn index-attr
  [deps server skey {:keys [args writing?]}]
  (let [[db-name attr] args]
    (db-alter-permission!
      deps server skey db-name
      "Don't have permission to alter the database"
      (fn []
        (write-result! deps skey
                       (with-direct-db-transaction-slot
                         deps server db-name writing?
                         (fn []
                           (let [store  (dt-store deps server skey db-name
                                                  writing?)
                                 result (i/index-attr store attr)]
                             (cache/refresh-cache store)
                             result))))))))

(defn- refresh-db-after-resize!
  [deps server db-name writing? previous]
  (let [wlmdb  (when writing?
                 (l/mark-write ((:get-kv-store deps) server db-name)))
        ;; Resize aborts the entire native transaction. Start replay from
        ;; committed schema and counters, as when opening the writer.
        store  ((:get-store deps) server db-name)
        store  (if writing? (st/transfer store wlmdb) store)
        new-db (db/carry-runtime-opts (db/new-db store) previous)]
    ((:update-db deps) server db-name
     (fn [m]
       (cond-> (assoc m (if writing? :wdt-db :dt-db) new-db)
         writing? (assoc :wlmdb wlmdb :wstore store))))))

(defn load-datoms
  [deps server skey {:keys [mode args writing?]}]
  (let [db-name (nth args 0)]
    (db-alter-permission!
      deps server skey db-name
      "Don't have permission to alter the database"
      (fn []
        (let [result
              (with-direct-db-transaction-slot
                deps server db-name writing?
                (fn []
                  (let [store    (dt-store deps server skey db-name writing?)
                        k        (if writing? :wdt-db :dt-db)
                        previous (get (db-state deps server db-name) k)
                        datoms   (case mode
                                   :copy-in (scopy/copy-in skey)
                                   :request (nth args 1)
                                   (raise "Missing :mode when loading datoms"
                                          {}))]
                    (try
                      (when (and writing?
                                 (seq datoms))
                        (kvtx/txlog-spool-pending!
                          (kv/raw-lmdb (.-lmdb ^Store store))))
                      (let [result (i/load-datoms store datoms)]
                        ;; Raw loads bypass transact*, so publish the new entity
                        ;; counter and invalidate queries before the next
                        ;; request.
                        (when (seq datoms)
                          (let [target (i/last-modified store)]
                            (st/mark-state-current! store target)
                            (cache/refresh-cache store target)
                            ((:update-db deps) server db-name
                             #(assoc % k (db/carry-runtime-opts
                                           (db/new-db store nil previous)
                                           previous)))
                            (database-changed! deps server db-name writing?)))
                        result)
                      (catch Exception e
                        (when (l/resized? e)
                          (refresh-db-after-resize!
                            deps server db-name writing? previous))
                        (throw e))))))]
          (if (= mode :copy-in)
            (write-complete! deps skey)
            (write-result! deps skey result)))))))

(def ^:dynamic ^:private *datalog-write-group* nil)
(def ^:dynamic ^:private *datalog-write-control* nil)

(defn- server-write-control
  "Attach one server-owned collector, admitting the physical batch through
  the existing transaction semaphore before taking the native writer lock."
  [deps server db-name store]
  (let [raw      (kv/raw-lmdb store)
        info     (i/kv-info raw)
        state    (db-state deps server db-name)
        ha?      (some? (:ha-mode @info))
        guarded? (and (= :leader (:ha-role state))
                      (inl/implements-protocol? ctrl/ILeaseAuthority
                                                (:ha-authority state))
                      cpp/*before-write-commit-fn*
                      kvtx/*after-txlog-append-fn*
                      kvtx/*commit-payload-ha-term*)]
    (when (and (not kv/*server-write-slot-held?*)
               (not (l/writing? raw))
               (not (Thread/holdsLock (l/write-txn raw)))
               (or (not (ha-runtime-read-state? state)) guarded?)
               (or (not ha?) guarded?))
      (locking info
        (when-not (:independent-control @info)
          (let [hooks
                {:server? true
                 :check-submission!
                 (fn []
                   (when (and (:ha-mode @info)
                              (not (and cpp/*before-write-commit-fn*
                                        kvtx/*after-txlog-append-fn*
                                        kvtx/*commit-payload-ha-term*)))
                     (raise "HA collector requires guarded server admission"
                            {:error :ha/write-rejected
                             :reason :missing-write-guards
                             :retryable? false})))
                 :wrap-batch!
                 (fn [execute _]
                   (let [^Semaphore lock (db-lock deps server db-name)]
                     (try (acquire-db-transaction-slot! deps server db-name
                                                        lock)
                          (catch Exception e (batch/cancel-before-dispatch! e)))
                     (try (execute) (finally (.release lock)))))
                 :publish-db!
                 (fn [committed]
                   ;; Publication replaces the Store wrapper, retaining the
                   ;; raw environment and its collector (including on resize
                   ;; and schema changes).
                   ((:update-db deps) server db-name
                    #(assoc % :dt-db committed :store (:store committed)))
                   (database-changed! deps server db-name false))}]
            (if-let [dt-db (:dt-db state)]
              (datalog/attach! dt-db hooks)
              (embedded/attach! store hooks))))
        (let [control (:independent-control @info)]
          (when (:server? control) control))))))

(defn- server-write-group
  [deps server db-name store kind]
  (let [state       (db-state deps server db-name)
        ha-guarded? (and (= :leader (:ha-role state))
                         (inl/implements-protocol? ctrl/ILeaseAuthority
                                                   (:ha-authority state))
                         (some? cpp/*before-write-commit-fn*)
                         (some? kvtx/*after-txlog-append-fn*))]
    (when (or (not (ha-runtime-read-state? state)) ha-guarded?)
      ;; Only omit the dispatch guards while selecting the queue. The runner
      ;; retains them around the physical commit: cached lease admission before
      ;; WAL append, then shared LSN confirmation before acknowledging callers.
      (binding [cpp/*before-write-commit-fn* nil
                kvtx/*after-txlog-append-fn* nil]
        (kv/write-group store kind ha-guarded?)))))

(defn- with-datalog-transaction-slot
  [deps server skey db-name writing? simulated? f]
  (let [lmdb (when-not (or writing? simulated?)
               (let [store (dt-store deps server skey db-name false)]
                 (when (instance? Store store) (.-lmdb ^Store store))))]
    (if-let [control (when lmdb
                       (server-write-control deps server db-name lmdb))]
      (binding [*datalog-write-control* control] (f))
      (if-let [g (when lmdb
                   (server-write-group deps server db-name lmdb
                                       :server-datalog))]
        (binding [*datalog-write-group* g] (f))
        (with-direct-db-transaction-slot deps server db-name writing? f)))))

(defn- commit-stamped-report [report ordered? independent?]
  (when report
    (binding [c/*ordered-datom-writes?*          ordered?
              st/*enforce-blind-unique-inserts?* false]
      (assoc report :db-after
             (db/commit-prepared-tx-data!
               (:db-after report) (:tx-data report) report independent?)))))

(defn- ^:redef prepare-server-tx
  ([db txs] (prepare-server-tx db txs (txcompile/stable-request-shape txs)))
  ([db txs request-shape]
  ;; Pure compilation returns ordinary declines; exceptions are defects and
  ;; must reach the caller. Only runtime operand binding retains a writer retry.
  (when-let [plan
             (or (db/admit db txs :capture {:request-shape request-shape})
                 (try
                   (db/admit db txs :server-binding)
                   (catch Exception e
                     (db/observe-tx-compiler!
                       :compiler-exception {:phase :server-binding
                                            :exception e})
                     (log/warn
                       e (clojure.core/str
                           "Server transaction operand binding failed; "
                           "retrying under the writer"))
                     nil)))]
    (db/observe-tx-compiler! :server-prepared {:db db :forms txs :plan plan})
    [:compiled plan txs request-shape])))

(defn- execute-compiled-request!
  [db prepared forms tx-meta request-shape]
  (let [report       (db/prepare-local-tx-data
                       db forms tx-meta (System/currentTimeMillis) prepared nil
                       {:stage? false :route? true :owned-max-eid (:max-eid db)
                        :request-shape request-shape})
        ordered?     (= :blind-insert (db/compiled-request-route report))
        independent? (db/request-storage-independent? report)]
    (commit-stamped-report (db/clear-compiled-request-route report) ordered?
                           independent?)))

(defn- ^:redef transact-prepared
  [db [kind prepared forms request-shape] tx-meta]
  (case kind
    :compiled
    (execute-compiled-request! db prepared forms tx-meta request-shape)

    nil))

(defn- scalar-prepared-request?
  "Use scalar collector bookkeeping for compiled scalar operands."
  [[kind outcome]]
  (and (identical? kind :compiled)
       (instance? TxPlan outcome)
       (contains? #{:scalar :scalar-operations :scalar-aliases}
                  (:strategy outcome))))

(defn- store-counters [^Store store max-eid max-tx]
  {:max-eid max-eid
   :max-tx max-tx
   :last-modified (i/last-modified store)
   :schema-revision (metadata/schema-revision (.-lmdb store))})

(defn- store-db-info [^Store store max-eid max-tx]
  (assoc (store-counters store max-eid max-tx) :opts (i/opts store)))

(defn- stamp-group-report [report]
  ;; Capture this request's counters before the next write advances them.
  ;; The private writing store closes before the response is sent.
  (let [{:keys [store max-eid max-tx]} (:db-after report)]
    (assoc report ::group-db-info (store-counters store max-eid max-tx))))

(defn- transact-group-member! [transact conn]
  (let [report (transact @conn)]
    (reset! conn (:db-after report))
    (stamp-group-report report)))

(defn- transact*
  ([deps db0 txs tx-meta s? server db-name writing?]
   (let [request-shape (when-not s? (txcompile/stable-request-shape txs))]
     (transact* deps db0 txs tx-meta s? server db-name writing?
                (when-not s? (prepare-server-tx db0 txs request-shape))
                request-shape)))
  ([deps db0 txs tx-meta s? server db-name writing? prepared]
   (transact* deps db0 txs tx-meta s? server db-name writing? prepared
              (or (nth prepared 3 nil)
                  (when-not s? (txcompile/stable-request-shape txs)))))
  ([deps db0 txs tx-meta s? server db-name writing? prepared request-shape]
   (try
     ;; Non-simulated paths already supply a private writer DB. Preserve its
     ;; pending indexes so general resolution sees preceding batch writes.
     ;; Simulations need fresh overlays because db0 is published to readers.
     (let [transact (fn [db]
                      (or (when-not s?
                            (or (transact-prepared db prepared (or tx-meta {}))
                                ;; A declined caller snapshot may become
                                ;; eligible
                                ;; under this writer's current schema/options.
                                (when-let [outcome (db/admit db txs :capture
                                                             {:request-shape
                                                                request-shape})]
                                  (transact-prepared
                                    db [:compiled outcome txs request-shape]
                                    (or tx-meta {})))))
                          (db/transact-tx-data
                            (db/->TxReport
                              db (if s? (db/transfer db (:store db)) db)
                              [] {} (or tx-meta {}))
                            txs s? nil request-shape)))]
       (cond
         *datalog-write-control*
         (let [conn (atom db0)]
           (if (scalar-prepared-request? prepared)
             ;; Scalar preparation retains pending datoms between requests.
             (datalog/run-scalar!
               *datalog-write-control* conn prepared txs tx-meta
               (fn [_ db prepared tx-meta]
                 (some-> (transact-prepared db prepared tx-meta)
                         stamp-group-report))
               (fn [tx _ _] (transact-group-member! transact tx)))
             (datalog/transact!
               *datalog-write-control* conn
               #(stamp-group-report (transact %))
               {:context {:datalog-prepare? true
                          :isolated? (st/synchronous-secondary-indexing?
                                       (:store db0))}})))

         *datalog-write-group*
         (group/submit!
           *datalog-write-group*
           (fn [execute]
             (with-direct-db-transaction-slot
               deps server db-name false
               (fn []
                 (let [conn     (atom (:dt-db (db-state deps server db-name)))
                       outcome  (d/with-transaction [tx conn]
                                  (if (group/batched?)
                                    (db/execute-write-group tx execute)
                                    (let [report (execute tx)]
                                      {:result report
                                       :changed? (boolean
                                                   (seq (:tx-data report)))})))
                       db-after @conn]
                   ((:update-db deps) server db-name
                    #(assoc % :dt-db db-after :store (:store db-after)))
                   (when (:changed? outcome)
                     (database-changed! deps server db-name false))
                   (:result outcome)))))
           #(transact-group-member! transact %))

         (or writing? s?)
         (transact db0)
         ;; Acquire the native writer before evaluating transaction functions.
         ;; Publish the new Store/DB only after commit; exceptions also roll
         ;; back
         ;; schema changes and :db/ensure failures within this request.
         :else
         (let [conn   (atom db0)
               report (d/with-transaction [tx conn]
                        (let [report (transact @tx)]
                          (reset! tx (:db-after report))
                          report))]
           (assoc report :db-before db0 :db-after @conn))))
     (catch Exception e
       (when (:resized (ex-data e))
         (refresh-db-after-resize! deps server db-name writing? db0))
       (throw e)))))

(defn- build-tx-response
  [deps server skey db-name txs simulated? writing? tx-meta response-kind
   prepared request-shape]
  (let [db-key     (if writing? :wdt-db :dt-db)
        db0        (get (db-state deps server db-name) db-key)
        report     (transact* deps db0 txs tx-meta simulated? server db-name
                              writing? prepared request-shape)
        db1        (:db-after report)
        group-info (::group-db-info report)
        eid        (or (:max-eid group-info) (:max-eid db1))
        ack?       (= response-kind cop/tx-data-ack-response-kind)]
    ;; Grouped writes publish once per batch. Simulations never publish.
    (when-not (or simulated? group-info)
      ((:update-db deps) server db-name
       #(cond-> (assoc % db-key db1)
          (not writing?) (assoc :store (:store db1))))
      (when (seq (:tx-data report))
        (database-changed! deps server db-name writing?)))
    (cond-> (if ack?
              {:result :transacted}
              {:tx-data (:tx-data report)
               :tempids (assoc (:tempids report) :max-eid eid)})
      (and (not ack?)
           (:new-attributes report))
      (assoc :new-attributes (:new-attributes report))

      (not= response-kind cop/tx-data-response-kind)
      (assoc :db-info
             (or group-info
                 (let [store (dt-store deps server skey db-name writing?)]
                   (store-counters store eid (i/max-tx store))))))))

(defn- client-op-metadata
  [{:keys [client-op-id request-type request-hash response-kind] :as op}]
  (when op
    (cop/tx-meta client-op-id request-type request-hash response-kind)))

(defn- transact-response
  [deps server skey {:keys [mode args writing?] :as message} response-kind]
  (let [db-name (nth args 0)
        ack?    (= response-kind cop/tx-data-ack-response-kind)]
    (db-alter-permission!
      deps server skey db-name
      "Don't have permission to alter the database"
      (fn []
        (let [simulated? (last args)
              requested  (:client-op-response-kind message)]
          (when (and ack?
                     (or simulated?
                         (and requested
                              (not= response-kind requested))))
            (raise "Invalid transaction acknowledgement request"
                   {:error :ha/client-op-invalid-request}))
          (let [{:keys [response replay?]}
                (with-idempotent-client-op
                  deps server skey db-name writing? message
                  (fn [client-op]
                    (let [txs (case mode
                                :copy-in (scopy/copy-in skey)
                                :request (nth args 1)
                                (raise "Missing :mode when transact data" {}))
                          request-shape
                          (when-not simulated?
                            (txcompile/stable-request-shape txs))
                          prepared
                          (when-not simulated?
                            (prepare-server-tx
                              (get (db-state deps server db-name)
                                   (if writing? :wdt-db :dt-db))
                              txs request-shape))]
                      (with-datalog-transaction-slot
                        deps server skey db-name writing? simulated?
                        #(build-tx-response
                           deps server skey db-name txs simulated? writing?
                           (client-op-metadata client-op)
                           response-kind prepared request-shape)))))]
            (if (or replay? ack?)
              (write-result! deps skey response)
              (write-tx-response! deps skey response))))))))

(defn tx-data
  [deps server skey message]
  (transact-response deps server skey message cop/tx-data-response-kind))

(defn db-info
  [deps server skey {:keys [args writing?] :as message}]
  (let [db-name  (nth args 0)
        dt-store (dt-store deps server skey db-name writing?)]
    (with-ha-read-floor deps server db-name writing? message dt-store
      #(write-result! deps skey
                      (store-db-info dt-store (i/init-max-eid dt-store)
                                     (durable-dt-store-max-tx dt-store))))))

(defn tx-data+db-info
  [deps server skey message]
  (transact-response deps server skey message
                     cop/tx-data+db-info-response-kind))

(defn tx-data-prepared
  [deps server skey {:keys [args writing?] :as message}]
  (let [db-name                 (nth args 0)
        {:keys [input tx-meta]} (nth args 2)]
    (db-alter-permission!
      deps server skey db-name "Don't have permission to alter the database"
      (fn []
        (when (and (:client-op-response-kind message)
                   (not= cop/tx-data+db-info-response-kind
                         (:client-op-response-kind message)))
          (raise "Invalid prepared transaction response kind"
                 {:error :ha/client-op-invalid-request}))
        (let [{:keys [response replay?]}
              (with-idempotent-client-op
                deps server skey db-name writing? message
                (fn [client-op]
                  (let [database (get (db-state deps server db-name)
                                      (if writing? :wdt-db :dt-db))
                        compiled (prepared/write-template!
                                   skey message
                                   (prepare/make-prepare-ctx database))
                        rows     (template/input-rows compiled input)
                        outcome  (template/bind-template compiled rows)
                        forms
                        (if outcome (template/request-input compiled rows)
                          (template/materialize compiled rows))
                        metadata (merge (when (map? tx-meta) tx-meta)
                                        (client-op-metadata client-op))]
                    (with-datalog-transaction-slot
                      deps server skey db-name writing? false
                      #(build-tx-response deps server skey db-name forms
                                          false writing? metadata
                                          cop/tx-data+db-info-response-kind
                                          (when outcome
                                            [:compiled outcome forms]) nil)))))]
          (if replay? (write-result! deps skey response)
            (write-tx-response! deps skey response)))))))

(defn tx-data-ack
  [deps server skey message]
  (transact-response deps server skey message cop/tx-data-ack-response-kind))

(defn open-kv
  [deps server skey message]
  ((:open-server-store deps) server skey message c/kv-type))

(defn register-type
  [deps server skey {:keys [args writing?]}]
  (let [[db-name type-name definition] args]
    (db-alter-permission!
      deps server skey db-name
      "Don't have permission to register a custom type in the database"
      (fn []
        (write-result!
          deps skey
          (with-direct-db-transaction-slot
            deps server db-name writing?
            (fn []
              (d/register-type
                (kv-store deps server skey db-name writing?)
                type-name (b/deserialize definition)))))))))

(defn open-dbi
  [deps server ^SelectionKey skey {:keys [args writing?]}]
  (let [{:keys [client-id]}     @(skey-state skey)
        [db-name dbi-name opts] args
        target                  (auth/db-eid (sys-conn deps server) db-name)]
    (with-client-permissions!
      deps server skey
      (fn [permissions]
        (when-not (auth/has-permission? view-act database-obj target
                                        permissions)
          (raise "Don't have permission to open the database" {}))
        ;; An owner can omit :writing? and wait on its own slot. Reply
        ;; directly because throwing from the runner aborts the transaction.
        (if (or writing?
                (identical? skey (:runner-skey (db-state deps server db-name))))
          ((:write-message deps) skey cmd/dbi-open-in-transaction)
          (let [kv (kv-store deps server skey db-name false)]
            (with-direct-db-transaction-slot
              deps server db-name false
              (fn []
                (if (auth/has-permission? alter-act database-obj target
                                          permissions)
                  (i/open-dbi kv dbi-name opts)
                  (let [installed (i/dbi-opts kv dbi-name)]
                    (when-not (and installed
                                   (= installed (merge installed opts)))
                      (raise "Don't have permission to alter the database" {}))
                    (i/get-dbi kv dbi-name false)))))
            ((:update-client deps) server client-id
             (fn [m] (update-in m [:stores db-name :dbis] conj dbi-name)))
            (write-complete! deps skey)))))))

(defn list-dbis
  [deps server skey {:keys [args writing?]}]
  (let [kv      (kv-store deps server skey (nth args 0) writing?)
        visible (into [] (remove internal-kv-dbi?) (i/list-dbis kv))]
    (write-result! deps skey visible)))

(defn- visible-stat
  [kv dbi-name]
  (cond-> (i/stat kv dbi-name)
    (and (nil? dbi-name)
         (internal-kv-dbi-open? kv c/ha-client-ops))
    (update :entries dec)))

(defn stat
  [deps server skey {:keys [args writing?]}]
  (let [[db-name dbi-name] args]
    (write-result! deps skey
                   (visible-stat (kv-store deps server skey db-name writing?)
                                 dbi-name))))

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

(defonce ^:private ^Map read-cache-store-ids
  (Collections/synchronizedMap (WeakHashMap.)))

(defn kv-read-cache-token
  [deps server skey {:keys [args]}]
  (let [kv       (kv/raw-lmdb (kv-store deps server skey (first args) false))
        store-id (locking read-cache-store-ids
                   (or (.get read-cache-store-ids kv)
                       (let [id (UUID/randomUUID)]
                         (.put read-cache-store-ids kv id)
                         id)))]
    (write-result! deps skey
                   [store-id (or (snapshot/revision kv)
                                 (cpp/committed-txn-id kv))
                    {:custom-dbis (or (:custom-dbis @(i/kv-info kv)) #{})}])))

(defn drop-dbi
  [deps server ^SelectionKey skey {:keys [args writing?]}]
  (let [{:keys [client-id]} @(skey-state skey)
        db-name             (nth args 0)
        kv                  (kv-store deps server skey db-name writing?)
        args                (rest args)
        dbi-name            (first args)]
    (with-direct-db-transaction-slot
      deps server db-name writing?
      (fn []
        (i/drop-dbi kv dbi-name)))
    ((:update-client deps) server client-id
     (fn [m]
       (update-in m [:stores db-name :dbis] disj dbi-name)))
    (write-complete! deps skey)))

(defn- copy-temp-directory
  []
  (str (try
         (Files/createTempDirectory
           "copy-" (into-array FileAttribute
                              [(PosixFilePermissions/asFileAttribute
                                 (PosixFilePermissions/fromString
                                   "rwx------"))]))
         (catch UnsupportedOperationException _
           (Files/createTempDirectory "copy-" (make-array FileAttribute 0))))))

(defn copy
  [deps server skey {:keys [args standalone? writing?] :as message}]
  (when writing?
    (raise "Cannot capture an open write transaction"
           {:error :copy/write-transaction-open}))
  (let [[db-name compact?]
        args
        options    (when-let [options (:copy-options deps)] (options server))
        timeout-ms (long (or (:copy-timeout-ms options) 60000))
        deadline   (+ (System/nanoTime) (* timeout-ms 1000000))
        started-ms (System/currentTimeMillis)
        catalog-id (volatile! nil)
        tf         (copy-temp-directory)]
    (try
      (let [capture-meta
            (loop []
              (when (>= (System/nanoTime) deadline)
                (raise "Copy capture timed out waiting for indexes"
                       {:error :copy/capture-timeout :timeout-ms timeout-ms}))
              (let [result
                    ((:with-maintenance-source deps)
                     server db-name message
                     (fn [catalog]
                       (vreset! catalog-id (:db/id catalog))
                       (with-permission! deps server skey view-act database-obj
                                         (:db/id catalog)
                         "Don't have permission to copy the database"
                                         (constantly true)))
                     (fn [source]
                       (capture/attempt!
                         source tf compact?
                         {:standalone? standalone?
                          :observer (or (:copy-phase-observer options)
                                        (fn [_ _]))
                          :with-writer #(with-direct-db-transaction-slot
                                         deps server db-name false %)
                          :authorize-write!
                          (fn []
                            (let [{:keys [client-id]} @(skey-state skey)
                                  permissions
                                  (:permissions
                                    ((:get-client deps) server client-id))]
                              (when-not (auth/has-permission?
                                          alter-act database-obj @catalog-id
                                          permissions)
                                (raise "Index capture requires database "
                                       "alter permission"
                                       {:error :copy/alter-required
                                        :db-name db-name}))))
                          :admit-write
                          (fn [f]
                            (try ((:with-index-write-admission deps)
                                   server message f)
                                 (catch Exception e
                                   (if (= :replica/read-only
                                          (:error (ex-data e)))
                                     (throw
                                       (ex-info (clojure.core/str
                                                  "Capture requires writes o"
                                                  "n a read-only source")
                                                {:error :copy/read-only-source}
                                                e))
                                     (throw e)))))})))]
                (if (= :retry result)
                  (do (Thread/sleep 10) (recur))
                  result)))
            completed-ms (System/currentTimeMillis)
            copy-meta    (scopy/finalize-copy!
                           tf db-name
                           (merge capture-meta
                                  {:started-ms started-ms
                                   :completed-ms completed-ms
                                   :duration-ms (- completed-ms started-ms)}))
            path         (Paths/get tf (into-array String [c/data-file-name]))]
        ((:copy-server-file-out! deps scopy/copy-file-out)
          skey path copy-meta))
      (finally
        (try (scopy/cleanup-copy-tmp-dir! tf)
             (catch Throwable e
               (log/warn e "Unable to delete temporary copy directory"
                         {:path tf})))))))

(def ^:private kv-ops
  "KV interface ops shared by direct wire dispatch and batch-kv calls."
  {:get-value            i/get-value
   :get-rank             i/get-rank
   :get-by-rank          i/get-by-rank
   :sample-kv            i/sample-kv
   :get-first            i/get-first
   :get-first-n          i/get-first-n
   :get-range            i/get-range
   :key-range            i/key-range
   :key-range-count      i/key-range-count
   :key-range-list-count i/key-range-list-count
   :range-count          i/range-count
   :get-list             i/get-list
   :list-count           i/list-count
   :in-list?             i/in-list?
   :list-range           i/list-range
   :list-range-count     i/list-range-count
   :list-range-first     i/list-range-first
   :list-range-first-n   i/list-range-first-n
   :custom-range-page    kv/read-custom-range-page})

(defn- kv-read-handler [op op-fn]
  (cond
    (= op :get-range)
    (fn [deps server ^SelectionKey skey {:keys [args writing?]}]
      (let [store (kv-store deps server skey (nth args 0) writing?)]
        (if (and (= 6 (count args))
                 (get-in @(.attachment skey) [:wire-opts :storage-read?]))
          (try
            (write-or-copy-result!
              deps skey (apply kv/read-range-result store (rest args)))
            (catch clojure.lang.ExceptionInfo e
              (if (enc/copy-required? e)
                ;; The frame is rolled back and its snapshot released before
                ;; this fallback. Preserve the ordinary large-result protocol.
                (write-or-copy-result! deps skey
                                       (apply op-fn store (rest args)))
                (throw e))))
          (write-or-copy-result! deps skey (apply op-fn store (rest args))))))
    (#{:key-range :get-list :list-range} op)
    (kv-handler op-fn :copy? true)
    (= op :get-value)
    (fn [deps server ^SelectionKey skey {:keys [args writing?] :as message}]
      (let [store    (kv-store deps server skey (nth args 0) writing?)
            reader   (prepared/reader! skey message)
            encoded? (get-in @(.attachment skey) [:wire-opts :storage-read?])]
        (write-result!
          deps skey
          (cond
            reader (reader store (nth args 2) encoded?)
            (and (= 6 (count args))
                 encoded?)
            (kv/read-value-result store (nth args 1) (nth args 2)
                                  (nth args 3) (nth args 4) (nth args 5))
            :else (apply op-fn store (rest args))))))
    :else (kv-handler op-fn)))

(defn- run-batch-kv-call
  [kv-store call]
  (let [[op & op-args] call]
    (if-let [op-fn (get kv-ops op)]
      (apply op-fn kv-store op-args)
      (raise "Unsupported batch-kv call"
               {:call op :call-args op-args}))))

(defn batch-kv
  [deps server skey {:keys [args writing?]}]
  (let [[db-name calls] args
        kv-store        (kv-store deps server skey db-name writing?)]
    (when-not (sequential? calls)
      (raise "batch-kv calls must be a sequential collection"
               {:calls calls}))
    (write-result!
      deps
      skey
      (mapv
        (fn [call]
          (when-not (sequential? call)
            (raise "Each batch-kv call must be a vector [op & args]"
                     {:call call}))
          (run-batch-kv-call kv-store call))
        calls))))

(defn- serve-read-transaction! [deps server skey db-name message]
  (let [store   (dt-store deps server skey db-name false)
        release ((:acquire-transaction-slot! deps) server)]
    (try
      (connection/with-snapshot-deadline skey
        (fn []
          (with-pinned-read deps server db-name message store
            (fn [lsn]
              (let [view connection/*read-view*
                    info (cond-> {}
                           view (assoc :db-counters
                                       (select-keys view [:max-tx :max-eid]))
                           (requested-read-lsn message)
                           (assoc :ha-snapshot-lsn lsn))]
                (if (seq info)
                  (write-result! deps skey info)
                  (write-complete! deps skey)))
              ;; Never resume ordinary dispatch after a failed read loop.
              (try
                (if (connection/*serve-read* db-name)
                  (let [guard connection/*before-response-send*]
                    (fn []
                      (binding [connection/*before-response-send* guard]
                        (write-complete! deps skey))))
                  (do (connection/close! skey) nil))
                (catch Throwable t
                  (connection/close! skey)
                  (throw t)))))))
      (finally (release)))))

(defn- open-read-transaction
  [deps server skey {:keys [args] :as message}]
  (let [[db-name] args]
    (when (or (not (string? db-name))
              (and (contains? message :ha-min-lsn)
                   (not (pos-int? (:ha-min-lsn message))))
              (not= db-name (or (:db-name message) db-name))
              (seq (:transaction-owners @(skey-state skey))))
      (raise "Invalid read transaction" {:error :transaction/invalid-open}))
    (with-permission!
      deps server skey view-act database-obj
      (auth/db-eid (sys-conn deps server) db-name)
      "Don't have permission to read the database"
      (fn []
        ;; Release the reader and slot before acknowledging close. The
        ;; acknowledgement still needs the original snapshot's HA guard.
        (when-let [ack! (serve-read-transaction! deps server skey db-name
                                                message)]
          (ack!))))))

(defn- missing-read-transaction [_ _ _ _]
  (raise "No read transaction on this connection"
         {:error :transaction/snapshot-lost}))

(defn- open-transaction!
  [deps server skey db-name datalog?]
  (db-alter-permission!
    deps server skey db-name
    "Don't have permission to alter the database"
    (fn []
      (let [release-slot! ((:acquire-transaction-slot! deps) server)
            runner*       (volatile! nil)]
        (try
          (let [^Semaphore lock (db-lock deps server db-name)]
            (acquire-db-transaction-slot! deps server db-name lock)
            (let [kv-store* (volatile! nil)]
              (try
                (let [{:keys [store kv-store wlmdb]}
                      ((:open-write-txn-with-retry deps) server db-name)
                      _      (vreset! kv-store* kv-store)
                      state  (db-state deps server db-name)
                      ;; Both KV and Datalog writers read their base before
                      ;; they can see their own staged changes.
                      _      (when (:ha-authority state)
                               (check-ha-read-publication!
                                 deps server db-name state store))
                      tx-state
                      (cond-> {:wlmdb wlmdb :release-slot! release-slot!
                               :notification-dirty? (volatile! false)}
                        datalog?
                        (merge
                          (let [wstore (st/transfer store wlmdb)
                                opts ((:current-runtime-opts deps) state)]
                            {:wstore wstore
                             :wdt-db ((:new-runtime-db deps) wstore opts)})))
                      runner ((:write-txn-runner deps) server db-name skey
                                                       tx-state)]
                  (vreset! runner* runner)
                  ;; This thread returns to its own socket read loop. Later
                  ;; transaction calls execute inline on the same native owner.
                  (write-complete! deps skey))
                (catch Throwable t
                  (cleanup-failed-open-transaction!
                    deps server db-name @runner* @kv-store* lock)
                  (throw t)))))
          (catch Throwable t
            ;; Once installed, the runner releases its slot on halt.
            (when-not @runner* (release-slot!))
            (throw t)))))))

(defn open-transact-kv
  [deps server skey {:keys [args]}]
  (open-transaction! deps server skey (nth args 0) false))

(defn- finish-transaction!
  "Run on the owning transaction runner. A denied commit must still abort and
  release the writer slot; permission revocation must not prevent owner abort."
  [deps server skey db-name close-type commit? return-info?]
  (let [kv-store        ((:get-kv-store deps) server db-name)
        opening-state   (get ((:dbs deps) server) db-name)
        ^Semaphore lock (:lock opening-state)
        aborted?        (volatile! false)
        completed?
        (group/with-confirmation
          (fn []
            (try
              (if commit?
                (let [closing? (volatile! false)]
                  (try
                    (db-alter-permission!
                      deps server skey db-name
                      "Don't have permission to alter the database"
                      (fn []
                        (vreset! closing? true)
                        (let [status (i/close-transact-kv kv-store)]
                          (when (= close-type :close-transact)
                            ((:add-store deps)
                             server db-name
                             (st/transfer (:wstore opening-state) kv-store)))
                          (when (and (= :committed status)
                                     (some-> (:notification-dirty?
                                               opening-state) deref))
                            (database-changed! deps server db-name false))
                          (if (and return-info?
                                   (= :committed status))
                            (let [db (:dt-db (db-state deps server db-name))]
                              {:db-info (store-db-info (:store db) (:max-eid db)
                                                       (:max-tx db))})
                            true))))
                    (finally
                      ;; Permission denial can throw or send :reconnect without
                      ;; calling the commit callback. Both paths need rollback.
                      (when-not @closing?
                        (i/abort-transact-kv kv-store)
                        (i/close-transact-kv kv-store)))))
                (do
                  (i/abort-transact-kv kv-store)
                  (i/close-transact-kv kv-store)
                  (vreset! aborted? true)))
              (finally
                ((:halt-run deps) (:runner opening-state))
                ((:update-db deps) server db-name
                 (fn [m]
                   (dissoc m :runner :runner-skey :wlmdb :wstore :wdt-db
                           :notification-dirty?)))
                (when @aborted?
                  (vswap! (skey-state skey) assoc-in
                          [:aborted-transaction-closes db-name] close-type))
                (.release lock)))))]
    (cond
      (true? completed?) (write-complete! deps skey)
      (:db-info completed?) (write-result! deps skey completed?))))

(defn close-transact-kv
  [deps server skey {:keys [args]}]
  (finish-transaction! deps server skey (nth args 0) :close-transact-kv true
                       false))

(defn abort-transact-kv
  [deps server skey {:keys [args]}]
  (finish-transaction! deps server skey (nth args 0) :close-transact-kv false
                       false))

(defn open-transact
  [deps server skey {:keys [args]}]
  (open-transaction! deps server skey (nth args 0) true))

(defn close-transact
  [deps server skey {:keys [args]}]
  (finish-transaction! deps server skey (nth args 0) :close-transact true
                       (true? (nth args 1 nil))))

(defn abort-transact
  [deps server skey {:keys [args]}]
  (finish-transaction! deps server skey (nth args 0) :close-transact false
                       false))

(defn sync
  [deps server skey {:keys [args]}]
  (let [db-name  (nth args 0)
        force    (nth args 1)
        kv-store ((:get-kv-store deps) server db-name)]
    (db-alter-permission!
      deps server skey db-name
      "Don't have permission to alter the database"
      (fn []
        (with-direct-db-transaction-slot
          deps server db-name false
          (fn []
            (i/sync kv-store force)))
        (write-complete! deps skey)))))

(defn- ha-watermark-details
  [db-state]
  (reduce (fn [details k] (assoc details k (get db-state k)))
          {}
          [:ha-membership-hash
           :ha-authority-membership-hash
           :ha-membership-mismatch?
           :ha-demotion-reason
           :ha-demotion-details
           :ha-demoted-at-ms
           :ha-demotion-drain-until-ms
           :udf-ready?
           :udf-missing
           :udf-readiness-token
           :ha-follower-next-lsn
           :ha-follower-last-batch-size
           :ha-follower-last-sync-ms
           :ha-follower-leader-endpoint
           :ha-follower-source-endpoint
           :ha-follower-source-order
           :ha-follower-last-bootstrap-ms
           :ha-follower-bootstrap-source-endpoint
           :ha-follower-bootstrap-snapshot-last-applied-lsn
           :ha-follower-degraded?
           :ha-follower-degraded-reason
           :ha-follower-last-error
           :ha-follower-last-error-details
           :ha-follower-next-sync-not-before-ms
           :ha-clock-skew-paused?
           :ha-clock-skew-last-observed-ms
           :ha-clock-skew-last-result
           :ha-lease-until-ms
           :ha-last-authority-refresh-ms
           :ha-authority-read-ok?
           :ha-promotion-last-failure
           :ha-promotion-failure-details
           :ha-rejoin-promotion-blocked?
           :ha-rejoin-promotion-blocked-until-ms
           :ha-rejoin-promotion-cleared-ms
           :ha-candidate-since-ms
           :ha-candidate-delay-ms
           :ha-candidate-pre-cas-wait-until-ms
           :ha-promotion-wait-before-cas-ms]))

(defn- local-ha-diagnostics [state store probe?]
  (when (and probe?
             (i/closed-kv? store))
    (raise "Replication watermark is unavailable"
           {:error :ha/store-unavailable :retryable? true}))
  (kv/with-metadata-reader store
    (fn []
      (let [runtime (when (:ha-authority state)
                      (dha/fresh-ha-local-watermark-snapshot state store))
            max-tx  (when (and runtime
                               (not probe?)
                               (instance? Store (:store state)))
                      (st/transaction-max-tx store))
            log     (if probe?
                      {:last-applied-lsn (or (:watermark-lsn runtime)
                                             (kv/txlog-last-applied-lsn store))}
                      (kv/txlog-watermarks store))]
        [log (:local-last-applied-lsn runtime) (:payload-lsn runtime)
         max-tx]))))

(defn ha-watermark
  [deps server skey {:keys [args writing?]}]
  (let [db-name   (nth args 0)
        kv-store  (kv-store deps server skey db-name writing?)
        db-state  (db-state deps server db-name)
        authority (:ha-authority db-state)
        probe?    (= :replication (nth args 1 nil))
        [txlog-watermarks runtime-lsn payload-lsn max-tx]
        (try
          (with-transient-runtime-store-retry
            #(local-ha-diagnostics db-state kv-store probe?))
          (catch Throwable e
            ;; Status is best effort. Peers must not use a cached position
            ;; as evidence of a readable replication source.
            (when (or probe? (not (transient-runtime-store-error? e)))
              (throw e))
            [nil (when authority (:ha-local-last-applied-lsn db-state))]))
        txlog-lsn (long (or (:last-applied-lsn txlog-watermarks) 0))
        watermark
        (cond-> {:last-applied-lsn (long (or runtime-lsn txlog-lsn))
                 :txlog-last-applied-lsn txlog-lsn
                 :ha-runtime? (boolean authority)
                 :ha-authority-owner-node-id (:ha-authority-owner-node-id
                                               db-state)
                 :ha-authority-term (:ha-authority-term db-state)}
          authority
          (merge (ctrl/node-role-status authority)
                 {:ha-local-last-applied-lsn runtime-lsn
                  :ha-local-payload-lsn payload-lsn
                  :ha-role (:ha-role db-state)})
          max-tx (assoc :ha-local-max-tx max-tx))]
    (write-result!
      deps skey
      (if probe?
        watermark
        (wire-safe-diagnostic
          (merge watermark (ha-watermark-details db-state)
                 (ha-rejoin-unconfirmed-local-tail db-state txlog-watermarks
                                                   txlog-lsn)))))))

(defn- run-kv-maintenance!
  [deps server skey db-name operation]
  (let [store ((:get-kv-store deps) server db-name)]
    (db-alter-permission!
      deps server skey db-name
      "Don't have permission to alter the database"
      (fn []
        (write-result! deps skey
                       (with-direct-db-transaction-slot
                         deps server db-name false #(operation store)))))))

(defn force-txlog-sync!
  [deps server skey {:keys [args]}]
  (run-kv-maintenance! deps server skey (nth args 0) kv/force-txlog-sync!))

(defn force-lmdb-sync!
  [deps server skey {:keys [args]}]
  (run-kv-maintenance! deps server skey (nth args 0) kv/force-lmdb-sync!))

(defn create-snapshot!
  [deps server skey {:keys [args]}]
  (run-kv-maintenance! deps server skey (nth args 0) kv/create-snapshot!))

(defn gc-txlog-segments!
  [deps server skey {:keys [args] :as message}]
  (let [db-name (nth args 0)
        retain-floor-lsn
        (nth args 1 nil)
        opts    (merge (when (map? retain-floor-lsn) retain-floor-lsn)
                       (nth args 2 {}))
        floor   (if (map? retain-floor-lsn) (:retain-floor-lsn retain-floor-lsn)
                  retain-floor-lsn)]
    (when-not (or (nil? (:dry-run? opts)) (boolean? (:dry-run? opts)))
      (raise "GC dry-run flag must be boolean" {:error :admin/invalid-options}))
    ((:with-maintenance-source deps)
     server db-name message
     (fn [catalog]
       (with-permission! deps server skey alter-act database-obj
                         (:db/id catalog)
         "Don't have permission to alter the database" (constantly true)))
     (fn [source]
       (let [kv-store (if (instance? Store source) (.-lmdb ^Store source)
                        source)]
         (write-result!
           deps skey
           (with-direct-db-transaction-slot
             deps server db-name false
             #(kv/gc-txlog-segments! kv-store floor opts))))))))

(defn- change-retention-floor!
  "Resolve the store inside each write attempt under runtime read access.
  Only replica updates can skip a busy writer or a transient store error."
  ([deps server skey db-name change]
   (change-retention-floor! deps server skey db-name nil change))
  ([deps server skey db-name replica-op change]
   (let [apply! #(change ((:get-kv-store deps) server db-name))
         run!   (fn []
                  (if replica-op
                    (with-transient-runtime-store-skip
                      db-name replica-op
                      #(with-best-effort-db-transaction-slot
                         deps server db-name apply!))
                    (with-direct-db-transaction-slot
                      deps server db-name false apply!)))]
     (db-alter-permission!
       deps server skey db-name
       "Don't have permission to alter the database"
       #(write-result! deps skey
                       (with-runtime-store-read-access
                         deps server db-name run!))))))

(defn txlog-update-snapshot-floor!
  [deps server skey {:keys [args]}]
  (let [snapshot-lsn (nth args 1)
        previous-lsn (nth args 2 nil)]
    (change-retention-floor!
      deps server skey (nth args 0)
      #(kv/txlog-update-snapshot-floor! % snapshot-lsn previous-lsn))))

(defn txlog-clear-snapshot-floor!
  [deps server skey {:keys [args]}]
  (change-retention-floor!
    deps server skey (nth args 0) kv/txlog-clear-snapshot-floor!))

(defn txlog-update-replica-floor!
  [deps server skey {:keys [args]}]
  (let [replica-id  (nth args 1)
        applied-lsn (nth args 2)]
    (change-retention-floor!
      deps server skey (nth args 0) :txlog-update-replica-floor!
      #(kv/txlog-update-replica-floor! % replica-id applied-lsn))))

(defn txlog-clear-replica-floor!
  [deps server skey {:keys [args]}]
  (let [replica-id (nth args 1)]
    (change-retention-floor!
      deps server skey (nth args 0) :txlog-clear-replica-floor!
      #(kv/txlog-clear-replica-floor! % replica-id))))

(defn txlog-pin-backup-floor!
  [deps server skey {:keys [args]}]
  (let [pin-id     (nth args 1)
        floor-lsn  (nth args 2)
        expires-ms (nth args 3 nil)]
    (change-retention-floor!
      deps server skey (nth args 0)
      #(kv/txlog-pin-backup-floor! % pin-id floor-lsn expires-ms))))

(defn txlog-unpin-backup-floor!
  [deps server skey {:keys [args]}]
  (let [pin-id (nth args 1)]
    (change-retention-floor!
      deps server skey (nth args 0) #(kv/txlog-unpin-backup-floor! % pin-id))))

(defn- client-op-row
  [{:keys [client-op-id request-type request-hash response-kind]} response]
  (cop/committed-record-tx
    client-op-id
    (cop/committed-record request-type request-hash response-kind response)))

(defn- submit-kv-group! [deps server db-name store g op]
  (group/submit!
    g
    (fn [execute]
      (with-direct-db-transaction-slot
        deps server db-name false
        #(l/with-transaction-kv [tx store] (execute tx))))
    op))

(defn- kv-write-op [rows dbi kt vt client-op result]
  (if client-op
    ;; A replay record targets a separate DBI. Name each user row before
    ;; appending the record to the same batch.
    (let [named (if dbi (mapv #(l/->kv-tx-data % dbi kt vt) rows) rows)
          txs   (conj named (client-op-row client-op result))]
      #(i/transact-kv % txs))
    #(i/transact-kv % dbi rows kt vt)))

(defn- transact-kv-rows!
  [deps server db-name store writing? inline? op]
  (let [standalone? (and inline?
                         (not writing?))]
    (if (and standalone?
             (server-write-control deps server db-name store))
      ;; The local write entry point handles custom types after admission.
      (op store)
      (if-let [g (when standalone?
                   (server-write-group deps server db-name store :server-kv))]
        (submit-kv-group! deps server db-name store g op)
        (with-direct-db-transaction-slot deps server db-name writing?
          #(op store))))))

(defn transact-kv
  [deps server skey {:keys [mode args writing?] :as message}]
  (let [db-name (nth args 0)
        store   (kv-store deps server skey db-name writing?)
        inline? (= :request mode)]
    (db-alter-permission!
      deps server skey db-name
      "Don't have permission to alter the database"
      (fn []
        (let [{:keys [response]}
              (with-idempotent-client-op
                deps server skey db-name writing? message
                (fn [client-op]
                  (let [rows
                        (case mode
                          :copy-in (scopy/copy-in skey)
                          :request (nth args 2)
                          (raise "Missing :mode when transacting kv" {}))
                        dbi    (nth args 1)
                        kt     (nth args 3 nil)
                        vt     (nth args 4 nil)
                        result (when inline? :transacted)
                        op     (kv-write-op rows dbi kt vt client-op result)]
                    (transact-kv-rows! deps server db-name store writing?
                                       inline? op)
                    (when (seq rows)
                      (database-changed! deps server db-name writing?))
                    result)))]
          (if inline?
            (write-result! deps skey response)
            (write-complete! deps skey)))))))

(defn clear-dbi
  [deps server skey {:keys [args writing?]}]
  (let [[db-name dbi-name] args
        store              (kv-store deps server skey db-name writing?)]
    ;; Attach before taking the server slot; the admin path uses that slot
    ;; directly and serializes with the collector through the native lock.
    (when-not writing? (server-write-control deps server db-name store))
    (write-result! deps skey
                   (with-direct-db-transaction-slot
                     deps server db-name writing?
                     #(i/clear-dbi store dbi-name)))))

(defn- apply-kv-update!
  [deps server skey {:keys [args writing?] :as message} client-op]
  (let [[db-name dbi k _ kt vt f-args] args
        store (kv-store deps server skey db-name writing?)
        f     (prepared/update-function! skey message)
        op    (fn [tx]
                (apply kv/update-kv tx dbi k f kt vt f-args)
                (when client-op
                  (i/transact-kv tx [(client-op-row client-op :transacted)]))
                :transacted)]
    (if-let [control (when-not writing?
                       (server-write-control deps server db-name store))]
      (if-let [update-op
               (when (:update! control)
                 (kv/update-request
                   store dbi k f kt vt f-args
                   (when client-op [(client-op-row client-op :transacted)])))]
        ((:update! control) update-op)
        ((:body! control) op nil))
      (if-let [g (when-not writing?
                   (server-write-group deps server db-name store :server-kv))]
        (submit-kv-group! deps server db-name store g op)
        (with-direct-db-transaction-slot
          deps server db-name writing?
          #(l/with-transaction-kv [tx store] (op tx)))))
    (database-changed! deps server db-name writing?)
    :transacted))

(defn update-kv
  [deps server skey {:keys [args writing?] :as message}]
  (let [db-name (first args)]
    (db-alter-permission!
      deps server skey db-name
      "Don't have permission to alter the database"
      (fn []
        (let [{:keys [response]}
              (with-idempotent-client-op
                deps server skey db-name writing? message
                #(apply-kv-update! deps server skey message %))]
          (write-result! deps skey response))))))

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

(defn replica-status
  [deps server skey {:keys [args] :as _message}]
  (let [db-name (u/lisp-case (nth args 0 nil))
        m       ((:db-state deps) server db-name)]
    (if m
      (write-result! deps skey (replica-status-value db-name m))
      (raise "Database is not open" {:db-name db-name}))))

(defn- acknowledge-legacy-sampling
  ;; Older clients may send :stop-sampling after the store has closed.
  [deps _server skey _message]
  (write-result! deps skey nil))

(def ^:private base-handler-map
  {:authentication authentication
   :db-changes db-changes
   :disconnect disconnect
   :set-client-id set-client-id
   :create-user create-user
   :reset-password reset-password
   :drop-user drop-user
   :list-users list-users
   :create-role create-role
   :drop-role drop-role
   :list-roles list-roles
   :create-database create-database
   :close-database close-database
   :drop-database drop-database
   :list-databases list-databases
   :list-databases-in-use list-databases-in-use
   :admin-status admin-status
   :assign-role assign-role
   :withdraw-role withdraw-role
   :list-user-roles list-user-roles
   :grant-permission grant-permission
   :revoke-permission revoke-permission
   :list-role-permissions list-role-permissions
   :list-user-permissions list-user-permissions
   :query-system query-system
   :show-clients show-clients
   :disconnect-client disconnect-client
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
   :set-schema set-schema
   :index-attr index-attr
   :datalog-register-type register-type
   :init-max-eid (dt-handler i/init-max-eid)
   :max-tx (dt-handler i/max-tx)
   :swap-attr
   (require-db-alter (with-function-arg
                       (dt-handler i/swap-attr :direct-write? true)))
   :del-attr (require-db-alter (dt-handler i/del-attr :direct-write? true))
   :rename-attr
   (require-db-alter (dt-handler i/rename-attr :direct-write? true))
   :datom-count (dt-handler i/datom-count)
   :load-datoms load-datoms
   :tx-data tx-data
   :db-info db-info
   :tx-data+db-info tx-data+db-info
   :tx-data-prepared tx-data-prepared
   :tx-data-ack tx-data-ack
   :open-read-transaction open-read-transaction
   :close-read-transaction missing-read-transaction
   :open-transact open-transact
   :close-transact close-transact
   :abort-transact abort-transact
   :set-env-flags
   (require-db-alter (kv-handler i/set-env-flags :direct-write? true))
   :get-env-flags (kv-handler i/get-env-flags)
   :sync sync
   :ha-watermark ha-watermark
   :ha-update-membership! ha-update-membership!
   :txlog-watermarks (kv-handler kv/txlog-watermarks)
   :open-tx-log (kv-handler kv/open-tx-log)
   :open-tx-log-rows (kv-handler kv/open-tx-log-rows)
   :open-tx-log-batch (kv-handler kv/open-tx-log-batch)
   :read-commit-marker (kv-handler kv/read-commit-marker)
   :verify-commit-marker! (kv-handler kv/verify-commit-marker!)
   :force-txlog-sync! force-txlog-sync!
   :force-lmdb-sync! force-lmdb-sync!
   :create-snapshot! create-snapshot!
   :list-snapshots (kv-handler kv/list-snapshots)
   :snapshot-scheduler-state (kv-handler kv/snapshot-scheduler-state)
   :txlog-retention-state (kv-handler kv/txlog-retention-state)
   :gc-txlog-segments! gc-txlog-segments!
   :txlog-update-snapshot-floor! txlog-update-snapshot-floor!
   :txlog-clear-snapshot-floor! txlog-clear-snapshot-floor!
   :txlog-update-replica-floor! txlog-update-replica-floor!
   :txlog-clear-replica-floor! txlog-clear-replica-floor!
   :txlog-pin-backup-floor! txlog-pin-backup-floor!
   :txlog-unpin-backup-floor! txlog-unpin-backup-floor!
   :replica-status replica-status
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
   :open-kv open-kv
   :close-kv close
   :closed-kv? (kv-handler i/closed-kv?)
   :open-dbi open-dbi
   :register-type register-type
   :clear-dbi (require-db-alter clear-dbi)
   :drop-dbi (require-db-alter drop-dbi)
   :copy copy
   :open-transact-kv open-transact-kv
   :close-transact-kv close-transact-kv
   :abort-transact-kv abort-transact-kv
   :transact-kv transact-kv
   :update-kv update-kv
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
  {:list-dbis list-dbis
   :stat stat
   :kv-read-cache-token kv-read-cache-token
   :entries (kv-handler i/entries)
   :batch-kv batch-kv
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
                           (assoc m op (kv-read-handler op impl)))
                         kv-read-handlers kv-ops)]
    (reduce-kv (fn [m op handler] (assoc m op (guard-kv-read handler)))
               base-handler-map reads)))

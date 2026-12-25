;;
;; Copyright (c) Huahai Yang. All rights reserved.
;; The use and distribution terms for this software are covered by the
;; Eclipse Public License 2.0 (https://opensource.org/license/epl-2-0)
;; which can be found in the file LICENSE at the root of this distribution.
;; By using this software in any fashion, you are agreeing to be bound by
;; the terms of this license.
;; You must not remove this notice, or any other, from this software.
;;
(ns ^:no-doc datalevin.server
  "Database server with one owning thread per connection and role based access
  control"
  (:refer-clojure :exclude [sync])
  (:require
   [datalevin.inline :as inl]
   [datalevin.util :as u :refer [raise]]
   [datalevin.core :as d]
   [datalevin.db :as db]
   [datalevin.db.read-cache :as cache]
   [datalevin.udf :as udf]
   [datalevin.custom-data :as custom]
   [datalevin.native-value :as nv]
   ;; Programmatic servers must register serialized function readers too;
   ;; the CLI loading the interpreter is not sufficient for embedded servers.
   [datalevin.interpret]
   [datalevin.lmdb :as l]
   [datalevin.binding.cpp :as cpp]
   [datalevin.binding.cpp.lifecycle :as kv-lifecycle]
   [datalevin.protocol :as p]
   [datalevin.storage :as st]
   [datalevin.storage.options :as store-opts]
   [datalevin.ha :as dha]
   [datalevin.server.auth :as auth]
   [datalevin.server.connection :as connection]
   [datalevin.server.deps :as sdeps]
   [datalevin.server.dispatch :as sdisp]
   [datalevin.server.event-loop :as event]
   [datalevin.server.handlers :as sh]
   [datalevin.server.ha :as sha]
   [datalevin.server.replica :as sync]
   [datalevin.server.resources :as resources]
   [datalevin.server.session :as sess]
   [datalevin.server.store-open :as open
    :refer [close-store db-dir ensure-ha-client-op-dbi-open! open-owned-kv
            open-owned-store runtime-db-store store-closed? usable-store]]
   [datalevin.kv :as kv]
   [datalevin.replica :as replica]
   [datalevin.constants :as c]
   [datalevin.command :as cmd]
   [datalevin.server.context :as context]
   [datalevin.server.prepared :as prepared]
   [datalevin.interface :as i]
   [taoensso.timbre :as log]
   [clojure.string :as s])
  (:import
   [java.nio.channels Selector SelectionKey
    ServerSocketChannel SocketChannel]
   [java.net InetAddress InetSocketAddress]
   [java.util Map Set]
   [java.util.function BiFunction]
   [java.util.concurrent.atomic AtomicBoolean]
   [java.util.concurrent Executors ExecutorService
    ConcurrentLinkedQueue ConcurrentHashMap CountDownLatch Semaphore TimeUnit
    ThreadPoolExecutor ThreadPoolExecutor$AbortPolicy SynchronousQueue]
   [java.util.concurrent.locks ReentrantReadWriteLock]
   [datalevin.db DB]
   [datalevin.storage Store]
   [datalevin.interface ILMDB IStore]))

(defprotocol IServer
  (start [srv] "Start the server. Repeated calls while running are harmless.
  A stopped instance cannot be restarted; call create for a new instance.")
  (stop [srv] "Release server resources, including before the first start.
  Repeated calls are harmless. Concurrent lifecycle calls are serialized."))

;; Public authentication exports. Internal calls go to server.auth.

(def salt auth/salt)

(def password-hashing auth/password-hashing)

(def password-matches? auth/password-matches?)

(defn- reopen-store
  [store]
  (cond
    (instance? IStore store)
    (let [env-dir (i/dir store)]
      (when-not (store-closed? store)
        (try
          (close-store store)
          (catch Throwable _
            nil)))
      (dha/recover-ha-local-store-dir-if-needed! env-dir)
      (open-owned-store env-dir (i/schema store) (i/opts store)))

    (instance? ILMDB store)
    (let [env-dir  (i/env-dir store)
          env-opts (i/env-opts store)]
      (when-not (store-closed? store)
        (try
          (close-store store)
          (catch Throwable _
            nil)))
      (ensure-ha-client-op-dbi-open!
        (open-owned-kv env-dir env-opts)))

    :else
    (raise "Unknown store" {})))

(defn- closed-store-race?
  [t store]
  (or (try
        (store-closed? store)
        (catch Throwable _
          true))
      (and t
           (s/includes? (or (ex-message t) "")
                        "LMDB env is closed"))))

(defn- transient-write-open-race?
  [t store]
  (or (closed-store-race? t store)
      (and t
           (instance? Store store)
           (s/includes? (or (ex-message t) "")
                        "Invalid argument"))))

(declare get-store get-kv-store add-store)

(defn- open-write-txn-with-retry
  [server db-name]
  (loop [attempt 0]
    (let [store    (get-store server db-name)
          kv-store (get-kv-store server db-name)
          tx-lock  (l/write-txn kv-store)
          result
          (locking kv-store
            ;; Keep explicit write-txn opens on the same LMDB monitor as
            ;; txlog floor bookkeeping and `with-transaction-kv` so
            ;; background one-shot writes cannot race shared write state.
            (locking tx-lock
              (try
                (ensure-ha-client-op-dbi-open! kv-store)
                ;; Saved sessions may list only a subset of the durable
                ;; catalog. Restoring a missing DBI handle opens a native
                ;; catalog transaction; do that before owning the writer
                ;; so a later transactional read cannot wait on itself.
                (doseq [dbi (i/list-dbis kv-store)]
                  (i/get-dbi kv-store dbi false))
                {:ok? true
                 :store store
                 :kv-store kv-store
                 :wlmdb (i/open-transact-kv kv-store)}
                (catch Throwable t
                  {:ok? false
                   :store store
                   :error t}))))]
      (if (:ok? result)
        result
        (let [t (:error result)]
          (if (and (zero? attempt)
                   (transient-write-open-race? t store))
            (do
              (add-store server db-name (reopen-store store))
              (recur (inc attempt)))
            (throw t)))))))

(defn- privileged-server-options
  [opts]
  (not-empty
   (vec (filter #(contains? (or opts {}) %)
                auth/privileged-server-option-keys))))

(defn- require-control-for-privileged-server-options!
  [permissions opts]
  (when-let [options (privileged-server-options opts)]
    (when-not (auth/has-permission? ::control ::server nil permissions)
      (raise
       "Server control permission is required to configure consensus HA or s"
       "erver-local options"
       {:error :server/privileged-options
        :options options}))))

(defmacro wrap-permission
  [req-act req-obj req-tgt message & body]
  `(let [{:keys [~'client-id ~'write-bf ~'wire-opts]}
         @(~'.attachment ~'skey)
         ~'ch                    (~'.channel ~'skey)
         {:keys [~'permissions]} (get-client ~'server ~'client-id)]
     (if ~'permissions
       (if (auth/has-permission? ~req-act ~req-obj ~req-tgt ~'permissions)
         (do ~@body)
         (raise ~message {}))
       (do
         (sess/remove-client session-deps ~'server ~'client-id)
         (connection/write-message ~'skey ~'write-bf
                                   {:type :reconnect} ~'wire-opts)))))

(declare start-server!
         remove-store with-db-runtime-store-swap
         abort-run cleanup-connection-transactions!
         cleanup-abandoned-transaction!
         session-deps dispatch-deps ha-deps
         stop-ha-background-loops! shutdown-server!)

(def session-dbi sess/session-dbi)

(defn- shutdown-executor!
  [^ExecutorService es label]
  ;; Interrupts cannot skip termination or restart either five-second budget.
  (let [interrupted?
        (volatile! (Thread/interrupted))
        await! (fn []
                 (let [deadline (+ (System/nanoTime) 5000000000)]
                   (loop []
                     (let [result
                           (try
                             (.awaitTermination es
                                                (max 0 (- deadline
                                                          (System/nanoTime)))
                                                TimeUnit/NANOSECONDS)
                             (catch InterruptedException _
                               (vreset! interrupted? true)
                               ::interrupted))]
                       (if (= ::interrupted result) (recur) result)))))]
    (try
      (.shutdown es)
      (when-not (await!)
        (log/warn label "did not terminate in 5s, forcing shutdown")
        (.shutdownNow es)
        (when-not (await!)
          (log/warn label "did not terminate after forced shutdown")))
      (finally
        (when @interrupted? (.interrupt (Thread/currentThread)))))))

(defn- default-worker-thread-count
  []
  (let [cpus (.availableProcessors (Runtime/getRuntime))]
    (-> (* 4 cpus)
        (max 16)
        (min 128))))

(defn- configured-runner-thread-count
  [worker-threads worker-queue-size]
  ;; Retain validation of legacy options. Requests no longer use worker pools;
  ;; worker-threads only supplies the legacy default for background/txn limits.
  (doseq [[option value] [[:worker-threads worker-threads]
                          [:worker-queue-size worker-queue-size]]]
    (when (and (some? value)
               (not (pos-int? value)))
      (raise "Server execution limit must be positive" {option value})))
  (or worker-threads (default-worker-thread-count)))

(defn- bounded-runner-executor
  [threads option]
  (when-not (pos-int? threads)
    (raise "Server runner thread count must be positive" {option threads}))
  ;; Long-lived jobs cannot wait behind other long-lived jobs. Reject before
  ;; opening a transaction or starting a background loop when all slots are
  ;; used.
  (ThreadPoolExecutor. 0 (int threads) 60 TimeUnit/SECONDS
                       (SynchronousQueue.) (ThreadPoolExecutor$AbortPolicy.)))

(deftype Server [^AtomicBoolean running
                 ^int port
                 ^String root
                 ^long idle-timeout
                 ^ServerSocketChannel server-socket
                 ^Selector selector
                 ^ConcurrentLinkedQueue register-queue
                 ^ExecutorService dispatcher
                 ;; Legacy constructor slot; production uses the background
                 ;; executor here. Requests run on their connection threads.
                 ^ExecutorService work-executor
                 sys-conn
                 ;; client session data, a map of
                 ;; client-id -> { ip, uid, username, roles, permissions,
                 ;;                last-active,
                 ;;                stores -> { db-name -> {datalog?
                 ;;                                        dbis -> #{dbi-name}}}
                 ;;                engines -> #{ db-name }
                 ;;                indices -> #{ db-name }
                 ;;                dt-dbs -> #{ db-name } }
                 ^ConcurrentHashMap clients
                 ;; db state data, a map of
                 ;; db-name -> { store, search engine, vector index,
                 ;;              datalog db, lock, write txn runner,
                 ;;              and writing variants of stores }
                 dbs
                 ;; :created, :running, or :stopped. Its monitor serializes
                 ;; lifecycle calls; event/worker loops only read running.
                 lifecycle
                 execution]
  IServer
  (start [server]
    (start-server! server {}))

  (stop [server]
    (locking lifecycle
      (when-not (= :stopped @lifecycle)
        (reset! lifecycle :stopped)
        (.set running false)
        (.countDown ^CountDownLatch (:event-loop-stop execution))
        (shutdown-server! server)))))

#_{:clj-kondo/ignore [:redefined-var]}
(defn ^:no-doc ->Server
  "Preserve the constructor used by server fixtures."
  ([running port root idle-timeout server-socket selector register-queue
    dispatcher work-executor sys-conn clients dbs]
   (->Server running port root idle-timeout server-socket selector
             register-queue
             dispatcher work-executor sys-conn clients dbs
             {:routing work-executor :transactions work-executor
              :background work-executor :lock-timeout-ms 1000}))
  ([^AtomicBoolean running port root idle-timeout server-socket selector
    register-queue dispatcher work-executor sys-conn clients dbs execution]
   (Server. running port root idle-timeout server-socket selector register-queue
            dispatcher work-executor sys-conn clients dbs
            (atom (if (.get running) :running :created))
            (assoc execution
                   :session-maintenance
                   (or (:session-maintenance execution)
                       (Executors/newSingleThreadExecutor))
                   :connection-maintenance
                   (or (:connection-maintenance execution)
                       (Executors/newSingleThreadExecutor))
                   :connection-limits
                   (or (:connection-limits execution) (connection/limits {}))
                   :event-loop-stop (CountDownLatch. 1)
                   :connections (ConcurrentHashMap/newKeySet)
                   :connection-keys (ConcurrentHashMap.)
                   :connection-threads (ConcurrentHashMap.)
                   :db-open-locks (ConcurrentHashMap.)
                   :db-runtime-locks (ConcurrentHashMap.)))))

(defn- shutdown-server!
  [^Server server]
  (let [^Selector selector (.-selector server)
        interrupted?       (volatile! (Thread/interrupted))
        failure            (volatile! nil)
        cleanup!           (fn [f]
                             (try
                               (f)
                               (catch Throwable t
                                 (when (instance? InterruptedException t)
                                   (vreset! interrupted? true))
                                 (if-let [^Throwable first-error @failure]
                                   (when-not (identical? first-error t)
                                     (.addSuppressed first-error t))
                                   (vreset! failure t)))
                               (finally
                                 ;; Carry executor-wait interrupts through the
                                 ;; rest of cleanup without cancelling storage
                                 ;; I/O.
                                 (when (Thread/interrupted)
                                   (vreset! interrupted? true)))))]
    (try
      ;; A failed close must not skip the remaining resources now that the
      ;; lifecycle is terminal. Report the first failure after all cleanup.
      ;; A closed selector has already discarded its keys. Wake all runners and
      ;; retain socket ownership independently so terminal failure can clean up.
      (doseq [[db-name {:keys [runner]}] (.-dbs server)
              :when runner]
        (cleanup! #(abort-run runner
                             (fn [] (cleanup-abandoned-transaction!
                                      server db-name runner)))))
      (cleanup! #(stop-ha-background-loops! server))
      (cleanup! #(.wakeup selector))
      (cleanup!
        #(when (.isOpen selector)
           (doseq [skey (.keys selector)]
             (cleanup! (fn [] (cleanup-connection-transactions! server skey)))
             (cleanup! (fn [] (connection/close! skey))))))
      (cleanup! #(.close ^ServerSocketChannel (.-server-socket server)))
      (cleanup! #(.close selector))
      (cleanup! #(shutdown-executor! (.-dispatcher server) "Server dispatcher"))
      (cleanup! #(shutdown-executor! (:session-maintenance (.-execution server))
                                    "Server session maintenance"))
      (cleanup! #(shutdown-executor! (:connection-maintenance
                                       (.-execution server))
                                    "Server connection maintenance"))
      ;; Acceptance has stopped. Cancel every owner, then join it before stores
      ;; close; each owner aborts its native transaction in its read-loop
      ;; finally.
      (doseq [key (vals (:connection-keys (.-execution server)))]
        (cleanup! #(connection/close! key)))
      (doseq [^Thread thread (vals (:connection-threads (.-execution server)))]
        (cleanup!
          #(loop []
             (when-not (try
                         (.join thread)
                         true
                         (catch InterruptedException _
                           (vreset! interrupted? true)
                           false))
               (recur)))))
      (doseq [^SocketChannel ch (:connections (.-execution server))]
        (cleanup! #(.close ch)))
      (.clear ^Set (:connections (.-execution server)))
      (loop []
        (when-let [[^SocketChannel ch] (.poll ^ConcurrentLinkedQueue
                                            (.-register-queue server))]
          (cleanup! #(.close ch))
          (recur)))
      (cleanup! #(shutdown-executor! (.-work-executor server)
                                    "Server worker executor"))
      (doseq [executor (distinct (vals (select-keys (.-execution server)
                                                  [:routing :transactions
                                                   :background])))
              :when (not (identical? executor (.-work-executor server)))]
        (cleanup! #(shutdown-executor! executor
                                       "Server routing/runner executor")))
      (doseq [db-name (keys (.-dbs server))]
        (cleanup! #(remove-store server db-name)))
      (cleanup! #(sess/flush-sessions! session-deps server))
      (cleanup! #(d/close (.-sys-conn server)))
      (cleanup! #(kv-lifecycle/unregister-shutdown-root! (.-root server)
                                                         server))
      (if-let [t @failure]
        (throw t)
        (log/info "Datalevin server shuts down."))
      (finally
        (when @interrupted? (.interrupt (Thread/currentThread)))))))

(defn- get-client [^Server server client-id]
  (sess/get-client (.-clients server) client-id))

(defn- get-stores
  [^Server server]
  (into {}
        (keep (fn [[db-name _]]
                (when-let [store (get-store server db-name)]
                  [db-name store])))
        (.-dbs server)))

(defn- store-from-state
  [m writing?]
  (if writing?
    (or (usable-store (:wstore m))
        (runtime-db-store (:wdt-db m)))
    (or (usable-store (:store m))
        (runtime-db-store (:dt-db m)))))

(defn- get-store
  ([^Server server db-name writing?]
   (store-from-state (get (.-dbs server) db-name) writing?))
  ([server db-name]
   (get-store server db-name false)))

(defn- update-db
  [^Server server db-name f]
  (let [^ConcurrentHashMap dbs (.-dbs server)
        new-v                  (volatile! nil)]
    (.compute dbs db-name
              (reify BiFunction
                (apply [_ _ old]
                  (let [new (f (or old {}))]
                    (vreset! new-v new)
                    new))))
    @new-v))

(defn- transform-db-state-when
  [^Server server db-name guard-fn f]
  (let [^ConcurrentHashMap dbs (.-dbs server)
        updated?               (volatile! false)
        state
        (.computeIfPresent dbs db-name
          (reify BiFunction
            (apply [_ _ state]
              (if (guard-fn state)
                (do (vreset! updated? true) (f state))
                state))))]
    {:updated? @updated? :state state}))

(defn- replace-db-state-if-current
  [^Server server db-name expected-state guard-fn new-state]
  (transform-db-state-when
    server db-name
    #(and (identical? % expected-state)
          (guard-fn %))
    (constantly new-state)))

(defn- default-runtime-opts [_ _ _ _] nil)

(def ^:dynamic *server-runtime-opts-fn* default-runtime-opts)

(defn- current-runtime-opts
  [m]
  (or (:runtime-opts m)
      (some-> (:dt-db m) db/runtime-opts)
      (some-> (:wdt-db m) db/runtime-opts)
      {}))

(defn- runtime-opts-provider [^Server server]
  ;; Session restore runs before the Server has been constructed.
  (or (some-> server .-execution :runtime-opts-fn) *server-runtime-opts-fn*))

(defn- resolved-runtime-opts
  [server db-name store m]
  (let [current  (current-runtime-opts m)
        resolved ((runtime-opts-provider server) server db-name store m)
        opts     (cond
                   (and (map? current)
                        (map? resolved)) (merge current resolved)
                   (map? resolved) resolved
                   :else current)
        lmdb     (if (instance? Store store) (.-lmdb ^Store store) store)]
    ;; Custom order/serde functions execute below the Datalog DB wrapper.
    ;; Attach the same server-owned bindings on open and session restore, for
    ;; both KV and Datalog stores. These runtime options never enter kv-info
    ;; DBI.
    (when (inl/implements-protocol? i/ILMDB lmdb)
      (when-let [info (i/kv-info lmdb)]
        (vswap! info assoc :runtime-opts opts)))
    opts))

(defn- attach-runtime-opts
  [dt-db runtime-opts]
  (cond-> dt-db
    (seq runtime-opts) (db/with-runtime-opts runtime-opts)))

(defn- fresh-runtime-db-info
  [store]
  (when (instance? Store store)
    (let [lmdb           (kv/raw-lmdb (.-lmdb ^Store store))
          durable-max-tx (i/get-value lmdb c/meta :max-tx :attr :long)
          max-tx         (long (or durable-max-tx
                                   (i/max-tx store)))
          last-modified  (long (or (i/get-value lmdb c/meta :last-modified
                                                :attr :long)
                                   (i/last-modified store)
                                   (System/currentTimeMillis)))]
      (when durable-max-tx
        (st/sync-max-tx-floor! store durable-max-tx))
      {:max-eid       (i/init-max-eid store)
       :max-tx        max-tx
       :last-modified last-modified})))

(defn- new-runtime-db
  [store runtime-opts]
  (attach-runtime-opts (db/new-db store (fresh-runtime-db-info store))
                       runtime-opts))

(def ^:private installed-udf-query
  '[:find ?ident ?descriptor
    :where
    [?e :db/ident ?ident]
    [?e :db/udf ?descriptor]])

(defn- udf-readiness-required?
  [m]
  (true? (:ha-require-udf-ready? (current-runtime-opts m))))

(defn- udf-readiness-token
  [m dt-db]
  [(db/udf-cache-token dt-db)
   (long (or (:max-tx dt-db)
             (some-> (:store m) i/max-tx)
             0))])

(defn- installed-tx-udfs
  [dt-db]
  (keep
    (fn [[ident descriptor]]
      (let [descriptor (udf/descriptor descriptor)]
        (when (= :tx-fn (:udf/kind descriptor))
          {:db/ident ident
           :descriptor descriptor})))
    (d/q installed-udf-query dt-db)))

(defn- compute-udf-readiness
  [m dt-db]
  (let [registry (db/udf-registry dt-db)
        context  {:db        dt-db
                  :kind      :tx-fn
                  :embedded? true
                  :store     (:store m)}
        missing  (reduce
                   (fn [acc {:keys [db/ident descriptor]}]
                     (try
                       (udf/materialize registry context descriptor)
                       acc
                       (catch Throwable t
                         (conj acc {:db/ident   ident
                                    :descriptor descriptor
                                    :error      (or (:error (ex-data t))
                                                    :udf/not-found)}))))
                   []
                   (installed-tx-udfs dt-db))]
    {:udf-ready? false
     :udf-missing missing}))

(defn- ensure-udf-readiness-state
  [m]
  (if-not (udf-readiness-required? m)
    m
    (let [runtime-opts (current-runtime-opts m)
          dt-db        (or (:dt-db m)
                           (when-let [store (:store m)]
                             (new-runtime-db store runtime-opts)))]
      (if-not dt-db
        m
        (let [token (udf-readiness-token m dt-db)]
          (if (= token (:udf-readiness-token m))
            (cond-> m
              (nil? (:dt-db m)) (assoc :dt-db dt-db))
            (let [{:keys [udf-ready? udf-missing]}
                  (let [result (compute-udf-readiness m dt-db)]
                    (if (empty? (:udf-missing result))
                      {:udf-ready? true :udf-missing []}
                      result))]
              (cond-> (assoc m
                             :udf-ready? udf-ready?
                             :udf-missing udf-missing
                             :udf-readiness-token token)
                (nil? (:dt-db m)) (assoc :dt-db dt-db)))))))))

(def ^:dynamic *ensure-udf-readiness-state-fn*
  ensure-udf-readiness-state)

(defn- udf-write-admission-error
  [db-name m]
  (when (and (:ha-authority m)
             (= :leader (:ha-role m))
             (udf-readiness-required? m)
             (false? (:udf-ready? m)))
    (let [owner-node-id  (:ha-authority-owner-node-id m)
          owner-endpoint (or (get-in m [:ha-authority-lease :leader-endpoint])
                             (some->> (:ha-members m)
                                      (filter #(= owner-node-id
                                                  (:node-id %)))
                                      first
                                      :endpoint))
          ordered-endpoints
          (into []
                (comp
                 (map :endpoint)
                 (remove nil?)
                 (remove s/blank?))
                (sort-by :node-id (:ha-members m)))
          retry-endpoints
          (->> (cond-> []
                 (and (string? owner-endpoint)
                      (not (s/blank? owner-endpoint)))
                 (conj owner-endpoint)
                 :always
                 (into ordered-endpoints))
               distinct
               vec)]
      {:error                        :ha/write-rejected
       :reason                       :udf-not-ready
       :retryable?                   false
       :db-name                      db-name
       :ha-role                      (:ha-role m)
       :ha-retry-endpoints           retry-endpoints
       :ha-authoritative-leader-endpoint owner-endpoint
       :ha-authoritative-leader-node-id owner-node-id
       :udf-missing                  (:udf-missing m)})))

(def ^:private udf-admission-exempt-write-types
  #{:txlog-update-snapshot-floor!
    :txlog-clear-snapshot-floor!
    :txlog-update-replica-floor!
    :txlog-clear-replica-floor!
    :txlog-pin-backup-floor!
    :txlog-unpin-backup-floor!})

(def consensus-ha-opts sha/consensus-ha-opts)

(def ^:dynamic *consensus-ha-opts-fn*
  consensus-ha-opts)

(def ^:dynamic *ha-renew-step-fn*
  dha/ha-renew-step)

(def ^:dynamic *ha-follower-sync-step-fn*
  dha/ha-follower-sync-step)

(defn- server-background-executor [^Server server]
  (:background (.-execution server)))

(defn- replica-context
  [^Server server db-name]
  {:db-name              db-name
   :state                #(get (.-dbs server) db-name)
   :executor             (server-background-executor server)
   :update-db!           #(update-db server db-name %)
   :with-store-swap      #(with-db-runtime-store-swap server db-name %)
   :current-runtime-opts current-runtime-opts
   :new-runtime-db       new-runtime-db})

(defn- stop-ha-background-loops!
  [^Server server]
  (doseq [db-name (keys (.-dbs server))]
    (when-let [m (get (.-dbs server) db-name)]
      (sync/stop-replica-sync-loop m)
      (sha/stop-ha-renew-loop m)
      (sha/stop-ha-follower-sync-loop m))))

(def ^:dynamic *start-ha-authority-fn*
  sha/start-ha-authority)

(def ^:dynamic *stop-ha-authority-fn*
  sha/stop-ha-authority)

(def ^:dynamic *stop-ha-renew-loop-fn*
  sha/stop-ha-renew-loop)

(def ^:dynamic *stop-ha-follower-sync-loop-fn*
  sha/stop-ha-follower-sync-loop)

(defn- add-store
  ([server db-name store]
   (add-store server db-name store true nil))
  ([^Server server db-name store activate-runtime?]
   (add-store server db-name store activate-runtime? nil))
  ([^Server server db-name store activate-runtime? explicit-ha-runtime-opts]
   (letfn [(add-store* [store]
             (let [ha               (or (:ha-deps (.-execution server)) ha-deps)
                   published-store-v (volatile! store)
                   close-unpublished-store!
                   (fn []
                     (let [published-store @published-store-v]
                       (when (and (some? published-store)
                                  (not (sha/shared-store-lifecycle?
                                         published-store
                                         store))
                                  (not (store-closed? published-store)))
                         (close-store published-store))
                       (when (and (some? store)
                                  (not (identical? published-store store))
                                  (not (sha/shared-store-lifecycle?
                                         store
                                         published-store))
                                  (not (store-closed? store)))
                         (close-store store))))]
               (try
                 (update-db
                   server db-name
                   (fn [m]
                     (let [dt-db        ^DB (:dt-db m)
                           runtime-store
                           (when (instance? DB dt-db)
                             (.-store dt-db))
                           published-store
                           (if (and (not activate-runtime?)
                                    (some? runtime-store)
                                    (not (store-closed? runtime-store))
                                    (not (identical? runtime-store store)))
                             runtime-store
                             store)
                           published-store
                           (dha/recover-ha-local-store-if-needed
                            published-store)
                           ha-runtime-opts
                           (sha/resolved-ha-runtime-opts
                            ha (.-root server)
                            db-name
                            published-store
                            m
                            explicit-ha-runtime-opts)
                           _            (vreset! published-store-v
                                                 published-store)
                           runtime-opts (resolved-runtime-opts
                                          server db-name published-store m)
                           replica-opts (or (replica/normalized-opts
                                              explicit-ha-runtime-opts)
                                            (replica/normalized-opts
                                              (sync/store-open-opts
                                               published-store))
                                            (replica/normalized-opts
                                              runtime-opts))
                           bootstrap-applied-lsn
                           (replica/bootstrap-applied-lsn
                             (:replica/bootstrap-meta replica-opts))
                           runtime-local-opts
                           (some-> ha-runtime-opts
                                   dha/select-ha-runtime-local-opts)
                           next-m       (assoc m
                                               :store published-store
                                               :runtime-opts runtime-opts)
                           next-m       (cond-> next-m
                                          replica-opts
                                          (merge replica-opts
                                                 {:replica-opts replica-opts}))
                           next-m       (cond-> next-m
                                          (and replica-opts
                                               bootstrap-applied-lsn
                                               (nil? (:replica-applied-lsn
                                                       next-m)))
                                          (assoc :replica-applied-lsn
                                                 bootstrap-applied-lsn))
                           next-m       (cond-> next-m
                                          (and (not activate-runtime?)
                                               (some? ha-runtime-opts))
                                          (assoc :ha-runtime-opts
                                                 ha-runtime-opts
                                                 :ha-runtime-local-opts
                                                 runtime-local-opts)

                                          (and (not activate-runtime?)
                                               (nil? ha-runtime-opts))
                                          (dissoc :ha-runtime-opts
                                                  :ha-runtime-local-opts))
                           next-m       (cond-> next-m
                                          (and activate-runtime?
                                               (instance? IStore
                                                          published-store))
                                          (assoc :dt-db
                                                 (new-runtime-db
                                                   published-store
                                                   runtime-opts)))]
                       (if activate-runtime?
                         (sha/ensure-ha-runtime
                           ha (.-root server)
                           db-name
                           next-m
                           published-store
                           explicit-ha-runtime-opts)
                         next-m))))
                 (when (and (not (sha/shared-store-lifecycle?
                                  @published-store-v
                                  store))
                            (not (store-closed? store)))
                   (close-store store))
                 (sha/ensure-ha-renew-loop ha-deps server db-name)
                 (sha/ensure-ha-follower-sync-loop ha-deps server db-name)
                 (sync/ensure-replica-sync-loop
                   (replica-context server db-name))
                 @published-store-v
                 (catch Throwable t
                   (close-unpublished-store!)
                   (throw t)))))
          (attempt-add-store [store ^long retries]
            (try
              (add-store* store)
              (catch Throwable t
                (if (and (pos? retries)
                         (closed-store-race? t store))
                  (do
                    (Thread/sleep 50)
                    (attempt-add-store (reopen-store store)
                                       (unchecked-dec retries)))
                  (throw t)))))]
     (attempt-add-store store 3))))

(defn- db-from-state
  [m writing?]
  (if writing?
    (:wdt-db m)
    (or
      (when (or (:ha-authority m) (:ha-role m) (:replica/read-only? m))
        (when-let [store (store-from-state m false)]
          (cpp/invalidate-thread-reader!
            (kv/raw-lmdb
              (if (instance? Store store) (.-lmdb ^Store store) store)))
          ;; HA replay and promotion mutate the shared store outside normal
          ;; transaction wrappers. Rebuild the view even on followers without
          ;; a live authority object so reads cannot retain pre-replay data.
          (cache/refresh-cache store)
          (new-runtime-db store (current-runtime-opts m))))
      (:dt-db m))))

(defn- get-db
  ([server db-name]
   (get-db server db-name false))
  ([^Server server db-name writing?]
   (db-from-state (get (.-dbs server) db-name) writing?)))

(defn- remove-store
  [^Server server db-name]
  (with-db-runtime-store-swap
    server
    db-name
    (fn []
      (let [{:keys [store dt-db index] :as m} (get (.-dbs server) db-name)]
        (try
          (resources/close-all!
            [#(sync/stop-replica-sync-loop m)
             #(sha/stop-ha-renew-loop m)
             #(sha/stop-ha-follower-sync-loop m)
             #(sha/stop-ha-authority db-name m)
             #(when index (i/close-vecs index))
             #(if dt-db (db/close-db dt-db) (when store (close-store store)))])
          (finally (.remove ^Map (.-dbs server) db-name)))))))

;; networking

(declare new-connection-context)

(defn- server-dispatch [^Server server]
  (get (.-execution server) :dispatch-deps dispatch-deps))

(defn- handle-accept
  [^Server server ^SelectionKey skey]
  (let [{:keys [connections connection-keys connection-threads
                connection-limits]}
        (.-execution server)
        dispatch (server-dispatch server)]
    (connection/accept! skey connections connection-keys connection-threads
                        connection-limits
                        #(sdisp/handle-read dispatch server %)
                        #(new-connection-context server %))))

(defn- copy-options
  [^Server server]
  (:copy-options (.-execution server)))

(defn- open-port
  [host port]
  (try
    (resources/with-acquired
      (fn [own!]
        (let [^ServerSocketChannel ch
              (own! (ServerSocketChannel/open)
                    #(.close ^ServerSocketChannel %))]
          (.bind ch (InetSocketAddress. ^String host (int port)))
          (.configureBlocking ch false)
          ch)))
    (catch Exception e
      (throw (ex-info (str "Error opening port " host ":" port ": "
                           (ex-message e))
                      (ex-data e) e)))))

(defn- get-ip [^SelectionKey skey]
  (let [ch ^SocketChannel (.channel skey)]
    (.toString (.getAddress ^InetSocketAddress (.getRemoteAddress ch)))))

(defn ^:no-doc cancel-connection!
  "Cancel the connection identified by its ID. Its owning thread aborts any
  native transaction before leaving the server's thread registry."
  [^Server server connection-id]
  (when-let [key (get (:connection-keys (.-execution server)) connection-id)]
    (connection/close! key)))

(defn- log-ha-loop-crash!
  [loop-name db-name t]
  (let [details (cond-> {:db-name db-name
                         :error-class (.getName ^Class (class t))}
                  (some? (ex-message t)) (assoc :message (ex-message t))
                  (some? (ex-data t)) (assoc :error-data (ex-data t)))]
    ;; HA loops retry after backoff. Keep operator-visible logs compact and
    ;; reserve the full stack trace for debug logging.
    (log/warn loop-name details)
    (log/debug t (str loop-name " stack trace") {:db-name db-name})))

(defmacro wrap-error
  [& body]
  `(try
     ~@body
     (catch Exception ~'e
       (sdisp/handle-message-error! dispatch-deps ~'skey ~'e))))

;; db

(defn- needs-migration? [root db-name]
  (cpp/needs-migration? (db-dir root db-name)))

(defn- db-exists?
  [^Server server db-name]
  (u/file-exists
    (str (db-dir (.-root server) db-name) u/+separator+ c/data-file-name)))

(defn- dir->db-name
  [^Server server dir]
  (u/unhexify-string
    (s/replace-first dir (str (.-root server) u/+separator+) "")))

(defn- store->db-name
  [server store]
  (dir->db-name
    server
    (cond
      (instance? IStore store) (i/dir store)
      (instance? ILMDB store)  (i/env-dir store)
      :else                    (raise "Unknown store type" {}))))

(defn- detach-client-store!
  [^Server server ^SelectionKey skey db-name]
  (let [{:keys [client-id]} @(.attachment skey)]
    (sess/update-client
      session-deps server client-id
      #(-> %
           (update :stores dissoc db-name)
           (update :dt-dbs disj db-name)))))

(defn- db-store
  [^Server server ^SelectionKey skey db-name]
  (when (get (:stores (get-client server (:client-id @(.attachment skey))))
             db-name)
    (get-store server db-name)))

(defn- writing-lmdb
  [^Server server db-name]
  (get-in (.-dbs server) [db-name :wlmdb]))

(defn- writing-store
  [^Server server db-name]
  (get-in (.-dbs server) [db-name :wstore]))

(defn- store
  [^Server server ^SelectionKey skey db-name writing?]
  (or (if writing?
        (writing-store server db-name)
        (db-store server skey db-name))
      (raise "Store not found"
               {:type :reopen :db-name db-name :db-type "datalog"})))

(defn- lmdb
  [^Server server ^SelectionKey skey db-name writing?]
  (or (some-> (if writing?
                (writing-lmdb server db-name)
                (db-store server skey db-name))
              ((fn [store]
                 (if (instance? Store store)
                   (.-lmdb ^Store store)
                   store))))
      (raise "LMDB store not found"
               {:type :reopen :db-name db-name :db-type "kv"})))

(defn- store-in-use?
  [[db-name store]]
  (when-not (store-closed? store) db-name))

(defn- db-in-use?
  [server db-name]
  (when-let [store (get-store server db-name)]
    (not (store-closed? store))))

(defn- in-use-dbs [server] (keep store-in-use? (get-stores server)))

(defmacro normal-dt-store-handler
  "Handle request to Datalog store that needs no copy-in or copy-out"
  [f]
  `(connection/write-message!
     ~'skey
     {:type   :command-complete
      :result (apply
                ~(symbol "datalevin.interface" (str f))
                (store ~'server ~'skey (nth ~'args 0) ~'writing?)
                (rest ~'args))}))

(defmacro normal-kv-store-handler
  "Handle request to key-value store that needs no copy-in or copy-out"
  [f]
  `(connection/write-message!
     ~'skey
     {:type   :command-complete
      :result (apply
                ~(symbol "datalevin.interface" (str f))
                (lmdb ~'server ~'skey (nth ~'args 0) ~'writing?)
                (rest ~'args))}))

(defn- search-engine*
  [^Server server ^SelectionKey skey db-name]
  (when (get (:engines (get-client server
                                   (:client-id @(.attachment skey))))
             db-name)
    (get-in (.-dbs server) [db-name :engine])))

(defn- search-engine
  [^Server server ^SelectionKey skey db-name]
  (or (search-engine* server skey db-name)
      (raise "Search engine not found"
               {:type :reopen :db-name db-name :db-type "engine"})))

(defn- vector-index*
  [^Server server ^SelectionKey skey db-name]
  (when (get (:indices (get-client server (:client-id @(.attachment skey))))
             db-name)
    (get-in (.-dbs server) [db-name :index])))

(defn- vector-index
  [^Server server ^SelectionKey skey db-name]
  (or (vector-index* server skey db-name)
      (raise "Vector index not found"
               {:type :reopen :db-name db-name :db-type "index"})))

(defn- db-open-lock
  [^Server server db-name]
  (let [^ConcurrentHashMap locks (:db-open-locks (.-execution server))]
    (or (.get locks db-name)
        (let [lock (Object.)]
          (or (.putIfAbsent locks db-name lock) lock)))))

(defn- db-write-admission-lock
  [^Server server db-name]
  (let [dbs (.-dbs server)]
    (locking dbs
      (or (get-in dbs [db-name :ha-write-admission-lock])
          (let [lock (Object.)]
            (update-db server db-name #(assoc % :ha-write-admission-lock lock))
            lock)))))

(declare store-open-deps)

(defn- open-server-store
  "Open a store. NB. stores are left open"
  [^Server server ^SelectionKey skey
   {:keys [db-name opts existing-only? ha-peer-open?] :as message}
   requested-db-type]
  (wrap-error
    (let [{:keys [client-id]} @(.attachment skey)
          {:keys [username
                  permissions]}
          (get-client server client-id)
          db-name             (u/lisp-case db-name)
          existing-db?        (db-exists? server db-name)
          guarded?
          (or existing-only? (contains? message :admin-required-capabilities)
              (contains? message :expected-db-id)
              (contains? message :expected-db-type))
          sys-conn            (.-sys-conn server)]
      (log/debug "open" db-name "that exist?" existing-db?)
      (wrap-permission
          (if (or existing-db? existing-only? ha-peer-open?) ::view ::create)
          ::database
          (when existing-db? (auth/db-eid sys-conn db-name))
          "Don't have permission to open database"
        (when existing-only?
          (open/check-maintenance-identity!
            db-name (auth/pull-db sys-conn db-name) message))
        (require-control-for-privileged-server-options! permissions opts)
        (locking (db-open-lock server db-name)
          (open/open-authorized!
            store-open-deps server skey message requested-db-type
            {:db-name      db-name
             :client-id    client-id
             :username     username
             :permissions  permissions
             :existing-db? existing-db?
             :guarded?     guarded?}))))))

(def ^:private default-password-env-var "DATALEVIN_DEFAULT_PASSWORD")

(def ^:private default-bind-host "127.0.0.1")

(defn- default-password-env-set?
  []
  (some? (u/env default-password-env-var)))

(defn get-default-password
  "Return the initial admin password, checking DATALEVIN_DEFAULT_PASSWORD
  environment variable first, falling back to the built-in default."
  []
  (or (u/env default-password-env-var)
      c/default-password))

(defn- loopback-bind-host?
  [host]
  (try
    (.isLoopbackAddress (InetAddress/getByName host))
    (catch Exception _
      false)))

(defn- require-safe-bind-password!
  [host]
  (when (and (not (loopback-bind-host? host))
             (not (default-password-env-set?)))
    (raise "Refusing to bind Datalevin server to non-loopback host "
             host
             " with the built-in default password. Set "
             default-password-env-var
             " or bind to "
             default-bind-host
             "."
             {:host host})))

(defn- init-sys-db
  [root password]
  (resources/with-acquired
    (fn [own!]
      (let [dir      (str root u/+separator+ c/system-dir)
            store    (own! (open-owned-store dir auth/server-schema nil)
                           i/close)
            sys-conn (own! (d/conn-from-db (db/new-db store)) d/close)]
        (when (= 0 (i/datom-count (.-store ^DB (d/db sys-conn)) c/eav))
          (let [s   (auth/salt)
                h   (auth/password-hashing password s)
                txs [{:db/id        -1
                      :user/name    c/default-username
                      :user/pw-hash h
                      :user/pw-salt s}
                     {:db/id    -2
                      :role/key (auth/user-role-key c/default-username)}
                     {:db/id          -3
                      :user-role/user -1
                      :user-role/role -2}
                     {:db/id          -4
                      :permission/act ::control
                      :permission/obj ::server}
                     {:db/id          -5
                      :role-perm/perm -4
                      :role-perm/role -2}]]
            (d/transact! sys-conn txs)))
        sys-conn))))

;; Server-owned option-mutation helpers used by extracted message handlers.

(defn- rollback-assoc-opt!
  [^Server server db-name store old-opts ks ha-runtime-opts]
  (when (and (instance? Store store)
             old-opts
             (not= old-opts (i/opts store)))
    (try
      (let [env-dir (i/dir store)
            schema  (i/schema store)]
        (store-opts/transact-opts (.-lmdb ^Store store) old-opts)
        (when-not (store-closed? store)
          (close-store store))
        (dha/recover-ha-local-store-dir-if-needed! env-dir)
        (add-store server db-name
                   (open-owned-store env-dir schema old-opts)
                   true
                   ha-runtime-opts))
      (catch Throwable rollback-t
        (log/error rollback-t
                   "Failed to roll back store option mutation"
                   {:db-name db-name
                    :option ks})))))

(defn- apply-assoc-opts!
  [^Server server db-name store writing? kvs]
  (let [old-opts (when (instance? IStore store) (i/opts store))
        ks       (mapv c/canonical-wal-option-key (keys kvs))]
    (cond
      (and old-opts
           (= old-opts (merge old-opts kvs)))
      old-opts

      writing?
      (i/assoc-opts store kvs)

      :else
      ;; A direct mutation and its runtime restart must succeed together.
      (let [ha-opts (when (instance? Store store)
                      (sha/resolved-ha-runtime-opts
                        ha-deps (.-root server) db-name store
                        (get (.-dbs server) db-name)))]
        (when (and ha-opts
                   (contains? kvs :ha-members))
          (raise "Option :ha-members cannot be changed via assoc-opt on a live "
                 "consensus HA database"
                 {:error   :ha/unsafe-live-option-mutation
                  :db-name db-name
                  :option  :ha-members}))
        (try
          (let [result (i/assoc-opts store kvs)]
            (add-store server db-name store true)
            result)
          (catch Throwable t
            (rollback-assoc-opt! server db-name store old-opts ks ha-opts)
            (throw t)))))))

(defn- get-lock
  [^Server server db-name]
  (let [dbs (.-dbs server)]
    (locking dbs
      (or (get-in dbs [db-name :lock])
          (let [lock (Semaphore. 1)]
            (update-db server db-name #(assoc % :lock lock))
            lock)))))

(defn- get-runtime-access-lock
  [^Server server db-name]
  (let [^ConcurrentHashMap locks (:db-runtime-locks (.-execution server))]
    (or (.get locks db-name)
        (let [lock (or (get-in (.-dbs server) [db-name :runtime-access-lock])
                       (ReentrantReadWriteLock. true))]
          (or (.putIfAbsent locks db-name lock) lock)))))

(defn with-db-runtime-store-read-access
  "Run `f` while holding the runtime-store read lock for `db-name`.

  This coordinates readers against runtime store swaps and shutdown in callers
  that access the live store directly."
  [^Server server db-name f]
  (let [dbs (.-dbs server)]
    (if (and db-name
             (.containsKey ^ConcurrentHashMap dbs db-name))
      (let [^ReentrantReadWriteLock lock (get-runtime-access-lock
                                           server db-name)]
        (u/with-lock (.readLock lock) (f)))
      (f))))

(defn with-db-runtime-store-read-access-timeout
  "Run `f` while holding the runtime-store read lock for `db-name`, returning
  `timeout-value` if the lock cannot be acquired within `timeout-ms`.

  This is intended for best-effort diagnostics and probes that must respect an
  outer deadline instead of parking behind a queued runtime store swap."
  [^Server server db-name timeout-ms timeout-value f]
  (let [dbs (.-dbs server)]
    (if (and db-name
             (.containsKey ^ConcurrentHashMap dbs db-name))
      (let [^ReentrantReadWriteLock lock (get-runtime-access-lock
                                           server db-name)
            read-lock                    (.readLock lock)
            acquired?                    (.tryLock read-lock
                                                   (long timeout-ms)
                                                   TimeUnit/MILLISECONDS)]
        (if acquired?
          (try
            (f)
            (finally
              (.unlock read-lock)))
          timeout-value))
      (f))))

(defn- with-db-runtime-read-access
  [^Server server message f]
  (with-db-runtime-store-read-access server (sdisp/message-db-name message) f))

(defn- with-db-runtime-store-swap
  [^Server server db-name f]
  (if db-name
    (let [^ReentrantReadWriteLock lock (get-runtime-access-lock server db-name)]
      (u/with-lock (.writeLock lock) (f)))
    (f)))

(defn- with-db-lifecycle-access
  [server db-name f]
  (locking (db-open-lock server db-name)
    (with-db-runtime-store-read-access server db-name f)))

(defn- with-db-lifecycle-write-access
  [server db-name f]
  (locking (db-open-lock server db-name)
    (with-db-runtime-store-swap server db-name f)))

(defn- with-maintenance-source
  "Authorize before retaining lifecycle locks, then revalidate under read
  access.
  Release lifecycle access before work that can wait for the database writer
  slot."
  [^Server server db-name message authorize work]
  (let [authorized-catalog
        (fn []
          (let [catalog (auth/pull-db (.-sys-conn server) db-name)]
            ;; A missing target requires global permission. Check before
            ;; revealing absence or retaining locks for an arbitrary name.
            (when (authorize catalog)
              (when-not (:db/id catalog)
                (if (or (:expected-db-id message) (:expected-db-type message)
                        (:admin-required-capabilities message))
                  (raise "Maintenance database does not exist"
                         {:error :admin/database-not-found :db-name db-name})
                  (raise "Database is closed"
                         {:type :reopen :db-name db-name :db-type "kv"})))
              catalog)))]
    (when (authorized-catalog)
      (let [^ReentrantReadWriteLock lock (get-runtime-access-lock
                                           server db-name)
            read-lock                    (.readLock lock)
            acquired?                    (volatile! false)
            source
            (locking (db-open-lock server db-name)
              (.lock read-lock)
              (vreset! acquired? true)
              (try
                (when-let [catalog (authorized-catalog)]
                  (open/check-maintenance-identity! db-name catalog message)
                  (or (get-store server db-name)
                      (raise "Maintenance database is closed"
                             {:type :reopen :db-name db-name
                              :db-type (if
                                         (= :datalog
                                            (:database/type catalog))
                                         "datalog" "kv")})))
                (catch Throwable t
                  (.unlock read-lock)
                  (vreset! acquired? false)
                  (throw t))))]
        (try (when source (work source))
             (finally (when @acquired? (.unlock read-lock))))))))

(defn- get-kv-store
  [server db-name]
  (let [s (get-store server db-name)]
    (or (when s
          (if (instance? Store s) (.-lmdb ^Store s) s))
        (raise "LMDB store not found"
                 {:type :reopen :db-name db-name :db-type "kv"}))))

(defprotocol IRunner
  "The connection thread owns its explicit native transaction."
  (new-message [this skey message])
  (halt-run [this])
  (abort-run [this f]))

(deftype TransactionOwner [server skey ^Thread thread release-slot!]
  IRunner
  (new-message [this request-key message]
    (when-not (identical? thread (Thread/currentThread))
      (raise "Transaction must execute on its owning connection" {}))
    (try
      (sdisp/dispatch-message-with-ha-write-admission
        (server-dispatch server) server request-key message)
      (catch Exception e
        (cleanup-abandoned-transaction! server (first (:args message)) this)
        (halt-run this)
        (sdisp/handle-message-error! dispatch-deps request-key e))))

  (halt-run [this]
    (try
      (vswap! (.attachment ^SelectionKey skey) update :transaction-owners disj
              this)
      (finally (release-slot!))))

  (abort-run [this f]
    (if (identical? thread (Thread/currentThread))
      (try (f) (finally (halt-run this)))
      ;; Closing/interrupting wakes a blocked read or handler. Native cleanup
      ;; belongs to the connection thread's finally, never to the cancelling
      ;; one.
      (connection/close! skey))))

(defn- acquire-transaction-slot!
  [^Server server]
  (let [^Semaphore slots (:transaction-slots (.-execution server))
        released?        (AtomicBoolean. false)]
    (when (and slots
               (not (.tryAcquire slots)))
      (raise "Server is busy; retry the request later"
             {:error :server/busy :retryable? true
              :reason :transaction-capacity}))
    (fn []
      (when (and slots
                 (.compareAndSet released? false true))
        (.release slots)))))

(defn- write-txn-runner
  [^Server server db-name skey tx-state]
  (let [runner (->TransactionOwner server skey (Thread/currentThread)
                                   (:release-slot! tx-state))]
    (vswap! (.attachment ^SelectionKey skey) update
            :aborted-transaction-closes dissoc db-name)
    (update-db server db-name
               #(merge % (dissoc tx-state :release-slot!)
                       {:runner runner :runner-skey skey}))
    ;; Track owners on the socket so idle reads need not scan all databases.
    ;; A set keeps halt idempotent and permits multiple database transactions.
    (vswap! (.attachment ^SelectionKey skey) update :transaction-owners
            (fnil conj #{}) runner)
    runner))

(defn- cleanup-abandoned-transaction!
  [^Server server db-name runner]
  (let [dbs (.-dbs server)
        m   (get dbs db-name)]
    (when (identical? runner (:runner m))
      (let [^Semaphore lock (:lock m)]
        (try
          (let [kv-store (get-kv-store server db-name)]
            (i/abort-transact-kv kv-store)
            (i/close-transact-kv kv-store))
          (catch Throwable t
            (log/warn "Failed to abort abandoned remote transaction"
                      {:db-name db-name
                       :error-class (.getName ^Class (class t))
                       :message (ex-message t)})
            (log/debug t "Abandoned remote transaction cleanup stack trace"
                       {:db-name db-name}))
          (finally
            (update-db server db-name
                       (fn [state]
                         (if (identical? runner (:runner state))
                           (dissoc state :runner :runner-skey :wlmdb
                                   :wstore :wdt-db :notification-dirty?)
                           state)))
            ;; Restore the shared cache before another writer takes the lock.
            ;; The caller may halt again; releasing the owner is idempotent.
            (halt-run runner)
            (when lock
              (.release lock))))))))

(defn- cleanup-connection-transactions!
  [^Server server ^SelectionKey skey]
  (doseq [[db-name m] (.-dbs server)
          :let        [runner (:runner m)]
          :when       (and runner
                           (or (identical? skey (:runner-skey m))
                               (and (:runner-skey m)
                                    (identical? (.channel skey)
                                                (.channel ^SelectionKey
                                                          (:runner-skey m))))))]
    (abort-run runner
               #(cleanup-abandoned-transaction! server db-name runner))))

;; Server state accessed by the request, session, and HA subsystems.
(defn- server-dbs [^Server server] (.-dbs server))
(defn- server-root [^Server server] (.-root server))
(defn- server-sys-conn [^Server server] (.-sys-conn server))
(defn- server-clients [^Server server] (.-clients server))
(defn- server-connection-keys [^Server server]
  (vals (:connection-keys (.-execution server))))
(defn- server-idle-timeout [^Server server] (.-idle-timeout server))
(defn- transaction-lock-timeout-ms [^Server server]
  (:lock-timeout-ms (.-execution server)))
(defn- server-running [^Server server] (.-running server))
(defn- server-db-state [^Server server db-name]
  (get (.-dbs server) db-name))

(defn- deps-now-ms [] (System/currentTimeMillis))

(declare handler-deps)

(defn- native-request-reader
  [deps ^Server server ^SelectionKey skey {:keys [args writing?] :as message}]
  (let [context
        (delay
          (let [db-name               (first args)
                {:keys [client-id]}   @(.attachment skey)
                {:keys [permissions]} ((:get-client deps) server client-id)
                action
                (if (dha/ha-write-message? message) ::alter ::view)]
            (when-not (and (string? db-name)
                           permissions
                           (auth/has-permission?
                             action ::database
                             (auth/db-eid (.-sys-conn server) db-name)
                             permissions))
              (raise "Don't have permission to decode native database values"
                     {}))
            ;; Resolving on the transaction runner observes pending
            ;; registrations.
            ((:lmdb deps) server skey db-name writing?)))
        readers (volatile! {})]
    (fn [type-name payload]
      (let [type-name (keyword (subs type-name 1))
            reader    (or (get @readers type-name)
                          (let [r (:deserialize (custom/resolve-type
                                                  @context type-name))]
                            (vswap! readers assoc type-name r)
                            r))]
        (reader payload)))))

(defn- new-connection-context
  [^Server server skey]
  (context/create server skey (get (.-execution server) :handlers handler-deps)
                  #'store-from-state #'db-from-state
                  (fn [store]
                    (if (instance? Store store) (.-lmdb ^Store store) store))))

(defn- prepare-connection-context
  [^Server server ^SelectionKey skey {:keys [type args db-name writing?]}]
  (let [attachment (.attachment skey)
        {:keys [client-id] :as connection}
        @attachment
        shared     (or (:context connection)
                       ;; Legacy/test keys may not have gone through accept!.
                       (let [shared (new-connection-context server skey)]
                         (vswap! attachment assoc :context shared)
                         shared))
        name       (or db-name (nth args 0 nil))
        db-name    (when (string? name) name)
        snapshot?  (and db-name
                        (not writing?)
                        (cmd/read-only? type)
                        (not (cmd/runtime-read-access-exempt? type)))]
    (context/prepare! (:context shared) client-id
                      (when snapshot? (get-client server client-id)) db-name
                      (when snapshot? (server-db-state server db-name))
                      snapshot?)
    shared))

(defn- invoke-message-handler
  [handler deps server skey message]
  (if (or (p/native-request? message)
          ;; Native values may arrive in copy-in batches.
          (= :copy-in (:mode message)))
    (binding [nv/*wire-reader* (native-request-reader deps server skey message)]
      (handler deps server skey
               (prepared/expand-message skey (p/resolve-native-request
                                               message))))
    (handler deps server skey message)))

(def ^:private message-handler-map
  (into {}
        (map (fn [[type handler]]
               [type
                (fn [server skey message]
                  (try
                    (let [shared (prepare-connection-context
                                   server skey message)
                          deps   (:deps shared)]
                      (try
                        (if-let [observe (::tx-compiler-observer
                                           (.-execution ^Server server))]
                          (binding [db/*tx-compiler-observer* observe]
                            (invoke-message-handler handler deps server skey
                                                    message))
                          (invoke-message-handler handler deps server skey
                                                  message))
                        (finally
                          (context/clear! (:context shared)))))
                    (catch Exception e
                      (sdisp/handle-message-error! dispatch-deps skey e))))]))
        sh/handler-map))

(defonce ^:private trace-remote-tx-cache* (atom nil))

(defn- trace-remote-tx?
  []
  (if-some [cached @trace-remote-tx-cache*]
    cached
    (let [v (some? (u/env "DTLV_TRACE_REMOTE_TX"))]
      (reset! trace-remote-tx-cache* v)
      v)))

(defn reset-trace-remote-tx!
  "Forget the cached `DTLV_TRACE_REMOTE_TX` lookup so changes to
  `datalevin.util/*env-overrides*` take effect. Intended for tests."
  []
  (reset! trace-remote-tx-cache* nil)
  nil)

(defn- trace-remote-tx!
  [& xs]
  (when (trace-remote-tx?)
    (binding [*out* *err*]
      (apply println xs)
      (flush))))

;; Bind each subsystem's dependencies once. Dynamic callbacks stay as Vars
;; so calls observe the bindings on the executing thread.
(def ^:private ha-deps
  (sdeps/validate
    ::ha-deps
    sha/ha-deps-contract
    {:get-lock-fn #'get-lock
     :db-write-admission-lock-fn #'db-write-admission-lock
     :dbs-fn #'server-dbs
     :replace-db-state-if-current-fn #'replace-db-state-if-current
     :transform-db-state-when-fn #'transform-db-state-when
     :with-db-runtime-store-read-access-fn #'with-db-runtime-store-read-access
     :with-db-runtime-store-swap-fn #'with-db-runtime-store-swap
     :ha-renew-step-fn #'*ha-renew-step-fn*
     :ha-follower-sync-step-fn #'*ha-follower-sync-step-fn*
     :running-fn #'server-running
     :work-executor-fn #'server-background-executor
     :update-db-fn #'update-db
     :current-runtime-opts-fn #'current-runtime-opts
     :stop-ha-renew-loop-fn #'*stop-ha-renew-loop-fn*
     :stop-ha-follower-sync-loop-fn #'*stop-ha-follower-sync-loop-fn*
     :await-ha-loop-stop-fn #'sha/await-ha-loop-stop
     :stop-ha-authority-fn #'*stop-ha-authority-fn*
     :start-ha-authority-fn #'*start-ha-authority-fn*
     :consensus-ha-opts-fn #'*consensus-ha-opts-fn*
     :ensure-udf-readiness-state-fn #'*ensure-udf-readiness-state-fn*
     :udf-admission-exempt-write-types #'udf-admission-exempt-write-types
     :udf-write-admission-error-fn #'udf-write-admission-error
     :get-kv-store-fn #'get-kv-store
     :halt-run-fn #'halt-run
     :log-ha-loop-crash!-fn #'log-ha-loop-crash!
     :sleep-ha-loop-fn #'sha/sleep-ha-loop!
     :ha-loop-sleep-ms-fn #'sha/ha-loop-sleep-ms
     :ha-follower-loop-sleep-ms-fn #'sha/ha-follower-loop-sleep-ms
     :ha-loop-error-backoff-fn #'sha/ha-loop-error-backoff!}
    {:strict? true}))

(def ^:private session-deps
  (sdeps/validate
    ::session-deps
    sess/session-deps-contract
    {:sys-conn-fn #'server-sys-conn
     :clients-fn #'server-clients
     :connection-keys-fn #'server-connection-keys
     :user-roles-fn #'auth/user-roles
     :user-permissions-fn #'auth/user-permissions
     :user-eid-fn #'auth/user-eid
     :perm-tgt-name-fn #'auth/perm-tgt-name
     :open-store-fn #'open/open-store
     :needs-migration-fn #'needs-migration?
     :close-store-fn #'close-store
     :consensus-ha-opts-fn #'*consensus-ha-opts-fn*
     :resolved-runtime-opts-fn #'resolved-runtime-opts
     :ensure-ha-runtime-fn (partial #'sha/ensure-ha-runtime ha-deps)
     :new-runtime-db-fn #'new-runtime-db
     :current-runtime-opts-fn #'current-runtime-opts
     :pull-user-fn #'auth/pull-user
     :password-matches?-fn #'auth/password-matches?
     :get-ip-fn #'get-ip
     :close-conn-fn #'connection/close!
     :cleanup-connection-transactions-fn #'cleanup-connection-transactions!
     :idle-timeout-fn #'server-idle-timeout
     :now-ms-fn #'deps-now-ms}
    {:strict? true}))

(def ^:private dispatch-deps
  (sdeps/validate
    ::dispatch-deps
    sdisp/dispatch-deps-contract
    {:close-conn-fn #'connection/close!
     :cleanup-connection-transactions-fn #'cleanup-connection-transactions!
     :dbs-fn #'server-dbs
     :with-ha-write-admission-fn (partial #'sha/with-ha-write-admission ha-deps)
     :ha-write-commit-check-fn-fn
     (partial #'sha/ha-write-commit-check-fn ha-deps)
     :ha-write-commit-publish-fn-fn
     (partial #'sha/ha-write-commit-publish-fn ha-deps)
     :cleanup-rejected-close-transact!-fn
     (partial #'sha/cleanup-rejected-close-transact! ha-deps)
     :message-handler-map #'message-handler-map
     :trace-remote-tx-fn #'trace-remote-tx!
     :get-kv-store-fn #'get-kv-store
     :new-message-fn #'new-message
     :write-message-fn #'connection/write-message!
     :touch-client-fn (partial #'sess/touch-client session-deps)
     :with-db-runtime-read-access-fn #'with-db-runtime-read-access}
    {:strict? true}))

(def ^:private handler-deps
  (sdeps/validate
    ::handler-deps
    sh/handler-deps-contract
    {:add-store #'add-store
     :apply-assoc-opts! #'apply-assoc-opts!
     :authenticate (partial #'sess/authenticate session-deps)
     :client-display (partial #'sess/client-display session-deps)
     :copy-options #'copy-options
     :current-runtime-opts #'current-runtime-opts
     :db-dir #'db-dir
     :db-exists? #'db-exists?
     :db-in-use? #'db-in-use?
     :db-state #'server-db-state
     :db-store #'db-store
     :dbs #'server-dbs
     :detach-client-store! #'detach-client-store!
     :disconnect-client* (partial #'sess/disconnect-client* session-deps)
     :disconnect-user (partial #'sess/disconnect-user session-deps)
     :get-client #'get-client
     :get-db #'get-db
     :get-kv-store #'get-kv-store
     :get-lock #'get-lock
     :get-store #'get-store
     :halt-run #'halt-run
     :in-use-dbs #'in-use-dbs
     :lmdb #'lmdb
     :new-runtime-db #'new-runtime-db
     :open-server-store #'open-server-store
     :open-write-txn-with-retry #'open-write-txn-with-retry
     :remove-client (partial #'sess/remove-client session-deps)
     :remove-store #'remove-store
     :root #'server-root
     :acquire-transaction-slot! #'acquire-transaction-slot!
     :search-engine #'search-engine
     :store #'store
     :store->db-name #'store->db-name
     :store-closed? #'store-closed?
     :sys-conn #'server-sys-conn
     :update-cached-permission
     (partial #'sess/update-cached-permission session-deps)
     :update-cached-role (partial #'sess/update-cached-role session-deps)
     :update-client (partial #'sess/update-client session-deps)
     :update-db #'update-db
     :vector-index #'vector-index
     :with-db-lifecycle-access #'with-db-lifecycle-access
     :with-db-lifecycle-write-access #'with-db-lifecycle-write-access
     :with-maintenance-source #'with-maintenance-source
     :with-db-runtime-store-read-access #'with-db-runtime-store-read-access
     :with-index-write-admission
     (partial #'sdisp/with-index-write-admission dispatch-deps)
     :write-message #'connection/write-message!
     :write-txn-runner #'write-txn-runner
     :transaction-lock-timeout-ms #'transaction-lock-timeout-ms
     :clients #'server-clients}
    {:strict? true}))

(def ^:private store-open-deps
  (assoc (select-keys handler-deps
                      [:add-store :apply-assoc-opts! :db-exists? :db-state
                       :get-client :get-store :root :sys-conn :update-client])
         :consensus-ha-opts #'*consensus-ha-opts-fn*
         :default-runtime? #(identical? (runtime-opts-provider %)
                                        default-runtime-opts)
         :fresh-runtime-db-info #'fresh-runtime-db-info
         :with-store-read #'with-db-runtime-store-read-access
         :with-store-swap #'with-db-runtime-store-swap))

(defn- handle-read [server key]
  (sdisp/handle-read (server-dispatch server) server key))

(def ^:private remove-idle-sessions
  (partial #'sess/remove-idle-sessions session-deps))

(defn- wait-event-loop-retry!
  [^Server server delay-ms]
  ;; stop wakes this wait immediately, including at the maximum backoff.
  (.await ^CountDownLatch (:event-loop-stop (.-execution server))
          (long delay-ms) TimeUnit/MILLISECONDS))

(defn- event-loop-context
  [^Server server]
  {:server    server
   :selector  (.-selector server)
   :listener  (.-server-socket server)
   :running   (.-running server)
   :execution (.-execution server)
   :port      (.-port server)
   :accept!   handle-accept
   :read!     handle-read
   :cleanup!  cleanup-connection-transactions!
   :stop!     stop})

(defn- start-server!
  "Capture the server's loop dependencies before dispatching worker threads."
  [^Server server {:keys [ha sweep! backoff-ms wait!]
                   :or   {ha         ha-deps
                          sweep!     remove-idle-sessions
                          backoff-ms event/event-loop-backoff-ms
                          wait!      wait-event-loop-retry!}}]
  (let [lifecycle              (.-lifecycle server)
        ^AtomicBoolean running (.-running server)
        port                   (.-port server)
        root                   (.-root server)
        execution              (.-execution server)
        ctx                    (event-loop-context server)]
    (letfn [(init []
              (log/info "Datalevin server started on port" port)
              (event/run-event-loop! ctx backoff-ms wait!))]
      (locking lifecycle
        (when (= :stopped @lifecycle)
          (raise "Cannot start a stopped server; create a new server instance"
                 {:error :server/stopped :port port :root root}))
        (when (= :created @lifecycle)
          (.set running true)
          (reset! lifecycle :running)
          (try
            (kv-lifecycle/register-shutdown-root! root server #(stop server))
            (doseq [db-name (keys (.-dbs server))]
              (sha/ensure-ha-renew-loop ha server db-name)
              (sha/ensure-ha-follower-sync-loop ha server db-name))
            (.submit ^ExecutorService (:session-maintenance execution)
                     ^Runnable #(event/run-session-maintenance! ctx sweep!))
            (.submit ^ExecutorService (:connection-maintenance execution)
                     ^Runnable #(event/run-connection-maintenance! ctx))
            (.submit ^ExecutorService (.-dispatcher server) ^Callable init)
            (catch Throwable t
              (.set running false)
              (.countDown ^CountDownLatch (:event-loop-stop execution))
              (reset! lifecycle :stopped)
              (resources/close-suppressing! t #(shutdown-server! server))
              (throw t))))))))

(defn- close-reopened-dbs!
  [^ConcurrentHashMap dbs]
  (try
    (resources/close-all!
      (mapcat (fn [[db-name {:keys [store dt-db index] :as state}]]
                [#(sha/stop-ha-authority db-name state)
                 #(when index (i/close-vecs index))
                 #(if dt-db (db/close-db dt-db)
                   (when store (close-store store)))])
              dbs))
    (finally (.clear dbs))))

(defn- create-with-deps
  "Supply per-server collaborators separately from public configuration."
  [{:keys [session dispatch handlers]
    :or   {session  session-deps
           dispatch dispatch-deps
           handlers handler-deps}}
   {:keys [host port root idle-timeout verbose
           worker-threads worker-queue-size transaction-threads
           background-threads migration-threads transaction-lock-timeout-ms]
    :as   opts
    :or   {host         default-bind-host
           port         8898
           root         "/var/lib/datalevin"
           idle-timeout c/default-idle-timeout
           verbose      false
           migration-threads (max 1 (quot (.availableProcessors
                                            (Runtime/getRuntime)) 2))
           transaction-lock-timeout-ms 1000}}]
  {:pre [(int? port) (not (s/blank? host)) (not (s/blank? root))]}
  (try
    (when (contains? opts :verbose)
      (log/set-min-level! (if verbose :debug :info)))
    (require-safe-bind-password! host)
    (when-not (and (pos-int? migration-threads)
                   (<= (long migration-threads)
                       Integer/MAX_VALUE))
      (raise "Server migration thread count must be a positive 32-bit integer"
             {:migration-threads migration-threads}))
    (when-not (nat-int? transaction-lock-timeout-ms)
      (raise "Transaction lock timeout must be a nonnegative integer"
             {:transaction-lock-timeout-ms transaction-lock-timeout-ms}))
    (resources/with-acquired
      (fn [own!]
        (let [connection-limits
              (connection/limits opts)
              threads     (configured-runner-thread-count worker-threads
                                                          worker-queue-size)
              transaction-limit
              (or transaction-threads threads)
              _           (when-not (pos-int? transaction-limit)
                            (raise "Server transaction limit must be positive"
                                   {:transaction-threads transaction-threads}))
              dispatcher  (own! (Executors/newSingleThreadExecutor)
                                 #(shutdown-executor! % "Server dispatcher"))
              maintenance (own! (Executors/newSingleThreadExecutor)
                                 #(shutdown-executor!
                                   % "Server session maintenance"))
              connection-maintenance
              (own! (Executors/newSingleThreadExecutor)
                    #(shutdown-executor! % "Server connection maintenance"))
              background  (own! (bounded-runner-executor
                                  (or background-threads threads)
                                  :background-threads)
                                 #(shutdown-executor!
                                   % "Server background executor"))
              ^ServerSocketChannel server-socket
              (own! (open-port host port) #(.close ^ServerSocketChannel %))
              ^Selector selector
              (own! (Selector/open) #(.close ^Selector %))
              sys-conn
              (own! (init-sys-db root (get-default-password)) d/close)
              clients     (sess/load-sessions sys-conn)
              dbs         (own! (ConcurrentHashMap.) close-reopened-dbs!)]
          (sess/reopen-dbs session root clients dbs migration-threads)
          (.register server-socket selector SelectionKey/OP_ACCEPT)
          (->Server (AtomicBoolean. false) port root idle-timeout
                    server-socket selector (ConcurrentLinkedQueue.)
                    dispatcher background sys-conn clients dbs
                    {:background background
                     :dispatch-deps dispatch
                     :handlers handlers
                     :runtime-opts-fn *server-runtime-opts-fn*
                     :ha-deps (assoc ha-deps
                                     :start-ha-authority-fn
                                     *start-ha-authority-fn*
                                     :stop-ha-authority-fn
                                     *stop-ha-authority-fn*)
                     :copy-options (select-keys opts [:copy-phase-observer
                                                      :copy-timeout-ms])
                     ::tx-compiler-observer (::tx-compiler-observer opts)
                     :connection-limits connection-limits
                     :connection-maintenance connection-maintenance
                     :session-maintenance maintenance
                     :transaction-slots (Semaphore. transaction-limit)
                     :lock-timeout-ms transaction-lock-timeout-ms}))))
    (catch Exception e
      (throw (ex-info (str "Error creating server: " (ex-message e))
                      (ex-data e) e)))))

(defn create
  "Create a Datalevin server and allocate its resources. Failed construction
  releases acquired resources. Call `start` to begin serving requests and HA
  loops, and `stop` to release resources even if it was never started. After
  stop or a failed start, create a new instance with the same root to restart."
  [opts]
  (create-with-deps {} opts))

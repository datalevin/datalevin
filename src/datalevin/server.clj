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
   [datalevin.tx-state.protocol :as lease]
   [datalevin.storage :as st]
   [datalevin.storage.options :as store-opts]
   [datalevin.storage.schema :as store-schema]
   [datalevin.ha :as dha]
   [datalevin.ha.replication :as drep]
   [datalevin.server.auth :as auth]
   [datalevin.server.connection :as connection]
   [datalevin.server.copy :as scopy]
   [datalevin.server.deps :as sdeps]
   [datalevin.server.dispatch :as sdisp]
   [datalevin.server.handlers :as sh]
   [datalevin.server.ha :as sha]
   [datalevin.server.resources :as resources]
   [datalevin.server.session :as sess]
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
   [java.nio.channels Selector SelectionKey ClosedSelectorException
    ServerSocketChannel SocketChannel]
   [java.net InetAddress InetSocketAddress]
   [java.util Iterator Map Set]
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

;; system db management

(def server-schema auth/server-schema)

(def permission-actions auth/permission-actions)

(def permission-objects auth/permission-objects)

(def salt auth/salt)

(def password-hashing auth/password-hashing)

(def password-matches? auth/password-matches?)

(def ^:private pull-user auth/pull-user)
(def ^:private pull-db auth/pull-db)
(def ^:private user-eid auth/user-eid)
(def ^:private db-eid auth/db-eid)
(def ^:private user-roles auth/user-roles)
(def ^:private perm-tgt-name auth/perm-tgt-name)
(def ^:private user-permissions auth/user-permissions)
(def ^:private user-role-key auth/user-role-key)
(def ^:private transact-new-db auth/transact-new-db)
(defn- close-store
  [store]
  (cond
    (instance? IStore store) (i/close store)
    (instance? ILMDB store)  (i/close-kv store)
    :else                    (raise "Unknown store" {})))

(declare store-closed?)
(declare ensure-ha-client-op-dbi-open!)

(defn- open-owned-store [dir schema opts]
  (binding [lease/*exclusive-native-open?* true] (st/open dir schema opts)))

(defn- open-owned-kv [dir opts]
  (binding [lease/*exclusive-native-open?* true] (l/open-kv dir opts)))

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

(defn- ensure-ha-client-op-dbi-open!
  [lmdb]
  (try
    (i/get-dbi lmdb c/ha-client-ops false)
    (catch Exception _
      (i/open-dbi lmdb c/ha-client-ops)))
  lmdb)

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

(def ^:private has-permission? auth/has-permission?)

(defn- privileged-server-options
  [opts]
  (not-empty
   (vec (filter #(contains? (or opts {}) %)
                auth/privileged-server-option-keys))))

(defn- require-control-for-privileged-server-options!
  [permissions opts]
  (when-let [options (privileged-server-options opts)]
    (when-not (has-permission? ::control ::server nil permissions)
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
       (if (has-permission? ~req-act ~req-obj ~req-tgt ~'permissions)
         (do ~@body)
         (raise ~message {}))
       (do
         (remove-client ~'server ~'client-id)
         (connection/write-message ~'skey ~'write-bf
                                   {:type :reconnect} ~'wire-opts)))))

(declare run-event-loop! run-session-maintenance! run-connection-maintenance!
         close-conn store->db-name
         session-lmdb remove-store
         with-db-runtime-store-swap
         halt-run abort-run cleanup-connection-transactions!
         cleanup-abandoned-transaction!
         session-deps copy-deps
         dispatch-deps ha-deps
         stop-ha-background-loops! shutdown-server!
         ensure-ha-renew-loop ensure-ha-follower-sync-loop)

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
    (letfn [(init []
              (log/info "Datalevin server started on port" port)
              (run-event-loop! server))]
      (locking lifecycle
        (when (= :stopped @lifecycle)
          (raise "Cannot start a stopped server; create a new server instance"
                 {:error :server/stopped :port port :root root}))
        (when (= :created @lifecycle)
          (.set running true)
          (reset! lifecycle :running)
          (try
            (kv-lifecycle/register-shutdown-root! root server #(stop server))
            (doseq [db-name (keys dbs)]
              (ensure-ha-renew-loop server db-name)
              (ensure-ha-follower-sync-loop server db-name))
            (.submit ^ExecutorService (:session-maintenance execution)
                     ^Runnable #(run-session-maintenance! server))
            (.submit ^ExecutorService (:connection-maintenance execution)
                     ^Runnable #(run-connection-maintenance! server))
            (.submit dispatcher ^Callable init)
            (catch Throwable t
              (.set running false)
              (.countDown ^CountDownLatch (:event-loop-stop execution))
              (reset! lifecycle :stopped)
              (resources/close-suppressing! t #(shutdown-server! server))
              (throw t)))))))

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
             (cleanup! (fn [] (close-conn skey))))))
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
        (cleanup! #(close-conn key)))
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

(defn- touch-client [server client-id]
  (sess/touch-client session-deps server client-id))

(defn- remove-client
  [^Server server client-id]
  (sess/remove-client session-deps server client-id))

(defn- update-client
  [^Server server client-id f]
  (sess/update-client session-deps server client-id f))

(declare get-store store-closed?)
(declare current-runtime-opts new-runtime-db)

(defn- usable-store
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

(defn- runtime-db-store
  [dt-db]
  (when (instance? DB dt-db)
    (usable-store (.-store ^DB dt-db))))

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

(defn- replace-db-state-if-current
  [^Server server db-name expected-state guard-fn new-state]
  (let [^ConcurrentHashMap dbs (.-dbs server)
        present?               (volatile! false)
        updated?               (volatile! false)
        final-v                (volatile! nil)]
    (.computeIfPresent dbs db-name
                       (reify BiFunction
                         (apply [_ _ state]
                           (vreset! present? true)
                           (let [next (if (and (identical? state expected-state)
                                               (guard-fn state))
                                        (do
                                          (vreset! updated? true)
                                          new-state)
                                        state)]
                             (vreset! final-v next)
                             next))))
    {:updated? @updated?
     :state (when @present? @final-v)}))

(defn- transform-db-state-when
  [^Server server db-name guard-fn f]
  (let [^ConcurrentHashMap dbs (.-dbs server)
        present?               (volatile! false)
        updated?               (volatile! false)
        final-v                (volatile! nil)]
    (.computeIfPresent dbs db-name
                       (reify BiFunction
                         (apply [_ _ state]
                           (vreset! present? true)
                           (let [next (if (guard-fn state)
                                        (do
                                          (vreset! updated? true)
                                          (f state))
                                        state)]
                             (vreset! final-v next)
                             next))))
    {:updated? @updated?
     :state (when @present? @final-v)}))

(def ^:dynamic *server-runtime-opts-fn*
  (fn [_ _ _ _] nil))

(defn- current-runtime-opts
  [m]
  (or (:runtime-opts m)
      (some-> (:dt-db m) db/runtime-opts)
      (some-> (:wdt-db m) db/runtime-opts)
      {}))

(defn- resolved-runtime-opts
  [server db-name store m]
  (let [current  (current-runtime-opts m)
        resolved (*server-runtime-opts-fn* server db-name store m)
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

(def ^:private ha-runtime-option-key-set sha/ha-runtime-option-key-set)
(def ^:private start-ha-authority sha/start-ha-authority)
(def ^:private stop-ha-authority sha/stop-ha-authority)

(def ^:dynamic *ha-renew-step-fn*
  dha/ha-renew-step)

(def ^:dynamic *ha-follower-sync-step-fn*
  dha/ha-follower-sync-step)

(defn- ha-renew-step
  [db-name m]
  (*ha-renew-step-fn* db-name m))

(defn- ha-follower-sync-step
  [db-name m]
  (*ha-follower-sync-step-fn* db-name m))

(declare get-lock
         db-write-admission-lock
         with-db-runtime-store-read-access
         with-db-runtime-store-swap)

(def ^:private ha-loop-sleep-ms sha/ha-loop-sleep-ms)
(def ^:private ha-follower-loop-sleep-ms sha/ha-follower-loop-sleep-ms)
(def ^:private sleep-ha-loop! sha/sleep-ha-loop!)
(def ^:private ha-loop-error-backoff! sha/ha-loop-error-backoff!)

(declare log-ha-loop-crash!)

(declare execute)

(defn- ensure-ha-renew-loop
  [^Server server db-name]
  (sha/ensure-ha-renew-loop ha-deps server db-name))

(defn- ensure-ha-follower-sync-loop
  [^Server server db-name]
  (sha/ensure-ha-follower-sync-loop ha-deps server db-name))

(defn- stop-ha-renew-loop
  [m]
  (sha/stop-ha-renew-loop m))

(defn- stop-ha-follower-sync-loop
  [m]
  (sha/stop-ha-follower-sync-loop m))

(defn- store-open-opts
  [store]
  (cond
    (instance? IStore store) (i/opts store)
    (instance? ILMDB store)  (i/env-opts store)
    :else                    nil))

(defn- replica-runtime-opts
  [m]
  (replica/normalized-opts
   (or (:replica-opts m)
       (some-> (:store m) store-open-opts)
       (current-runtime-opts m))))

(defn- mark-replica-status!
  [^Server server db-name status]
  (update-db server db-name
             #(merge %
                     (assoc status
                            :replica-last-status-ms
                            (System/currentTimeMillis)))))

(defn- replica-status-error
  [^Throwable e]
  {:replica-degraded-reason (or (:type (ex-data e))
                                (:error (ex-data e))
                                :replica/sync-error)
   :replica-last-error      (or (ex-message e) (str e))})

(defn- refresh-replica-dt-db
  [m]
  (let [store (:store m)]
    (cond-> m
      (instance? IStore store)
      (assoc :dt-db (new-runtime-db store (current-runtime-opts m))))))

(defn- apply-replica-record!
  [^Server server db-name record]
  (with-db-runtime-store-swap
    server
    db-name
    (fn []
      (let [next-state
            (binding [drep/*ha-current-state-fn*
                      #(get (.-dbs server) db-name)
                      drep/*ha-with-local-store-swap-fn*
                      (fn [f] (f))
                      drep/*ha-with-local-store-read-fn*
                      (fn [f] (f))]
              (drep/apply-ha-follower-txlog-record!
               (get (.-dbs server) db-name)
               record))
            applied-lsn (long (:lsn record))
            next-state  (-> next-state
                            refresh-replica-dt-db
                            (assoc :replica-applied-lsn applied-lsn
                                   :replica-last-sync-ms
                                   (System/currentTimeMillis)
                                   :replica-degraded-reason nil
                                   :replica-last-error nil))]
        (update-db server db-name (constantly next-state))
        applied-lsn))))

(defn- report-replica-floor-if-needed!
  [^Server server db-name source opts applied-lsn force?]
  (let [m             (get (.-dbs server) db-name)
        now           (System/currentTimeMillis)
        last-report   (long (or (:replica-last-floor-report-ms m) 0))
        report-every  (long (:replica/report-ms opts))
        should-report (or force?
                          (>= (- now last-report) report-every))]
    (when (and (pos? (long applied-lsn))
               should-report)
      (replica/report-floor! source opts applied-lsn)
      (update-db server db-name
                 #(assoc %
                         :replica-last-floor-report-ms now
                         :replica-last-floor-reported-lsn
                         (long applied-lsn))))))

(defn- sync-replica-once!
  [^Server server db-name source]
  (let [m          (get (.-dbs server) db-name)
        opts       (replica-runtime-opts m)
        store      (:store m)
        local-kv   (if (instance? Store store) (.-lmdb ^Store store) store)
        source-wm  (replica/source-watermarks source)
        durable    (long (replica/durable-lsn source-wm))
        source-max (long (or (:last-committed-lsn source-wm) durable))
        applied    (long (or (:replica-applied-lsn m)
                             (replica/local-applied-lsn local-kv)))
        next-lsn   (unchecked-inc applied)
        batch-size (long (:replica/batch-records opts))
        upto-lsn   (let [limit (unchecked-add
                                 next-lsn
                                 (unchecked-dec batch-size))]
                     (if (< durable limit) durable limit))]
    (mark-replica-status!
     server db-name
     {:replica/source (:replica/source opts)
      :replica/id (:replica/id opts)
      :replica-source-durable-lsn durable
      :replica-source-committed-lsn source-max
      :replica-applied-lsn applied
      :replica-lag-lsn (let [lag (unchecked-subtract durable applied)]
                         (if (pos? lag) lag 0))})
    (if (> next-lsn upto-lsn)
      (do
        (report-replica-floor-if-needed! server db-name source opts
                                         applied false)
        applied)
      (let [records (replica/fetch-records source next-lsn upto-lsn)]
        (replica/validate-contiguous-records! records next-lsn upto-lsn)
        (let [applied' (long (reduce (fn [_ record]
                                      (apply-replica-record!
                                       server db-name record))
                                    applied
                                    records))]
          (report-replica-floor-if-needed! server db-name source opts
                                           applied' true)
          (mark-replica-status!
           server db-name
           {:replica/source (:replica/source opts)
            :replica/id (:replica/id opts)
            :replica-source-durable-lsn durable
            :replica-source-committed-lsn source-max
            :replica-applied-lsn applied'
            :replica-lag-lsn (let [lag (unchecked-subtract durable applied')]
                               (if (pos? lag) lag 0))
            :replica-degraded-reason nil
            :replica-last-error nil})
          applied')))))

(defn- sleep-replica-loop!
  [^AtomicBoolean running? poll-ms]
  (let [deadline (+ (System/currentTimeMillis) (long poll-ms))]
    (loop []
      (when (and (.get running?)
                 (< (System/currentTimeMillis) deadline))
        (Thread/sleep (min 50 (max 1 (- deadline
                                        (System/currentTimeMillis)))))
        (recur)))))

(defn- run-replica-sync-loop
  [^Server server db-name ^AtomicBoolean running? ^CountDownLatch stopped-latch]
  (try
    (loop [source nil]
      (if-not (.get running?)
        (when source
          (replica/close-source-kv! source))
        (let [m    (get (.-dbs server) db-name)
              opts (replica-runtime-opts m)]
          (if-not opts
            (do
              (when source
                (replica/close-source-kv! source))
              (.set running? false))
            (let [poll-ms (long (:replica/poll-ms opts))
                  source' (or source
                              (try
                                (replica/open-source-kv opts)
                                (catch Throwable e
                                  (mark-replica-status!
                                   server db-name (replica-status-error e))
                                  nil)))]
              (if-not source'
                (do
                  (sleep-replica-loop! running? poll-ms)
                  (recur nil))
                (let [next-source
                      (try
                        (sync-replica-once! server db-name source')
                        source'
                        (catch Throwable e
                          (log/warn e "Replica sync failed"
                                    {:db-name db-name})
                          (mark-replica-status!
                           server db-name (replica-status-error e))
                          (replica/close-source-kv! source')
                          nil))]
                  (sleep-replica-loop! running? poll-ms)
                  (recur next-source))))))))
    (finally
      (.countDown stopped-latch))))

(defn- stop-replica-sync-loop
  [m]
  (when-let [^AtomicBoolean running? (:replica-loop-running? m)]
    (.set running? false))
  (when-let [^CountDownLatch stopped (:replica-loop-stopped-latch m)]
    (try
      (.await stopped 5000 TimeUnit/MILLISECONDS)
      (catch Throwable _
        nil))))

(defn- ensure-replica-sync-loop
  [^Server server db-name]
  (let [m (get (.-dbs server) db-name)]
    (when (and (replica-runtime-opts m)
               (not (some-> ^AtomicBoolean (:replica-loop-running? m) .get)))
      (let [running?      (AtomicBoolean. true)
            stopped-latch (CountDownLatch. 1)]
        (update-db server db-name
                   #(assoc %
                           :replica-loop-running? running?
                           :replica-loop-stopped-latch stopped-latch))
        (try
          (execute server #(run-replica-sync-loop server db-name
                                                running? stopped-latch))
          (catch Throwable t
            (.set running? false)
            (.countDown stopped-latch)
            (throw t)))))))

(defn- stop-ha-background-loops!
  [^Server server]
  (doseq [db-name (keys (.-dbs server))]
    (when-let [m (get (.-dbs server) db-name)]
      (stop-replica-sync-loop m)
      (stop-ha-renew-loop m)
      (stop-ha-follower-sync-loop m))))

(def ^:private await-ha-loop-stop sha/await-ha-loop-stop)

(def ^:dynamic *start-ha-authority-fn*
  start-ha-authority)

(def ^:dynamic *stop-ha-authority-fn*
  stop-ha-authority)

(def ^:dynamic *stop-ha-renew-loop-fn*
  stop-ha-renew-loop)

(def ^:dynamic *stop-ha-follower-sync-loop-fn*
  stop-ha-follower-sync-loop)

(defn- resolved-ha-runtime-opts
  ([root db-name store]
   (resolved-ha-runtime-opts root db-name store nil nil))
  ([root db-name store m]
   (resolved-ha-runtime-opts root db-name store m nil))
  ([root db-name store m explicit-ha-runtime-opts]
   (sha/resolved-ha-runtime-opts
    ha-deps root db-name store m explicit-ha-runtime-opts)))

(def ^:private shared-store-lifecycle? sha/shared-store-lifecycle?)

(declare db-write-admission-lock)

(defn- ha-write-commit-check-fn
  [^Server server message expected]
  (sha/ha-write-commit-check-fn ha-deps server message expected))

(defn- ha-write-commit-publish-fn
  [^Server server message expected]
  (sha/ha-write-commit-publish-fn ha-deps server message expected))

(defn- with-ha-write-admission
  [^Server server message f]
  (sha/with-ha-write-admission ha-deps server message f))

(defn- cleanup-rejected-close-transact!
  [^Server server {:keys [type args]}]
  (sha/cleanup-rejected-close-transact! ha-deps server {:type type :args args}))

(defn- ensure-ha-runtime
  ([root db-name m store]
   (ensure-ha-runtime root db-name m store nil))
  ([root db-name m store explicit-ha-runtime-opts]
   (sha/ensure-ha-runtime
    ha-deps root db-name m store explicit-ha-runtime-opts)))

(defn- add-store
  ([server db-name store]
   (add-store server db-name store true nil))
  ([^Server server db-name store activate-runtime?]
   (add-store server db-name store activate-runtime? nil))
  ([^Server server db-name store activate-runtime? explicit-ha-runtime-opts]
   (letfn [(add-store* [store]
             (let [published-store-v (volatile! store)
                   close-unpublished-store!
                   (fn []
                     (let [published-store @published-store-v]
                       (when (and (some? published-store)
                                  (not (shared-store-lifecycle?
                                         published-store
                                         store))
                                  (not (store-closed? published-store)))
                         (close-store published-store))
                       (when (and (some? store)
                                  (not (identical? published-store store))
                                  (not (shared-store-lifecycle?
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
                           (resolved-ha-runtime-opts
                            (.-root server)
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
                                              (store-open-opts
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
                         (ensure-ha-runtime
                           (.-root server)
                           db-name
                           next-m
                           published-store
                           explicit-ha-runtime-opts)
                         next-m))))
                 (when (and (not (shared-store-lifecycle?
                                  @published-store-v
                                  store))
                            (not (store-closed? store)))
                   (close-store store))
                 (ensure-ha-renew-loop server db-name)
                 (ensure-ha-follower-sync-loop server db-name)
                 (ensure-replica-sync-loop server db-name)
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
          (db/refresh-cache store)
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
            [#(stop-replica-sync-loop m)
             #(stop-ha-renew-loop m)
             #(stop-ha-follower-sync-loop m)
             #(stop-ha-authority db-name m)
             #(when index (i/close-vecs index))
             #(if dt-db (db/close-db dt-db) (when store (close-store store)))])
          (finally (.remove ^Map (.-dbs server) db-name)))))))

(defn- update-cached-role
  [^Server server target-username]
  (sess/update-cached-role session-deps server target-username))

(defn- disconnect-client*
  [^Server server client-id]
  (sess/disconnect-client* session-deps server client-id))

(defn- disconnect-user
  [^Server server tgt-username]
  (sess/disconnect-user session-deps server tgt-username))

(defn- update-cached-permission
  [^Server server target-role]
  (sess/update-cached-permission session-deps server target-role))

;; networking

(defn- write-message
  "write a message to channel, auto grow the buffer"
  [^SelectionKey skey msg]
  (connection/write-message! skey msg))

(declare new-connection-context)

(defn- ^:redef handle-accept
  [^Server server ^SelectionKey skey]
  (let [{:keys [connections connection-keys connection-threads
                connection-limits]}
        (.-execution server)]
    (connection/accept! skey connections connection-keys connection-threads
                        connection-limits
                        #(sdisp/handle-read dispatch-deps server %)
                        #(new-connection-context server %))))

(defn- copy-in
  "Continuously read batched data from the client"
  [^Server server ^SelectionKey skey]
  (scopy/copy-in copy-deps server skey))

(defn- copy-out
  "Continiously write data out to client in batches"
  ([^SelectionKey skey data batch-size]
   (copy-out skey data batch-size nil nil))
  ([^SelectionKey skey data batch-size copy-meta]
   (copy-out skey data batch-size copy-meta nil))
  ([^SelectionKey skey data batch-size copy-meta response-meta]
   (scopy/copy-out copy-deps skey data batch-size copy-meta response-meta)))

(defn- copy-file-out
  "Stream a copied LMDB file to client as raw binary chunks with checksum."
  [^SelectionKey skey path copy-meta]
  (scopy/copy-file-out copy-deps skey path copy-meta))

(defn- cleanup-copy-tmp-dir!
  [tf]
  (scopy/cleanup-copy-tmp-dir! tf))

(def ^:private ^:redef copy-server-file-out!
  copy-file-out)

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

(defn- close-conn
  [skey]
  (connection/close! skey))

(defn ^:no-doc cancel-connection!
  "Cancel the connection identified by its ID. Its owning thread aborts any
  native transaction before leaving the server's thread registry."
  [^Server server connection-id]
  (when-let [key (get (:connection-keys (.-execution server)) connection-id)]
    (close-conn key)))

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

(defn- handle-message-error!
  [^SelectionKey skey e]
  (sdisp/handle-message-error! dispatch-deps skey e))

(defmacro wrap-error
  [& body]
  `(try
     ~@body
     (catch Exception ~'e
       (handle-message-error! ~'skey ~'e))))

;; db

(defn- db-dir
  "translate from db-name to server db path"
  [root db-name]
  (str root u/+separator+ (u/hexify-string db-name)))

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
    (update-client server client-id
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

(defn- store-closed?
  [store]
  (cond
    (nil? store)             true
    (instance? IStore store) (i/closed? store)
    (instance? ILMDB store)  (i/closed-kv? store)
    :else                    (raise "Unknown store type" {})))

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
  `(write-message
     ~'skey
     {:type   :command-complete
      :result (apply
                ~(symbol "datalevin.interface" (str f))
                (store ~'server ~'skey (nth ~'args 0) ~'writing?)
                (rest ~'args))}))

(defmacro normal-kv-store-handler
  "Handle request to key-value store that needs no copy-in or copy-out"
  [f]
  `(write-message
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

(defn- open-store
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

(defn- reusable-open-store
  [store schema opts]
  (cond
    (instance? Store store)
    (when-not (i/closed? store)
      (let [lmdb (kv/raw-lmdb (.-lmdb ^Store store))]
        (if (and (nil? (i/get-value lmdb c/meta :last-modified :attr :long))
                 (empty? (i/get-range lmdb c/schema [:all] :attr :data)))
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
            store))))

    (some? store)
    (when-not (i/closed-kv? store)
      (ensure-ha-client-op-dbi-open! store)
      store)

    :else
    nil))

(defn- effective-db-type
  [^Server server db-name requested-db-type]
  (or (some-> (pull-db (.-sys-conn server) db-name)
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
  [^Server server db-name schema opts db-type]
  (loop [attempts 40]
    (if-let [store (some-> (get-store server db-name)
                           (reusable-store-for-db-type schema opts db-type))]
      store
      (when (pos? attempts)
        (Thread/sleep (long 25))
        (recur (dec attempts))))))

(declare apply-assoc-opts!)

(defn- reopen-store-options!
  [^Server server db-name permissions store opts]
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
      (when-not (has-permission? ::alter ::database
                                 (db-eid (.-sys-conn server) db-name)
                                 permissions)
        (raise "Don't have permission to alter database options while reopening"
               {:db-name db-name :options (vec (keys mutations))}))
      (apply-assoc-opts! server db-name store false mutations))
    (get-store server db-name)))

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

(defn- check-maintenance-identity!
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

(defn- open-server-store
  "Open a store. NB. stores are left open"
  [^Server server ^SelectionKey skey
   {:keys [db-name schema opts return-db-info? respond? existing-only?
           ha-peer-open?] :as message
    :or   {respond? true}} requested-db-type]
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
          (when existing-db? (db-eid sys-conn db-name))
          "Don't have permission to open database"
        (when existing-only?
          (check-maintenance-identity! db-name (auth/pull-db sys-conn db-name)
                                       message))
        (require-control-for-privileged-server-options! permissions opts)
        (locking (db-open-lock server db-name)
          (with-db-runtime-store-swap
            server
            db-name
            (fn []
              (let [existing-db-now? (db-exists? server db-name)
                    _
                    (when
                      (and
                        ha-peer-open?
                        (not
                          (and
                            existing-db-now?
                            (db-eid sys-conn db-name))))
                      (raise
                        "HA peer database has not been provisioned"
                        {:error   :ha/peer-database-not-found
                         :db-name db-name}))
                    _
                    (when existing-only?
                      (when-not
                        (auth/has-permission?
                          ::view
                          ::database
                          (db-eid sys-conn db-name)
                          (:permissions
                            (get-client
                              server
                              client-id)))
                        (raise
                          "Don't have permission to open the maintenance "
                          "database"
                          {:error   :admin/permission-denied
                           :db-name db-name})))
                    _
                    (when guarded?
                      (check-maintenance-identity!
                        db-name
                        (auth/pull-db sys-conn db-name)
                        message))
                    dir              (db-dir (.-root server) db-name)
                    open-opts
                    opts
                    opts             (replica/local-open-opts open-opts)
                    check-schema?
                    (and
                      existing-db-now?
                      (some? schema)
                      (not
                        (has-permission?
                          ::alter
                          ::database
                          (db-eid sys-conn db-name)
                          (:permissions
                            (get-client
                              server
                              client-id)))))
                    open-schema
                    (when-not check-schema? schema)
                    bootstrap-meta
                    (when
                      (and
                        (replica/enabled? open-opts)
                        (not existing-db-now?))
                      (replica/bootstrap-copy-if-needed!
                        db-name
                        dir
                        open-opts))
                    runtime-open-opts
                    (cond-> open-opts
                      bootstrap-meta
                      (assoc :replica/bootstrap-meta bootstrap-meta))
                    db-type
                    (effective-db-type
                      server
                      db-name
                      requested-db-type)
                    _
                    (when
                      (and
                        (= requested-db-type c/dl-type)
                        (not= db-type c/dl-type))
                      (raise
                        "Datalog open requires a Datalog database"
                        {:error    :db/type-mismatch
                         :db-name  db-name
                         :expected c/dl-type
                         :actual   db-type}))
                    activate-runtime?
                    (activate-runtime-on-open?
                      requested-db-type
                      db-type)
                    store
                    (or
                      (some->
                        (get-store server db-name)
                        (reusable-store-for-db-type
                          open-schema
                          opts
                          db-type))
                      (try
                        (case db-type
                          :datalog
                          (do
                            (dha/recover-ha-local-store-dir-if-needed!
                              dir)
                            (open-owned-store dir open-schema opts))

                          :key-value
                          (ensure-ha-client-op-dbi-open!
                            (open-owned-kv dir opts)))
                        (catch Exception e
                          (if (multiple-lmdb-open-error? e)
                            (or
                              (await-reusable-store
                                server
                                db-name
                                open-schema
                                opts
                                db-type)
                              (throw e))
                            (throw e)))))
                    store
                    (if
                      (and
                        (= requested-db-type c/dl-type)
                        (instance? Store store)
                        (identical?
                          store
                          (get-store server db-name)))
                      (reopen-store-options!
                        server
                        db-name
                        permissions
                        store
                        opts)
                      store)
                    store
                    (try
                      (when
                        (and
                          check-schema?
                          (instance? Store store))
                        (check-read-only-open-schema!
                          store
                          schema))
                      (add-store
                        server
                        db-name
                        store
                        activate-runtime?
                        runtime-open-opts)
                      (catch Throwable t
                        (when
                          (and
                            (some? store)
                            (not (store-closed? store)))
                          (close-store store))
                        (throw t)))
                    datalog?         (instance? Store store)
                    consensus-ha?
                    (and
                      datalog?
                      (some?
                        (*consensus-ha-opts-fn* store)))]
                (when guarded?
                  (check-maintenance-identity!
                    db-name (auth/pull-db sys-conn db-name) message))
                (update-client server client-id
                               #(cond-> %
                                  true     (update :stores assoc db-name
                                                   {:datalog? datalog?
                                                    :dbis     #{}
                                                    :consensus-ha?
                                                      consensus-ha?})
                                  (and datalog?
                                       activate-runtime?)
                                  (update :dt-dbs conj db-name)))
                (when-not existing-db-now?
                  (transact-new-db sys-conn username db-type db-name)
                  (update-client server client-id
                                 #(assoc % :permissions
                                         (user-permissions sys-conn username))))
                (let [db-info (when (and return-db-info?
                                         datalog?)
                                (let [{:keys [schema revision]}
                                      (i/schema-snapshot store)]
                                  (assoc (fresh-runtime-db-info store)
                                         :opts (i/opts store)
                                         :schema schema
                                         :schema-revision revision)))]
                  (when respond?
                    (write-message skey
                                   (cond-> {:type :command-complete}
                                     db-info (assoc :result db-info))))
                  db-info)))))))))

(def ^:private default-password-env-var "DATALEVIN_DEFAULT_PASSWORD")

(def ^:private default-bind-host "127.0.0.1")

(defn- ^:redef default-password-env-set?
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
            store    (own! (open-owned-store dir server-schema nil) i/close)
            sys-conn (own! (d/conn-from-db (db/new-db store)) d/close)]
        (when (= 0 (i/datom-count (.-store ^DB (d/db sys-conn)) c/eav))
          (let [s   (salt)
                h   (password-hashing password s)
                txs [{:db/id        -1
                      :user/name    c/default-username
                      :user/pw-hash h
                      :user/pw-salt s}
                     {:db/id    -2
                      :role/key (user-role-key c/default-username)}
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

(defn- load-sessions
  [sys-conn]
  (sess/load-sessions sys-conn))

(defn- reopen-dbs
  [root clients ^ConcurrentHashMap dbs migration-threads]
  (sess/reopen-dbs session-deps root clients dbs migration-threads))

(defn- authenticate
  [^Server server ^SelectionKey skey {:keys [username password]}]
  (sess/authenticate session-deps server skey
                     {:username username :password password}))

(defn- client-display
  [^Server server [client-id m]]
  (sess/client-display session-deps server [client-id m]))


;; Server-owned option-mutation helpers used by extracted message handlers.

(declare cleanup-assoc-opt-rollback-backup!)

(defn- prepare-assoc-opt-rollback-backup!
  [^Server server db-name store k]
  (let [ks (if (sequential? k) k [k])]
    (when (and (instance? Store store)
               (or (some ha-runtime-option-key-set ks)
                   (some? (resolved-ha-runtime-opts (.-root server)
                                                    db-name
                                                    store))))
      (let [current-state   (get (.-dbs server) db-name)
            runtime-ha-opts (resolved-ha-runtime-opts
                             (.-root server)
                             db-name
                             store
                             current-state)]
        {:ha-runtime-opts runtime-ha-opts}))))

(defn- reject-unsafe-live-ha-option-mutation!
  [^Server server db-name store k old-opts new-opts]
  (when (and (= k :ha-members)
             (not= old-opts new-opts)
             (instance? Store store)
             (some? (resolved-ha-runtime-opts
                     (.-root server)
                     db-name
                     store
                     (get (.-dbs server) db-name))))
    (raise "Option :ha-members cannot be changed via assoc-opt on a live "
           "consensus HA database"
             {:error :ha/unsafe-live-option-mutation
              :db-name db-name
              :option k})))

(defn- reject-unsafe-live-ha-option-mutations!
  [^Server server db-name store ks old-opts new-opts]
  (doseq [k ks]
    (reject-unsafe-live-ha-option-mutation!
     server db-name store k old-opts new-opts)))

(defn- cleanup-assoc-opt-rollback-backup!
  [{:keys [backup-root]}]
  (when (and (string? backup-root)
             (u/file-exists backup-root))
    (u/delete-files backup-root)))

(defn- rollback-assoc-opt!
  [^Server server db-name store old-opts k rollback-backup]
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
                   (:ha-runtime-opts rollback-backup)))
      (catch Throwable rollback-t
        (log/error rollback-t
                   "Failed to roll back store option mutation"
                   {:db-name db-name
                    :option k}))
      (finally
        (cleanup-assoc-opt-rollback-backup! rollback-backup)))))

(defn- apply-store-option-mutations
  [opts kvs]
  (reduce-kv
   (fn [m k v]
     (let [k' (c/canonical-wal-option-key k)]
       (-> m
           (dissoc k)
           (assoc k' v))))
   opts
   kvs))

(defn- apply-assoc-opt!
  [^Server server db-name store writing? k v]
  (let [old-opts (when (instance? IStore store)
                   (i/opts store))
        k'       (c/canonical-wal-option-key k)
        new-opts (when old-opts
                   (-> old-opts
                       (dissoc k)
                       (assoc k' v)))]
    (if (and old-opts
             (= old-opts new-opts))
      old-opts
      (let [rollback-backup (when-not writing?
                              (prepare-assoc-opt-rollback-backup!
                               server db-name store k'))]
        (try
          (when-not writing?
            (reject-unsafe-live-ha-option-mutation!
             server db-name store k' old-opts new-opts))
          (let [result (i/assoc-opt store k' v)]
            ;; For direct mutations, make runtime restart part of the same
            ;; logical operation as the store option change.
            (when-not writing?
              (add-store server db-name store true))
            result)
          (catch Throwable t
            (when-not writing?
              (rollback-assoc-opt! server
                                   db-name
                                   store
                                   old-opts
                                   k'
                                   rollback-backup))
            (throw t))
          (finally
            (when-not writing?
              (cleanup-assoc-opt-rollback-backup! rollback-backup))))))))

(defn- apply-assoc-opts!
  [^Server server db-name store writing? kvs]
  (let [old-opts (when (instance? IStore store)
                   (i/opts store))
        ks       (mapv c/canonical-wal-option-key (keys kvs))
        new-opts (when old-opts
                   (apply-store-option-mutations old-opts kvs))]
    (if (and old-opts
             (= old-opts new-opts))
      old-opts
      (let [rollback-backup (when-not writing?
                              (prepare-assoc-opt-rollback-backup!
                               server db-name store ks))]
        (try
          (when-not writing?
            (reject-unsafe-live-ha-option-mutations!
             server db-name store ks old-opts new-opts))
          (let [result (i/assoc-opts store kvs)]
            (when-not writing?
              (add-store server db-name store true))
            result)
          (catch Throwable t
            (when-not writing?
              (rollback-assoc-opt! server
                                   db-name
                                   store
                                   old-opts
                                   ks
                                   rollback-backup))
            (throw t))
          (finally
            (when-not writing?
              (cleanup-assoc-opt-rollback-backup! rollback-backup))))))))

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
                                           server db-name)
            read-lock                    (.readLock lock)]
        (.lock read-lock)
        (try
          (f)
          (finally
            (.unlock read-lock))))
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

(defn- message-runtime-db-name
  [{:keys [args db-name]}]
  (when-let [db-name (or db-name (nth args 0 nil))]
    (if (string? db-name)
      (u/lisp-case db-name)
      db-name)))

(defn- with-db-runtime-read-access
  [^Server server message f]
  (with-db-runtime-store-read-access server (message-runtime-db-name message)
                                     f))

(defn- with-db-runtime-store-swap
  [^Server server db-name f]
  (if db-name
    (let [^ReentrantReadWriteLock lock (get-runtime-access-lock server db-name)
          write-lock                   (.writeLock lock)]
      (.lock write-lock)
      (try
        (f)
        (finally
          (.unlock write-lock))))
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
                  (check-maintenance-identity! db-name catalog message)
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

(declare dispatch-message)
 (declare trace-remote-tx!)

(defn- dispatch-message-with-ha-write-admission
  [^Server server ^SelectionKey skey message]
  (sdisp/dispatch-message-with-ha-write-admission
   dispatch-deps server skey message))

(defn- with-index-write-admission
  [server message f]
  (sdisp/with-index-write-admission dispatch-deps server message f))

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
      (dispatch-message-with-ha-write-admission server request-key message)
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
      (close-conn skey))))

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

;; Named accessors and late-bound wrappers backing the dependency maps
;; below. Naming them (instead of using inline closures or captured
;; function values) lets every entry be a Var, so redefining an
;; underlying function is observed through the map at call time.
(defn- server-dbs [^Server server] (.-dbs server))
(defn- server-root [^Server server] (.-root server))
(defn- server-sys-conn [^Server server] (.-sys-conn server))
(defn- server-clients [^Server server] (.-clients server))
(defn- server-connection-keys [^Server server]
  (vals (:connection-keys (.-execution server))))
(defn- server-idle-timeout [^Server server] (.-idle-timeout server))
(defn- server-background-executor [^Server server]
  (:background (.-execution server)))
(defn- transaction-lock-timeout-ms [^Server server]
  (:lock-timeout-ms (.-execution server)))
(defn- server-running [^Server server] (.-running server))
(defn- server-db-state [^Server server db-name]
  (get (.-dbs server) db-name))

(defn- deps-consensus-ha-opts [store] (*consensus-ha-opts-fn* store))
(defn- deps-ensure-udf-readiness-state [m]
  (*ensure-udf-readiness-state-fn* m))
(defn- deps-start-ha-authority [db-name ha-opts]
  (*start-ha-authority-fn* db-name ha-opts))
(defn- deps-stop-ha-authority [db-name m] (*stop-ha-authority-fn* db-name m))
(defn- deps-stop-ha-renew-loop [m] (*stop-ha-renew-loop-fn* m))
(defn- deps-stop-ha-follower-sync-loop [m]
  (*stop-ha-follower-sync-loop-fn* m))
(defn- deps-ensure-ha-runtime [root db-name m store]
  (ensure-ha-runtime root db-name m store))
(defn- deps-now-ms [] (System/currentTimeMillis))

(def ^:private handler-deps
  (sdeps/validate
    ::handler-deps
    sh/handler-deps-contract
    {:add-store #'add-store
     :apply-assoc-opt! #'apply-assoc-opt!
     :apply-assoc-opts! #'apply-assoc-opts!
     :authenticate #'authenticate
     :cleanup-copy-tmp-dir! #'cleanup-copy-tmp-dir!
     :client-display #'client-display
     :copy-in #'copy-in
     :copy-out #'copy-out
     :copy-options #'copy-options
     :copy-server-file-out! #'copy-server-file-out!
     :current-runtime-opts #'current-runtime-opts
     :db-dir #'db-dir
     :db-exists? #'db-exists?
     :db-in-use? #'db-in-use?
     :db-state #'server-db-state
     :db-store #'db-store
     :dbs #'server-dbs
     :detach-client-store! #'detach-client-store!
     :disconnect-client* #'disconnect-client*
     :disconnect-user #'disconnect-user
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
     :remove-client #'remove-client
     :remove-store #'remove-store
     :root #'server-root
     :acquire-transaction-slot! #'acquire-transaction-slot!
     :search-engine #'search-engine
     :store #'store
     :store->db-name #'store->db-name
     :store-closed? #'store-closed?
     :sys-conn #'server-sys-conn
     :update-cached-permission #'update-cached-permission
     :update-cached-role #'update-cached-role
     :update-client #'update-client
     :update-db #'update-db
     :vector-index #'vector-index
     :with-db-lifecycle-access #'with-db-lifecycle-access
     :with-db-lifecycle-write-access #'with-db-lifecycle-write-access
     :with-maintenance-source #'with-maintenance-source
     :with-db-runtime-store-read-access #'with-db-runtime-store-read-access
     :with-index-write-admission #'with-index-write-admission
     :write-message #'write-message
     :write-txn-runner #'write-txn-runner
     :transaction-lock-timeout-ms #'transaction-lock-timeout-ms
     :clients #'server-clients}
    {:strict? true}))

(defn- native-request-reader
  ([server skey message]
   (native-request-reader handler-deps server skey message))
  ([deps ^Server server ^SelectionKey skey {:keys [args writing?] :as message}]
   (let [context
         (delay
           (let [db-name               (first args)
                 {:keys [client-id]}   @(.attachment skey)
                 {:keys [permissions]} ((:get-client deps) server client-id)
                 action
                 (if (dha/ha-write-message? message) ::alter ::view)]
             (when-not (and (string? db-name)
                            permissions
                            (has-permission? action ::database
                                             (db-eid (.-sys-conn server)
                                                     db-name)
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
         (reader payload))))))

(defn- new-connection-context
  [server skey]
  (context/create server skey handler-deps #'store-from-state #'db-from-state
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
                      (handle-message-error! skey e))))]))
        sh/handler-map))

(defn- execute
  "Submit a long-lived replication task without consuming request workers."
  [^Server server f]
  (.execute ^ExecutorService (server-background-executor server) ^Runnable f))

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

(defn- ^:redef handle-read
  [^Server server ^SelectionKey skey]
  (sdisp/handle-read dispatch-deps server skey))

(defn- ^:redef remove-idle-sessions
  [^Server server]
  (sess/remove-idle-sessions session-deps server))

(defn- ^:redef event-loop-backoff-ms
  ^long [failures]
  (min 5000 (bit-shift-left 100 (min 6 (dec (long failures))))))

(defn- log-event-loop-error!
  [phase e failures delay-ms]
  (let [cause (or (ex-cause e) e)]
    (log/warn "Server event loop operation failed"
              {:phase phase :message (ex-message e)
               :cause (ex-message cause) :error-class (.getName (class cause))
               :consecutive-failures failures :retry-in-ms delay-ms})
    (when (= 1 failures)
      (log/warn e "Server operation failure" {:phase phase})))
  (log/debug e "Server event loop failure" {:phase phase}))

(defn- ^:redef wait-event-loop-retry!
  [^Server server delay-ms]
  ;; stop wakes this wait immediately, including at the maximum backoff.
  (.await ^CountDownLatch (:event-loop-stop (.-execution server))
          (long delay-ms) TimeUnit/MILLISECONDS))

(defn- sweep-idle-sessions!
  [server sweep-state]
  (when (>= (System/nanoTime) (long (:next-ns @sweep-state)))
    (let [failure  (try
                     (remove-idle-sessions server)
                     nil
                     (catch InterruptedException e (throw e))
                     (catch Exception e e))
          failures (if failure (inc (long (:failures @sweep-state))) 0)
          delay-ms (if failure (event-loop-backoff-ms failures) 1000)]
      (vreset! sweep-state {:failures failures
                           :next-ns (+ (System/nanoTime) (* 1000000 delay-ms))})
      (when failure
        (log-event-loop-error! :idle-sessions failure failures delay-ms)))))

(defn- handle-selected-keys
  [^Server server]
  (let [^Selector selector (.-selector server)
        ^Iterator iter     (.iterator (.selectedKeys selector))
        accept-error       (volatile! nil)]
    (while (.hasNext iter)
      (let [^SelectionKey skey (.next iter)]
        ;; Remove before invoking callbacks, even if a callback throws or
        ;; cancels the key. A bad connection must not prevent the next one.
        (.remove iter)
        (try
          (when (and (.isValid skey)
                     (.isAcceptable skey))
            (handle-accept server skey))
          (when (and (.isValid skey)
                     (.isReadable skey))
            (handle-read server skey))
          (catch ClosedSelectorException e (throw e))
          (catch InterruptedException e (throw e))
          (catch Exception e
            (if (instance? ServerSocketChannel (.channel skey))
              ;; Keep a usable listener and back off after serving other keys.
              (vreset! accept-error e)
              (do
                (resources/close-suppressing!
                  e #(cleanup-connection-transactions! server skey))
                (resources/close-suppressing! e #(close-conn skey))
                (log/warn "Closing failed client event"
                          {:message (ex-message e)})))))))
    (when-let [e @accept-error] (throw e))))

(defn- event-loop
  [^Server server]
  (let [^Selector selector     (.-selector server)
        ^AtomicBoolean running (.-running server)]
    (loop [failures 0]
      (when (.get running)
        (let [failure
              (try
                (when (.isInterrupted (Thread/currentThread))
                  (throw (InterruptedException.
                           "Server event loop interrupted")))
                (when-not (.isOpen selector) (throw (ClosedSelectorException.)))
                (when-not (.isOpen ^ServerSocketChannel
                                   (.-server-socket server))
                  (raise "Server listener is closed"
                         {:error :server/listener-closed}))
                ;; Periodically detect listener closure even without traffic.
                (.select selector 1000)
                (when (.get running) (handle-selected-keys server))
                nil
                (catch Exception e
                  (if (or (instance? ClosedSelectorException e)
                          (instance? InterruptedException e)
                          (not (.isOpen selector))
                          (not (.isOpen ^ServerSocketChannel
                                        (.-server-socket server))))
                    (throw e)
                    e)))]
          (if failure
            (let [failures (inc failures)
                  delay-ms (event-loop-backoff-ms failures)]
              (when (.get running)
                (log-event-loop-error! :network failure failures delay-ms)
                (wait-event-loop-retry! server delay-ms))
              (recur failures))
            (recur 0)))))))

(defn- fail-server!
  [^Server server t message]
  (when (.compareAndSet ^AtomicBoolean (.-running server) true false)
    (.countDown ^CountDownLatch (:event-loop-stop (.-execution server)))
    (log/error t message)
    ;; Cleanup must not await its own executor, or take the lifecycle monitor
    ;; while a concurrent stop holds it and awaits that executor.
    (.start (Thread.
              ^Runnable #(try
                           (stop server)
                           (catch Throwable cleanup-error
                             (log/error cleanup-error
                                        "Server failure cleanup failed")))
              (str "datalevin-server-shutdown-" (.-port server))))))

(defn- run-session-maintenance!
  [^Server server]
  ;; Session persistence and per-client locks can block. They must never own
  ;; the listener thread, even when a large batch expires after a quiet period.
  (let [state (volatile! {:failures 0 :next-ns (System/nanoTime)})]
    (try
      (while (.get ^AtomicBoolean (.-running server))
        (when (.isInterrupted (Thread/currentThread))
          (throw (InterruptedException.
                   "Server session maintenance interrupted")))
        (sweep-idle-sessions! server state)
        (.await ^CountDownLatch (:event-loop-stop (.-execution server))
                (long (max 1 (inc (quot (- (long (:next-ns @state))
                                          (System/nanoTime))
                                       1000000))))
                TimeUnit/MILLISECONDS))
      (catch Throwable t
        (fail-server! server
                      t (clojure.core/str
                          "Server session maintenance cannot continue; "
                          "shutting down"))))))

(defn- run-connection-maintenance!
  [^Server server]
  (let [{:keys [connection-keys connection-limits event-loop-stop]}
        (.-execution server)
        interval (max 1
                      (min 100 (quot (min (long (:authentication-timeout-ms
                                                  connection-limits))
                                         (long
                                           (:read-timeout-ms connection-limits))
                                         (long (:write-timeout-ms
                                                 connection-limits))) 4)))]
    (try
      (while (.get ^AtomicBoolean (.-running server))
        (connection/expire! connection-keys)
        (.await ^CountDownLatch event-loop-stop (long interval)
                TimeUnit/MILLISECONDS))
      (catch Throwable t
        (when (.get ^AtomicBoolean (.-running server))
          (fail-server!
            server t "Server connection maintenance failed; shutting down"))))))

(defn- run-event-loop!
  [^Server server]
  (try
    (event-loop server)
    (catch Throwable t
      (fail-server! server t
                    "Server event loop cannot continue; shutting down"))))

(def ^:private session-deps
  (sdeps/validate
    ::session-deps
    sess/session-deps-contract
    {:sys-conn-fn #'server-sys-conn
     :clients-fn #'server-clients
     :connection-keys-fn #'server-connection-keys
     :user-roles-fn #'user-roles
     :user-permissions-fn #'user-permissions
     :user-eid-fn #'user-eid
     :perm-tgt-name-fn #'perm-tgt-name
     :open-store-fn #'open-store
     :needs-migration-fn #'needs-migration?
     :close-store-fn #'close-store
     :consensus-ha-opts-fn #'deps-consensus-ha-opts
     :resolved-runtime-opts-fn #'resolved-runtime-opts
     :ensure-ha-runtime-fn #'deps-ensure-ha-runtime
     :new-runtime-db-fn #'new-runtime-db
     :current-runtime-opts-fn #'current-runtime-opts
     :pull-user-fn #'pull-user
     :password-matches?-fn #'password-matches?
     :get-ip-fn #'get-ip
     :close-conn-fn #'close-conn
     :cleanup-connection-transactions-fn #'cleanup-connection-transactions!
     :idle-timeout-fn #'server-idle-timeout
     :now-ms-fn #'deps-now-ms}
    {:strict? true}))

(def ^:private copy-deps
  (sdeps/validate
    ::copy-deps
    scopy/copy-deps-contract
    {:write-message-fn #'write-message}
    {:strict? true}))

(def ^:private dispatch-deps
  (sdeps/validate
    ::dispatch-deps
    sdisp/dispatch-deps-contract
    {:close-conn-fn #'close-conn
     :cleanup-connection-transactions-fn #'cleanup-connection-transactions!
     :dbs-fn #'server-dbs
     :with-ha-write-admission-fn #'with-ha-write-admission
     :ha-write-commit-check-fn-fn #'ha-write-commit-check-fn
     :ha-write-commit-publish-fn-fn #'ha-write-commit-publish-fn
     :cleanup-rejected-close-transact!-fn #'cleanup-rejected-close-transact!
     :message-handler-map #'message-handler-map
     :trace-remote-tx-fn #'trace-remote-tx!
     :get-kv-store-fn #'get-kv-store
     :new-message-fn #'new-message
     :write-message-fn #'write-message
     :update-db-fn #'update-db
     :touch-client-fn #'touch-client
     :with-db-runtime-read-access-fn #'with-db-runtime-read-access}
    {:strict? true}))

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
     :ha-renew-step-fn #'ha-renew-step
     :ha-follower-sync-step-fn #'ha-follower-sync-step
     :running-fn #'server-running
     :work-executor-fn #'server-background-executor
     :update-db-fn #'update-db
     :current-runtime-opts-fn #'current-runtime-opts
     :stop-ha-renew-loop-fn #'deps-stop-ha-renew-loop
     :stop-ha-follower-sync-loop-fn #'deps-stop-ha-follower-sync-loop
     :await-ha-loop-stop-fn #'await-ha-loop-stop
     :stop-ha-authority-fn #'deps-stop-ha-authority
     :start-ha-authority-fn #'deps-start-ha-authority
     :consensus-ha-opts-fn #'deps-consensus-ha-opts
     :ensure-udf-readiness-state-fn #'deps-ensure-udf-readiness-state
     :udf-admission-exempt-write-types #'udf-admission-exempt-write-types
     :udf-write-admission-error-fn #'udf-write-admission-error
     :get-kv-store-fn #'get-kv-store
     :halt-run-fn #'halt-run
     :log-ha-loop-crash!-fn #'log-ha-loop-crash!
     :sleep-ha-loop-fn #'sleep-ha-loop!
     :ha-loop-sleep-ms-fn #'ha-loop-sleep-ms
     :ha-follower-loop-sleep-ms-fn #'ha-follower-loop-sleep-ms
     :ha-loop-error-backoff-fn #'ha-loop-error-backoff!}
    {:strict? true}))

(defn- close-reopened-dbs!
  [^ConcurrentHashMap dbs]
  (try
    (resources/close-all!
      (mapcat (fn [[db-name {:keys [store dt-db index] :as state}]]
                [#(stop-ha-authority db-name state)
                 #(when index (i/close-vecs index))
                 #(if dt-db (db/close-db dt-db)
                   (when store (close-store store)))])
              dbs))
    (finally (.clear dbs))))

(defn create
  "Create a Datalevin server and allocate its resources. Failed construction
  releases acquired resources. Call `start` to begin serving requests and HA
  loops, and `stop` to release resources even if it was never started. After
  stop or a failed start, create a new instance with the same root to restart."
  [{:keys [host port root idle-timeout verbose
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
              clients     (load-sessions sys-conn)
              dbs         (own! (ConcurrentHashMap.) close-reopened-dbs!)]
          (reopen-dbs root clients dbs migration-threads)
          (.register server-socket selector SelectionKey/OP_ACCEPT)
          (->Server (AtomicBoolean. false) port root idle-timeout
                    server-socket selector (ConcurrentLinkedQueue.)
                    dispatcher background sys-conn clients dbs
                    {:background background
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

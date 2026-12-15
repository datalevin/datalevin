;;
;; Copyright (c) Huahai Yang. All rights reserved.
;; The use and distribution terms for this software are covered by the
;; Eclipse Public License 2.0 (https://opensource.org/license/epl-2.0)
;; which can be found in the file LICENSE at the root of this distribution.
;; By using this software in any fashion, you are agreeing to be bound by
;; the terms of this license.
;; You must not remove this notice, or any other, from this software.
;;
(ns ^:no-doc datalevin.test-adapter.client
  "Selected-backend subset of `datalevin.core` for the remote client
  bundle. Calls made on an adapter connection execute in the Rust peer
  through the public facade; calls on an embedded value stay on the
  Clojure reference engine (the expected-value side of a parity test)."
  (:require
   [datalevin.client :as cl]
   [datalevin.core :as core]
   [clojure.string :as str]
   [datalevin.test-adapter :as adapter])
  (:import
   [java.net URI]))

(deftype RemoteConn [handle]
  clojure.lang.IDeref
  (deref [this] this)
  java.lang.AutoCloseable
  (close [_] (adapter/call! :client/close [handle])))

(deftype RemoteKv [handle]
  clojure.lang.IDeref
  (deref [this] this)
  java.lang.AutoCloseable
  (close [_] (adapter/call! :client/close-kv [handle])))

(deftype PreparedHandle [handle pull?]
  clojure.lang.IFn
  (invoke [_ inputs]
    (adapter/call! :client/execute-prepared
                   [handle (if pull? [inputs] (vec inputs))]))
  (invoke [_ a b]
    (adapter/call! :client/execute-prepared [handle [a b]]))
  (invoke [_ a b c]
    (adapter/call! :client/execute-prepared [handle [a b c]]))
  (invoke [_ a b c d]
    (adapter/call! :client/execute-prepared [handle [a b c d]]))
  (invoke [_ a b c d & more]
    (adapter/call! :client/execute-prepared
                   [handle (vec (concat [a b c d] more))])))

(defn- remote? [value] (instance? RemoteConn value))

(defn- remote-kv? [value] (instance? RemoteKv value))

(defn- handle ^clojure.lang.IPersistentMap [^RemoteConn conn]
  (.-handle conn))

(defn- kv-handle ^clojure.lang.IPersistentMap [^RemoteKv kv]
  (.-handle kv))

;; Public wrappers used by the transaction macros below; macro
;; expansions run in the calling namespace and cannot see private Vars.
(defn remote-connection? [value] (remote? value))
(defn remote-kv-connection? [value] (remote-kv? value))
(defn connection-handle [conn] (handle conn))
(defn kv-connection-handle [kv] (kv-handle kv))

(defn- uri-parts
  "A URI that names no port means the loopback server the fixtures start,
  as in the JVM client."
  [^String uri]
  (let [parsed (URI. uri)
        name   (subs (.getPath parsed) 1)
        user   (some-> (.getUserInfo parsed) (str/split #":" 2))
        port   (.getPort parsed)]
    {:name     name
     :username (first user)
     :password (second user)
     :address  (if (pos? port)
                 (str (.getHost parsed) ":" port)
                 (str "127.0.0.1:" (var-get #'cl/*default-port*)))}))

(defn create-conn
  "Open a remote database through the selected backend for `dtlv://`
  URIs; delegate embedded paths to the reference implementation."
  ([uri] (create-conn uri nil nil))
  ([uri schema] (create-conn uri schema nil))
  ([uri schema opts]
   (if (.startsWith ^String uri "dtlv://")
     (let [{:keys [name username password address]} (uri-parts uri)
           result (adapter/call! :client/open
                                 [address name username password schema
                                  opts])]
       (RemoteConn. result))
     (core/create-conn uri schema opts))))

(defn close [conn]
  (if (remote? conn)
    (adapter/call! :client/close [(handle conn)])
    (core/close conn)))

;; Change subscriptions, polled by the test instead of calling back

(defn listen-db
  "Subscribe to an adapter connection. Return a subscription id."
  [conn]
  (adapter/call! :client/listen-db [(handle conn)]))

(defn next-db-event
  "Wait up to `ms` for the next event; nil if there is none."
  [subscription ms]
  (adapter/call! :client/next-db-event [subscription ms]))

(defn unlisten-db [subscription]
  (adapter/call! :client/unlisten-db [subscription]))

;; A bare client, with no store opened

(defn new-client
  "Connect as the user of a `dtlv://` URI, with the JVM's client options."
  [^String uri client-opts]
  (let [[username password] (str/split (.getUserInfo (URI. uri)) #":" 2)
        port                (var-get #'cl/*default-port*)]
    (adapter/call! :client/new-client
                   [(str "127.0.0.1:" port) username password client-opts])))

(defn normal-request [client type args]
  (adapter/call! :client/normal-request [client type args]))

(defn disconnect [client]
  (adapter/call! :client/disconnect [client]))

(defn transact!
  "A Rust report carries the new `:max-eid` and `:max-tx` in `:db-info`,
  where the JVM client builds a `:db-after` from them."
  [conn tx-data]
  (if (remote? conn)
    (let [report (adapter/call! :client/transact [(handle conn) tx-data])]
      (if (contains? report :db-after)
        report
        (assoc report :db-after (:db-info report))))
    (core/transact! conn tx-data)))

(defn q
  "Run a query on the first input that is an adapter connection, or on
  the reference engine when every input is embedded."
  [query & inputs]
  (if (remote? (first inputs))
    (adapter/call! :client/q [(handle (first inputs)) (pr-str query)
                              (vec (rest inputs))])
    (apply core/q query inputs)))

(defn pull [db pattern eid]
  (if (remote? db)
    (adapter/call! :client/pull [(handle db) pattern eid])
    (core/pull db pattern eid)))

(defn prepare-q [db query]
  (if (remote? db)
    (let [result (adapter/call! :client/prepare-q
                                [(handle db) (pr-str query)])]
      (PreparedHandle. result false))
    (core/prepare-q db query)))

(defn prepare-pull [db pattern]
  (if (remote? db)
    (let [result (adapter/call! :client/prepare-pull [(handle db) pattern])]
      (PreparedHandle. result true))
    (core/prepare-pull db pattern)))

(defn pull-many [db pattern eids]
  (if (remote? db)
    (adapter/call! :client/pull-many [(handle db) pattern (vec eids)])
    (core/pull-many db pattern eids)))

(defn index-range [db attr start end]
  (if (remote? db)
    (adapter/call! :client/index-range [(handle db) attr start end])
    (core/index-range db attr start end)))

(defn datoms [db index & components]
  (if (remote? db)
    (adapter/call! :client/datoms (into [(handle db) index] components))
    (apply core/datoms db index components)))

(defn seek-datoms [db index & components]
  (if (remote? db)
    (adapter/call! :client/seek-datoms (into [(handle db) index] components))
    (apply core/seek-datoms db index components)))

(defn rseek-datoms [db index & components]
  (if (remote? db)
    (adapter/call! :client/rseek-datoms (into [(handle db) index] components))
    (apply core/rseek-datoms db index components)))

(defn entid [db ident]
  (if (remote? db)
    (adapter/call! :client/entid [(handle db) ident])
    (core/entid db ident)))

(defn tx-data->simulated-report [db tx-data]
  (if (remote? db)
    (adapter/call! :client/simulated-report [(handle db) tx-data])
    (core/tx-data->simulated-report db tx-data)))

(defn explain [opts query db]
  (if (remote? db)
    (adapter/call! :client/explain [(handle db) opts (pr-str query)])
    (core/explain opts query db)))

(defn abort-transact
  "Roll back the transaction bound by `with-transaction`."
  [conn]
  (if (remote? conn)
    (adapter/call! :client/tx-abort [(handle conn)])
    (core/abort-transact conn)))

(defn open-datalog-transaction [conn]
  (RemoteConn. (adapter/call! :client/open-transact [(handle conn)])))

(defn close-datalog-transaction [tx]
  (adapter/call! :client/tx-close [(handle tx)]))

(defn abort-datalog-transaction [tx]
  (adapter/call! :client/tx-abort [(handle tx)]))

(defmacro with-transaction
  "Evaluate body inside one explicit Datalog transaction. Under the
  Rust backend the transaction lives in the peer through the public
  facade; the reference backend and embedded connections use the JVM
  transaction implementation."
  [[tx-conn conn] & body]
  `(let [orig# ~conn]
     (cond
       (not (remote-connection? orig#))
       (core/with-transaction [~tx-conn orig#] ~@body)

       (adapter/reference-backend?)
       (core/with-transaction
         [~tx-conn
          (adapter/call! :client/raw-conn [(connection-handle orig#)])]
         ~@body)

       :else
       (let [tx# (open-datalog-transaction orig#)]
         (try
           (let [~tx-conn tx#]
             ~@body)
           (catch Throwable error#
             (abort-datalog-transaction tx#)
             (throw error#))
           (finally
             (close-datalog-transaction tx#)))))))

;; KV stores and explicit KV transactions

(defn open-kv
  "Open a remote KV store for a `dtlv://` URI through the selected
  backend, or delegate an embedded path to the reference engine."
  ([uri] (open-kv uri nil))
  ([uri opts]
   (if (and (string? uri) (.startsWith ^String uri "dtlv://"))
     (let [{:keys [name username password address]} (uri-parts uri)
           result (adapter/call! :client/open-kv
                                 [address name username password opts])]
       (RemoteKv. result))
     (core/open-kv uri opts))))

(defn close-kv [kv]
  (if (remote-kv? kv)
    (adapter/call! :client/close-kv [(kv-handle kv)])
    (core/close-kv kv)))

(defn open-dbi
  ([kv dbi] (open-dbi kv dbi nil))
  ([kv dbi opts]
   (if (remote-kv? kv)
     (adapter/call! :client/kv-open-dbi [(kv-handle kv) dbi opts])
     (core/open-dbi kv dbi opts))))

(defn get-value
  ([kv dbi k] (get-value kv dbi k :data :data true))
  ([kv dbi k k-type] (get-value kv dbi k k-type :data true))
  ([kv dbi k k-type v-type]
   (get-value kv dbi k k-type v-type true))
  ([kv dbi k k-type v-type ignore-key?]
   (if (remote-kv? kv)
     (adapter/call! :client/kv-get
                    [(kv-handle kv) dbi k k-type v-type ignore-key?])
     (core/get-value kv dbi k k-type v-type ignore-key?))))

(defn transact-kv
  ([kv txs] (transact-kv kv nil txs :data :data))
  ([kv dbi txs] (transact-kv kv dbi txs :data :data))
  ([kv dbi txs k-type]
   (transact-kv kv dbi txs k-type :data))
  ([kv dbi txs k-type v-type]
   (if (remote-kv? kv)
     (adapter/call! :client/kv-transact
                    [(kv-handle kv) dbi txs k-type v-type])
     (core/transact-kv kv dbi txs k-type v-type))))

;; Range and list operations on a KV store or KV transaction

(defn- kv-call [kv operation & args]
  (adapter/call! operation (into [(kv-handle kv)] args)))

(defn- project [pairs ignore-key?]
  (if ignore-key? (mapv second pairs) pairs))

(defn open-list-dbi [kv dbi]
  (if (remote-kv? kv)
    (kv-call kv :client/kv-open-list-dbi dbi)
    (core/open-list-dbi kv dbi)))

(defn put-list-items [kv dbi k vs k-type v-type]
  (if (remote-kv? kv)
    (kv-call kv :client/kv-put-list-items dbi k (vec vs) k-type v-type)
    (core/put-list-items kv dbi k vs k-type v-type)))

(defn del-list-items
  ([kv dbi k k-type]
   (if (remote-kv? kv)
     (transact-kv kv [[:del dbi k k-type]])
     (core/del-list-items kv dbi k k-type)))
  ([kv dbi k vs k-type v-type]
   (if (remote-kv? kv)
     (kv-call kv :client/kv-del-list-items dbi k (vec vs) k-type v-type)
     (core/del-list-items kv dbi k vs k-type v-type))))

(defn get-range
  ([kv dbi k-range] (get-range kv dbi k-range :data :data false))
  ([kv dbi k-range k-type] (get-range kv dbi k-range k-type :data false))
  ([kv dbi k-range k-type v-type]
   (get-range kv dbi k-range k-type v-type false))
  ([kv dbi k-range k-type v-type ignore-key?]
   (if (remote-kv? kv)
     (project (kv-call kv :client/kv-get-range dbi k-range k-type v-type)
              ignore-key?)
     (core/get-range kv dbi k-range k-type v-type ignore-key?))))

(defn range-seq
  "Read the whole range eagerly, in pages of `:batch-size`."
  [kv dbi k-range k-type v-type ignore-key? {:keys [batch-size] :as opts}]
  (if (remote-kv? kv)
    (project (kv-call kv :client/kv-range-seq dbi k-range k-type v-type
                      batch-size)
             ignore-key?)
    (with-open [^java.lang.AutoCloseable pairs
                (core/range-seq kv dbi k-range k-type v-type ignore-key? opts)]
      (vec (seq pairs)))))

(defn get-first-n [kv dbi n k-range k-type v-type]
  (if (remote-kv? kv)
    (kv-call kv :client/kv-get-first-n dbi n k-range k-type v-type)
    (core/get-first-n kv dbi n k-range k-type v-type)))

(defn get-first [kv dbi k-range k-type v-type]
  (first (get-first-n kv dbi 1 k-range k-type v-type)))

(defn key-range [kv dbi k-range k-type]
  (if (remote-kv? kv)
    (kv-call kv :client/kv-key-range dbi k-range k-type)
    (core/key-range kv dbi k-range k-type)))

(defn key-range-count [kv dbi k-range k-type]
  (if (remote-kv? kv)
    (kv-call kv :client/kv-key-range-count dbi k-range k-type)
    (core/key-range-count kv dbi k-range k-type)))

(defn range-count [kv dbi k-range k-type]
  (if (remote-kv? kv)
    (kv-call kv :client/kv-range-count dbi k-range k-type)
    (core/range-count kv dbi k-range k-type)))

(defn entries [kv dbi]
  (if (remote-kv? kv)
    (kv-call kv :client/kv-entries dbi)
    (core/entries kv dbi)))

(defn get-list [kv dbi k k-type v-type]
  (if (remote-kv? kv)
    (kv-call kv :client/kv-get-list dbi k k-type v-type)
    (core/get-list kv dbi k k-type v-type)))

(defn list-count [kv dbi k k-type]
  (if (remote-kv? kv)
    (kv-call kv :client/kv-list-count dbi k k-type)
    (core/list-count kv dbi k k-type)))

(defn in-list? [kv dbi k v k-type v-type]
  (if (remote-kv? kv)
    (kv-call kv :client/kv-in-list dbi k v k-type v-type)
    (core/in-list? kv dbi k v k-type v-type)))

(defn list-range [kv dbi k-range k-type v-range v-type]
  (if (remote-kv? kv)
    (kv-call kv :client/kv-list-range dbi k-range k-type v-range v-type)
    (core/list-range kv dbi k-range k-type v-range v-type)))

(defn list-range-first-n [kv dbi n k-range k-type v-range v-type]
  (if (remote-kv? kv)
    (kv-call kv :client/kv-list-range-first-n dbi n k-range k-type v-range
             v-type)
    (core/list-range-first-n kv dbi n k-range k-type v-range v-type)))

(defn abort-transact-kv
  "Roll back the transaction bound by `with-transaction-kv`."
  [kv]
  (if (remote-kv? kv)
    (adapter/call! :client/kv-tx-abort [(kv-handle kv)])
    (core/abort-transact-kv kv)))

(defn open-kv-transaction [kv]
  (RemoteKv. (adapter/call! :client/open-transact-kv [(kv-handle kv)])))

(defn close-kv-transaction [tx]
  (adapter/call! :client/kv-tx-close [(kv-handle tx)]))

(defn abort-kv-transaction [tx]
  (adapter/call! :client/kv-tx-abort [(kv-handle tx)]))

(defmacro with-transaction-kv
  "Evaluate body inside one explicit KV transaction. Under the Rust
  backend the transaction lives in the peer through the public facade;
  the reference backend and embedded stores use the JVM implementation."
  [[tx-kv kv] & body]
  `(let [orig# ~kv]
     (cond
       (not (remote-kv-connection? orig#))
       (core/with-transaction-kv [~tx-kv orig#] ~@body)

       (adapter/reference-backend?)
       (core/with-transaction-kv
         [~tx-kv
          (adapter/call! :client/raw-conn [(kv-connection-handle orig#)])]
         ~@body)

       :else
       (let [tx# (open-kv-transaction orig#)]
         (try
           (let [~tx-kv tx#]
             ~@body)
           (catch Throwable error#
             (abort-kv-transaction tx#)
             (throw error#))
           (finally
             (close-kv-transaction tx#)))))))

;; Full-text search over a remote KV store

(deftype RemoteSearch [handle])

(defn- search-call [^RemoteSearch engine operation & args]
  (adapter/call! operation (into [(.-handle engine)] args)))

(defn new-search-engine
  ([kv] (new-search-engine kv nil))
  ([kv opts]
   (if (remote-kv? kv)
     (RemoteSearch. (adapter/call! :client/new-search-engine
                                   [(kv-handle kv) opts]))
     (core/new-search-engine kv opts))))

(defn add-doc [engine doc-ref doc-text]
  (if (instance? RemoteSearch engine)
    (search-call engine :client/search-add-doc doc-ref doc-text)
    (core/add-doc engine doc-ref doc-text)))

(defn remove-doc [engine doc-ref]
  (if (instance? RemoteSearch engine)
    (search-call engine :client/search-remove-doc doc-ref)
    (core/remove-doc engine doc-ref)))

(defn clear-docs [engine]
  (if (instance? RemoteSearch engine)
    (search-call engine :client/search-clear-docs)
    (core/clear-docs engine)))

(defn doc-indexed? [engine doc-ref]
  (if (instance? RemoteSearch engine)
    (search-call engine :client/search-doc-indexed doc-ref)
    (core/doc-indexed? engine doc-ref)))

(defn doc-count [engine]
  (if (instance? RemoteSearch engine)
    (search-call engine :client/search-doc-count)
    (core/doc-count engine)))

(defn search
  ([engine query] (search engine query {}))
  ([engine query opts]
   (if (instance? RemoteSearch engine)
     (search-call engine :client/search query opts)
     (core/search engine query opts))))

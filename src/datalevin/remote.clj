;;
;; Copyright (c) Huahai Yang. All rights reserved.
;; The use and distribution terms for this software are covered by the
;; Eclipse Public License 2.0 (https://opensource.org/license/epl-2-0)
;; which can be found in the file LICENSE at the root of this distribution.
;; By using this software in any fashion, you are agreeing to be bound by
;; the terms of this license.
;; You must not remove this notice, or any other, from this software.
;;
(ns ^:no-doc datalevin.remote
  "Proxy for remote stores"
  (:refer-clojure :exclude [sync])
  (:require
   [datalevin.client-op :as cop]
   [datalevin.util :as u :refer [ deftype+ raise]]
   [datalevin.constants :as c]
   [datalevin.custom-datalog :as cd]
   [datalevin.interface :as i]
   [datalevin.client :as cl]
   [datalevin.client.copy :as file-copy]
   [datalevin.command :as cmd]
   [datalevin.prepared :as prepared]
   [datalevin.db.tx.wire :as txwire]
   [datalevin.storage.schema :as schema]
   [datalevin.txlog.transfer :as transfer]
   [datalevin.bits :as b]
   [datalevin.lmdb :as l :refer [IWriting]]
   [taoensso.timbre :as log]
   [clojure.string :as str])
  (:import
   [datalevin.client Client]
   [datalevin.interface ICustomTypes ILMDB ITxLog IList IAdmin IStore
    ISearchEngine IVectorIndex IRemoteDB IRemoteKV IRemoteReadLifecycle
    IRemoteReadCache
    IRemotePrepared IRemotePreparedUpdate IRemotePreparedWrite]
   [clojure.lang Seqable IReduceInit]
   [java.lang AutoCloseable]
   [java.nio ByteBuffer]
   [java.util Arrays Collections WeakHashMap Map]
   [java.util.concurrent ConcurrentHashMap]
   [java.util.concurrent.atomic AtomicBoolean AtomicLong]
   [java.nio.file CopyOption Files LinkOption Paths StandardCopyOption]
   [java.nio.file.attribute FileAttribute]
   [java.net URI]))

(defonce ^:private ^Map legacy-txlog-clients
  (Collections/synchronizedMap (WeakHashMap.)))

(defn fetch-tx-log-rows
  "Prefer encoded WAL transfer, falling back once per client for older servers.
  request-fn uses the normal client request signature, including HA pooling."
  ([client db-name from-lsn upto-lsn]
   (fetch-tx-log-rows client db-name from-lsn upto-lsn cl/normal-request))
  ([client db-name from-lsn upto-lsn request-fn]
   (let [args   [db-name (long from-lsn) (long upto-lsn)]
         legacy #(request-fn client :open-tx-log-rows args false)]
     (if (.containsKey legacy-txlog-clients client)
       (legacy)
       (let [result (try
                      (request-fn client :open-tx-log-batch args false)
                      (catch clojure.lang.ExceptionInfo e
                        (if (str/includes? (or (:server-message (ex-data e))
                                               (ex-message e) "")
                                           (clojure.core/str
                                             "Unknown message type "
                                             ":open-tx-log-batch"))
                          (do (.put legacy-txlog-clients client true) ::legacy)
                          (throw e))))]
         (if (= ::legacy result)
           (legacy)
           (transfer/decode-batch result)))))))

(def ^:dynamic *chatty-kv-detect-threshold*
  "Minimum streak length before recording a chatty remote point-read detection."
  32)

(def ^:dynamic *chatty-kv-detect-window-ms*
  "Maximum gap between sequential calls in a streak."
  100)

(defonce ^:private ^ConcurrentHashMap chatty-kv-seq-state
  (ConcurrentHashMap.))

(defonce ^:private ^ConcurrentHashMap chatty-kv-stats*
  (ConcurrentHashMap.))

(defonce ^:private ^AtomicLong chatty-kv-last-sweep-ms
  (AtomicLong.))

(defn- expire-chatty-kv-state!
  [^long now-ms]
  (let [last-ms     (.get chatty-kv-last-sweep-ms)
        window-ms   (long *chatty-kv-detect-window-ms*)
        interval-ms (long (max 1 window-ms))]
    (when (and (or (>= (- now-ms last-ms) interval-ms) (< now-ms last-ms))
               (.compareAndSet chatty-kv-last-sweep-ms last-ms now-ms))
      (let [cutoff (- now-ms window-ms)]
        (doseq [^java.util.Map$Entry entry (.entrySet chatty-kv-seq-state)]
          (let [state (.getValue entry)]
            (when (< ^long (:ts state) cutoff)
              ;; A reader may have refreshed this key since it was inspected.
              (.remove chatty-kv-seq-state (.getKey entry) state))))))))

(defn- clear-chatty-kv-db!
  [db-name]
  (doseq [state-key (.keySet chatty-kv-seq-state)]
    (when (= db-name (nth state-key 1))
      (.remove chatty-kv-seq-state state-key)))
  (doseq [stat-key (.keySet chatty-kv-stats*)]
    (when (= db-name (first stat-key))
      (.remove chatty-kv-stats* stat-key))))

(defn- close-remote-store!
  [client tx-client owns-client? db-name close-request!]
  (let [failure  (volatile! nil)
        cleanup! (fn [f]
                   (try
                     (f)
                     (catch Throwable t
                       (if-let [primary @failure]
                         (when-not (identical? primary t)
                           (.addSuppressed ^Throwable primary t))
                         (vreset! failure t)))))]
    (try
      (when-not (cl/disconnected? client)
        (close-request!))
      (catch Throwable t
        (vreset! failure t))
      (finally
        ;; A failed close RPC must not prevent either owned client's disposal.
        (when owns-client?
          (cleanup! #(cl/close-client client)))
        (when-not (identical? tx-client client)
          (cleanup! #(cl/close-client tx-client)))
        (cleanup! #(clear-chatty-kv-db! db-name))))
    (when-let [t @failure] (throw t))))

(defn- open-remote-store!
  [uri-str client opts owns-client? open-db! new-store!]
  (let [ordinary-client    (volatile! client)
        transaction-client (volatile! nil)]
    (try
      (let [uri       (URI. uri-str)
            db-name   (or (cl/parse-db uri)
                          (raise "URI should contain a database name" {}))
            query     (cl/parse-query uri)
            client    (if (and owns-client?
                               (nil? client))
                        (vreset! ordinary-client
                                 (cl/new-client uri-str (:client-opts opts)))
                        client)
            db-info   (open-db! client db-name query)
            tx-client (vreset! transaction-client
                              (cl/dedicated-transaction-client client))]
        (new-store! client tx-client db-name query db-info))
      (catch Throwable t
        ;; Ownership transfers only after the complete store is constructed.
        (doseq [client (cond-> []
                        (and @transaction-client
                             (not (identical? @transaction-client
                                              @ordinary-client)))
                        (conj @transaction-client)
                        (and owns-client?
                             @ordinary-client)
                        (conj @ordinary-client))]
          (try
            (cl/close-client client)
            (catch Throwable cleanup-error
              (when-not (identical? t cleanup-error)
                (.addSuppressed t cleanup-error)))))
        (throw t)))))

(defn reset-chatty-kv-stats!
  "Reset runtime chatty-KV detection state and counters."
  []
  (.clear chatty-kv-seq-state)
  (.clear chatty-kv-stats*)
  (.set chatty-kv-last-sweep-ms 0)
  nil)

(defn chatty-kv-stats
  "Return detected chatty remote KV calls as {[db-name dbi-name op] count}.
  Closing a remote store clears its database's counters."
  []
  (expire-chatty-kv-state! (System/currentTimeMillis))
  (into {}
        (map (fn [^java.util.Map$Entry e]
               [(.getKey e) (.getValue e)]))
        (.entrySet chatty-kv-stats*)))

(defn- inc-chatty-kv-stat!
  [stat-key]
  (let [n (.get chatty-kv-stats* stat-key)]
    (.put chatty-kv-stats* stat-key (if n (inc ^long n) 1))))

(defn- detect-chatty-kv!
  [db-name dbi-name op]
  (let [now-ms    (System/currentTimeMillis)
        _         (expire-chatty-kv-state! now-ms)
        tid       (.getId (Thread/currentThread))
        state-key [tid db-name dbi-name op]
        prev      (.get chatty-kv-seq-state state-key)
        streak    (if (and prev
                           (<= (- now-ms ^long (:ts prev))
                               ^long *chatty-kv-detect-window-ms*))
                    (inc ^long (:streak prev))
                    1)]
    (.put chatty-kv-seq-state state-key {:ts now-ms :streak streak})
    (when (>= streak ^long *chatty-kv-detect-threshold*)
      (inc-chatty-kv-stat! [db-name dbi-name op]))))

(def dtlv-uri?
  "Return true if the given string is a Datalevin connection string."
  u/dtlv-uri?)

(defn redact-uri
  [s]
  (if (dtlv-uri? s)
    (str/replace-first s #"(dtlv://.+):(.+)@" "$1:***@")
    s))

(defn- request-datoms
  [client req datoms]
  (if (= :copy-in (:mode req))
    (cl/copy-in client req datoms c/+wire-datom-batch-size+)
    (cl/request client req)))

(defn- cached-ha-member-endpoints
  [db-info-or-opts]
  (let [opts (cond
               (and (instance? clojure.lang.IDeref db-info-or-opts)
                    (map? @db-info-or-opts))
               (or (:opts @db-info-or-opts) @db-info-or-opts)

               (map? db-info-or-opts)
               (or (:opts db-info-or-opts) db-info-or-opts)

               :else
               nil)]
    (->> (:ha-members opts)
         (keep :endpoint)
         distinct
         vec)))

(defn- retry-ha-transport-failure
  [client req request-fn known-endpoints throwable]
  (cl/retry-ha-transport-failure client req request-fn known-endpoints
                                 throwable))

(defn- request-ha-open
  [client req]
  (cl/request-ha-open client req))

(defn- disable-ha-transaction-retry!
  [routing-client]
  (let [active-client (#'cl/active-ha-request-client routing-client)]
    ;; The open request has already selected the exact endpoint client whose
    ;; server session owns this transaction. A cached endpoint client can have
    ;; a stale preference of its own, so remove that nested route before using
    ;; it for transaction data and control messages. Keep both the routing
    ;; facade and the selected endpoint pinned for the lifetime of the explicit
    ;; transaction.
    (#'cl/clear-preferred-ha-endpoint! active-client)
    (#'cl/disable-ha-write-retry! routing-client)
    (when-not (identical? routing-client active-client)
      (#'cl/disable-ha-write-retry! active-client))
    active-client))

(defn- enable-ha-transaction-retry!
  [routing-client]
  (let [active-client (#'cl/active-ha-request-client routing-client)]
    (#'cl/enable-ha-write-retry! routing-client)
    (when-not (identical? routing-client active-client)
      (#'cl/enable-ha-write-retry! active-client))))

(defn- close-ha-transaction!
  ([routing-client request-type db-name]
   (close-ha-transaction! routing-client request-type db-name false))
  ([routing-client request-type db-name return-db-info?]
   ;; On failure, keep routing pinned so the with-transaction cleanup path can
   ;; send abort to the session that still owns the transaction.
   (let [args   (cond-> [db-name] return-db-info? (conj true))
         result (#'cl/normal-request routing-client request-type args true)]
     (enable-ha-transaction-retry! routing-client)
     result)))

(defn- abort-ha-transaction!
  [routing-client request-type db-name]
  (try
    (#'cl/normal-request routing-client request-type [db-name] true)
    (finally
      (enable-ha-transaction-retry! routing-client))))

(defn- load-datoms*
  ([client db-name datoms datom-type simulated?]
   (load-datoms* client db-name datoms datom-type simulated? false nil))
  ([client db-name datoms datom-type simulated? writing?]
   (load-datoms* client db-name datoms datom-type simulated? writing? nil))
  ([client db-name datoms datom-type simulated? writing? ha-source]
   (load-datoms* client db-name datoms datom-type simulated? writing? ha-source
                 request-datoms))
  ([client db-name datoms datom-type simulated? writing? ha-source send-fn]
   (cl/call-with-request client
                         {:type (case datom-type :txs :tx-data :txs+info
                                  :tx-data+db-info
                                      :txs-ack :tx-data-ack :load-datoms)
                          :args [db-name] :writing? writing?}
                         (fn []
                           (let [tx? (#{:txs :txs+info :txs-ack} datom-type)
                                 t
                                 (case datom-type
                                   :txs      :tx-data
                                   :txs+info :tx-data+db-info
                                   :txs-ack  :tx-data-ack
                                   :load-datoms)
                                 client-op-id
                                 (when (and tx?
                                            (not simulated?))
                                   (cop/new-client-op-id))
                                 client-op-hash
                                 (when client-op-id
                                   (cop/request-hash
                                     (cop/tx-request-payload
                                       t
                                       db-name
                                       datoms
                                       simulated?)))
                                 response-kind
                                 (case t
                                   :tx-data-ack
                                   cop/tx-data-ack-response-kind

                                   :tx-data+db-info
                                   cop/tx-data+db-info-response-kind

                                   :tx-data
                                   cop/tx-data-response-kind

                                   nil)
                                 req
                                 (if
                                   (<
                                     (count datoms)
                                     ^long
                                     c/+wire-datom-batch-size+)
                                   (cond->
                                     {:type t
                                      :mode :request
                                      :writing? writing?
                                      :args
                                      (if tx?
                                        [db-name datoms simulated?]
                                        [db-name datoms])}
                                     client-op-id
                                     (assoc
                                       :client-op-id   client-op-id
                                       :client-op-hash client-op-hash
                                       :client-op-response-kind
                                       response-kind))
                                   (cond->
                                     {:type t
                                      :mode :copy-in
                                      :writing? writing?
                                      :args
                                      (if tx?
                                        [db-name simulated?]
                                        [db-name])}
                                     client-op-id
                                     (assoc
                                       :client-op-id   client-op-id
                                       :client-op-hash client-op-hash
                                       :client-op-response-kind
                                       response-kind)))
                                 request-fn
                                 (fn [retry-client req]
                                   (send-fn retry-client req datoms))
                                 response
                                 (try
                                   (request-fn client req)
                                   (catch Exception e
                                     (or
                                       (and
                                         client-op-id
                                         (retry-ha-transport-failure
                                           client
                                           req
                                           request-fn
                                           (cached-ha-member-endpoints
                                             ha-source)
                                           e))
                                       (throw e))))
                                 {:keys [type message result err-data]}
                                 response]
                             (if (= type :error-response)
                               (if (:resized err-data)
                                 (raise message err-data)
                                 (cl/retry-ha-write-request
                                   client req message err-data request-fn))
                               (if tx? (cl/decode-tx-response response)
                                 result)))))))



;; remote datalog db

(declare ->DatalogStore)

;; The remote datalog protocol now lives in `datalevin.interface` so the
;; local layers can dispatch without depending on this namespace. Keep these
;; aliases for callers that used `datalevin.remote` directly.
(def q i/q)
(def pull i/pull)
(def pull-many i/pull-many)
(def explain i/explain)
(def fulltext-datoms i/fulltext-datoms)
(def db-info i/db-info)
(def tx-data i/tx-data)
(def tx-data-ack i/tx-data-ack)
(def open-transact i/open-transact)
(def abort-transact i/abort-transact)
(def close-transact i/close-transact)

(defn- update-read-floor-tx!
  [^AtomicLong read-floor-tx tx]
  (when (integer? tx)
    (let [tx (long tx)]
      (loop []
        (let [current (.get read-floor-tx)]
          (when (and (> tx current)
                     (not (.compareAndSet read-floor-tx current tx)))
            (recur))))))
  read-floor-tx)

(defn- current-read-floor-tx
  [^AtomicLong read-floor-tx]
  (let [tx (.get read-floor-tx)]
    (when (pos? tx) tx)))

(defn- background-sampling?
  [open-db-info]
  (let [opts (:opts @open-db-info)]
    (and (not= :consensus-lease (:ha-mode opts))
         (not (false? (:background-sampling? opts))))))

(def ^:private sampling-open-info? ::sampling-open-info?)

(defn- sampling-open-info
  [db-info]
  (when-let [opts (not-empty
                    (select-keys (:opts db-info)
                                 [:ha-mode :background-sampling?]))]
    {sampling-open-info? true
     :opts opts}))

(defn- merge-client-sampling-opts
  [db-info opts]
  (let [sampling-opts (select-keys opts [:ha-mode :background-sampling?])]
    (cond-> db-info
      (and (map? db-info)
           (seq sampling-opts))
      (update :opts #(merge (or % {}) sampling-opts)))))

(defn- datalog-request
  [^AtomicLong read-floor-tx client call args writing?]
  (let [floor (when-not writing? (current-read-floor-tx read-floor-tx))]
    (if (= floor cl/*ha-read-min-tx*)
      (cl/normal-request client call args writing?)
      (binding [cl/*ha-read-min-tx* floor]
        (cl/normal-request client call args writing?)))))

(defn- datalog-prepared-request
  [^AtomicLong read-floor-tx client call request id writing?]
  (let [floor (when-not writing? (current-read-floor-tx read-floor-tx))]
    (if (= floor cl/*ha-read-min-tx*)
      (cl/normal-prepared-request client call request id writing?)
      (binding [cl/*ha-read-min-tx* floor]
        (cl/normal-prepared-request client call request id writing?)))))

(defn- remote-forward-method
  [request [mname args & flags]]
  (let [opts      (apply hash-map flags)
        wire-op   (or (:op opts) (keyword (name mname)))
        freeze    (:serialize opts)
        frozen    (some-> freeze (as-> f (symbol (str "frozen-" (name f)))))
        wire-args (mapv #(if (and frozen
                                  (= % freeze)) frozen %) (rest args))
        call      (concat request
                          [wire-op (into ['db-name] wire-args) 'writing?])
        call      (if (:chatty opts)
                    (list 'do
                          (list 'detect-chatty-kv! 'db-name 'dbi-name wire-op)
                          call)
                    call)]
    (list mname args
          (if frozen
            (list 'let [frozen (list 'b/serialize freeze)] call)
            call))))

(defmacro defremote-forward
  "Expand to remote protocol method forms that forward to a wire request.

  `request` is a call prefix such as `(cl/normal-request client)` or
  `(datalog-request read-floor-tx client)`. Each spec is
  `(method-name [args...] & flags)` where flags are key/value pairs:
    `:op op`          wire op keyword, defaults to the method name
    `:chatty true`    record a chatty-KV streak before the request
    `:serialize sym`  serialize `sym` and send it as `frozen-sym`

  The wire arguments are `db-name` followed by the method arguments after
  the leading store argument."
  [request & specs]
  (cons 'do (map #(remote-forward-method request %) specs)))

(defmacro defremote-txlog-methods
  "Expand to the ITxLog methods shared by the remote store types."
  []
  (cons
    'do
    (concat
      (map #(remote-forward-method '(cl/normal-request client) %)
           '[(txlog-watermarks [_])
             (open-tx-log [_ from-lsn upto-lsn])
             (force-txlog-sync! [_])
             (force-lmdb-sync! [_])
             (create-snapshot! [_])
             (list-snapshots [_])
             (snapshot-scheduler-state [_])
             (read-commit-marker [_])
             (verify-commit-marker! [_])
             (txlog-retention-state [_])
             (gc-txlog-segments! [_ retain-floor-lsn])
             (txlog-update-snapshot-floor! [_ snapshot-lsn
                                            previous-snapshot-lsn])
             (txlog-clear-snapshot-floor! [_])
             (txlog-update-replica-floor! [_ replica-id applied-lsn])
             (txlog-clear-replica-floor! [_ replica-id])
             (txlog-pin-backup-floor! [_ pin-id floor-lsn expires-ms])
             (txlog-unpin-backup-floor! [_ pin-id])])
      '[(open-tx-log [this from-lsn]
          (.open-tx-log this from-lsn nil))
        (gc-txlog-segments! [this]
          (.gc-txlog-segments! this nil))
        (txlog-update-snapshot-floor! [this snapshot-lsn]
          (.txlog-update-snapshot-floor! this snapshot-lsn nil))
        (txlog-pin-backup-floor! [this pin-id floor-lsn]
          (.txlog-pin-backup-floor! this pin-id floor-lsn nil))])))

;; Keep metadata on each connection's store, including transaction-local stores.
;; The DB result cache has a separate lifetime and freshness policy.
(defn- fresh-metadata?
  ([state]
   (and (:db-info state)
        (fresh-metadata? state :checked-at)))
  ([state checked-at-key]
   (let [interval-ms (long c/*remote-db-last-modified-check-interval-ms*)
         checked-at  (get state checked-at-key)]
     (and checked-at
          (pos? interval-ms)
          (< (quot (- (System/nanoTime) (long checked-at)) 1000000)
             interval-ms)))))

(defn- with-schema
  [state schema revision]
  (assoc state :schema schema :rschema (schema/schema->rschema schema)
         :schema-revision revision))

(defn- with-db-info
  [state info]
  (let [checked-at
        (System/nanoTime)
        changed? (if (contains? info :schema-revision)
                   (not= (:schema-revision state) (:schema-revision info))
                   ;; Older servers do not send a schema revision.
                   (not= (select-keys (:db-info state) [:last-modified :max-tx])
                         (select-keys info [:last-modified :max-tx])))]
    (cond-> (assoc state :db-info (merge (select-keys state [:opts])
                                        (dissoc info :schema))
                   :checked-at checked-at)
      (contains? info :opts) (assoc :opts (:opts info) :opts-checked-at
                                    checked-at)
      changed? (dissoc :schema :rschema :schema-revision))))

(defn- new-metadata-cache
  [info]
  (atom (cond-> {::generation (Object.)}
          info (with-db-info info)
          (:schema info) (with-schema (:schema info) (:schema-revision info)))))

(defn- without-metadata
  [state]
  (dissoc state :schema :rschema :schema-revision :db-info :checked-at))

(defn- read-metadata!
  "Run the RPC independently. A changed cache rejects this response's
  publication."
  [cache state execute publish]
  (let [value      (execute)
        next-state (assoc (publish state value) ::generation (Object.))]
    (compare-and-set! cache state next-state)
    {:value value :state next-state}))

(defn- read-db-info!
  [cache state read-floor-tx client db-name writing?]
  (let [{:keys [value] :as result}
        (read-metadata! cache state
                        #(datalog-request read-floor-tx client :db-info
                                          [db-name] writing?)
                        ;; Older servers may omit options from db-info. Do not
                        ;; carry an unvalidated options map across this check.
                        #(with-db-info (dissoc %1 :opts :opts-checked-at) %2))]
    (update-read-floor-tx! read-floor-tx (:max-tx value))
    result))

(defn- read-schema!
  [cache read-floor-tx client db-name writing?]
  (read-metadata! cache @cache
                  #(datalog-request read-floor-tx client :schema-snapshot
                                    [db-name] writing?)
                  (fn [state {:keys [schema revision]}]
                    (with-schema state schema revision))))

(defn- schema-state
  [cache read-floor-tx client db-name writing?]
  (let [state @cache
        ;; Direct metadata consumers such as entid do not call db?. Validate
        ;; before reuse, keeping staged metadata on its transaction-local view.
        state (if (and (not writing?)
                       (:schema state)
                       (not (fresh-metadata? state)))
                (:state (read-db-info! cache state read-floor-tx client db-name
                                       false))
                state)]
    (if (:schema state)
      state
      (:state (read-schema! cache read-floor-tx client db-name writing?)))))

(defn- metadata-write!
  "Reserve a generation around the RPC without holding the cache monitor.
  Overlapping metadata updates and failed requests invalidate metadata; only a
  write with an unchanged generation may publish its response."
  ([cache execute]
   (metadata-write! cache execute nil false))
  ([cache execute publish discard-opts?]
   (let [generation (Object.)
         _          (swap! cache assoc ::generation generation)
         completed? (volatile! false)
         result     (volatile! nil)]
     (try
       (let [value (execute)]
         (vreset! result value)
         (vreset! completed? true)
         value)
       (finally
         (swap! cache
                (fn [state]
                  (let [state (if (and @completed?
                                       publish
                                       (identical? generation
                                                   (::generation state)))
                                (publish state @result)
                                (without-metadata state))]
                    (cond-> (assoc state ::generation (Object.))
                      discard-opts? (dissoc :opts :opts-checked-at))))))))))

(defn- metadata-request
  [cache read-floor-tx client call args writing?]
  (metadata-write! cache
                    #(datalog-request read-floor-tx client call args writing?)
                    nil (#{:assoc-opt :assoc-opts} call)))

(defn- prepared-write-request
  [client db-name ^datalevin.prepared.Request request input tx-meta writing?
   db-info]
  (let [args      (assoc (.-args request) 2 {:input input :tx-meta tx-meta})
        normalize #(if (contains? % :tx-data) % (cl/decode-tx-response %))]
    (cl/call-with-request client {:type :tx-data-prepared :args args
                                  :writing? writing?}
      (fn []
        (let [req  (with-meta {:type :tx-data-prepared :args args
                               :writing? writing?
                               :client-op-id (cop/new-client-op-id)
                               :client-op-hash (cop/request-hash
                                                 [:tx-data-prepared db-name
                                                  (force
                                                    (::txwire/definition-hash
                                                      (.-metadata request)))
                                                  input tx-meta])
                               :client-op-response-kind
                                 cop/tx-data+db-info-response-kind}
                              (.-metadata request))
              send (fn [client req] (cl/request client req))
              response
              (try (send client req)
                   (catch Exception e
                     (or (retry-ha-transport-failure
                           client req send
                           (cached-ha-member-endpoints db-info) e)
                         (throw e))))]
          (if (= :error-response (:type response))
            (let [data (:err-data response)]
              (cond
                (= :prepared/unsupported (:error data))
                (load-datoms* client db-name (txwire/materialize request input)
                              :txs+info false writing? db-info)
                (:resized data) (raise (:message response) data)
                :else (cl/retry-ha-write-request client req (:message response)
                                                 data send)))
            (normalize response)))))))

(deftype+ DatalogStore [^String uri
                       ^String db-name
                       ^Client client
                       ^Client tx-client
                       write-txn
                       writing?
                       open-db-info
                       metadata-cache
                       ^AtomicLong read-floor-tx
                       ^AtomicBoolean sampling-started?
                       owns-client?
                       ^AtomicBoolean closed?]
  IRemoteReadLifecycle
  (check-remote-read-open! [_]
    (when (cl/disconnected? client)
      (raise "This client is closed" {:error :client/closed
                                      :termination-reason
                                        :client-disconnected}))
    (when (.get closed?)
      (raise "Database is closed" {:type :lmdb/closed})))

  IRemoteReadCache
  (prepare-remote-read-cache! [this]
    (when (and (not (cl/native-reader-bound? client db-name))
               (nil? (:schema @metadata-cache)))
      (i/schema-snapshot this)))

  (remote-read-cacheable? [_]
    (and (not (cl/native-reader-bound? client db-name))
         ;; Server-side codecs can be rebound without a storage transaction.
         ;; A custom value decoded into an immutable map is still not stable.
         (let [schema (:schema @metadata-cache)]
           (and (some? schema)
                (not (cd/custom-schema? schema))))))

  ICustomTypes
  (defremote-forward (metadata-request metadata-cache read-floor-tx client)
    (register-type [_ type-name definition]
      :op :datalog-register-type :serialize definition))

  IWriting
  (writing? [_] writing?)

  (write-txn [_] write-txn)

  (mark-write [_]
    (DatalogStore. uri db-name tx-client tx-client
                   (volatile! :remote-dl-mutex) true
                   open-db-info
                   (atom @metadata-cache)
                   read-floor-tx
                   sampling-started?
                   owns-client?
                   closed?))

  IStore
  (opts [_]
    (let [state @metadata-cache
          state (if (and (not writing?)
                         (:opts state)
                         (not (fresh-metadata? state :opts-checked-at)))
                  (:state (read-db-info! metadata-cache state read-floor-tx
                                         client db-name false))
                  state)]
      (or (:opts state)
          (:value (read-metadata! metadata-cache state
                                  #(datalog-request read-floor-tx client :opts
                                                    [db-name] writing?)
                                  #(assoc %1 :opts %2
                                          :opts-checked-at
                                          (System/nanoTime)))))))

  (defremote-forward (metadata-request metadata-cache read-floor-tx client)
    (assoc-opt [_ k v])
    (assoc-opts [_ kvs]))

  (db-name [_] db-name)

  (dir [_] uri)

  (close [_]
    (when (.compareAndSet closed? false true)
      ;; Closing detaches the session's DB view, outside the write-runner path.
      (try
        (close-remote-store! client tx-client owns-client? db-name
                             #(datalog-request read-floor-tx client :close
                                               [db-name] false))
        (finally
          (reset! metadata-cache {::generation (Object.)})
          (vreset! open-db-info (sampling-open-info @open-db-info))))))

  (closed? [_]
    (if (or (.get closed?) (cl/disconnected? client))
      true
      (datalog-request read-floor-tx client :closed? [db-name] writing?)))

  (defremote-forward (datalog-request read-floor-tx client)
    (last-modified [_])
    (init-max-eid [_])
    (max-tx [_]))

  (schema [_]
    (:schema (schema-state metadata-cache read-floor-tx client db-name
                           writing?)))

  (schema-snapshot [_]
    (:value (read-schema! metadata-cache read-floor-tx client db-name
                          writing?)))

  (rschema [_]
    (:rschema (schema-state metadata-cache read-floor-tx client db-name
                            writing?)))

  (set-schema [this new-schema]
    (.set-schema this new-schema nil nil))

  (set-schema [this new-schema del-attrs rename-map]
    (.set-schema this new-schema del-attrs rename-map nil))

  (set-schema [_ new-schema del-attrs rename-map expected-revision]
    (try
      (let [args (cond-> [db-name new-schema del-attrs rename-map]
                   (some? expected-revision) (conj expected-revision))]
        (metadata-write!
          metadata-cache
          #(datalog-request read-floor-tx client :set-schema args writing?)
          (fn [state result]
            (let [state (without-metadata state)]
              (if (some? expected-revision)
                (with-schema state (:schema result) (:revision result))
                (with-schema state result nil))))
          false))
      (catch clojure.lang.ExceptionInfo e
        (let [data (:err-data (ex-data e))]
          (if (= :schema/revision-conflict (:error data))
            (throw (ex-info "Schema revision has changed"
                            (select-keys data [:error :expected :actual]) e))
            (throw e))))))

  (swap-attr [this attr f]
    (.swap-attr this attr f nil nil))
  (swap-attr [this attr f x]
    (.swap-attr this attr f x nil))

  (defremote-forward (metadata-request metadata-cache read-floor-tx client)
    (index-attr [_ attr])
    (swap-attr [_ attr f x y] :serialize f)
    (del-attr [_ attr])
    (rename-attr [_ attr new-attr]))

  (defremote-forward (datalog-request read-floor-tx client)
    (datom-count [_ index]))

  (load-datoms [_ datoms]
    (metadata-write! metadata-cache
                     ;; Java collection fallback serialization can print datoms
                     ;; without their add/retract flag. Use the wire's native
                     ;; vector encoding for both request and copy-in loads.
                     #(load-datoms* client db-name (vec datoms)
                                    :raw false writing?)))

  (defremote-forward (datalog-request read-floor-tx client)
    (fetch [_ datom])
    (populated? [_ index low-datom high-datom])
    (size [_ index low-datom high-datom])
    (a-size [_ a])
    (e-size [_ e])
    (av-size [_ a v])
    (v-size [_ v])
    (head [_ index low-datom high-datom])
    (tail [_ index high-datom low-datom])
    (slice [_ index low-datom high-datom])
    (slice [_ index low-datom high-datom n])
    (rslice [_ index high-datom low-datom])
    (rslice [_ index high-datom low-datom n])
    (e-datoms [_ e])
    (e-first-datom [_ e]))

  (start-sampling [_]
    (when (and (background-sampling? open-db-info)
               (.compareAndSet sampling-started? false true))
      (try
        (datalog-request read-floor-tx client :start-sampling
                         [db-name] writing?)
        (catch Exception e
          (.set sampling-started? false)
          (throw e)))))

  (stop-sampling [_]
    (when (.compareAndSet sampling-started? true false)
      (try
        (datalog-request read-floor-tx client :stop-sampling
                         [db-name] writing?)
        (catch Exception e
          (.set sampling-started? true)
          (throw e)))))

  (defremote-forward (datalog-request read-floor-tx client)
    (analyze [_ attr])
    (av-datoms [_ a v])
    (av-first-datom [_ a v])
    (av-first-e [_ a v])
    (ea-first-datom [_ e a])
    (ea-first-v [_ e a])
    (v-datoms [_ v]))

  (defremote-forward (datalog-request read-floor-tx client)
    (size-filter [_ index pred low-datom high-datom] :serialize pred)
    (head-filter [_ index pred low-datom high-datom] :serialize pred)
    (tail-filter [_ index pred high-datom low-datom] :serialize pred)
    (slice-filter [_ index pred low-datom high-datom] :serialize pred)
    (rslice-filter [_ index pred high-datom low-datom] :serialize pred))

  IRemotePrepared
  (prepare-remote-read [_ operation args]
    (when-not (#{:pull :q} operation)
      (raise "Unsupported prepared Datalog operation" {:operation operation}))
    (let [request (prepared/request (into [db-name] args))]
      (prepared/prepared-read
        (fn [id]
          (when (.get closed?) (raise "Database is closed"
                                      {:type :lmdb/closed}))
          (datalog-prepared-request read-floor-tx client operation request id
                                    writing?)))))

  IRemotePreparedWrite
  (tx-data-prepared [this request input tx-meta]
    (i/check-remote-read-open! this)
    (when-not (= db-name (first (.-args ^datalevin.prepared.Request request)))
      (raise "Prepared write target is a different database"
             {:error :prepared/database-mismatch}))
    (metadata-write! metadata-cache
      #(let [result (prepared-write-request client db-name request input tx-meta
                                            writing? open-db-info)]
         (update-read-floor-tx! read-floor-tx
                                (get-in result [:db-info :max-tx])) result)
      #(with-db-info %1 (:db-info %2)) false))

  IRemoteDB
  (defremote-forward (datalog-request read-floor-tx client)
    (q [_ query inputs])
    (pull [_ pattern id opts])
    (pull-many [_ pattern id opts])
    (explain [_ opts query inputs])
    (fulltext-datoms [_ query opts]))

  (db-info [_]
    (let [{:keys [state cached?]}
          (locking metadata-cache
            (let [opening @open-db-info
                  opening?
                  (and opening
                       (not (get opening sampling-open-info?)))
                  _       (when opening?
                            (vreset! open-db-info (sampling-open-info opening)))
                  state   @metadata-cache
                  cached? (or (and opening?
                                   (= (dissoc opening :schema)
                                      (:db-info state)))
                              (and (not writing?)
                                   (fresh-metadata? state)))]
              {:state state :cached? cached?}))
          info (if cached? (:db-info state)
                   (:value (read-db-info! metadata-cache state read-floor-tx
                                         client db-name writing?)))]
      (update-read-floor-tx! read-floor-tx (:max-tx info))
      info))

  (tx-data [_ data simulated?]
    (let [execute #(let [result (load-datoms* client db-name data :txs+info
                                              simulated?
                                             writing? open-db-info)]
                     (update-read-floor-tx! read-floor-tx
                                            (get-in result [:db-info :max-tx]))
                     result)]
      (if simulated?
        (execute)
        (metadata-write! metadata-cache execute
                         #(with-db-info %1 (:db-info %2)) false))))

  (tx-data-ack [_ data]
    (metadata-write! metadata-cache
                     #(let [result (load-datoms* client db-name data :txs-ack
                                                 false
                                                writing? open-db-info)]
                        (update-read-floor-tx!
                          read-floor-tx (get-in result [:db-info :max-tx]))
                        result)
                     #(with-db-info %1 (:db-info %2)) false))

  (open-transact [_]
    (#'cl/sync-ha-routing! client tx-client)
    (#'request-ha-open tx-client {:type :open-transact
                                  :args [db-name]
                                  :writing? false})
    (#'cl/sync-ha-routing! tx-client client)
    (let [active-client (disable-ha-transaction-retry! tx-client)]
      (DatalogStore. uri db-name active-client active-client
                     (volatile! :remote-dl-mutex) true
                     (volatile! (sampling-open-info @open-db-info))
                     (atom (select-keys @metadata-cache [:opts]))
                     (AtomicLong. (long (or (current-read-floor-tx
                                               read-floor-tx)
                                             0)))
                     sampling-started?
                     owns-client?
                     closed?)))

  (abort-transact [_]
    (metadata-write! metadata-cache
                     #(abort-ha-transaction! tx-client :abort-transact
                                             db-name)))

  (close-transact [_]
    (let [result (metadata-write! metadata-cache
                                  #(close-ha-transaction!
                                    tx-client :close-transact db-name))]
      ;; Raw imports can commit before the opening counters are consumed.
      ;; The next DB view must fetch committed metadata and advance its floor.
      (vreset! open-db-info (sampling-open-info @open-db-info))
      result))

  ILMDB
  (kv-info [_] nil)
  (sync [this] (.sync this 1))
  (sync [_ force]
    (cl/normal-request client :sync [db-name force] writing?))

  ITxLog
  (defremote-txlog-methods)

  IAdmin
  (re-index [_ schema opts]
    (metadata-write! metadata-cache
                     #(cl/normal-request client :datalog-re-index
                                         [db-name schema opts])
                     nil true)))

(defn writing-db-info
  "Latest metadata seen by this writing handle. Raw writes, schema mutations
  and aborts invalidate it until the server supplies another snapshot."
  [^DatalogStore store]
  (:db-info @(.-metadata-cache store)))

(defn close-transact-with-db-info!
  "Request the published counters in the close reply. Older servers and an
  idempotent close following abort return no snapshot."
  [^DatalogStore store]
  (let [opening (.-open-db-info store)
        result  (metadata-write!
                  (.-metadata-cache store)
                  #(close-ha-transaction! (.-tx-client store) :close-transact
                                          (.-db-name store) true)
                  (fn [state reply]
                    (if-let [info (:db-info reply)]
                      (with-db-info state info)
                      (without-metadata state)))
                  false)
        info    (:db-info result)]
    (vreset! opening (sampling-open-info @opening))
    (update-read-floor-tx! (.-read-floor-tx store) (:max-tx info))
    info))

#_{:clj-kondo/ignore [:redefined-var]}
(defn ->DatalogStore
  ([uri db-name client write-txn writing? open-db-info
    sampling-started? owns-client? closed?]
   (DatalogStore. uri db-name client client
                  write-txn writing?
                  open-db-info
                  (new-metadata-cache @open-db-info)
                  (AtomicLong. (long (or (:max-tx @open-db-info) 0)))
                  sampling-started?
                  owns-client?
                  closed?))
  ([uri db-name client tx-client write-txn writing? open-db-info
    sampling-started? owns-client? closed?]
   (DatalogStore. uri db-name client tx-client
                  write-txn writing?
                  open-db-info
                  (new-metadata-cache @open-db-info)
                  (AtomicLong. (long (or (:max-tx @open-db-info) 0)))
                  sampling-started?
                  owns-client?
                  closed?)))

(defn open
  "Open a remote Datalog store"
  ([uri-str]
   (open uri-str nil))
  ([uri-str schema]
   (open uri-str schema nil))
  ([uri-str schema opts]
   (open nil uri-str schema opts true))
  ([client uri-str schema opts]
   (open client uri-str schema opts false))
  ([client uri-str schema opts owns-client?]
   (open-remote-store!
     uri-str client opts owns-client?
     (fn [client db-name query]
       (merge-client-sampling-opts
         (cl/open-database client db-name
                           (or (get query "store") c/db-store-datalog)
                           schema opts true)
         opts))
     (fn [client tx-client db-name _query db-info]
       (->DatalogStore uri-str db-name client tx-client
                       (volatile! :remote-dl-mutex) false
                       (volatile! db-info)
                       (AtomicBoolean. false)
                       owns-client?
                       (AtomicBoolean. false))))))

;; Let `datalevin.db` open remote stores without depending on this namespace.
(i/set-remote-open-fn! open)

;; remote kv store

(declare ->KVStore get-values new-search-engine new-vector-index)

(defn- backward-range-type?
  [range-type]
  (str/ends-with? (name range-type) "-back"))

(defn- base-range-type
  [range-type]
  (if (backward-range-type? range-type)
    (keyword (subs (name range-type) 0 (- (count (name range-type)) 5)))
    range-type))

(defn- k-range->interval
  "A two-sided range type names the bound the scan starts from first, which
  is the upper one when backward. See `datalevin.lmdb/range-table`."
  [[range-type k1 k2 :as k-range]]
  (let [back? (backward-range-type? range-type)
        base  (base-range-type range-type)]
    (case base
      :all         {:back? back? :lower nil :upper nil}
      :at-least    {:back? back? :lower {:v k1 :incl? true}  :upper nil}
      :greater-than {:back? back? :lower {:v k1 :incl? false} :upper nil}
      :at-most     {:back? back? :lower nil :upper {:v k1 :incl? true}}
      :less-than   {:back? back? :lower nil :upper {:v k1 :incl? false}}
      :closed      {:back? back?
                    :lower {:v (if back? k2 k1) :incl? true}
                    :upper {:v (if back? k1 k2) :incl? true}}
      :closed-open {:back? back?
                    :lower {:v (if back? k2 k1) :incl? (not back?)}
                    :upper {:v (if back? k1 k2) :incl? back?}}
      :open        {:back? back?
                    :lower {:v (if back? k2 k1) :incl? false}
                    :upper {:v (if back? k1 k2) :incl? false}}
      :open-closed {:back? back?
                    :lower {:v (if back? k2 k1) :incl? back?}
                    :upper {:v (if back? k1 k2) :incl? (not back?)}}
      (raise "Unsupported key range type for remote range-seq"
               {:k-range k-range}))))

(defn- interval->k-range
  [{:keys [back? lower upper]}]
  (let [base       (cond
                     (and (nil? lower)
                          (nil? upper))
                     :all

                     (and lower
                          (nil? upper))
                     (if (:incl? lower) :at-least :greater-than)

                     (and (nil? lower)
                          upper)
                     (if (:incl? upper) :at-most :less-than)

                     (and lower
                          upper)
                     (let [[start stop] (if back?
                                          [upper lower]
                                          [lower upper])]
                       (if (:incl? start)
                         (if (:incl? stop) :closed :closed-open)
                         (if (:incl? stop) :open-closed :open))))
        range-type (if back?
                     (keyword (str (name base) "-back"))
                     base)]
    (cond
      (and (nil? lower)
           (nil? upper))
      [range-type]

      (and lower
           (nil? upper))
      [range-type (:v lower)]

      (and (nil? lower)
           upper)
      [range-type (:v upper)]

      back?
      [range-type (:v upper) (:v lower)]

      :else
      [range-type (:v lower) (:v upper)])))

(defn- advance-k-range
  "The part of `k-range` after `last-key`, in scan order."
  [k-range last-key incl?]
  (let [{:keys [back?] :as interval} (k-range->interval k-range)]
    (interval->k-range (assoc interval
                              (if back? :upper :lower)
                              {:v last-key :incl? incl?}))))

(defn- project-range-item
  [item ignore-key? v-type]
  (if ignore-key?
    (if (= v-type :ignore) true (second item))
    item))

(defn- range-page
  [page]
  (if (vector? page) page (vec page)))

(defn- project-range-batch
  [chunk ignore-key? v-type]
  (if ignore-key?
    (persistent!
      (reduce (fn [acc item]
                (conj! acc (project-range-item item true v-type)))
              (transient [])
              chunk))
    chunk))

(defn- same-item?
  "Compare keys or values by their serialized form. `=` never matches two
  byte arrays, and takes `(int 1)` for `1`, which are different `:data` keys."
  [a b]
  (Arrays/equals (b/serialize a) (b/serialize b)))

(defn- trailing-run-count
  "How many items at the end of the page have the same key."
  [page]
  (let [last-k (first (peek page))]
    (count (take-while #(same-item? last-k (first %)) (rseq page)))))

(defn- check-progress
  "A page starts after `last-item`. Reading it again means it is stored in a
  form that it does not encode to, so paging on could skip items or not end."
  [first-item last-item]
  (when (same-item? first-item last-item)
    (raise "Unable to page over this range, use get-range instead"
           {:item last-item})))

(defn- read-key-page
  "Read one item more than a page holds. It shows whether the last key of the
  page has more values, which only a list DBI can have."
  [read-kv dbi-name batch-size k-range k-type v-type tie? {:keys [last-key]}]
  (let [size    (long batch-size)
        k-range (if last-key
                  (advance-k-range k-range (first last-key) false)
                  k-range)
        page    (range-page (read-kv :get-first-n dbi-name (inc size) k-range
                                     k-type v-type false))]
    (when (and last-key
               (seq page))
      (check-progress (ffirst page) (first last-key)))
    (if (<= (count page) size)
      {:chunk page}
      (let [chunk   (subvec page 0 size)
            [k v]   (peek chunk)
            [k']    (peek page)]
        {:chunk chunk
         :next  (cond
                  @tie?
                  {:returned chunk}

                  (not (same-item? k k'))
                  {:last-key [k]}

                  (= v-type :ignore)
                  {:last-key [k]
                   :repeats  (- (long (read-kv :list-count dbi-name k k-type))
                                (long (trailing-run-count chunk)))}

                  :else
                  {:last-key [k] :last-value [v]})}))))

(defn- read-value-page
  "Read the values of a list after the last one returned. They ascend in a
  backward key range too."
  [read-kv dbi-name batch-size k-type v-type {:keys [last-key last-value]}]
  (let [size (long batch-size)
        [k]  last-key
        [v]  last-value
        page (range-page (read-kv :list-range-first-n dbi-name (inc size)
                                  [:closed k k] k-type
                                  [:greater-than v] v-type))]
    (when (seq page)
      (check-progress (second (first page)) v))
    (if (<= (count page) size)
      {:chunk page
       :next  {:last-key last-key}}
      (let [chunk (subvec page 0 size)]
        {:chunk chunk
         :next  {:last-key last-key :last-value [(second (peek chunk))]}}))))

(defn- repeat-page
  "The rest of a list whose values are ignored, `repeats` equal items."
  [batch-size {:keys [last-key repeats]}]
  (let [n    (max 0 (min (long batch-size) (long repeats)))
        left (- (long repeats) n)]
    {:chunk (vec (repeat n [(first last-key) nil]))
     :next  (cond-> {:last-key last-key}
              (pos? left) (assoc :repeats left))}))

(defn- positions-tie?
  "Whether different items of the DBI can have the same place in a range.
  Custom types are ordered by what their order function returns, so a range
  after one item also leaves out the others that it returns the same for."
  [read-kv dbi-name]
  (let [{:keys [key-type value-type flags]}
        (read-kv :get-value c/kv-info [:dbis dbi-name] [:keyword :string]
                 :data true)]
    (boolean (or key-type
                 (and value-type
                      (some #{:dupsort} flags))))))

(defn- split-returned
  "Split a page into the items already in `returned` and the new ones."
  [page returned]
  (let [item-key #(ByteBuffer/wrap (b/serialize %))]
    (loop [items  (seq page)
           counts (frequencies (map item-key returned))
           old    []
           new    []]
      (if items
        (let [item (first items)
              k    (item-key item)
              n    (long (get counts k 0))]
          (if (pos? n)
            (recur (next items) (assoc counts k (dec n)) (conj old item) new)
            (recur (next items) counts old (conj new item))))
        [old new]))))

(defn- read-tied-page
  "Read again from the last key on, and leave out the items returned before.
  The request grows with the items that tie with the last key, and with the
  values that it has."
  [read-kv dbi-name batch-size k-range k-type v-type {:keys [returned]}]
  (let [size      (long batch-size)
        k-range   (advance-k-range k-range (first (peek returned)) true)
        page      (range-page
                    (read-kv :get-first-n dbi-name
                             (+ size 1 (count returned)) k-range k-type v-type
                             false))
        [old new] (split-returned page returned)]
    (if (<= (count new) size)
      {:chunk new}
      (let [chunk (subvec new 0 size)]
        {:chunk chunk
         :next  {:returned (into old chunk)}}))))

(defn- remote-range-seq*
  "Page over a key range. `read-kv` takes a KV operation and its arguments.
  Unless the DBI is ordered by a custom type, no request asks for more than
  `:batch-size` items and one, however many values a key has.

  `:last-key` and `:last-value` of a page's state are in vectors, so that nil
  and false items are not taken for missing ones."
  [read-kv dbi-name k-range k-type v-type ignore-key? opts]
  (let [batch-size (max 1 (long (or (:batch-size opts) 100)))
        ;; Asked only when there is a second page.
        tie?       (delay (positions-tie? read-kv dbi-name))
        read-page  (fn [state]
                     (cond
                       (:returned state)
                       (read-tied-page read-kv dbi-name batch-size k-range
                                       k-type v-type state)

                       (:repeats state)
                       (repeat-page batch-size state)

                       (:last-value state)
                       (read-value-page read-kv dbi-name batch-size k-type
                                        v-type state)

                       :else
                       (read-key-page read-kv dbi-name batch-size k-range
                                      k-type v-type tie? state)))
        fetch      (fn [state]
                     (let [{:keys [chunk next]} (read-page state)]
                       ;; The rest of a list can be gone by now. The keys
                       ;; after it are still to be read.
                       (if (and (empty? chunk)
                                next)
                         (recur next)
                         {:batch      (project-range-batch chunk ignore-key?
                                                           v-type)
                          :next-state next})))
        init-state {}]
    (reify
      Seqable
      (seq [_]
        (u/lazy-concat
          ((fn next-page [ret]
             (when (seq (:batch ret))
               (cons (:batch ret)
                     (when-some [state (:next-state ret)]
                       (lazy-seq (next-page (fetch state)))))))
           (fetch init-state))))

      IReduceInit
      (reduce [_ rf init]
        (loop [acc init
               ret (fetch init-state)]
          (if (seq (:batch ret))
            (let [acc (rf acc (:batch ret))]
              (if (reduced? acc)
                @acc
                (if-some [state (:next-state ret)]
                  (recur acc (fetch state))
                  acc)))
            acc)))

      AutoCloseable
      (close [_] nil)

      Object
      (toString [this] (str (apply list this))))))

(defn- update-kv-request
  [client open-db-opts writing? args metadata]
  (cl/call-with-request client {:type :update-kv :args args :writing? writing?}
                        (fn []
                          (let [req        (with-meta
                                             {:type :update-kv
                                              :writing? writing?
                                              :args args
                                              :client-op-id
                                                (cop/new-client-op-id)
                                              :client-op-hash (cop/request-hash
                                                                [:update-kv
                                                                 args])
                                              :client-op-response-kind
                                                cop/kv-result-response-kind}
                                             metadata)
                                request-fn (fn [client req]
                                             (cl/request client req))
                                {:keys [type message result err-data]}
                                (try
                                  (request-fn client req)
                                  (catch Exception e
                                    (or (retry-ha-transport-failure
                                         client req request-fn
                                         (cached-ha-member-endpoints
                                           open-db-opts) e)
                                        (throw e))))]
                            (if (= type :error-response)
                              (if (:resized err-data)
                                (raise message err-data)
                                (cl/retry-ha-write-request client req message
                                                           err-data request-fn))
                              result)))))



(deftype+ KVStore [^String uri
                  ^String db-name
                  ^Client client
                  ^Client tx-client
                  write-txn
                  writing?
                  open-db-opts
                  owns-client?
                  ^AtomicBoolean closed?]
  IRemotePrepared
  (prepare-remote-read [_ operation args]
    (when-not (= operation :get-value)
      (raise "Unsupported prepared KV operation" {:operation operation}))
    (let [request (prepared/request (into [db-name] args))]
      (prepared/prepared-read
        (fn [key]
          (when (.get closed?) (raise "Database is closed"
                                      {:type :lmdb/closed}))
          (cl/normal-prepared-request client operation request key writing?)))))

  IRemotePreparedUpdate
  (prepare-remote-update [_ dbi-name f k-type v-type args]
    (let [request (prepared/request
                    [db-name dbi-name nil (b/serialize f) k-type v-type
                     (vec args)])]
      (prepared/prepared-read
        (fn [key]
          (when (.get closed?) (raise "Database is closed"
                                      {:type :lmdb/closed}))
          (update-kv-request client open-db-opts writing?
                             (assoc (.-args ^datalevin.prepared.Request request)
                                    2 key)
                             (.-metadata ^datalevin.prepared.Request
                                         request))))))

  IRemoteKV
  (remote-kv? [_] true)
  (remote-update-kv [_ dbi-name k f k-type v-type args]
    (update-kv-request client open-db-opts writing?
                       [db-name dbi-name k (b/serialize f) k-type v-type
                        (vec args)]
                       nil))
  (remote-new-search-engine [this opts] (new-search-engine this opts))
  (remote-batch-get-values [this dbi-name ks k-type v-type ignore-key?]
    (get-values this dbi-name ks k-type v-type ignore-key?))
  (remote-new-vector-index [this opts] (new-vector-index this opts))

  ICustomTypes
  (defremote-forward (cl/normal-request client)
    (register-type [_ type-name definition] :serialize definition))

  IWriting
  (writing? [_] writing?)

  (write-txn [_] write-txn)

  (mark-write [_]
    (->KVStore uri db-name tx-client (volatile! :remote-kv-mutex) true
               open-db-opts
               owns-client? closed?))

  ILMDB

  (close-kv [_]
    (when (.compareAndSet closed? false true)
      (close-remote-store! client tx-client owns-client? db-name
                           #(cl/normal-request client :close-kv [db-name]))))

  (closed-kv? [_]
    (if (or (.get closed?) (cl/disconnected? client))
      true
      (cl/normal-request client :closed-kv? [db-name])))

  (env-dir [_] uri)
  (kv-info [_] nil)

  (open-dbi [db dbi-name]
    (.open-dbi db dbi-name nil))

  (open-dbi [_ dbi-name opts]
    ;; The original handle uses another socket and would wait on its own
    ;; transaction's slot. The transaction handle would nest native writers.
    (when (or writing? (cl/ha-write-retry-disabled? tx-client))
      (let [{:keys [message err-data]} cmd/dbi-open-in-transaction]
        (throw (ex-info message err-data))))
    (cl/normal-request client :open-dbi [db-name dbi-name opts] false))

  (defremote-forward (cl/normal-request client)
    (clear-dbi [_ dbi-name])
    (drop-dbi [_ dbi-name])
    (list-dbis [_]))

  (copy [db dest] (.copy db dest false))
  (copy [_ dest compact?]
    (u/create-dirs dest)
    (let [dir   (Paths/get dest (make-array String 0))
          file  (.resolve dir ^String c/data-file-name)
          stage (Files/createTempFile dir "data.mdb." ".incomplete"
                                      (make-array FileAttribute 0))]
      (try
        (let [response (cl/copy-to-file client db-name stage
                                        {:compact? compact? :writing? writing?
                                         :version-file nil})
              version  (file-copy/storage-version response)]
          (Files/move stage file (into-array
                                   CopyOption
                                   [StandardCopyOption/REPLACE_EXISTING]))
          (spit (str dest u/+separator+ c/version-file-name) version)
          (:copy-meta response))
        (catch Exception e
          (throw (ex-info (ex-message e)
                          (cond-> (assoc (ex-data e) :data-file (str file))
                            (Files/exists stage (make-array LinkOption 0))
                            (assoc :incomplete-file (str stage)))
                          e))))))

  (stat [db] (.stat db nil))

  (defremote-forward (cl/normal-request client)
    (stat [_ dbi-name])
    (entries [_ dbi-name])
    (set-env-flags [_ ks on-off])
    (get-env-flags [_]))

  (sync [this] (.sync this 1))

  (defremote-forward (cl/normal-request client)
    (sync [_ force]))

  ITxLog
  (defremote-txlog-methods)

  (open-transact-kv [_]
    (#'cl/sync-ha-routing! client tx-client)
    (#'request-ha-open tx-client {:type :open-transact-kv
                               :args [db-name]
                               :writing? false})
    (#'cl/sync-ha-routing! tx-client client)
    (let [active-client (disable-ha-transaction-retry! tx-client)]
      (->KVStore uri db-name active-client
                 (volatile! :remote-kv-mutex) true
                 open-db-opts
                 owns-client?
                 closed?)))

  (close-transact-kv [_]
    (close-ha-transaction! tx-client :close-transact-kv db-name))

  (abort-transact-kv [_]
    (abort-ha-transaction! tx-client :abort-transact-kv db-name))

  (transact-kv [this txs] (.transact-kv this nil txs))
  (transact-kv [this dbi-name txs]
    (.transact-kv this dbi-name txs :data :data))
  (transact-kv [this dbi-name txs k-type]
    (.transact-kv this dbi-name txs k-type :data))
  (transact-kv [_ dbi-name txs k-type v-type]
    (cl/call-with-request client {:type :transact-kv :args [db-name]
                                  :writing? writing?}
     (fn []
    (let [txs            (l/expand-datom-kv-txs txs)
          client-op-id   (when writing? (cop/new-client-op-id))
          client-op-hash (when client-op-id
                           (cop/request-hash
                            (cop/kv-request-payload db-name dbi-name txs
                                                    k-type v-type)))
          base-req       (if (< (count txs) ^long c/+wire-datom-batch-size+)
                           {:type     :transact-kv
                            :mode     :request
                            :writing? writing?
                            :args     [db-name dbi-name txs k-type v-type]}
                           {:type     :transact-kv
                            :mode     :copy-in
                            :writing? writing?
                            ;; Keep arg positions aligned with :request mode.
                            ;; Slot 2 is reserved for txs when they travel
                            ;; in-band.
                            :args     [db-name dbi-name nil k-type v-type]})
          req            (cond-> base-req
                           client-op-id
                           (assoc :client-op-id client-op-id
                                  :client-op-hash client-op-hash
                                  :client-op-response-kind
                                  (if (= :request (:mode base-req))
                                    cop/kv-result-response-kind
                                    cop/command-complete-response-kind)))
          request-fn     (fn [retry-client retry-req]
                           (if (= :copy-in (:mode retry-req))
                             (cl/copy-in retry-client retry-req txs
                                         c/+wire-datom-batch-size+)
                             (cl/request retry-client retry-req)))
          {:keys [type message err-data]}
          (try
            (request-fn client req)
            (catch Exception e
              (or (and client-op-id
                       (retry-ha-transport-failure
                        client
                        req
                        request-fn
                        (cached-ha-member-endpoints open-db-opts)
                        e)
                       {:type :command-complete})
                  (throw e))))]
      (when (= type :error-response)
        (if (:resized err-data)
          (raise message err-data)
          (if (cl/retryable-ha-write-reject? err-data)
            (cl/retry-ha-write-request client req message err-data request-fn)
            (raise "Error transacting kv to server:" message {:uri uri}))))))))

  (get-value [db dbi-name k]
    (.get-value db dbi-name k :data :data true))
  (get-value [db dbi-name k k-type]
    (.get-value db dbi-name k k-type :data true))
  (get-value [db dbi-name k k-type v-type]
    (.get-value db dbi-name k k-type v-type true))

  (get-rank [db dbi-name k]
    (.get-rank db dbi-name k :data))

  (get-by-rank [db dbi-name rank]
    (.get-by-rank db dbi-name rank :data :data true))
  (get-by-rank [db dbi-name rank k-type]
    (.get-by-rank db dbi-name rank k-type :data true))
  (get-by-rank [db dbi-name rank k-type v-type]
    (.get-by-rank db dbi-name rank k-type v-type true))

  (sample-kv [db dbi-name n]
    (.sample-kv db dbi-name n :data :data true))
  (sample-kv [db dbi-name n k-type]
    (.sample-kv db dbi-name n k-type :data true))
  (sample-kv [db dbi-name n k-type v-type]
    (.sample-kv db dbi-name n k-type v-type true))

  (get-first [db dbi-name k-range]
    (.get-first db dbi-name k-range :data :data false))
  (get-first [db dbi-name k-range k-type]
    (.get-first db dbi-name k-range k-type :data false))
  (get-first [db dbi-name k-range k-type v-type]
    (.get-first db dbi-name k-range k-type v-type false))

  (get-first-n [this dbi-name n k-range]
    (.get-first-n this dbi-name n k-range :data :data false))
  (get-first-n [this dbi-name n k-range k-type]
    (.get-first-n this dbi-name n k-range k-type :data false))
  (get-first-n [this dbi-name n k-range k-type v-type]
    (.get-first-n this dbi-name n k-range k-type v-type false))

  (get-range [db dbi-name k-range]
    (.get-range db dbi-name k-range :data :data false))
  (get-range [db dbi-name k-range k-type]
    (.get-range db dbi-name k-range k-type :data false))
  (get-range [db dbi-name k-range k-type v-type]
    (.get-range db dbi-name k-range k-type v-type false))

  (defremote-forward (cl/normal-request client)
    (get-value [_ dbi-name k k-type v-type ignore-key?] :chatty true)
    (get-rank [_ dbi-name k k-type] :chatty true)
    (get-by-rank [_ dbi-name rank k-type v-type ignore-key?] :chatty true)
    (sample-kv [_ dbi-name n k-type v-type ignore-key?])
    (get-first [_ dbi-name k-range k-type v-type ignore-key?])
    (get-first-n [_ dbi-name n k-range k-type v-type ignore-key?])
    (get-range [_ dbi-name k-range k-type v-type ignore-key?]))

  (key-range [db dbi-name k-range]
    (.key-range db dbi-name k-range :data))

  (key-range-count [db dbi-name k-range]
    (.key-range-count db dbi-name k-range :data))

  (visit-key-range [db dbi-name visitor k-range]
    (.visit-key-range db dbi-name visitor k-range :data true))
  (visit-key-range [db dbi-name visitor k-range k-type]
    (.visit-key-range db dbi-name visitor k-range k-type true))

  (defremote-forward (cl/normal-request client)
    (key-range [_ dbi-name k-range k-type])
    (key-range-count [_ dbi-name k-range k-type])
    (key-range-list-count [_ dbi-name k-range k-type])
    (visit-key-range [_ dbi-name visitor k-range k-type raw-pred?]
      :serialize visitor))

  (range-seq [db dbi-name k-range]
    (.range-seq db dbi-name k-range :data :data false nil))
  (range-seq [db dbi-name k-range k-type]
    (.range-seq db dbi-name k-range k-type :data false nil))
  (range-seq [db dbi-name k-range k-type v-type]
    (.range-seq db dbi-name k-range k-type v-type false nil))
  (range-seq [db dbi-name k-range k-type v-type ignore-key?]
    (.range-seq db dbi-name k-range k-type v-type ignore-key? nil))
  (range-seq [_ dbi-name k-range k-type v-type ignore-key? opts]
    (remote-range-seq*
      (fn [& call]
        (first (cl/normal-request client :batch-kv [db-name [(vec call)]]
                                  writing?)))
      dbi-name k-range k-type v-type ignore-key? opts))

  (range-count [db dbi-name k-range]
    (.range-count db dbi-name k-range :data))

  (get-some [db dbi-name pred k-range]
    (.get-some db dbi-name pred k-range :data :data false true))
  (get-some [db dbi-name pred k-range k-type]
    (.get-some db dbi-name pred k-range k-type :data false true))
  (get-some [db dbi-name pred k-range k-type v-type]
    (.get-some db dbi-name pred k-range k-type v-type false true))
  (get-some [db dbi-name pred k-range k-type v-type ignore-key?]
    (.get-some db dbi-name pred k-range k-type v-type  ignore-key? true))

  (range-filter [db dbi-name pred k-range]
    (.range-filter db dbi-name pred k-range :data :data false true))
  (range-filter [db dbi-name pred k-range k-type]
    (.range-filter db dbi-name pred k-range k-type :data false true))
  (range-filter [db dbi-name pred k-range k-type v-type]
    (.range-filter db dbi-name pred k-range k-type v-type false true))
  (range-filter [db dbi-name pred k-range k-type v-type ignore-key?]
    (.range-filter db dbi-name pred k-range k-type v-type  ignore-key? true))

  (range-keep [this dbi-name pred k-range]
    (.range-keep this dbi-name pred k-range :data :data true))
  (range-keep [this dbi-name pred k-range k-type]
    (.range-keep this dbi-name pred k-range k-type :data true))
  (range-keep [this dbi-name pred k-range k-type v-type]
    (.range-keep this dbi-name pred k-range k-type v-type true))

  (range-some [this dbi-name pred k-range]
    (.range-some this dbi-name pred k-range :data :data true))
  (range-some [this dbi-name pred k-range k-type]
    (.range-some this dbi-name pred k-range k-type :data true))
  (range-some [this dbi-name pred k-range k-type v-type]
    (.range-some this dbi-name pred k-range k-type v-type true))

  (range-filter-count [db dbi-name pred k-range]
    (.range-filter-count db dbi-name pred k-range :data :data true))
  (range-filter-count [db dbi-name pred k-range k-type]
    (.range-filter-count db dbi-name pred k-range k-type :data true))
  (range-filter-count [db dbi-name pred k-range k-type v-type]
    (.range-filter-count db dbi-name pred k-range k-type v-type true))

  (visit [db dbi-name visitor k-range]
    (.visit db dbi-name visitor k-range :data :data true))
  (visit [db dbi-name visitor k-range k-type]
    (.visit db dbi-name visitor k-range k-type :data true))

  (defremote-forward (cl/normal-request client)
    (range-count [_ dbi-name k-range k-type])
    (get-some [_ dbi-name pred k-range k-type v-type ignore-key? raw-pred?]
      :serialize pred)
    (range-filter [_ dbi-name pred k-range k-type v-type ignore-key?
                   raw-pred?]
      :serialize pred)
    (range-keep [_ dbi-name pred k-range k-type v-type raw-pred?]
      :serialize pred)
    (range-some [_ dbi-name pred k-range k-type v-type raw-pred?]
      :serialize pred)
    (range-filter-count [_ dbi-name pred k-range k-type v-type raw-pred?]
      :serialize pred)
    (visit [_ dbi-name visitor k-range k-type v-type raw-pred?]
      :serialize visitor))

  (open-list-dbi [db dbi-name {:keys [key-size val-size flags]
                               :or   {key-size c/+max-key-size+
                                      val-size c/+max-key-size+
                                      flags    c/default-dbi-flags}
                               :as   opts}]
    (.open-dbi db dbi-name
               (merge opts
                      {:key-size key-size :val-size val-size
                       :flags    (conj flags :dupsort)})))
  (open-list-dbi [db dbi-name] (.open-list-dbi db dbi-name nil))

  IList
  (put-list-items [db dbi-name k vs kt vt]
    (.transact-kv db [[:put-list dbi-name k vs kt vt]]))

  (del-list-items [db dbi-name k kt]
    (.transact-kv db [[:del dbi-name k kt]]))
  (del-list-items [db dbi-name k vs kt vt]
    (.transact-kv db [[:del-list dbi-name k vs kt vt]]))

  (visit-list [db list-name visitor k k-type]
    (.visit-list db list-name visitor k k-type nil true))
  (visit-list [db list-name visitor k k-type v-type]
    (.visit-list db list-name visitor k k-type v-type true))

  (list-range-filter [db list-name pred k-range k-type v-range v-type]
    (.list-range-filter db list-name pred k-range k-type v-range v-type true))

  (list-range-keep [this dbi-name pred k-range kt v-range vt]
    (.list-range-keep this dbi-name pred k-range kt v-range vt true))

  (list-range-some [db list-name pred k-range k-type v-range v-type]
    (.list-range-some db list-name pred k-range k-type v-range v-type true))

  (list-range-filter-count [db list-name pred k-range k-type v-range v-type]
    (.list-range-filter-count db list-name pred k-range k-type v-range v-type
                              true))

  (visit-list-range [db list-name visitor k-range k-type v-range v-type]
    (.visit-list-range db list-name visitor k-range k-type v-range v-type true))

  (defremote-forward (cl/normal-request client)
    (get-list [_ dbi-name k kt vt] :chatty true)
    (visit-list [_ dbi-name visitor k kt vt raw-pred?] :serialize visitor)
    (list-count [_ dbi-name k kt] :chatty true)
    (in-list? [_ dbi-name k v kt vt] :chatty true)
    (list-range [_ dbi-name k-range kt v-range vt])
    (list-range-count [_ dbi-name k-range kt])
    (list-range-first [_ dbi-name k-range kt v-range vt])
    (list-range-first-n [_ dbi-name n k-range kt v-range vt])
    (list-range-filter [_ dbi-name pred k-range kt v-range vt raw-pred?]
      :serialize pred)
    (list-range-keep [_ dbi-name pred k-range kt v-range vt raw-pred?]
      :serialize pred)
    (list-range-some [_ dbi-name pred k-range kt v-range vt raw-pred?]
      :serialize pred)
    (list-range-filter-count [_ dbi-name pred k-range kt v-range vt raw-pred?]
      :serialize pred)
    (visit-list-range [_ dbi-name visitor k-range kt v-range vt raw-pred?]
      :serialize visitor))

  IAdmin
  (re-index [db opts]
    (cl/normal-request client :kv-re-index [db-name opts])
    db))

#_{:clj-kondo/ignore [:redefined-var]}
(defn ->KVStore
  ([uri db-name client]
   (KVStore. uri db-name client client
             (volatile! :remote-kv-mutex)
             false
             (volatile! nil)
             false
             (AtomicBoolean. false)))
  ([uri db-name client write-txn]
   (KVStore. uri db-name client client
             write-txn
             false
             (volatile! nil)
             false
             (AtomicBoolean. false)))
  ([uri db-name client write-txn writing?]
   (KVStore. uri db-name client client
             write-txn
             writing?
             (volatile! nil)
             false
             (AtomicBoolean. false)))
  ([uri db-name client write-txn writing? open-db-opts]
   (KVStore. uri db-name client client write-txn writing? open-db-opts
             false (AtomicBoolean. false)))
  ([uri db-name client write-txn writing? open-db-opts owns-client?]
   (KVStore. uri db-name client client write-txn writing? open-db-opts
             owns-client? (AtomicBoolean. false)))
  ([uri db-name client write-txn writing? open-db-opts owns-client? closed?]
   (KVStore. uri db-name client client write-txn writing? open-db-opts
             owns-client?
             closed?))
  ([uri db-name client tx-client write-txn writing? open-db-opts owns-client?
    closed?]
   (KVStore. uri db-name client tx-client write-txn writing? open-db-opts
             owns-client?
             closed?)))

(defn datalog-kv
  "Return a KV view sharing a remote Datalog store's clients and transaction."
  [^DatalogStore store]
  (->KVStore (.-uri store) (.-db-name store)
             (.-client store) (.-tx-client store)
             (.-write-txn store) (.-writing? store)
             (.-open-db-info store) false (.-closed? store)))

(defn listen-db
  "Start a dedicated database change subscription. Return its stop function."
  [^DatalogStore store callback]
  (when (or (.-writing? store) (.get ^AtomicBoolean (.-closed? store)))
    (raise "Subscribe through an open connection outside a transaction"
           {:error :notification/invalid-connection}))
  (let [db-name  (.-db-name store)
        client   (cl/new-client (.-uri store)
                                (merge (cl/wire-client-options (.-client store))
                                       {:pool-size 1 :time-out 5000}))
        running? (AtomicBoolean. true)
        notify!  (fn [event]
                   (when (.get running?)
                     (try
                       (callback event)
                       (catch Exception e
                         (log/warn e "Database notification callback failed"
                                   {:db-name db-name})))))
        close!   #(try (cl/close-client client)
                       (catch Exception e
                         (log/debug e "Closing database subscription")))]
    (try
      (let [initial (cl/normal-request client :db-changes [db-name nil 0])
            thread  (Thread.
                     ^Runnable
                     (fn []
                       (try
                         (loop [token (:token initial)]
                           (when (.get running?)
                             (let [result (cl/normal-request
                                           client :db-changes
                                            [db-name token 1000])]
                               (when (:changed? result)
                                 (notify! {:type :db-changed :db-name db-name}))
                               (recur (:token result)))))
                         (catch Exception e
                           (notify! {:type :subscription-error :db-name db-name
                                     :error e}))
                         (finally
                           (.set running? false)
                           ;; Clear cancellation before sending the session
                           ;; cleanup.
                           (Thread/interrupted)
                           (close!))))
                     (str "datalevin-db-listener-" db-name))]
        (.setDaemon thread true)
        (.start thread)
        (fn []
          (when (.compareAndSet running? true false)
            ;; Let the bounded poll or an in-flight callback finish without
            ;; interrupting application code running on the listener thread.
            (when-not (identical? thread (Thread/currentThread))
              (.join thread 2000)))
          nil))
      (catch Throwable t
        (close!)
        (throw t)))))

(defn open-kv
  "Open a remote kv store."
  ([uri-str]
   (open-kv uri-str nil))
  ([uri-str opts]
   (open-kv nil uri-str opts true))
  ([client uri-str opts]
   (open-kv client uri-str opts false))
  ([client uri-str opts owns-client?]
   (open-remote-store!
     uri-str client opts owns-client?
     (fn [client db-name _query]
       (cl/open-database client db-name c/db-store-kv opts))
     (fn [client tx-client db-name query _db-info]
       (->KVStore (str uri-str (if query "&" "?") "store=" c/db-store-kv)
                  db-name client tx-client
                  (volatile! :remote-kv-mutex) false
                  ;; KV stores do not implement IStore/opts on the server.
                  ;; Preserve caller-supplied open opts only for HA retry hints.
                  (volatile! opts)
                  owns-client?
                  (AtomicBoolean. false))))))

(defn batch-kv
  "Run multiple KV calls against a remote KV store in one RPC round trip.

  Each call is a vector `[op & args]`, where `op` is one of:
  `:get-value`, `:get-rank`, `:get-by-rank`, `:sample-kv`, `:get-first`,
  `:get-first-n`, `:get-range`, `:key-range`, `:key-range-count`,
  `:key-range-list-count`, `:range-count`, `:get-list`, `:list-count`,
  `:in-list?`, `:list-range`, `:list-range-count`, `:list-range-first`,
  or `:list-range-first-n`."
  [^KVStore store calls]
  (cl/normal-request (.-client store)
                     :batch-kv
                     [(.-db-name store) calls]
                     (.-writing? store)))

(defn get-values
  "Batch key lookups for remote KV store in one RPC.

  Returns a vector of results in the same order as `ks`."
  ([^KVStore store dbi-name ks]
   (get-values store dbi-name ks :data :data true))
  ([^KVStore store dbi-name ks k-type]
   (get-values store dbi-name ks k-type :data true))
  ([^KVStore store dbi-name ks k-type v-type]
   (get-values store dbi-name ks k-type v-type true))
  ([^KVStore store dbi-name ks k-type v-type ignore-key?]
   (let [batch-size (max 1 (long c/+wire-datom-batch-size+))]
     (->> (partition-all batch-size ks)
          (mapcat
            (fn [batch]
              (batch-kv store
                        (mapv (fn [k]
                                [:get-value dbi-name k k-type v-type
                                 ignore-key?])
                              batch))))
          vec))))

;; remote search

(declare ->SearchEngine)

(deftype SearchEngine [^KVStore store]
  ISearchEngine
  (add-doc [_ doc-ref doc-text]
    (cl/normal-request (.-client store) :add-doc
                       [(.-db-name store) doc-ref doc-text]))

  (remove-doc [_ doc-ref]
    (cl/normal-request (.-client store) :remove-doc
                       [(.-db-name store) doc-ref]))

  (clear-docs [_]
    (cl/normal-request (.-client store) :clear-docs [(.-db-name store)]))

  (doc-indexed? [_ doc-ref]
    (cl/normal-request (.-client store) :doc-indexed?
                       [(.-db-name store) doc-ref]))

  (doc-count [_]
    (cl/normal-request (.-client store) :doc-count [(.-db-name store)]))

  (search [this query]
    (.search this query {}))
  (search [_ query opts]
    (cl/normal-request (.-client store) :search
                       [(.-db-name store) query opts]))

  IAdmin
  (re-index [this opts]
    (cl/normal-request (.-client store) :search-re-index
                       [(.-db-name store) opts])
    this))

(defn new-search-engine
  ([store]
   (new-search-engine store nil))
  ([^KVStore store opts]
   (cl/normal-request (.-client store) :new-search-engine
                      [(.-db-name store) opts])
   (->SearchEngine store)))

;; remote vector index

(declare ->VectorIndex new-vector-index)

(deftype VectorIndex [^KVStore store]
  IVectorIndex
  (add-vec [_ vec-ref vec-data]
    (cl/normal-request (.-client store) :add-vec
                       [(.-db-name store) vec-ref vec-data]))

  (remove-vec [_ vec-ref]
    (cl/normal-request (.-client store) :remove-vec
                       [(.-db-name store) vec-ref]))

  (persist-vecs [_]
    (cl/normal-request (.-client store) :persist-vecs [(.-db-name store)]))

  (close-vecs [_]
    (cl/normal-request (.-client store) :close-vecs [(.-db-name store)]))

  (clear-vecs [_]
    (cl/normal-request (.-client store) :clear-vecs [(.-db-name store)]))

  (vecs-info [_]
    (cl/normal-request (.-client store) :vecs-info [(.-db-name store)]))

  (vec-indexed? [_ vec-ref]
    (cl/normal-request (.-client store) :vec-indexed?
                       [(.-db-name store) vec-ref]))

  (search-vec [this query]
    (.search-vec this query {}))
  (search-vec [_ query opts]
    (cl/normal-request (.-client store) :search-vec
                       [(.-db-name store) query opts]))

  IAdmin
  (re-index [this opts]
    (cl/normal-request (.-client store) :vec-re-index
                       [(.-db-name store) opts])
    this))

(defn new-vector-index
  [^KVStore store opts]
  (cl/normal-request (.-client store) :new-vector-index
                     [(.-db-name store) opts])
  (->VectorIndex store))

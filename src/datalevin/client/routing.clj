;;
;; Copyright (c) Huahai Yang. All rights reserved.
;; The use and distribution terms for this software are covered by the
;; Eclipse Public License 2.0 (https://opensource.org/license/epl-2-0)
;; which can be found in the file LICENSE at the root of this distribution.
;; By using this software in any fashion, you are agreeing to be bound by
;; the terms of this license.
;; You must not remove this notice, or any other, from this software.
;;
;; HA endpoint affinity, retry clients, and command routing.
;; Loaded by datalevin.client to keep its JVM class and Var names.
(in-ns 'datalevin.client)

(alias 'client 'datalevin.client)

#_{:clj-kondo/ignore [:duplicate-require]}
(require
  '[clojure.string :as s]
  '[datalevin.client.ha :as ha]
  '[datalevin.client.request :as cr]
  '[datalevin.client.response :as response]
  '[datalevin.command :as cmd]
  '[datalevin.constants :as c]
  '[datalevin.native-value :as nv]
  '[datalevin.protocol :as p]
  '[datalevin.remote-cache :as read-cache]
  '[datalevin.util :refer [raise]])

(import
  '[datalevin.client Client ClientState IClientInternals]
  '[datalevin.prepared Request]
  '[java.util Collections Set]
  '[java.util.concurrent ConcurrentHashMap]
  '[java.util.concurrent.atomic AtomicReference])

(def ^:dynamic *ha-read-min-tx*
  "Minimum datalog tx a remote HA read must observe."
  nil)

(declare read-preferred-ha-endpoint
         set-preferred-ha-endpoint!
         clear-preferred-ha-endpoint!
         cached-retry-client
         retry-client-disconnected?
         evict-retry-client!)

(defn ^:no-doc retryable-ha-write-reject?
  "Internal retry API: true only for a server HA write rejection explicitly
  marked retryable. Other errors must retain their original failure semantics."
  [err-data]
  (ha/retryable-ha-write-reject? err-data))

(defn ^:no-doc disable-ha-write-retry!
  "Internal routing API: pin subsequent writes to the selected server session.
  Returns client; pair with `enable-ha-write-retry!` after transaction cleanup."
  [client]
  (when client
    (.put client/ha-retry-disabled-clients client true))
  client)

(defn ^:no-doc enable-ha-write-retry!
  "Internal routing API: allow HA write rerouting again. Returns client."
  [client]
  (when client
    (.remove client/ha-retry-disabled-clients client))
  client)

(defn- ha-write-retry-disabled?
  [client]
  (boolean
    (and client
         (.get client/ha-retry-disabled-clients client))))

(def ^:private raise-normal-request-error response/raise-request-error)

(defn- known-ha-db-endpoint-cache
  ^ConcurrentHashMap [client]
  (locking client/ha-known-db-endpoints
    (or (.get client/ha-known-db-endpoints client)
        (let [cache (ConcurrentHashMap.)]
          (.put client/ha-known-db-endpoints client cache)
          cache))))

(defn- preferred-ha-read-endpoint-cache
  ^ConcurrentHashMap [client]
  (.-read-endpoints (client/client-state client)))

(defn- known-ha-db-endpoints
  [client db-name]
  (when (and client (string? db-name))
    (when-let [^ConcurrentHashMap cache (.get client/ha-known-db-endpoints client)]
      (let [endpoints (->> (.get cache db-name)
                           (keep (fn [endpoint]
                                   (cond
                                     (string? endpoint) endpoint
                                     (map? endpoint) (:endpoint endpoint)
                                     :else nil)))
                           vec)]
        (when (seq endpoints)
          endpoints)))))

(defn- cache-known-ha-db-endpoints!
  [client db-name endpoints]
  (when (and client (string? db-name))
    (let [[merged _]
          (ha/collect-ha-retry-endpoints
            #{}
            (concat (or (known-ha-db-endpoints client db-name) [])
                    (or endpoints [])))]
      (if (seq merged)
        (.put (known-ha-db-endpoint-cache client) db-name (mapv :endpoint merged))
        (when-let [^ConcurrentHashMap cache (.get client/ha-known-db-endpoints client)]
          (.remove cache db-name)))))
  client)

(defn- read-preferred-ha-read-endpoint
  [client db-name]
  (when (and client (string? db-name))
    (when-let [^ConcurrentHashMap cache (preferred-ha-read-endpoint-cache client)]
      (let [endpoint (.get cache db-name)]
        (when (and (string? endpoint) (not (s/blank? endpoint)))
          endpoint)))))

(defn- set-preferred-ha-read-endpoint!
  [client db-name endpoint]
  (when (and client (string? db-name))
    (if (and (string? endpoint) (not (s/blank? endpoint)))
      (.put (preferred-ha-read-endpoint-cache client) db-name endpoint)
      (when-let [^ConcurrentHashMap cache
                 (preferred-ha-read-endpoint-cache client)]
        (.remove cache db-name))))
  client)

(defn- clear-preferred-ha-read-endpoint!
  [client db-name]
  (set-preferred-ha-read-endpoint! client db-name nil))

(defn- preferred-ha-read-endpoint
  [client db-name]
  (or (read-preferred-ha-read-endpoint client db-name)
      (read-preferred-ha-endpoint client)))

;; The sibling client tests exercise this policy directly.
#_{:clj-kondo/ignore [:unused-private-var]}
(def ^:private next-ha-write-retry-round-delay-ms
  ha/next-ha-write-retry-round-delay-ms)

(defn ^:no-doc sync-ha-routing!
  "Internal routing API: copy the preferred write endpoint from source-client
  to target-client, clearing stale routing when source has none. Returns target."
  [source-client target-client]
  (when (and source-client target-client)
    (if-let [endpoint (read-preferred-ha-endpoint source-client)]
      (set-preferred-ha-endpoint! target-client endpoint)
      (clear-preferred-ha-endpoint! target-client)))
  target-client)

(defn ^:no-doc active-ha-request-client
  "Internal routing API: return the live cached client for the preferred write
  endpoint, or client itself. Explicit transactions must use this owning session."
  [client]
  (if-let [endpoint (read-preferred-ha-endpoint client)]
    (if-let [retry-client (cached-retry-client client endpoint)]
      (if (retry-client-disconnected? retry-client)
        (do
          (evict-retry-client! client endpoint client/disconnect)
          client)
        retry-client)
      client)
    client))

(defn- client-routing-context
  [client]
  (when (instance? Client client)
    (merge
      {:username  (.-username ^Client client)
       :password  (.-password ^Client client)
       :pool-size (.-pool-size ^Client client)
       :time-out  (.-time-out ^Client client)
       :host      (.-host ^Client client)
       :port      (.-port ^Client client)
       :client    client
       :wire-options (client/pool-wire-options (client/get-pool client))}
      (client/client-ha-write-retry-settings client))))

(defn- ^:redef client-retry-context
  [client]
  (when-not (ha-write-retry-disabled? client)
    (client-routing-context client)))

(defn- read-preferred-ha-endpoint
  [client]
  (let [endpoint (when-let [state (client/client-state client)]
                   (.get ^AtomicReference (.-endpoint state)))]
    (when (and (string? endpoint) (not (s/blank? endpoint)))
      endpoint)))

(defn- set-preferred-ha-endpoint!
  [client endpoint]
  (when-let [state (client/client-state client)]
    (.set ^AtomicReference (.-endpoint state)
          (when (and (string? endpoint) (not (s/blank? endpoint))) endpoint))))

(defn ^:no-doc clear-preferred-ha-endpoint!
  "Internal routing API: forget a client's preferred write endpoint. Used when
  pinning an explicit transaction so a nested preference cannot change sessions."
  [client]
  (set-preferred-ha-endpoint! client nil))

(defn- preferred-ha-endpoint
  [client retry-context]
  (let [self-endpoint (ha/endpoint-key (:host retry-context) (:port retry-context))
        endpoint      (read-preferred-ha-endpoint client)]
    (when (and endpoint (not= endpoint self-endpoint))
      endpoint)))

(defn- new-client-for-endpoint
  [{:keys [username password pool-size time-out wire-options]
    :as   retry-context} host port]
  (let [client-id (client/authenticate host port username password time-out)
        pool      (client/new-connectionpool
                    host port client-id pool-size time-out
                    (or wire-options (p/client-wire-opts nil)))]
    (-> (client/->Client username password host port pool-size time-out
                  client-id pool)
        (client/inherit-native-readers! (:client retry-context))
        (client/inherit-index-options! (:client retry-context))
        (client/set-client-ha-write-retry-settings! time-out retry-context))))

(def ^:private request-db-type ha/request-db-type)

(defn- request-db-target
  [req]
  (when-let [db-type (request-db-type req)]
    (let [db-name (ha/request-db-name req)]
      (when (string? db-name)
        [db-name db-type]))))

(defn- retry-client-open-target-set
  ^Set [retry-client]
  (locking client/ha-retry-open-targets
    (or (.get client/ha-retry-open-targets retry-client)
        (let [targets (Collections/newSetFromMap (ConcurrentHashMap.))]
          (.put client/ha-retry-open-targets retry-client targets)
          targets))))

(defn- clear-retry-client-open-targets!
  [retry-client]
  (.remove client/ha-retry-open-targets retry-client))

(defn- ensure-retry-client-open!
  [retry-client req]
  (when (satisfies? client/IClient retry-client)
    (when-let [[db-name db-type :as target] (request-db-target req)]
      (let [targets (retry-client-open-target-set retry-client)]
        (when-not (.contains targets target)
          (try
            (client/open-database retry-client db-name db-type)
            (.add targets target)
            (catch Exception e
              (.remove targets target)
              (throw e)))))))
  retry-client)

(defn- check-retry-parent-open!
  [client]
  (when (and (instance? Client client)
             (some? (client/get-pool client))
             (client/disconnected? client))
    (raise "This client is closed"
           {:client-id          (client/get-id client)
            :error              :client/closed
            :termination-reason :client-disconnected})))

(defn- retry-client-cache
  ^ConcurrentHashMap [client]
  (locking client
    (check-retry-parent-open! client)
    (locking client/ha-retry-clients
      (or (.get client/ha-retry-clients client)
          (let [cache (ConcurrentHashMap.)]
            (.put client/ha-retry-clients client cache)
            cache)))))

(defn- cached-retry-client
  [client endpoint]
  (when-let [^ConcurrentHashMap cache (.get client/ha-retry-clients client)]
    (.get cache endpoint)))

(defn- retry-client-timeout-mismatch?
  [retry-client retry-context]
  (and (instance? Client retry-client)
       (let [expected-timeout-ms
             (long (or (:time-out retry-context)
                       c/default-connection-timeout))
             expected-retry-timeout-ms
             (long (or (:ha-write-retry-timeout-ms retry-context)
                       (ha/derived-default-ha-write-retry-timeout-ms
                         expected-timeout-ms)))
             settings (client/client-ha-write-retry-settings retry-client)]
         (or (not= expected-timeout-ms
                   (long (.-time-out ^Client retry-client)))
             (not= expected-retry-timeout-ms
                   (long (:ha-write-retry-timeout-ms settings)))))))

(defn- cache-retry-client!
  [client endpoint retry-client]
  ;; Authentication and opening may block. Only publication shares the parent's
  ;; disconnect monitor, and must recheck its terminal state under that lock.
  (locking client
    (let [^ConcurrentHashMap cache (retry-client-cache client)]
      (.put cache endpoint retry-client)))
  retry-client)

(defn- retry-client-disconnected?
  [retry-client]
  (and retry-client
       (satisfies? client/IClient retry-client)
       (client/disconnected? retry-client)))

(defn- safe-disconnect-retry-client!
  [retry-client disconnect-fn]
  (when retry-client
    (clear-retry-client-open-targets! retry-client)
    (try
      (if (instance? IClientInternals retry-client)
        (.disposeClient ^IClientInternals retry-client)
        ;; Alternate implementations supply their local destructor explicitly.
        (disconnect-fn retry-client))
      (catch Throwable _ nil))))

(defn- evict-retry-client!
  [client endpoint disconnect-fn]
  (when client
    (when-let [^ConcurrentHashMap cache (.get client/ha-retry-clients client)]
      (when-let [retry-client (.remove cache endpoint)]
        (safe-disconnect-retry-client! retry-client disconnect-fn)))))

(defn- disconnect-retry-clients!
  [client disconnect-fn]
  (when-let [cache (.remove client/ha-retry-clients client)]
    (doseq [retry-client (.values ^ConcurrentHashMap cache)]
      (safe-disconnect-retry-client! retry-client disconnect-fn))
    (.clear ^ConcurrentHashMap cache)))

(defn- prepare-retry-client
  [req retry-context host port disconnect-fn new-client-fn]
  (let [endpoint                   (ha/endpoint-key host port)
        base-client                (:client retry-context)
        state                      (when base-client
                                     (client/client-state base-client))
        ^ConcurrentHashMap pending (when state
                                     (.-creating ^ClientState state))]
    (cr/with-budget (cr/budget (or (:time-out retry-context)
                                   c/default-connection-timeout)
                               0 (when state (.-closed ^ClientState state)) req)
      (loop []
        (cr/check! :endpoint-creation)
        (let [[kind value observed-pool]
              (if base-client
                (locking base-client
                  (check-retry-parent-open! base-client)
                  (let [cached (cached-retry-client base-client endpoint)]
                    (cond
                      (and cached
                           (not (retry-client-timeout-mismatch?
                                  cached retry-context))
                           (not (retry-client-disconnected? cached)))
                      [:cached cached]
                      (.get pending endpoint) [:wait (.get pending endpoint)]
                      :else
                      (let [attempt (client/recovery-attempt base-client)]
                        (.put pending endpoint attempt)
                        [:owner attempt (when (satisfies? client/IClient base-client)
                                          (client/get-pool base-client))]))))
                [:owner (client/recovery-attempt nil) nil])]
          (case kind
            :cached
            {:client      (ensure-retry-client-open! value req)
             :cached?     true
             :endpoint    endpoint
             :base-client base-client}

            :wait
            (do
              (when-let [failure (client/wait-for-recovery! base-client value)]
                (throw failure))
              (recur))

            :owner
            (binding [cr/*transport-owners*
                      (cond-> cr/*transport-owners*
                        base-client (conj (:transport-owner value)))]
              (let [candidate (volatile! nil)
                    failure   (volatile! nil)
                    result    (volatile! nil)]
                (try
                  (when base-client
                    (evict-retry-client! base-client endpoint disconnect-fn))
                  (let [created (new-client-fn retry-context host port)]
                    (vreset! candidate created)
                    (cr/check! :endpoint-opening)
                    (when base-client (check-retry-parent-open! base-client))
                    (ensure-retry-client-open! created req)
                    (cr/check! :endpoint-publication)
                    (when base-client
                      (locking base-client
                        (check-retry-parent-open! base-client)
                        (cr/check! :endpoint-publication)
                        (when-not (and
                                    (identical?
                                      observed-pool
                                      (when (satisfies? client/IClient base-client)
                                        (client/get-pool base-client)))
                                    (identical? value (.get pending endpoint)))
                          (raise "Recovery was superseded"
                                 {:error :client/stale-recovery}))
                        (cache-retry-client! base-client endpoint created)
                        (when-let [^Set resources
                                   (get-in value [:transport-owner :resources])]
                          (.clear resources))))
                    (vreset! candidate nil)
                    {:client   created  :cached?     (some? base-client)
                     :endpoint endpoint :base-client base-client})
                  (catch Throwable t
                    (vreset! failure t)
                    (vreset! result (client/recovery-result t))
                    (throw t))
                  (finally
                    (try
                      (when-let [created @candidate]
                        (clear-retry-client-open-targets! created)
                        (let [dispose!
                              #(if (instance? IClientInternals created)
                                 (.disposeClient ^IClientInternals created)
                                 (disconnect-fn created))]
                          (if-let [t @failure]
                            (cr/cleanup-after-failure! t dispose!)
                            (dispose!))))
                      (finally
                        (client/finish-recovery-transports! value @failure)
                        (when base-client
                          (locking base-client
                            (.remove pending endpoint value)
                            (deliver (:result value) @result)
                            (.notifyAll ^Object base-client)))))))))))))))

(defn- attempt-ha-endpoint-request
  [req retry-context host port request-fn disconnect-fn new-client-fn]
  (try
    (let [{:keys [client cached? endpoint base-client]}
          (prepare-retry-client
            req retry-context host port disconnect-fn new-client-fn)]
      (try
        (let [{:keys [type message result err-data] :as response}
              (request-fn client req)]
          (cr/response! req response)
          (if (= type :error-response)
            {:kind     :error
             :message  message
             :err-data err-data}
            {:kind   :success
             ;; Copy-out transaction metadata lives outside :result. Decode
             ;; it before the retry API discards the response envelope.
             :result (if (#{:tx-data :tx-data+db-info :tx-data-ack
                            :tx-data-prepared} (:type req))
                       (response/decode-tx-response response)
                       result)}))
        (catch Exception e
          (cr/failed-exchange! req)
          (when cached?
            (evict-retry-client! base-client endpoint disconnect-fn))
          ;; Once request-fn has started, a lost reply can hide a commit. Only
          ;; reads and writes with supported deduplication may visit another
          ;; endpoint. Failures while preparing the client remain safe to retry.
          (client/reject-unsafe-transport-replay! req endpoint e)
          (throw e))
        (finally
          (when-not cached?
            (safe-disconnect-retry-client! client disconnect-fn)))))
    (catch Exception e
      (cr/rethrow-interrupted! e)
      (when (or (nv/decoding-error? e) (ha/write-indeterminate? e)) (throw e))
      {:kind      :exception
       :exception e})))

(defn- retry-ha-write-request*
  ([req message err-data retry-context request-fn disconnect-fn new-client-fn]
   (retry-ha-write-request* req message err-data retry-context request-fn
                           disconnect-fn new-client-fn (constantly nil)))
  ([req message err-data retry-context request-fn disconnect-fn new-client-fn
    on-success-endpoint!]
   (ha/retry-request
     req message err-data retry-context check-retry-parent-open!
     (fn [attempt-context host port]
       (attempt-ha-endpoint-request req attempt-context host port
                                    request-fn disconnect-fn new-client-fn))
     on-success-endpoint!)))

(defn- ^:redef try-preferred-ha-write-request*
  [client req retry-context request-fn disconnect-fn new-client-fn retry-fn]
  (when-let [endpoint (preferred-ha-endpoint client retry-context)]
    (if-let [{:keys [host port]} (ha/parse-ha-endpoint endpoint)]
      (let [outcome (attempt-ha-endpoint-request
                      req retry-context host port
                      request-fn disconnect-fn new-client-fn)]
        (case (:kind outcome)
          :success
          (do
            (set-preferred-ha-endpoint! client endpoint)
            {:handled? true
             :result (:result outcome)})

          :error
          (if (retryable-ha-write-reject? (:err-data outcome))
            {:handled? true
             :result (retry-fn client req
                               (:message outcome)
                               (update (:err-data outcome)
                                       :ha-retry-endpoints
                                       ha/append-ha-retry-endpoint
                                       endpoint))}
            (raise-normal-request-error
              req (:message outcome) (:err-data outcome) nil))

          :exception
          (do
            (clear-preferred-ha-endpoint! client)
            {:handled? false})))
      (do
        (clear-preferred-ha-endpoint! client)
        {:handled? false}))))

(defn ^:no-doc ^:redef retry-ha-write-request
  "Internal retry API: handle a failed write using the client's HA settings.
  Returns the successful result and remembers its endpoint. Raises a normal
  request error if the rejection is not retryable, retries are disabled, or the
  deadline expires. An ambiguous unprotected write raises :ha/write-indeterminate.
  Optional request-fn takes [client request] and returns a wire
  response; remote stores supply it to replay copy-in payloads. Transaction
  results are decoded with their database and schema metadata before returning."
  ([client req message err-data]
   (retry-ha-write-request client req message err-data client/request))
  ([client req message err-data request-fn]
   (if-let [retry-context (and (retryable-ha-write-reject? err-data)
                              (client-retry-context client))]
     (#'retry-ha-write-request*
      req message err-data retry-context request-fn client/disconnect
      #'new-client-for-endpoint
      #(#'set-preferred-ha-endpoint! client %))
     (raise-normal-request-error req message err-data nil))))

(defn ^:no-doc retry-ha-transport-failure
  "Internal retry API for replay-safe remote writes after a transport failure.
  The caller must establish replay safety (for example, a client operation ID).
  request-fn takes [client request] and returns a wire response. Starts with known
  endpoints other than the failed client's endpoint, returning a command-complete
  response with transaction metadata, or nil when no retry is available. Native
  decoding errors, indeterminate writes, and exhausted retries propagate."
  [client req request-fn known-endpoints throwable]
  (when (or (nv/decoding-error? throwable) (ha/write-indeterminate? throwable))
    (throw throwable))
  (when-let [retry-context (client-retry-context client)]
    (let [self-endpoint   (ha/endpoint-key (:host retry-context)
                                        (:port retry-context))
          retry-endpoints (->> known-endpoints
                               (remove #(= self-endpoint %))
                               vec)]
      (when (seq retry-endpoints)
        (let [retry-result
              (#'retry-ha-write-request*
                req
                (or (ex-message throwable)
                    "HA write target became unavailable")
                {:error              :ha/write-rejected
                 :reason             :endpoint-unreachable
                 :retryable?         true
                 :ha-retry-endpoints retry-endpoints}
                retry-context request-fn client/disconnect #'new-client-for-endpoint
                #(#'set-preferred-ha-endpoint! client %))]
          (cond-> {:type :command-complete :result retry-result}
            (map? retry-result)
            (merge (select-keys retry-result [:db-info :new-attributes]))))))))

(defn- request-ha-open-impl
  "Internal retry API: send a transaction-open request, trying the preferred HA
  endpoint first and retrying eligible write rejections. Returns the result and
  records the winning endpoint. The caller must then pin the transaction to
  `active-ha-request-client` before sending transaction data or control messages."
  [client req]
  (if-let [retry-context (client-retry-context client)]
    (let [preferred-attempt
          (try-preferred-ha-write-request*
           client req retry-context client/request client/disconnect
           #'new-client-for-endpoint #'retry-ha-write-request)]
      (if (:handled? preferred-attempt)
        (:result preferred-attempt)
        (let [{:keys [type message result err-data]} (client/request client req)]
          (if (= type :error-response)
            (retry-ha-write-request client req message err-data)
            (do
              (clear-preferred-ha-endpoint! client)
              result)))))
    (let [{:keys [type message result err-data]} (client/request client req)]
      (if (= type :error-response)
        (raise-normal-request-error req message err-data nil)
        result))))

(defn ^:no-doc request-ha-open
  "Open an explicit transaction using one deadline through HA routing and
  recovery. The caller then pins data and control operations to the selected
  session using active-ha-request-client."
  [client req]
  (client/call-with-request client req #(request-ha-open-impl client req)))

(defn- try-preferred-ha-read-request*
  [client req routing-context request-fn disconnect-fn new-client-fn]
  (when (and routing-context
             (ha/request-db-name req))
    (when-let [db-name (ha/request-db-name req)]
      (when-let [endpoint (preferred-ha-read-endpoint client db-name)]
        (let [self-endpoint (ha/endpoint-key (:host routing-context)
                                          (:port routing-context))]
          (if (= endpoint self-endpoint)
            {:handled? false}
            (if-let [{:keys [host port]} (ha/parse-ha-endpoint endpoint)]
              (let [outcome (attempt-ha-endpoint-request
                              req routing-context host port
                              request-fn disconnect-fn new-client-fn)]
                (case (:kind outcome)
                  :success
                  {:handled? true
                   :result (:result outcome)}

                  :error
                  (if (ha/retryable-ha-read-reject? (:err-data outcome))
                    (do
                      (clear-preferred-ha-read-endpoint! client db-name)
                      {:handled? false})
                    (raise-normal-request-error
                      req (:message outcome) (:err-data outcome)
                      {:ha-pinned-endpoint endpoint}))

                  :exception
                  (do
                    (clear-preferred-ha-read-endpoint! client db-name)
                    {:handled? false})))
              (do
                (clear-preferred-ha-read-endpoint! client db-name)
                {:handled? false}))))))))

(defn- retry-ha-read-request*
  [client req message routing-context known-endpoints
   request-fn disconnect-fn new-client-fn]
  (when-let [db-name (ha/request-db-name req)]
    (let [self-endpoint (ha/endpoint-key (:host routing-context)
                                      (:port routing-context))
          retry-endpoints (->> (or known-endpoints
                                   (known-ha-db-endpoints client db-name))
                               (remove #(= self-endpoint %))
                               vec)]
      (when (seq retry-endpoints)
        (retry-ha-write-request*
          req
          message
          {:ha-retry-endpoints retry-endpoints}
          routing-context
          request-fn
          disconnect-fn
          new-client-fn
          #(set-preferred-ha-read-endpoint! client db-name %))))))

(defn- retry-ha-read-request
  [client req message known-endpoints]
  (when-let [routing-context (client-routing-context client)]
    (retry-ha-read-request*
      client
      req
      message
      routing-context
      known-endpoints
      client/request
      client/disconnect
      new-client-for-endpoint)))

(defn- retry-ha-read-reject
  [client req message err-data]
  (when-let [db-name (ha/request-db-name req)]
    (when-let [routing-context (client-routing-context client)]
      (retry-ha-write-request*
        req
        message
        err-data
        routing-context
        client/request
        client/disconnect
        new-client-for-endpoint
        #(set-preferred-ha-read-endpoint! client db-name %)))))

(defn- normal-request-impl
  "Send request to server and returns results. Does not use the
  copy-in protocol. `call` is a keyword, `args` is a vector,
  `writing?` is a boolean indicating if write-txn should be used"
  ([client call args]
   (normal-request-impl client call args false))
  ([client call args writing?]
   (normal-request-impl client call args writing? nil))
  ([client call args writing? ^Request prepared-request]
   (let [write-route?       (or writing? (cmd/ha-write? call))
         read-route?        (and (not writing?) (cmd/read-only? call))
         read-min-tx        (when (and read-route?
                                       (integer? *ha-read-min-tx*))
                              (long *ha-read-min-tx*))
         req                (cond-> {:type call
                                     :args args
                                     :writing? writing?}
                              prepared-request
                              (with-meta (.-metadata prepared-request))
                              read-min-tx
                              (assoc :ha-read-min-tx read-min-tx))
         db-name            (ha/request-db-name req)
         read-routing-context
         (when (and read-route? db-name
                    (preferred-ha-read-endpoint client db-name))
           (client-routing-context client))
         routing-context    (and write-route? (client-routing-context client))
         retry-context      (and write-route? (client-retry-context client))
         preferred-endpoint (and write-route?
                                 (not retry-context)
                                 (read-preferred-ha-endpoint client))
         preferred-read-attempt
         (when read-route?
           (try-preferred-ha-read-request*
             client
             req
             read-routing-context
             client/request
             client/disconnect
             new-client-for-endpoint))
         preferred-attempt  (when retry-context
                              (try-preferred-ha-write-request*
                                client
                                req
                                retry-context
                                client/request
                                client/disconnect
                                new-client-for-endpoint
                                retry-ha-write-request))]
     (cond
       (:handled? preferred-read-attempt)
       (:result preferred-read-attempt)

       (:handled? preferred-attempt)
       (:result preferred-attempt)

       (and preferred-endpoint routing-context)
       (let [{:keys [host port]} (ha/parse-ha-endpoint preferred-endpoint)
             outcome             (and host port
                                      (attempt-ha-endpoint-request
                                        req
                                        routing-context
                                        host
                                        port
                                        client/request
                                        client/disconnect
                                        new-client-for-endpoint))]
         (case (:kind outcome)
           :success
           (:result outcome)

           :error
           (raise-normal-request-error
             req
             (:message outcome)
             (:err-data outcome)
             {:ha-pinned-endpoint preferred-endpoint})

           :exception
           (raise-normal-request-error
             req
             (or (some-> outcome :exception ex-message)
                 "Pinned HA request failed")
             {:error    :ha/pinned-request-failed
              :endpoint preferred-endpoint}
             nil)

           (let [{:keys [type message result err-data]} (client/request client req)]
             (if (= type :error-response)
               (raise-normal-request-error req message err-data nil)
               result))))

       :else
       (try
         (let [{:keys [type message result err-data]} (client/request client req)]
           (if (= type :error-response)
             (cond
               (and write-route?
                    (retryable-ha-write-reject? err-data))
               (do
                 (cache-known-ha-db-endpoints! client db-name
                                               (:ha-retry-endpoints err-data))
                 (retry-ha-write-request client req message err-data))

               (and read-route?
                    (ha/retryable-ha-read-reject? err-data))
               (do
                 (cache-known-ha-db-endpoints! client db-name
                                               (:ha-retry-endpoints err-data))
                 (or (retry-ha-read-reject client req message err-data)
                     (raise-normal-request-error req message err-data nil)))

               :else
               (raise-normal-request-error req message err-data nil))
             (do
               (when retry-context
                 (clear-preferred-ha-endpoint! client))
               result)))
         (catch Exception e
           (cr/rethrow-interrupted! e)
           (if (or (not read-route?) (nv/decoding-error? e))
             (throw e)
             (or (retry-ha-read-request
                   client
                   req
                   (or (ex-message e)
                       "HA read target became unavailable")
                   (when db-name (known-ha-db-endpoints client db-name)))
                 (throw e)))))))))

(defn- normal-request*
  ([client call args] (normal-request* client call args false))
  ([client call args writing?] (normal-request* client call args writing? nil))
  ([client call args writing? prepared-request]
   (client/with-request client {:type call :args args :writing? writing?}
     (cr/check! :request)
     (let [cache   (when (and
                           (not writing?)
                           (read-cache/cacheable-call? call args)
                           ;; Receiver bindings can change without storage
                           ;; commit.
                           (not (client/native-reader-bound? client (first args))))
                     (client/request-read-cache client (first args)))
           execute #(normal-request-impl client call args writing?
                                         prepared-request)]
       (if (and cache (not (client/disconnected? client)))
         (read-cache/read-result
           cache [call args] c/*remote-db-last-modified-check-interval-ms*
           #(normal-request-impl client :kv-read-cache-token [(first args)]
                                 false)
           execute)
         (execute))))))

(defn ^:no-doc normal-prepared-request
  "Use normal routing and replay rules with connection-local preparation."
  [client call ^Request prepared-request value writing?]
  (normal-request* client call (assoc (.-args prepared-request) 2 value)
                   writing? prepared-request))

(defn ^:no-doc normal-request
  "Send a command, routing mutations by command properties. `writing?` only
  selects an existing transaction on the server; it is preserved on the wire.
  Mutations are retried on explicit retryable HA or server-busy rejection,
  never as transport-failed reads."
  ([client call args]
   (normal-request client call args false))
  ([client call args writing?]
   (let [result (normal-request* client call args writing?)]
     (client/remember-index-options! client call args)
     result)))

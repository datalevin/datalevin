;;
;; Copyright (c) Huahai Yang. All rights reserved.
;; The use and distribution terms for this software are covered by the
;; Eclipse Public License 2.0 (https://opensource.org/license/epl-2-0)
;; which can be found in the file LICENSE at the root of this distribution.
;; By using this software in any fashion, you are agreeing to be bound by
;; the terms of this license.
;; You must not remove this notice, or any other, from this software.
;;
(ns ^:no-doc datalevin.client.routing
  "Route commands and transaction opens across HA endpoints."
  (:require
   [datalevin.client.ha :as ha]
   [datalevin.client.request :as cr]
   [datalevin.client.response :as response]
   [datalevin.client.session :as session]
   [datalevin.command :as cmd]
   [datalevin.constants :as c]
   [datalevin.native-value :as nv]
   [datalevin.prepared]
   [datalevin.util :refer [raise]])
  (:import
   [datalevin.prepared Request]
   [java.util Collections Set WeakHashMap]
   [java.util.concurrent ConcurrentHashMap]))

(defonce ^java.util.Map ha-retry-clients
  (Collections/synchronizedMap (WeakHashMap.)))

(defonce ^java.util.Map ha-known-db-endpoints
  (Collections/synchronizedMap (WeakHashMap.)))

(defonce ^java.util.Map ha-retry-open-targets
  (Collections/synchronizedMap (WeakHashMap.)))

(defn- known-ha-db-endpoint-cache
  ^ConcurrentHashMap [client]
  (locking ha-known-db-endpoints
    (or (.get ha-known-db-endpoints client)
        (let [cache (ConcurrentHashMap.)]
          (.put ha-known-db-endpoints client cache)
          cache))))

(defn known-ha-db-endpoints
  [client db-name]
  (when (and client
             (string? db-name))
    (when-let [^ConcurrentHashMap cache (.get ha-known-db-endpoints client)]
      (let [endpoints (->> (.get cache db-name)
                           (keep (fn [endpoint]
                                   (cond
                                     (string? endpoint) endpoint
                                     (map? endpoint) (:endpoint endpoint)
                                     :else nil)))
                           vec)]
        (when (seq endpoints)
          endpoints)))))

(defn cache-known-ha-db-endpoints!
  [client db-name endpoints]
  (when (and client
             (string? db-name))
    (let [[merged _]
          (ha/collect-ha-retry-endpoints
            #{}
            (concat (or (known-ha-db-endpoints client db-name) [])
                    (or endpoints [])))]
      (if (seq merged)
        (.put (known-ha-db-endpoint-cache client) db-name
              (mapv :endpoint merged))
        (when-let [^ConcurrentHashMap cache (.get ha-known-db-endpoints client)]
          (.remove cache db-name)))))
  client)

(defn- request-db-target
  [req]
  (when-let [db-type (ha/request-db-type req)]
    (let [db-name (ha/request-db-name req)]
      (when (string? db-name)
        [db-name db-type]))))

(defn- retry-client-open-target-set
  ^Set [retry-client]
  (locking ha-retry-open-targets
    (or (.get ha-retry-open-targets retry-client)
        (let [targets (Collections/newSetFromMap (ConcurrentHashMap.))]
          (.put ha-retry-open-targets retry-client targets)
          targets))))

(defn- clear-retry-client-open-targets!
  [retry-client]
  (.remove ha-retry-open-targets retry-client))

(defn- ensure-retry-client-open!
  [retry-client req client? open-database]
  (when (client? retry-client)
    (when-let [[db-name db-type :as target] (request-db-target req)]
      (let [targets (retry-client-open-target-set retry-client)]
        (when-not (.contains targets target)
          (try
            (open-database retry-client db-name db-type)
            (.add targets target)
            (catch Exception e
              (.remove targets target)
              (throw e)))))))
  retry-client)

(defn retry-client-cache
  ^ConcurrentHashMap [client check-retry-parent-open!]
  (locking client
    (check-retry-parent-open! client)
    (locking ha-retry-clients
      (or (.get ha-retry-clients client)
          (let [cache (ConcurrentHashMap.)]
            (.put ha-retry-clients client cache)
            cache)))))

(defn cached-retry-client
  [client endpoint]
  (when-let [^ConcurrentHashMap cache (.get ha-retry-clients client)]
    (.get cache endpoint)))

(defn cache-retry-client!
  [client endpoint retry-client check-retry-parent-open!]
  ;; Authentication and opening may block. Only publication shares the parent's
  ;; disconnect monitor, and must recheck its terminal state under that lock.
  (locking client
    (let [^ConcurrentHashMap cache
          (retry-client-cache client check-retry-parent-open!)]
      (.put cache endpoint retry-client)))
  retry-client)

(defn- safe-disconnect-retry-client!
  [retry-client disconnect-fn dispose-client!]
  (when retry-client
    (clear-retry-client-open-targets! retry-client)
    (try
      (dispose-client! retry-client disconnect-fn)
      (catch Throwable _ nil))))

(defn evict-retry-client!
  [client endpoint disconnect-fn dispose-client!]
  (when client
    (when-let [^ConcurrentHashMap cache (.get ha-retry-clients client)]
      (when-let [retry-client (.remove cache endpoint)]
        (safe-disconnect-retry-client! retry-client disconnect-fn
                                       dispose-client!)))))

(defn disconnect-retry-clients!
  [client disconnect-fn dispose-client!]
  (when-let [cache (.remove ha-retry-clients client)]
    (doseq [retry-client (.values ^ConcurrentHashMap cache)]
      (safe-disconnect-retry-client! retry-client disconnect-fn
                                     dispose-client!))
    (.clear ^ConcurrentHashMap cache)))

(defn prepare-retry-client
  [req retry-context host port disconnect-fn new-client-fn
   {:keys [check-retry-parent-open! recovery-state client? get-pool
           open-database retry-client-timeout-mismatch?
           retry-client-disconnected?
           dispose-client!]}]
  (let [endpoint    (ha/endpoint-key host port)
        base-client (:client retry-context)
        [closed ^ConcurrentHashMap pending]
        (when base-client (recovery-state base-client))]
    (cr/with-budget (cr/budget (or (:time-out retry-context)
                                   c/default-connection-timeout)
                               0 closed req)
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
                      (let [attempt (session/recovery-attempt
                                      base-client closed)]
                        (.put pending endpoint attempt)
                        [:owner attempt (when (client? base-client)
                                          (get-pool base-client))]))))
                [:owner (session/recovery-attempt nil nil) nil])]
          (case kind
            :cached
            {:client      (ensure-retry-client-open! value req client?
                                                     open-database)
             :cached?     true
             :endpoint    endpoint
             :base-client base-client}

            :wait
            (do
              (when-let [failure (session/wait-for-recovery! base-client value)]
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
                    (evict-retry-client! base-client endpoint disconnect-fn
                                         dispose-client!))
                  (let [created (new-client-fn retry-context host port)]
                    (vreset! candidate created)
                    (cr/check! :endpoint-opening)
                    (when base-client (check-retry-parent-open! base-client))
                    (ensure-retry-client-open! created req client?
                                               open-database)
                    (cr/check! :endpoint-publication)
                    (when base-client
                      (locking base-client
                        (check-retry-parent-open! base-client)
                        (cr/check! :endpoint-publication)
                        (when-not (and
                                    (identical?
                                      observed-pool
                                      (when (client? base-client)
                                        (get-pool base-client)))
                                    (identical? value (.get pending endpoint)))
                          (raise "Recovery was superseded"
                                 {:error :client/stale-recovery}))
                        (cache-retry-client! base-client endpoint created
                                             check-retry-parent-open!)
                        (when-let [^Set resources
                                   (get-in value [:transport-owner :resources])]
                          (.clear resources))))
                    (vreset! candidate nil)
                    {:client   created  :cached?     (some? base-client)
                     :endpoint endpoint :base-client base-client})
                  (catch Throwable t
                    (vreset! failure t)
                    (vreset! result (session/recovery-result t))
                    (throw t))
                  (finally
                    (try
                      (when-let [created @candidate]
                        (clear-retry-client-open-targets! created)
                        (let [dispose! #(dispose-client! created disconnect-fn)]
                          (if-let [t @failure]
                            (cr/cleanup-after-failure! t dispose!)
                            (dispose!))))
                      (finally
                        (session/finish-recovery-transports! value @failure)
                        (when base-client
                          (locking base-client
                            (.remove pending endpoint value)
                            (deliver (:result value) @result)
                            (.notifyAll ^Object base-client)))))))))))))))

(defn attempt-ha-endpoint-request
  [req retry-context host port request-fn disconnect-fn new-client-fn
   {:keys [dispose-client!] :as ops}]
  (try
    (let [{:keys [client cached? endpoint base-client]}
          (prepare-retry-client
            req retry-context host port disconnect-fn new-client-fn ops)]
      (try
        (let [{:keys [type message err-data] :as response}
              (request-fn client req)]
          (cr/response! req response)
          (if (= type :error-response)
            {:kind     :error
             :message  message
             :err-data err-data}
            {:kind   :success
             :result (response/request-result req response)}))
        (catch Exception e
          (cr/failed-exchange! req)
          (when cached?
            (evict-retry-client! base-client endpoint disconnect-fn
                                 dispose-client!))
          ;; Once request-fn has started, a lost reply can hide a commit. Only
          ;; reads and writes with supported deduplication may visit another
          ;; endpoint. Failures while preparing the client remain safe to retry.
          (ha/reject-unsafe-transport-replay! req endpoint e)
          (throw e))
        (finally
          (when-not cached?
            (safe-disconnect-retry-client! client disconnect-fn
                                           dispose-client!)))))
    (catch Exception e
      (cr/rethrow-interrupted! e)
      (when (or (nv/decoding-error? e) (ha/write-indeterminate? e)) (throw e))
      {:kind      :exception
       :exception e})))

(defn other-endpoints [{:keys [host port]} endpoints]
  (let [self (ha/endpoint-key host port)]
    (filterv #(not= self %) endpoints)))

(defn retry-transport-failure
  "Retry on other known endpoints and preserve transaction reply metadata."
  [context endpoints throwable retry!]
  (let [targets (other-endpoints context endpoints)]
    (when (seq targets)
      (let [result (retry! (or (ex-message throwable)
                               "HA write target became unavailable")
                           {:error              :ha/write-rejected
                            :reason             :endpoint-unreachable
                            :retryable?         true
                            :ha-retry-endpoints targets})]
        (cond-> {:type :command-complete :result result}
          (map? result)
          (merge (select-keys result [:db-info :new-attributes])))))))

(defn try-preferred-write
  [client req retry-context request-fn disconnect-fn new-client-fn retry-fn
   preferred-ha-endpoint attempt-ha-endpoint-request
   set-preferred-ha-endpoint! clear-preferred-ha-endpoint!]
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
          (if (ha/retryable-ha-write-reject? (:err-data outcome))
            {:handled? true
             :result (retry-fn client req
                               (:message outcome)
                               (update (:err-data outcome)
                                       :ha-retry-endpoints
                                       ha/append-ha-retry-endpoint
                                       endpoint))}
            (response/raise-request-error
              req (:message outcome) (:err-data outcome) nil))

          :exception
          (do
            (clear-preferred-ha-endpoint! client)
            {:handled? false})))
      (do
        (clear-preferred-ha-endpoint! client)
        {:handled? false}))))

(defn try-preferred-read
  [client req routing-context request-fn disconnect-fn new-client-fn
   preferred-ha-read-endpoint attempt-ha-endpoint-request
   clear-preferred-ha-read-endpoint!]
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
                    (response/raise-request-error
                      req (:message outcome) (:err-data outcome)
                      {:ha-pinned-endpoint endpoint}))

                  :exception
                  (do
                    (clear-preferred-ha-read-endpoint! client db-name)
                    {:handled? false})))
              (do
                (clear-preferred-ha-read-endpoint! client db-name)
                {:handled? false}))))))))

(defn open-transaction
  "Internal retry API: send a transaction-open request, trying the preferred HA
  endpoint first and retrying eligible write rejections. Returns the result and
  records the winning endpoint. The caller must then pin the transaction to
  `active-ha-request-client` before sending transaction data or control
  messages."
  [client req {:keys [client-retry-context try-preferred-ha-write-request*
                      request disconnect new-client-for-endpoint
                      retry-ha-write-request clear-preferred-ha-endpoint!]}]
  (if-let [retry-context (client-retry-context client)]
    (let [preferred-attempt
          (try-preferred-ha-write-request*
           client req retry-context request disconnect
           new-client-for-endpoint retry-ha-write-request)]
      (if (:handled? preferred-attempt)
        (:result preferred-attempt)
        (let [{:keys [type message result err-data]} (request client req)]
          (if (= type :error-response)
            (retry-ha-write-request client req message err-data)
            (do
              (clear-preferred-ha-endpoint! client)
              result)))))
    (let [{:keys [type message result err-data]} (request client req)]
      (if (= type :error-response)
        (response/raise-request-error req message err-data nil)
        result))))

(defn normal-request
  "Route a command through the preferred, pinned, or ordinary endpoint."
  [client call args writing? ^Request prepared-request minimum-read-tx
   {:keys [request disconnect client-routing-context client-retry-context
           preferred-ha-read-endpoint read-preferred-ha-endpoint
           clear-preferred-ha-endpoint! try-preferred-ha-read-request*
           try-preferred-ha-write-request* new-client-for-endpoint
           attempt-ha-endpoint-request cache-known-ha-db-endpoints!
           known-ha-db-endpoints retry-ha-write-request retry-ha-read-reject
           retry-ha-read-request]}]
  (let [write-route?       (or writing? (cmd/ha-write? call))
        read-route?        (and (not writing?)
                                (cmd/read-only? call))
        read-min-tx        (when (and read-route?
                                      (integer? minimum-read-tx))
                             (long minimum-read-tx))
        req                (cond-> {:type call
                                    :args args
                                    :writing? writing?}
                             prepared-request
                             (with-meta (.-metadata prepared-request))
                             read-min-tx
                             (assoc :ha-read-min-tx read-min-tx))
        db-name            (ha/request-db-name req)
        read-routing-context
        (when (and read-route?
                   db-name
                   (preferred-ha-read-endpoint client db-name))
          (client-routing-context client))
        routing-context    (and write-route?
                                (client-routing-context client))
        retry-context      (and write-route?
                                (client-retry-context client))
        preferred-endpoint (and write-route?
                                (not retry-context)
                                (read-preferred-ha-endpoint client))
        preferred-read-attempt
        (when read-route?
          (try-preferred-ha-read-request*
            client
            req
            read-routing-context
            request
            disconnect
            new-client-for-endpoint))
        preferred-attempt  (when retry-context
                             (try-preferred-ha-write-request*
                               client
                               req
                               retry-context
                               request
                               disconnect
                               new-client-for-endpoint
                               retry-ha-write-request))]
    (cond
      (:handled? preferred-read-attempt)
      (:result preferred-read-attempt)

      (:handled? preferred-attempt)
      (:result preferred-attempt)

      (and preferred-endpoint
           routing-context)
      (let [{:keys [host port]} (ha/parse-ha-endpoint preferred-endpoint)
            outcome             (and host
                                     port
                                     (attempt-ha-endpoint-request
                                       req
                                       routing-context
                                       host
                                       port
                                       request
                                       disconnect
                                       new-client-for-endpoint))]
        (case (:kind outcome)
          :success
          (:result outcome)

          :error
          (response/raise-request-error
            req
            (:message outcome)
            (:err-data outcome)
            {:ha-pinned-endpoint preferred-endpoint})

          :exception
          (response/raise-request-error
            req
            (or (some-> outcome :exception ex-message)
                "Pinned HA request failed")
            {:error    :ha/pinned-request-failed
             :endpoint preferred-endpoint}
            nil)

          (let [{:keys [type message result err-data]} (request client req)]
            (if (= type :error-response)
              (response/raise-request-error req message err-data nil)
              result))))

      :else
      (try
        (let [{:keys [type message result err-data]} (request client req)]
          (if (= type :error-response)
            (cond
              (and write-route?
                   (ha/retryable-ha-write-reject? err-data))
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
                    (response/raise-request-error req message err-data nil)))

              :else
              (response/raise-request-error req message err-data nil))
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
                (throw e))))))))

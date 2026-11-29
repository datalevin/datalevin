;;
;; Copyright (c) Huahai Yang. All rights reserved.
;; The use and distribution terms for this software are covered by the
;; Eclipse Public License 2.0 (https://opensource.org/license/epl-2-0)
;; which can be found in the file LICENSE at the root of this distribution.
;; By using this software in any fashion, you are agreeing to be bound by
;; the terms of this license.
;; You must not remove this notice, or any other, from this software.
;;
;; Client session state, request exchange, and recovery.
;; Loaded by datalevin.client to keep its JVM class and Var names.
(in-ns 'datalevin.client)

(alias 'client 'datalevin.client)

#_{:clj-kondo/ignore [:duplicate-require]}
(require
  '[datalevin.client.copy :as file-copy]
  '[datalevin.client.ha :as ha]
  '[datalevin.client.request :as cr]
  '[datalevin.client.transport :as transport]
  '[datalevin.command :as cmd]
  '[datalevin.constants :as c]
  '[datalevin.native-value :as nv]
  '[datalevin.remote-cache :as read-cache]
  '[datalevin.util :refer [raise]])

(import
  '[datalevin.client ConnectionPool ConnectionSlot]
  '[java.nio.channels SocketChannel]
  '[java.util Collections Set UUID WeakHashMap]
  '[java.util.concurrent ConcurrentHashMap]
  '[java.util.concurrent.atomic AtomicBoolean AtomicInteger AtomicReference]
  '[java.util.concurrent.locks ReentrantLock])

(deftype ^:no-doc ClientState [^AtomicReference readers
                               ^AtomicReference read-caches
                               ^AtomicReference read-cache-options
                               ^AtomicReference admin-support
                               ^ConcurrentHashMap read-endpoints
                               ^AtomicReference endpoint
                               ^AtomicBoolean closed
                               ^AtomicReference renewal
                               ^ConcurrentHashMap creating
                               ^AtomicReference retry-settings])

(definterface IClientInternals
  (^datalevin.client.ClientState clientState [])
  (renewSession [observed-pool deadline-ns])
  (publishSession [observed-pool attempt client-id replacement])
  (disposeClient [])
  (requestBound [req]))

;; These weak registries support reset-client-state! and alternate IClient
;; implementations. A Client reads its own state without consulting either.
(defonce ^:private ^java.util.Map client-state-refs
  (Collections/synchronizedMap (WeakHashMap.)))

(defonce ^:private ^java.util.Map fallback-client-states
  (Collections/synchronizedMap (WeakHashMap.)))

(defn- new-client-state
  []
  (let [state (ClientState. (AtomicReference.) (AtomicReference.)
                            (AtomicReference.) (AtomicReference.)
                            (ConcurrentHashMap.) (AtomicReference.)
                            (AtomicBoolean. false) (AtomicReference.)
                            (ConcurrentHashMap.) (AtomicReference.))]
    (.put client-state-refs state true)
    state))

(defn- client-state
  ^ClientState [client]
  (when client
    (if (instance? IClientInternals client)
      (.clientState ^IClientInternals client)
      (locking fallback-client-states
        (or (.get fallback-client-states client)
            (let [state (new-client-state)]
              (.put fallback-client-states client state)
              state))))))

(defn- recovery-attempt [client]
  {:result (promise)
   :transport-owner (when client
                      {:lock client
                       :closed (.-closed (client-state client))
                       :resources (ConcurrentHashMap/newKeySet)})})

(defn- native-reader-cache ^ConcurrentHashMap
  [client]
  (let [^AtomicReference ref (.-readers (client-state client))]
    (or (.get ref)
        (let [readers (ConcurrentHashMap.)]
          (if (.compareAndSet ref nil readers) readers (.get ref))))))

(defn- client-read-caches ^ConcurrentHashMap
  [client]
  (let [^AtomicReference ref (.-read-caches (client-state client))]
    (or (.get ref)
        (let [caches (ConcurrentHashMap.)]
          (if (.compareAndSet ref nil caches) caches (.get ref))))))

(defn- request-read-cache
  [client db-name]
  (when db-name
    (when-let [caches (.get ^AtomicReference (.-read-caches
                                               (client-state client)))]
      (get caches db-name))))

(defn- call-with-cache-invalidation
  [client req execute]
  (let [db-name (or (:db-name req) (first (:args req)))
        cache   (when-not (cmd/read-only? (:type req))
                  (request-read-cache client db-name))]
    (try
      (read-cache/mutate cache execute)
      (finally
        (when (#{:close :close-kv} (:type req))
          (when-let [caches (.get ^AtomicReference (.-read-caches
                                                     (client-state client)))]
            (.remove ^ConcurrentHashMap caches db-name)))))))

(defmacro ^:private with-cache-invalidation
  [client req & body]
  `(call-with-cache-invalidation ~client ~req (fn [] ~@body)))

(defonce ^:private ^java.util.Map ha-retry-clients
  (Collections/synchronizedMap (WeakHashMap.)))

(defonce ^:private ^java.util.Map ha-known-db-endpoints
  (Collections/synchronizedMap (WeakHashMap.)))

(defonce ^:private ^java.util.Map ha-retry-open-targets
  (Collections/synchronizedMap (WeakHashMap.)))

(defonce ^:private ^java.util.Map ha-retry-disabled-clients
  (Collections/synchronizedMap (WeakHashMap.)))

(defonce ^:private ^java.util.Map ha-write-retry-settings
  (Collections/synchronizedMap (WeakHashMap.)))

(defonce ^:private ^java.util.Map index-open-options
  (Collections/synchronizedMap (WeakHashMap.)))

(defn- request-native-reader [client req]
  (when-let [db-name (or (:db-name req) (first (:args req)))]
    (when-let [readers (.get ^AtomicReference (.-readers (client-state client)))]
      (get readers db-name))))

(defn ^:no-doc native-reader-bound?
  "Whether decoding uses a receiver that can change without a storage commit."
  [client db-name]
  (boolean (or nv/*wire-reader*
               (request-native-reader client {:db-name db-name}))))

(defn- inherit-native-readers! [client source]
  (when source
    (.set ^AtomicReference (.-readers (client-state client))
          (native-reader-cache source))
    (.set ^AtomicReference (.-read-caches (client-state client))
          (client-read-caches source))
    (.set ^AtomicReference (.-read-cache-options (client-state client))
          (.get ^AtomicReference (.-read-cache-options (client-state source)))))
  client)

(defn- inherit-index-options! [client source]
  (when source
    (locking index-open-options
      (let [options (or (.get index-open-options source) (ConcurrentHashMap.))]
        (.put index-open-options source options)
        (.put index-open-options client options))))
  client)

(defn- remember-index-options! [client call args]
  (when-let [db-type (case call
                      (:new-search-engine :search-re-index) "engine"
                      (:new-vector-index :vec-re-index) "index"
                      nil)]
    (inherit-index-options! client client)
    (let [^ConcurrentHashMap options (.get index-open-options client)]
      (.put options [(first args) db-type] (or (second args) {})))))

(defprotocol ^:no-doc IClient
  (request [client req]
    "Send a request to server and return the response. The response could
     also initiate a copy out")
  (copy-in [client req data batch-size]
    "Copy data to the server. `req` is a request type message,
     `data` is a sequence, `batch-size` decides how to partition the data
      so that each batch fits in buffers along the way. The response could
      also initiate a copy out")
  (disconnect [client])
  (disconnected? [client])
  (get-pool [client])
  (get-id [client]))

(declare open-database
         ensure-admin-support!
         admin-support-for-pool?
         renew-session!
         disconnect-client!
         request-budget
         call-with-request)

(defmacro ^:no-doc with-request [client request & body]
  `(cr/with-budget (request-budget ~client ~request) ~@body))

(defn- authenticate
  "Send an authenticate message to server, and wait to receive the response.
  Retry transient hashing admission within one deadline, closing each temporary
  connection before backoff. Return a client id on success."
  ([host port username password time-out]
   ;; Initial authentication may include cold password-hashing startup. Renewing
   ;; an existing client must instead respect that request's remaining budget.
   (let [budget (cr/current)]
     (authenticate host port username password time-out
                   (if budget
                     time-out
                     (max (long time-out)
                          (long c/default-connection-timeout))))))
  ([host port username password connect-time-out receive-time-out]
   (transport/authenticate
     host port username password connect-time-out receive-time-out
     client/new-connection client/send-n-receive client/close)))

(defn- copy-out
  ([conn req]
   (copy-out conn req nil))
  ([conn req copy-out-response]
   (file-copy/receive-result! req copy-out-response
                              #(client/receive conn) #(client/close conn))))

(defn- copy-in*
  [conn req data batch-size ]
  (try
    (doseq [batch (partition batch-size batch-size nil data)]
      (client/send-only conn batch))
    (let [{:keys [type] :as result} (client/send-n-receive conn {:type :copy-done})]
      (if (= type :copy-out-response)
        (copy-out conn req result)
        result))
    (catch Exception e
      ;; A failed payload exchange may have an incomplete frame. Cleanup is
      ;; local: never spend another network budget sending copy-fail.
      (cr/cleanup-after-failure! e #(client/close conn))
      (when (nv/decoding-error? e) (throw e))
      (raise "Unable to copy in:" e
               {:req req :count (count data)}))))

(def ^:private reject-unsafe-transport-replay!
  ha/reject-unsafe-transport-replay!)

(defn- retryable-server-busy?
  [{:keys [type err-data]}]
  (and (= type :error-response)
       (= :server/busy (:error err-data))
       (true? (:retryable? err-data))))

(defn- wait-server-busy-retry
  "Back off after releasing the connection, within the existing request budget."
  ^long [^long delay-ms]
  (cr/check! :server-busy)
  (Thread/sleep (min delay-ms (cr/remaining-ms delay-ms)))
  (cr/check! :server-busy)
  (min 200 (* 2 delay-ms)))

(deftype ^:no-doc Client [username password host port pool-size time-out
                          ^:volatile-mutable ^UUID id
                          ^:volatile-mutable ^ConnectionPool pool
                          ^ClientState state]
  IClientInternals
  (clientState [_] state)
  (renewSession
    [client observed-pool deadline-ns]
    (renew-session! client observed-pool deadline-ns))
  (publishSession
    [client observed-pool attempt client-id replacement]
    (locking client
      ;; HA requests can carry the parent's budget. The renewing child's own
      ;; terminal state must be checked under the same lock as disconnect.
      (when (.get ^AtomicBoolean (.-closed state))
        (raise "This client is closed"
               {:error              :client/closed
                :termination-reason :client-disconnected}))
      (cr/check! :publication)
      (when (and (identical? (.-pool ^Client client) observed-pool)
                 (identical? (.get ^AtomicReference (.-renewal state)) attempt))
        (client/check-pool-open! observed-pool)
        (set! (.-id ^Client client) client-id)
        (set! (.-pool ^Client client) replacement)
        (.set ^AtomicReference (.-admin-support state) nil)
        (when-let [^Set resources (get-in attempt [:transport-owner :resources])]
          (.clear resources))
        true)))
  (disposeClient [client] (disconnect-client! client false))

  (requestBound
    [client req]
    (let [success? (volatile! false)
          read?    (and (not (:writing? req)) (cmd/read-only? (:type req)))]
      (loop [busy-delay-ms 25]
        (cr/check! :request)
        (when (and file-copy/*receiver* (= :copy (:type req)))
          (file-copy/reset-before-request! file-copy/*receiver*))
        (when (:admin-required-capabilities req)
          (client/ensure-admin-support! client req))
        (let [^ConnectionPool pool' (.-pool ^Client client)
              ;; A read can retry after EOF; mutations still probe idle
              ;; sockets before sending anything with an ambiguous outcome.
              conn
              (try
                (if (and read?
                         (instance? ConnectionPool pool'))
                  (client/borrow-connection pool' false)
                  (client/get-connection pool'))
                (catch Exception e
                  (cr/rethrow-interrupted! e)
                  ;; A concurrent renewal can retire the
                  ;; observed pool while checkout waits.
                  ;; No request was sent; use the new pool.
                  (when (identical? (.-pool ^Client client) pool')
                    (throw e))
                  nil))
              response
              (when (and conn
                         (or (nil? (:admin-required-capabilities req))
                             (client/admin-support-for-pool? client req pool')))
                (try
                  (client/send-n-receive conn req)
                  (catch Exception e
                    (cr/failed-exchange! req)
                    (cr/cleanup-after-failure! e #(client/close conn))
                    (when (or (cr/interrupted? e)
                              (nv/decoding-error? e)
                              (ha/write-indeterminate? e)
                              (not (ha/transport-replay-safe? req)))
                      (client/release-connection pool' conn)
                      (reject-unsafe-transport-replay!
                        req (str host ":" port) e))
                    nil)))
              res
              (try
                (when-let [{:keys [type] :as result}
                           response]
                  (cr/response! req result)
                  (vreset! success? true)
                  (case type
                    :copy-out-response (copy-out conn req result)
                    :command-complete  result
                    :error-response    result
                    :reopen
                    (let [{:keys [db-name db-type]} result]
                      (when (= :admin-status (:type req))
                        (raise "Admin status cannot reopen a database"
                               {:error   :admin/unexpected-reopen
                                :db-name db-name}))
                      (vreset! success? false)
                      {:request-status :reopen
                       :db-name        db-name
                       :db-type        db-type})
                    :reconnect
                    (do
                      (client/close conn)
                      (vreset! success? false)
                      {:request-status :reconnect})))
                (catch Exception e
                  (cr/failed-exchange! req)
                  (reject-unsafe-transport-replay!
                    req (str host ":" port) e)
                  (throw e))
                (finally
                  (when conn (client/release-connection pool' conn))))
              res'
              (case (:request-status res)
                :reconnect
                (do
                  (.renewSession client pool' (cr/deadline))
                  nil)

                :reopen
                (let [{:keys [db-name db-type]} res]
                  (if (:admin-required-capabilities req)
                    (client/open-database client db-name db-type nil nil false
                                   (assoc (select-keys
                                            req
                                            [:expected-db-id :expected-db-type
                                             :admin-required-capabilities])
                                          :existing-only? true))
                    (client/open-database client db-name db-type))
                  nil)

                res)]
          (when (= :command-complete (:type res)) (cr/response! req res))
          ;; The deadline limits retries, not an already completed response.
          (cond
            (and (not (:admin-required-capabilities req))
                 (retryable-server-busy? res'))
            (do
              (vreset! success? false)
              (recur (wait-server-busy-retry busy-delay-ms)))

            @success?
            res'

            :else
            (do (cr/check! :retry) (recur busy-delay-ms)))))))

  IClient
  (request
    [client req]
    (with-request client req
      (cr/register-request! req)
      (with-cache-invalidation client req
        (let [reader (or (request-native-reader client req) nv/*wire-reader*)]
          (if (identical? reader nv/*wire-reader*)
            (.requestBound client req)
            (binding [nv/*wire-reader* reader]
              (.requestBound client req)))))))

  (copy-in
    [client req data batch-size]
    (with-cache-invalidation client req
      (call-with-request
        client req
        (fn []
          (cr/register-request! req)
          (binding [nv/*wire-reader* (or (request-native-reader client req)
                                         nv/*wire-reader*)]
            (loop [busy-delay-ms 25]
              (cr/check! :copy-in)
              (let [pool' (.-pool ^Client client)
                    conn  (try (client/get-connection pool')
                               (catch Exception e
                                 (cr/rethrow-interrupted! e)
                                 (when (identical? (.-pool ^Client client) pool')
                                   (throw e))
                                 nil))
                    result
                    (when conn
                      (try
                        (let [{:keys [type] :as response}
                              (client/send-n-receive conn req)]
                          ;; A copy-in header has not committed the payload. Its
                          ;; final response, rather than admission, resolves it.
                          (when-not (= :copy-in-response type)
                            (cr/response! req response))
                          (case type
                            :copy-in-response
                            (let [result (copy-in* conn req data batch-size)]
                              (cr/response! req result)
                              result)
                            ;; These responses precede payload acceptance. Retrying
                            ;; after renewal/reopen cannot replay a mutation.
                            (:reconnect :reopen)
                            (assoc response ::retry-unexecuted? true)
                            (:command-complete :error-response)
                            response
                            (raise "Server refuses to accept copy in"
                                   {:req req})))
                        (catch Exception e
                          (cr/failed-exchange! req)
                          (cr/cleanup-after-failure! e #(client/close conn))
                          (throw e))
                        (finally (client/release-connection pool' conn))))]
                (cond
                  (retryable-server-busy? result)
                  (recur (wait-server-busy-retry busy-delay-ms))

                  (and conn (not (::retry-unexecuted? result)))
                  result

                  :else
                  (do
                    (cr/check! :retry)
                    (case (:type result)
                      :reconnect (.renewSession client pool' (cr/deadline))
                      :reopen    (client/open-database client (:db-name result)
                                                (:db-type result))
                      nil)
                    (recur busy-delay-ms))))))))))

  (disconnect [client] (disconnect-client! client true))

  (disconnected? [client]
    (loop []
      (let [observed (.-pool ^Client client)
            closed?  (or (.get ^AtomicBoolean (.-closed state))
                         (client/closed-pool? observed))]
        ;; Renewal publishes its replacement before retiring the old pool.
        ;; Do not report the retired pool's terminal state as the client's.
        (if (identical? observed (.-pool ^Client client))
          closed?
          (recur)))))

  (get-pool [_] pool)

  (get-id [_] id))

#_{:clj-kondo/ignore [:redefined-var]}
(defn ^:no-doc ->Client
  [username password host port pool-size time-out id pool]
  (Client. username password host port pool-size time-out id pool
           (new-client-state)))

(defn- initialize-client!
  [pool make-client initialize!]
  (let [client (volatile! nil)]
    (try
      (initialize! (vreset! client (make-client)))
      (catch Throwable t
        (cr/cleanup-after-failure!
          t #(if-let [client @client]
               (.disposeClient ^IClientInternals client)
               (client/close-pool pool)))
        (throw t)))))

(defn- complete-recovery!
  [client ^AtomicReference reference attempt result]
  (locking client
    (.compareAndSet reference attempt nil)
    (deliver (:result attempt) result)
    (.notifyAll ^Object client)))

(defn- recovery-result
  "Keep an owner's cancellation local. Waiters may retry an abandoned attempt
  after cleanup, using their own remaining budgets. Capture before cleanup can
  alter the owner's interrupt flag."
  [failure]
  (if (or (= :socket/timeout (:error (ex-data failure)))
          (cr/interrupted? failure))
    ::abandoned
    failure))

(defn- finish-recovery-transports! [attempt failure]
  (when-let [^Set resources (get-in attempt [:transport-owner :resources])]
    (try
      (when failure
        (doseq [^java.io.Closeable transport resources]
          (cr/cleanup-after-failure! failure #(.close transport))))
      ;; Successful publication transfers ownership to the client's pool.
      (finally (.clear resources)))))

(defn- wait-for-recovery!
  [client attempt]
  (locking client
    (loop []
      (cr/check! :recovery)
      (if (realized? (:result attempt))
        (let [result @(:result attempt)]
          (when-not (= ::abandoned result) result))
        (do (cr/await! client :recovery) (recur))))))

(defn- renew-session! [^Client client observed-pool deadline-ns]
  (let [^ClientState state         (client-state client)
        ^AtomicReference reference (.-renewal state)]
    (cr/with-budget (assoc (cr/budget 1 0 (.-closed state) nil)
                           :deadline (long deadline-ns)
                           :maximum (long deadline-ns))
      (let [[owner? attempt]
            (locking client
              (cr/check! :renewal)
              (when (identical? (get-pool client) observed-pool)
                (client/check-pool-open! observed-pool)
                (if-let [pending (.get reference)]
                  [false pending]
                  (let [pending (assoc (recovery-attempt client)
                                       :pool observed-pool)]
                    (.set reference pending)
                    [true pending]))))]
        (when attempt
          (if owner?
            (binding [cr/*transport-owners*
                      (conj cr/*transport-owners* (:transport-owner attempt))]
              (let [candidate (volatile! nil)
                    failure   (volatile! nil)
                    result    (volatile! nil)]
                (try
                  (let [remaining   (cr/remaining-ms (.-time-out client))
                        client-id   (authenticate (.-host client) (.-port client)
                                                  (.-username client)
                                                  (.-password client)
                                                  remaining remaining)
                        replacement (client/new-connectionpool
                                      (.-host client) (.-port client) client-id
                                      (.-pool-size client) (.-time-out client)
                                      (client/pool-wire-options observed-pool))]
                    (vreset! candidate replacement)
                    (when (.publishSession client observed-pool attempt
                                           client-id replacement)
                      (vreset! candidate nil)
                      (client/close-pool observed-pool)))
                  (catch Throwable t
                    (vreset! failure t)
                    (vreset! result (recovery-result t))
                    (throw t))
                  (finally
                    (try
                      (when-let [pool @candidate]
                        (if-let [t @failure]
                          (cr/cleanup-after-failure! t #(client/close-pool pool))
                          (client/close-pool pool)))
                      (finally
                        (finish-recovery-transports! attempt @failure)
                        (complete-recovery! client reference attempt @result)))))))
            ;; Cancellation and expiry abandon only the owner's attempt. A live
            ;; caller can claim the next attempt on its ordinary request loop.
            (when-let [failure (wait-for-recovery! client attempt)]
              (throw failure))))))))

(def ^:dynamic ^:private *disconnect-budget* nil)

(defn- notify-disconnect! [^ConnectionPool pool]
  ;; Only an existing idle slot is eligible. Never enter ordinary checkout or
  ;; repair a broken socket just to notify a server that the client is closing.
  (when-not (cr/expired?)
    (when-let [^ConnectionSlot slot (client/claim-connection-slot pool)]
      (try
        (when-let [^datalevin.client.Connection conn
                   (.get ^AtomicReference (.-connection slot))]
          (when (and (.isOpen ^SocketChannel (.-ch conn))
                     (.tryLock ^ReentrantLock (.-io-lock conn)))
            (try
              (client/send-only conn {:type :disconnect})
              (finally (.unlock ^ReentrantLock (.-io-lock conn))))))
        (catch Exception _ nil)
        (finally (.set ^AtomicBoolean (.-borrowed? slot) false))))))

(defn- cleanup-all! [cleanups]
  (let [failure (volatile! nil)]
    (doseq [cleanup cleanups]
      (try (cleanup)
           (catch Throwable t
             (if-let [primary @failure]
               (when-not (identical? primary t)
                 (.addSuppressed ^Throwable primary t))
               (vreset! failure t)))))
    (when-let [t @failure] (throw t))))

(defn- disconnect-client! [^Client client notify?]
  (let [outer-budget       (cr/current)
        budget
        (or *disconnect-budget*
            (let [b        (cr/budget (min 100 (long (.-time-out client)))
                                      0 nil nil)
                  deadline (if outer-budget
                             (min (long (:deadline b)) (cr/deadline))
                             (:deadline b))]
              (assoc b :deadline deadline :maximum deadline)))
        ^ClientState state (client-state client)
        [pool owned transports]
        (locking client
          (.set ^AtomicBoolean (.-closed state) true)
          (let [attempts (cond-> (vec (.values ^ConcurrentHashMap
                                               (.-creating state)))
                           (.get ^AtomicReference (.-renewal state))
                           (conj (.get ^AtomicReference (.-renewal state))))]
            (doseq [pending attempts]
              (deliver (:result pending)
                       (ex-info "This client is closed"
                                {:error              :client/closed
                                 :termination-reason :client-disconnected})))
            (.notifyAll ^Object client)
            [(get-pool client) (.remove ha-retry-clients client)
             (vec (mapcat #(get-in % [:transport-owner :resources])
                          attempts))]))]
    (cr/with-local-budget budget
      (binding [*disconnect-budget* budget cr/*request* budget]
        (cleanup-all!
          (concat
            (map (fn [^java.io.Closeable transport] #(.close transport))
                 transports)
            [(fn [] (when notify? (notify-disconnect! pool)))
             #(client/close-pool pool)]
            (map (fn [child]
                   #(if (instance? IClientInternals child)
                      (disconnect-client! child notify?)
                      (disconnect child)))
                 (when owned (.values ^ConcurrentHashMap owned)))
            [(fn []
               (.remove ha-retry-open-targets client)
               (.remove ha-write-retry-settings client)
               (.set ^AtomicReference (.-readers state) nil)
               ;; Derived clients share this map with other live clients.
               (.set ^AtomicReference (.-read-caches state) nil)
               (.set ^AtomicReference (.-admin-support state) nil)
               (.remove index-open-options client)
               (.remove ha-retry-disabled-clients client)
               (.set ^AtomicReference (.-endpoint state) nil)
               (.clear ^ConcurrentHashMap (.-read-endpoints state))
               (.remove ha-known-db-endpoints client))]))))))

(def ^:private normalize-ha-write-retry-settings
  ha/normalize-ha-write-retry-settings)

(defn- set-client-ha-write-retry-settings!
  [client time-out opts]
  (let [settings (normalize-ha-write-retry-settings time-out opts)]
    (.put ha-write-retry-settings client settings)
    (.set ^AtomicReference (.-retry-settings (client-state client)) settings))
  client)

(defn- client-ha-write-retry-settings
  [client]
  (if (instance? Client client)
    (or (.get ^AtomicReference (.-retry-settings (client-state client)))
        (normalize-ha-write-retry-settings (.-time-out ^Client client) nil))
    (.get ha-write-retry-settings client)))

(defn ^:no-doc request-budget
  [client req]
  (let [settings (client-ha-write-retry-settings client)]
    (cr/budget (if (instance? Client client) (.-time-out ^Client client)
                  c/default-connection-timeout)
               (or (:ha-write-retry-timeout-ms settings) 0)
               (.-closed (client-state client)) req)))

(defn ^:no-doc call-with-request
  "Share one budget and mutation outcome across routing and nested opens. HA's
  extra allowance is allocated once, and activated only when HA retry begins."
  [client req f]
  (with-request client req (f)))

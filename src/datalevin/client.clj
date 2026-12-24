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
   [datalevin.inline :as inl]
   [clojure.string :as s]
   [datalevin.buffer :as bf]
   [datalevin.client.connection :as connection]
   [datalevin.client.copy :as file-copy]
   [datalevin.client.ha :as ha]
   [datalevin.client.pool :as pool]
   [datalevin.client.request :as cr]
   [datalevin.client.response :as response]
   [datalevin.client.routing :as routing]
   [datalevin.client.session :as session]
   [datalevin.client.snapshot :as snapshot]
   [datalevin.client.transport :as transport]
   [datalevin.command :as cmd]
   [datalevin.constants :as c]
   [datalevin.native-value :as nv]
   [datalevin.prepared :as prepared]
   [datalevin.protocol :as p]
   [datalevin.protocol.context :as context]
   [datalevin.remote-cache :as read-cache]
   [datalevin.udf :as udf]
   [datalevin.util :as u :refer [raise]])
  (:import
   [datalevin.prepared Request]
   [java.net InetSocketAddress URI]
   [java.nio ByteBuffer]
   [java.nio.channels Selector SocketChannel]
   [java.util Collections LinkedHashMap Map Set UUID WeakHashMap]
   [java.util.concurrent ConcurrentHashMap]
   [java.util.concurrent.atomic AtomicBoolean AtomicInteger AtomicLong
    AtomicReference]
   [java.util.concurrent.locks ReentrantLock]))

(defprotocol ^:no-doc IConnection
  (send-n-receive [conn msg]
    "Send a message to server and return the response, a blocking call")
  (send-only [conn msg] "Send a message without waiting for a response")
  (receive [conn] "Receive a message, a blocking call")
  (close [conn]))

(definterface IConnectionIO
  (exchange [message wire-options])
  (releaseBuffers []))

(def ^:private ^ConcurrentHashMap connection-wire-opts
  connection/connection-wire-opts)

(defn- exchange-message!
  [^IConnectionIO connection message wire-opts]
  (.exchange connection message wire-opts))

(deftype ^:no-doc Connection [^SocketChannel ch
                              ^long time-out
                              ^:volatile-mutable ^ByteBuffer bf
                              read-selector
                              context
                              ^ByteBuffer probe-bf
                              ^AtomicReference wire-options
                              receive-buffer
                              ^LinkedHashMap prepared-handles
                              ^ReentrantLock io-lock
                              ^AtomicBoolean closed
                              ^AtomicBoolean context-closed]
  IConnectionIO
  (releaseBuffers [this]
    (locking this
      (try (.close ^java.io.Closeable context)
           (finally
             (bf/release-buffer! bf)
             (set! bf nil)
             (vreset! receive-buffer nil)))))

  (exchange [_ msg wire-opts]
    ;; The caller owns the connection I/O lock. Grow only before sending.
    (context/with-context context
      (vreset! receive-buffer bf)
      (try
        (p/write-message-growing! ch receive-buffer msg wire-opts time-out)
        (p/receive-ch! ch receive-buffer wire-opts
                       (min time-out (cr/remaining-ms time-out))
                       (when-not (.isBlocking ch) read-selector))
        (finally (set! bf @receive-buffer)))))

  IConnection
  (send-n-receive [this msg]
    (cr/track-exchange! msg)
    (connection/with-connection-io [io-lock closed context-closed
                         (.releaseBuffers this) time-out]
      (cr/with-wire-request msg
        (try
          (transport/exchange-request! this msg (.get wire-options)
                                       prepared-handles exchange-message!)
          (catch Exception e
            (when (nv/decoding-error? e) (throw e))
            (throw
              (ex-info (str "Error sending message and receiving response: "
                            (ex-message e))
                       (assoc (ex-data e) :msg msg) e)))))))

  (send-only [this msg]
    (connection/with-connection-io [io-lock closed context-closed
                                    (.releaseBuffers this)
                         time-out]
      (cr/with-wire-request msg
        (try
          (context/with-context context
            (vreset! receive-buffer bf)
            (try
              (p/write-message-growing! ch receive-buffer msg
                                        (.get wire-options) time-out)
              (finally (set! bf @receive-buffer))))
          (catch Exception e
            (throw (ex-info (str "Error sending message: " (ex-message e))
                            (assoc (ex-data e) :msg msg) e)))))))

  (receive [this]
    (try
      (connection/with-connection-io [io-lock closed context-closed
                                      (.releaseBuffers this)
                           time-out]
        (context/with-context context
          (vreset! receive-buffer bf)
          (try
            (p/receive-ch! ch receive-buffer (.get wire-options)
                           (min time-out (cr/remaining-ms time-out))
                           (when-not (.isBlocking ch) read-selector))
            (finally (set! bf @receive-buffer)))))
      (catch Exception e
        (when (nv/decoding-error? e) (throw e))
        (throw (ex-info (str "Error receiving data: " (ex-message e))
                        (ex-data e) e)))))

  (close [this]
    ;; Closing the channel wakes an in-flight read. Serialize only lazy
    ;; selector creation/closure, never the blocking receive itself.
    (.set closed true)
    (try
      (locking read-selector
        (let [^Selector selector @read-selector]
          (try
            (try
              (.close ch)
              (catch Throwable t
                (when selector
                  (cr/cleanup-after-failure! t #(.close selector)))
                (throw t)))
            (when selector (.close selector))
            (finally
              (vreset! read-selector nil)
              (cr/untrack-transport! ch)
              (when selector (cr/untrack-transport! selector))
              (connection/clear-wire-options! ch)))))
      (finally
        ;; A decoder may be inside an application callback. Its owner closes
        ;; codec state after returning; transport closure must never join it.
        (when (.tryLock io-lock)
          (try
            (when (.compareAndSet context-closed false true)
              (.releaseBuffers this))
            (finally (.unlock io-lock))))))))

#_{:clj-kondo/ignore [:redefined-var]}
(defn ^:no-doc ->Connection
  ([^SocketChannel ch ^ByteBuffer bf]
   (->Connection ch c/default-connection-timeout bf))
  ([^SocketChannel ch time-out ^ByteBuffer bf]
   (let [options (AtomicReference. (p/default-wire-opts))
         handles (prepared/handle-cache)
         conn    (Connection. ch (long time-out) bf (volatile! nil)
                              (context/create handles)
                              (ByteBuffer/allocate 1) options (volatile! bf)
                              handles (ReentrantLock.) (AtomicBoolean. false)
                              (AtomicBoolean. false))]
     (.put connection-wire-opts ch options)
     conn)))

(defn- set-conn-wire-opts!
  [^Connection conn wire-opts]
  (.clear ^LinkedHashMap (.-prepared-handles conn))
  (.set ^AtomicReference (.-wire-options conn) wire-opts))

(def ^:dynamic ^:no-doc *resolve-address*
  "Synchronous address resolution; explicitly bindable for transport tests."
  (fn [^String host port] (InetSocketAddress. host (int port))))

(defn- connect-socket
  (^SocketChannel [host port timeout-ms]
   (connect-socket host port timeout-ms nil))
  (^SocketChannel [host port timeout-ms factories]
   (transport/connect-socket host port timeout-ms *resolve-address* factories)))

(defn- ^:redef new-connection
  ([host port time-out]
   (new-connection host port time-out time-out))
  ([host port connect-time-out receive-time-out]
   (let [ch (connect-socket host port connect-time-out)]
     (try
       (.configureBlocking ch false)
       (->Connection ch (long receive-time-out)
                     (bf/allocate-buffer c/+buffer-size+))
       (catch Throwable t
         (cr/cleanup-after-failure! t #(try (.close ch)
                                         (finally
                                           (connection/clear-wire-options!
                                             ch))))
         (throw t))))))

(defn- set-client-id
  [conn client-id wire-options]
  (let [{:keys [type message wire-capabilities]}
        (send-n-receive
          conn {:type              :set-client-id
                :client-id         client-id
                :wire-capabilities (p/local-wire-capabilities wire-options)})]
    (when-not (= type :set-client-id-ok) (raise message {}))
    (set-conn-wire-opts!
      conn (p/negotiate-wire-opts wire-capabilities wire-options))))

(defn- new-registered-connection
  "Own a new connection until registration succeeds and a pool can adopt it."
  [host port client-id time-out wire-options]
  (let [conn (new-connection host port time-out)]
    (try
      (set-client-id conn client-id wire-options)
      conn
      (catch Throwable t
        (cr/cleanup-after-failure! t #(close conn))
        (throw t)))))

(defprotocol ^:no-doc IConnectionPool
  (get-connection [this] "Get a connection from the pool")
  (release-connection [this connection] "Return the connection back to pool")
  (close-pool [this])
  (closed-pool? [this]))

(defn- ^:redef connection-ready?
  "Probe an exclusively borrowed, idle socket without sending a request.
  isOpen only describes the local channel; a peer's FIN can already be waiting.
  An idle connection has no outstanding response, so unexpected bytes also
  mean it cannot safely carry the next request."
  [^datalevin.client.Connection conn]
  (connection/ready? (.-ch conn) (.-probe-bf conn)))

(deftype ^:no-doc ConnectionSlot [^AtomicReference connection
                                  ^AtomicBoolean borrowed?])

(defn- take-slot-connection!
  [^ConnectionSlot slot]
  (.getAndSet ^AtomicReference (.-connection slot) nil))

(declare borrow-connection)

(deftype ^:no-doc ConnectionPool [host port client-id pool-size time-out
                                  wire-options
                                  ^objects slots
                                  ^ConcurrentHashMap owners
                                  ^ThreadLocal preferred
                                  ^AtomicBoolean closed?
                                  ^AtomicInteger waiters
                                  ^AtomicLong generation]
  IConnectionPool
  (get-connection [this]
    (borrow-connection this true))

  (release-connection [_ conn]
    (when-let [^ConnectionSlot slot (.get owners conn)]
      (when (.compareAndSet ^AtomicBoolean (.-borrowed? slot) true false)
        (when (pos? (.get waiters))
          (locking waiters (.notify waiters))))))

  (close-pool [this]
    (pool/close! this closed? waiters slots owners preferred
                 take-slot-connection! close))

  (closed-pool? [_]
    (.get closed?)))

(defn- pool-wire-options [pool]
  (if (instance? ConnectionPool pool)
    (.-wire-options ^ConnectionPool pool)
    (p/client-wire-opts nil)))

(defn- check-pool-open!
  [^ConnectionPool pool]
  (when (.get ^AtomicBoolean (.-closed? pool))
    (raise "This client is closed" {:client-id (.-client-id pool)})))

(defn- try-claim-slot!
  [^ConnectionSlot slot]
  (.compareAndSet ^AtomicBoolean (.-borrowed? slot) false true))

(defn- claim-connection-slot
  [^ConnectionPool pool]
  (pool/claim-slot (.-slots pool) (.-preferred pool) try-claim-slot!))

(defn- await-connection-slot
  [^ConnectionPool pool]
  (pool/await-slot (.-waiters pool) (.-time-out pool)
                   #(check-pool-open! pool) #(claim-connection-slot pool)))

(defn- install-pool-connection!
  [^ConnectionPool pool ^ConnectionSlot slot conn]
  (let [^AtomicReference reference (.-connection slot)
        ^ConcurrentHashMap owners  (.-owners pool)]
    (when-let [previous (.get reference)]
      (.incrementAndGet ^AtomicLong (.-generation pool))
      (.remove owners previous))
    (.put owners conn slot)
    (.set reference conn))
  conn)

(defn- replace-pool-connection
  [^ConnectionPool pool ^ConnectionSlot slot conn]
  (pool/replace-connection!
    pool conn #'close
    #(new-registered-connection (.-host pool) (.-port pool) (.-client-id pool)
                                (.-time-out pool) (.-wire-options pool))
    (fn [replacement]
      (check-pool-open! pool)
      (install-pool-connection! pool slot replacement))))

(def ^:private pool-ops
  {:check-open! check-pool-open!
   :claim-slot! claim-connection-slot
   :await-slot! await-connection-slot
   :slot-connection (fn [^ConnectionSlot slot]
                      (.get ^AtomicReference (.-connection slot)))
   :usable? (fn [^Connection conn probe?]
              (if probe? (connection-ready? conn)
                  (.isOpen ^SocketChannel (.-ch conn))))
   :replace! replace-pool-connection
   :abandon-slot! (fn [^ConnectionPool pool ^ConnectionSlot slot]
                    (.set ^AtomicBoolean (.-borrowed? slot) false)
                    (let [^AtomicInteger waiters (.-waiters pool)]
                      (when (pos? (.get waiters))
                        (locking waiters (.notify waiters)))))})

(defn- borrow-connection [pool probe?]
  (pool/borrow! pool probe? pool-ops))

(defn- connection-pool
  ([host port client-id pool-size time-out]
   (connection-pool host port client-id pool-size time-out
                    (p/client-wire-opts nil)))
  ([host port client-id pool-size time-out wire-options]
   (->ConnectionPool host port client-id pool-size time-out wire-options
                     (into-array ConnectionSlot
                                 (repeatedly pool-size
                                             #(ConnectionSlot.
                                                (AtomicReference.)
                                                (AtomicBoolean. false))))
                     (ConcurrentHashMap.) (ThreadLocal.) (AtomicBoolean. false)
                     (AtomicInteger. 0) (AtomicLong. 0))))

(defn- new-connectionpool
  ([host port client-id pool-size time-out]
   (new-connectionpool host port client-id pool-size time-out
                       (p/client-wire-opts nil)))
  ([host port client-id pool-size time-out wire-options]
   (assert (> ^long pool-size 0)
           "Number of connections must be greater than zero")
   (let [^ConnectionPool pool (connection-pool host port client-id pool-size
                                               time-out wire-options)]
     (pool/populate!
       pool (.-slots pool)
       #(new-registered-connection host port client-id time-out wire-options)
       install-pool-connection! #'close-pool))))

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

(def ^:private ^java.util.Map ha-retry-clients
  routing/ha-retry-clients)

(def ^:private ^java.util.Map ha-known-db-endpoints
  routing/ha-known-db-endpoints)

(def ^:private ^java.util.Map ha-retry-open-targets
  routing/ha-retry-open-targets)

(defonce ^:private ^java.util.Map ha-retry-disabled-clients
  (Collections/synchronizedMap (WeakHashMap.)))

(defonce ^:private ^java.util.Map ha-write-retry-settings
  (Collections/synchronizedMap (WeakHashMap.)))

(defonce ^:private ^java.util.Map index-open-options
  (Collections/synchronizedMap (WeakHashMap.)))

(defn- request-native-reader [client req]
  (when-let [db-name (or (:db-name req) (first (:args req)))]
    (when-let [readers (.get ^AtomicReference
                             (.-readers (client-state client)))]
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
     new-connection send-n-receive close)))

(defn- copy-out
  ([conn req]
   (copy-out conn req nil))
  ([conn req copy-out-response]
   (file-copy/receive-result! req copy-out-response
                              #(receive conn) #(close conn))))

(defn- copy-in*
  [conn req data batch-size ]
  (try
    (doseq [batch (partition batch-size batch-size nil data)]
      (send-only conn batch))
    (let [{:keys [type] :as result} (send-n-receive conn {:type :copy-done})]
      (if (= type :copy-out-response)
        (copy-out conn req result)
        result))
    (catch Exception e
      ;; A failed payload exchange may have an incomplete frame. Cleanup is
      ;; local: never spend another network budget sending copy-fail.
      (cr/cleanup-after-failure! e #(close conn))
      (when (nv/decoding-error? e) (throw e))
      (raise "Unable to copy in:" e
               {:req req :count (count data)}))))

#_{:clj-kondo/ignore [:unused-private-var]}
(def ^:private reject-unsafe-transport-replay!
  ha/reject-unsafe-transport-replay!)

(declare exchange-ops)

(defn- snapshot-exchange!
  "Never reopen, replay or switch endpoints after borrowing the reader."
  [{:keys [connection db-name]} req]
  (try
    (let [{:keys [type] :as reply} (send-n-receive connection req)]
      (cr/response! req reply)
      (case type
        :copy-out-response (copy-out connection req reply)
        (:command-complete :error-response) reply
        (raise "Remote read session ended" {:type type})))
    (catch Throwable t
      (cr/cleanup-after-failure! t #(close connection))
      (cr/rethrow-interrupted! t)
      (when (or (instance? Error t) (nv/decoding-error? t)) (throw t))
      (throw (ex-info "Remote read snapshot lost"
                      {:error :transaction/snapshot-lost
                       :db-name db-name :retryable? false} t)))))

(defn- check-unreserved-request! [req]
  ;; Returning a socket with a live reader would pin the next borrower's reads.
  (when (= :open-read-transaction (:type req))
    (raise "Use with-read-transaction to reserve a reader"
           {:error :transaction/invalid-open})))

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
        (check-pool-open! observed-pool)
        (set! (.-id ^Client client) client-id)
        (set! (.-pool ^Client client) replacement)
        (.set ^AtomicReference (.-admin-support state) nil)
        (when-let [^Set resources
                   (get-in attempt [:transport-owner :resources])]
          (.clear resources))
        true)))
  (disposeClient [client] (disconnect-client! client false))

  (requestBound [client req]
    (check-unreserved-request! req)
    (let [scope (snapshot/current client (ha/request-db-name req))]
      (snapshot/check-request! scope (:type req) (:writing? req))
      (if (:connection scope)
        (snapshot-exchange! scope req)
        (session/request-bound! client req host port exchange-ops))))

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
    (check-unreserved-request! req)
    (when (snapshot/current client (ha/request-db-name req))
      (snapshot/read-only!))
    (with-cache-invalidation client req
      (call-with-request
        client req
        (fn []
          (cr/register-request! req)
          (binding [nv/*wire-reader* (or (request-native-reader client req)
                                         nv/*wire-reader*)]
            (session/copy-in! client req data batch-size exchange-ops))))))

  (disconnect [client] (disconnect-client! client true))

  (disconnected? [client]
    (loop []
      (let [observed (.-pool ^Client client)
            closed?  (or (.get ^AtomicBoolean (.-closed state))
                         (closed-pool? observed))]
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
               (close-pool pool)))
        (throw t)))))

(defn- open-replacement-pool!
  [^Client client observed-pool]
  (let [remaining (cr/remaining-ms (.-time-out client))
        client-id (authenticate (.-host client) (.-port client)
                                (.-username client) (.-password client)
                                remaining remaining)]
    [client-id (new-connectionpool (.-host client) (.-port client) client-id
                                   (.-pool-size client) (.-time-out client)
                                   (pool-wire-options observed-pool))]))

(defn- publish-session!
  [^IClientInternals client observed-pool attempt client-id replacement]
  (.publishSession client observed-pool attempt client-id replacement))

(def ^:private renewal-ops
  {:get-pool #'get-pool
   :check-pool-open! check-pool-open!
   :open-replacement-pool! open-replacement-pool!
   :publish-session! publish-session!
   :close-pool #'close-pool})

(defn- renew-session! [^Client client observed-pool deadline-ns]
  (let [state (client-state client)]
    (session/renew! client observed-pool deadline-ns
                    (.-closed state) (.-renewal state) renewal-ops)))

(def ^:dynamic ^:private *disconnect-budget* nil)

(defn- notify-disconnect! [^ConnectionPool pool]
  ;; Only an existing idle slot is eligible. Never enter ordinary checkout or
  ;; repair a broken socket just to notify a server that the client is closing.
  (when-not (cr/expired?)
    (when-let [^ConnectionSlot slot (claim-connection-slot pool)]
      (try
        (when-let [^datalevin.client.Connection conn
                   (.get ^AtomicReference (.-connection slot))]
          (when (and (.isOpen ^SocketChannel (.-ch conn))
                     (.tryLock ^ReentrantLock (.-io-lock conn)))
            (try
              (send-only conn {:type :disconnect})
              (finally (.unlock ^ReentrantLock (.-io-lock conn))))))
        (catch Exception _ nil)
        (finally (.set ^AtomicBoolean (.-borrowed? slot) false))))))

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
      (binding [*disconnect-budget* budget
                cr/*request*        budget]
        (session/cleanup-all!
          (concat
            (map (fn [^java.io.Closeable transport] #(.close transport))
                 transports)
            [(fn [] (when notify? (notify-disconnect! pool)))
             #(close-pool pool)]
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
  ;; Reject writes before mutation retry or copy-in can select a new client.
  (snapshot/check-request! (snapshot/current client (ha/request-db-name req))
                           (:type req) (:writing? req))
  (with-request client req (f)))

(defn- renew-client-session!
  [^IClientInternals client pool deadline-ns]
  (.renewSession client pool deadline-ns))

(defn- checkout
  [pool read?]
  ;; Reads can recover after EOF. Mutations probe before sending anything.
  (if (and read?
           (instance? ConnectionPool pool))
    (borrow-connection pool false)
    (get-connection pool)))

(def ^:private exchange-ops
  {:get-pool #'get-pool
   :checkout checkout
   :release-connection #'release-connection
   :send-n-receive #'send-n-receive
   :close #'close
   :copy-out copy-out
   :copy-in* copy-in*
   :renew! renew-client-session!
   :open-database #'open-database
   :admin-support-for-pool? #'admin-support-for-pool?
   :ensure-admin-support! #'ensure-admin-support!})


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
    (.put ha-retry-disabled-clients client true))
  client)

(defn ^:no-doc enable-ha-write-retry!
  "Internal routing API: allow HA write rerouting again. Returns client."
  [client]
  (when client
    (.remove ha-retry-disabled-clients client))
  client)

(defn ^:no-doc ha-write-retry-disabled?
  "Whether writes are pinned to the current session. On a store's dedicated
  transaction client this holds from transaction open through cleanup."
  [client]
  (boolean
    (and client
         (.get ha-retry-disabled-clients client))))

(def ^:private raise-normal-request-error response/raise-request-error)

(defn- preferred-ha-read-endpoint-cache
  ^ConcurrentHashMap [client]
  (.-read-endpoints (client-state client)))

(def ^:private known-ha-db-endpoints routing/known-ha-db-endpoints)
(def ^:private cache-known-ha-db-endpoints!
  routing/cache-known-ha-db-endpoints!)

(defn- read-preferred-ha-read-endpoint
  [client db-name]
  (when (and client
             (string? db-name))
    (when-let [^ConcurrentHashMap cache (preferred-ha-read-endpoint-cache
                                          client)]
      (let [endpoint (.get cache db-name)]
        (when (and (string? endpoint)
                   (not (s/blank? endpoint)))
          endpoint)))))

(defn- set-preferred-ha-read-endpoint!
  [client db-name endpoint]
  (when (and client
             (string? db-name))
    (if (and (string? endpoint)
             (not (s/blank? endpoint)))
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
  to target-client, clearing stale routing when source has none. Returns
  target."
  [source-client target-client]
  (when (and source-client
             target-client)
    (if-let [endpoint (read-preferred-ha-endpoint source-client)]
      (set-preferred-ha-endpoint! target-client endpoint)
      (clear-preferred-ha-endpoint! target-client)))
  target-client)

(defn ^:no-doc active-ha-request-client
  "Internal routing API: return the live cached client for the preferred write
  endpoint, or client itself. Explicit transactions must use this owning
  session."
  [client]
  (if-let [endpoint (read-preferred-ha-endpoint client)]
    (if-let [retry-client (cached-retry-client client endpoint)]
      (if (retry-client-disconnected? retry-client)
        (do
          (evict-retry-client! client endpoint disconnect)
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
       :wire-options (pool-wire-options (get-pool client))}
      (client-ha-write-retry-settings client))))

(defn- ^:redef client-retry-context
  [client]
  (when-not (ha-write-retry-disabled? client)
    (client-routing-context client)))

(defn- read-preferred-ha-endpoint
  [client]
  (let [endpoint (when-let [state (client-state client)]
                   (.get ^AtomicReference (.-endpoint state)))]
    (when (and (string? endpoint)
               (not (s/blank? endpoint)))
      endpoint)))

(defn- set-preferred-ha-endpoint!
  [client endpoint]
  (when-let [state (client-state client)]
    (.set ^AtomicReference (.-endpoint state)
          (when (and (string? endpoint)
                     (not (s/blank? endpoint))) endpoint))))

(defn ^:no-doc clear-preferred-ha-endpoint!
  "Internal routing API: forget a client's preferred write endpoint. Used when
  pinning an explicit transaction so a nested preference cannot change
  sessions."
  [client]
  (set-preferred-ha-endpoint! client nil))

(defn- preferred-ha-endpoint
  [client retry-context]
  (let [self-endpoint (ha/endpoint-key (:host retry-context)
                                       (:port retry-context))
        endpoint      (read-preferred-ha-endpoint client)]
    (when (and endpoint
               (not= endpoint self-endpoint))
      endpoint)))

(defn- new-client-for-endpoint
  [{:keys [username password pool-size time-out wire-options]
    :as   retry-context} host port]
  (let [client-id (authenticate host port username password time-out)
        pool      (new-connectionpool
                    host port client-id pool-size time-out
                    (or wire-options (p/client-wire-opts nil)))]
    (-> (->Client username password host port pool-size time-out
                  client-id pool)
        (inherit-native-readers! (:client retry-context))
        (inherit-index-options! (:client retry-context))
        (set-client-ha-write-retry-settings! time-out retry-context))))

#_{:clj-kondo/ignore [:unused-private-var]}
(def ^:private request-db-type ha/request-db-type)

(defn- check-retry-parent-open!
  [client]
  (when (and (instance? Client client)
             (some? (get-pool client))
             (disconnected? client))
    (raise "This client is closed"
           {:client-id          (get-id client)
            :error              :client/closed
            :termination-reason :client-disconnected})))

#_{:clj-kondo/ignore [:unused-private-var]}
(defn- retry-client-cache
  ^ConcurrentHashMap [client]
  (routing/retry-client-cache client check-retry-parent-open!))

(def ^:private cached-retry-client routing/cached-retry-client)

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
             settings (client-ha-write-retry-settings retry-client)]
         (or (not= expected-timeout-ms
                   (long (.-time-out ^Client retry-client)))
             (not= expected-retry-timeout-ms
                   (long (:ha-write-retry-timeout-ms settings)))))))

#_{:clj-kondo/ignore [:unused-private-var]}
(defn- cache-retry-client!
  [client endpoint retry-client]
  (routing/cache-retry-client!
    client endpoint retry-client check-retry-parent-open!))

(defn- retry-client-disconnected?
  [retry-client]
  (and retry-client
       (inl/implements-protocol? IClient retry-client)
       (disconnected? retry-client)))

(defn- dispose-retry-client!
  [client disconnect-fn]
  (if (instance? IClientInternals client)
    (.disposeClient ^IClientInternals client)
    (disconnect-fn client)))

(defn- evict-retry-client!
  [client endpoint disconnect-fn]
  (routing/evict-retry-client! client endpoint disconnect-fn
                               dispose-retry-client!))

#_{:clj-kondo/ignore [:unused-private-var]}
(defn- disconnect-retry-clients!
  [client disconnect-fn]
  (routing/disconnect-retry-clients! client disconnect-fn
                                     dispose-retry-client!))

(def ^:private retry-client-ops
  {:check-retry-parent-open! check-retry-parent-open!
   :recovery-state (fn [client]
                     (let [state (client-state client)]
                       [(.-closed state) (.-creating state)]))
   :client? #(inl/implements-protocol? IClient %)
   :get-pool #'get-pool
   :open-database #'open-database
   :retry-client-disconnected? retry-client-disconnected?
   :retry-client-timeout-mismatch? retry-client-timeout-mismatch?
   :dispose-client! dispose-retry-client!})

#_{:clj-kondo/ignore [:unused-private-var]}
(defn- prepare-retry-client
  [req retry-context host port disconnect-fn new-client-fn]
  (routing/prepare-retry-client
    req retry-context host port disconnect-fn new-client-fn retry-client-ops))

(defn- attempt-ha-endpoint-request
  [req retry-context host port request-fn disconnect-fn new-client-fn]
  (routing/attempt-ha-endpoint-request
    req retry-context host port request-fn disconnect-fn new-client-fn
    retry-client-ops))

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
  (routing/try-preferred-write
    client req retry-context request-fn disconnect-fn new-client-fn retry-fn
    preferred-ha-endpoint attempt-ha-endpoint-request
    set-preferred-ha-endpoint! clear-preferred-ha-endpoint!))

(defn ^:no-doc ^:redef retry-ha-write-request
  "Internal retry API: handle a failed write using the client's HA settings.
  Returns the successful result and remembers its endpoint. Raises a normal
  request error if the rejection is not retryable, retries are disabled, or the
  deadline expires. An ambiguous unprotected write raises
  :ha/write-indeterminate.
  Optional request-fn takes [client request] and returns a wire
  response; remote stores supply it to replay copy-in payloads. Transaction
  results are decoded with their database and schema metadata before returning."
  ([client req message err-data]
   (retry-ha-write-request client req message err-data request))
  ([client req message err-data request-fn]
   (if-let [retry-context (and (retryable-ha-write-reject? err-data)
                               (client-retry-context client))]
     (#'retry-ha-write-request*
      req message err-data retry-context request-fn disconnect
      #'new-client-for-endpoint
      #(#'set-preferred-ha-endpoint! client %))
     (raise-normal-request-error req message err-data nil))))

(defn- other-endpoints [{:keys [host port]} endpoints]
  (let [self (ha/endpoint-key host port)]
    (filterv #(not= self %) endpoints)))

(defn ^:no-doc retry-ha-transport-failure
  "Internal retry API for replay-safe remote writes after a transport failure.
  The caller must establish replay safety (for example, a client operation ID).
  request-fn takes [client request] and returns a wire response. Tries known
  endpoints other than the failed client's endpoint. Returns a command-complete
  response with transaction metadata, or nil when no retry is available.
  Decoding errors, indeterminate writes, and exhausted retries propagate."
  [client req request-fn known-endpoints throwable]
  (when (or (nv/decoding-error? throwable) (ha/write-indeterminate? throwable))
    (throw throwable))
  (when-let [retry-context (client-retry-context client)]
    (let [retry-endpoints (other-endpoints retry-context known-endpoints)]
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
                retry-context request-fn disconnect #'new-client-for-endpoint
                #(#'set-preferred-ha-endpoint! client %))]
          (cond-> {:type :command-complete :result retry-result}
            (map? retry-result)
            (merge (select-keys retry-result [:db-info :new-attributes]))))))))

(declare routing-ops)

(defn ^:no-doc request-ha-open
  "Open an explicit transaction using one deadline through HA routing and
  recovery. The caller then pins data and control operations to the selected
  session using active-ha-request-client."
  [client req]
  (call-with-request client req #(routing/open-transaction
                                  client req routing-ops)))

(defn- try-preferred-ha-read-request*
  [client req routing-context request-fn disconnect-fn new-client-fn]
  (routing/try-preferred-read
    client req routing-context request-fn disconnect-fn new-client-fn
    preferred-ha-read-endpoint attempt-ha-endpoint-request
    clear-preferred-ha-read-endpoint!))

(defn- retry-ha-read-request*
  [client req message routing-context known-endpoints
   request-fn disconnect-fn new-client-fn]
  (when-let [db-name (ha/request-db-name req)]
    (let [endpoints       (or known-endpoints
                              (known-ha-db-endpoints client db-name))
          retry-endpoints (other-endpoints routing-context endpoints)]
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
      request
      disconnect
      new-client-for-endpoint)))

(defn- retry-ha-read-reject
  ([client req message err-data]
   (retry-ha-read-reject client req message err-data request))
  ([client req message err-data send!]
   (when-let [db-name (ha/request-db-name req)]
     (when-let [routing-context (client-routing-context client)]
       (retry-ha-write-request*
         req message err-data routing-context send! disconnect
         new-client-for-endpoint
         #(set-preferred-ha-read-endpoint! client db-name %))))))

(def ^:private routing-ops
  {:request #'request
   :disconnect #'disconnect
   :client-routing-context client-routing-context
   :client-retry-context #'client-retry-context
   :preferred-ha-read-endpoint preferred-ha-read-endpoint
   :read-preferred-ha-endpoint read-preferred-ha-endpoint
   :clear-preferred-ha-endpoint! clear-preferred-ha-endpoint!
   :try-preferred-ha-read-request* try-preferred-ha-read-request*
   :try-preferred-ha-write-request* #'try-preferred-ha-write-request*
   :new-client-for-endpoint #'new-client-for-endpoint
   :attempt-ha-endpoint-request attempt-ha-endpoint-request
   :cache-known-ha-db-endpoints! cache-known-ha-db-endpoints!
   :known-ha-db-endpoints known-ha-db-endpoints
   :retry-ha-write-request #'retry-ha-write-request
   :retry-ha-read-reject retry-ha-read-reject
   :retry-ha-read-request retry-ha-read-request})

(defn- checked-result [req {:keys [type result message err-data]}]
  (if (= type :command-complete)
    result
    (response/raise-request-error req message err-data nil)))

(defn- reserve-reader! [^Client client req]
  (session/request-bound! client req (.-host client) (.-port client)
                          (assoc exchange-ops :reserve-reader? true)))

(defn- open-snapshot! [client db-name db-type floor min-lsn]
  ;; Session recovery and HA routing end before the callback starts.
  (let [req (cond-> {:type :open-read-transaction :args [db-name]
                     :db-type db-type :writing? false}
              floor (assoc :ha-read-min-tx floor)
              min-lsn (assoc :ha-min-lsn min-lsn))]
    (with-request client req
      (if min-lsn
        (checked-result req (reserve-reader! client req))
        (let [preferred
              (when (preferred-ha-read-endpoint client db-name)
                (try-preferred-ha-read-request*
                  client req (client-routing-context client)
                  reserve-reader! disconnect new-client-for-endpoint))]
          (if (:handled? preferred)
            (:result preferred)
            (let [{:keys [message err-data] :as reply}
                  (reserve-reader! client req)]
              (or (when (ha/retryable-ha-read-reject? err-data)
                    (retry-ha-read-reject client req message err-data
                                          reserve-reader!))
                  (checked-result req reply)))))))))

(defn- close-snapshot! [{:keys [client db-name] :as scope}]
  (let [req {:type :close-read-transaction :args [db-name] :writing? false}]
    (with-request client req
      (cr/check! :request)
      (checked-result req (snapshot-exchange! scope req)))))

(defn- run-snapshot! [{:keys [pool connection] :as scope} f]
  (let [failure (volatile! nil)]
    (try
      (snapshot/with-scope scope f)
      (catch Throwable t
        (vreset! failure t)
        (throw t))
      (finally
        (try
          (close-snapshot! scope)
          (catch Throwable t
            ;; Never return an unconfirmed reader to the pool.
            (cr/cleanup-after-failure! t #(close connection))
            (if-let [^Throwable primary @failure]
              (when-not (identical? primary t) (.addSuppressed primary t))
              (throw t)))
          (finally (release-connection pool connection)))))))

(defn ^:no-doc with-read-transaction
  ([client db-name db-type writing? floor f]
   (with-read-transaction client db-name db-type writing? floor nil f))
  ([client db-name db-type writing? floor min-lsn f]
   (let [active (snapshot/current client db-name)
         scope  {:client client :db-name db-name}]
     (when (and min-lsn
                (or active writing?)
                (< (long (or (:ha-snapshot-lsn active) 0)) (long min-lsn)))
       (raise "The active transaction cannot satisfy this LSN floor"
              {:error :ha/read-rejected :reason :read-lsn-not-satisfied}))
     (cond
       active (snapshot/with-scope active f)
       ;; A writer already owns a session and includes staged changes.
       writing? (snapshot/with-scope scope f)
       :else
       (let [reader (open-snapshot! client db-name db-type floor min-lsn)]
         (run-snapshot! (merge scope reader) f))))))

(defn- normal-request-impl
  [client call args writing? prepared-request]
  (routing/normal-request client call args writing? prepared-request
                          *ha-read-min-tx* routing-ops))

(defn- normal-request*
  ([client call args] (normal-request* client call args false))
  ([client call args writing?] (normal-request* client call args writing? nil))
  ([client call args writing? prepared-request]
   (with-request client {:type call :args args :writing? writing?}
     (cr/check! :request)
     (let [scope   (snapshot/current client (first args))
           _       (snapshot/check-request! scope call writing?)
           cache   (when (and
                           (nil? scope)
                           (not writing?)
                           (read-cache/cacheable-call? call args)
                           ;; Receiver bindings can change without storage
                           ;; commit.
                           (not (native-reader-bound? client (first args))))
                     (request-read-cache client (first args)))
           execute #(normal-request-impl client call args writing?
                                         prepared-request)]
       (cond
         (:connection scope)
         (let [req (cond-> {:type call :args args :writing? false}
                     prepared-request
                     (with-meta (.-metadata ^Request prepared-request)))]
           (checked-result req (request client req)))

         (and cache
              (not (disconnected? client)))
         (read-cache/read-result
           cache [call args] c/*remote-db-last-modified-check-interval-ms*
           #(normal-request-impl client :kv-read-cache-token [(first args)]
                                 false nil)
           execute)
         :else (execute))))))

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
     (remember-index-options! client call args)
     result)))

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
  (doseq [^AtomicReference options (.values connection-wire-opts)]
    (.set options (p/default-wire-opts)))
  (.clear connection-wire-opts)
  (locking client-state-refs
    (doseq [^ClientState state (.keySet client-state-refs)]
      (.set ^AtomicReference (.-readers state) nil)
      (.set ^AtomicReference (.-admin-support state) nil)
      (when-let [caches (.get ^AtomicReference (.-read-caches state))]
        (.clear ^ConcurrentHashMap caches))
      (.clear ^ConcurrentHashMap (.-read-endpoints state))
      (.set ^AtomicReference (.-retry-settings state) nil)
      (.set ^AtomicReference (.-endpoint state) nil)))
  (doseq [^Map m [fallback-client-states ha-retry-clients
                  ha-known-db-endpoints ha-retry-open-targets
                  ha-retry-disabled-clients ha-write-retry-settings
                  index-open-options]]
    (.clear m))
  nil)

(defn ^:no-doc parse-user-info
  [^URI uri]
  (when-let [user-info (.getUserInfo uri)]
    (let [idx (.indexOf user-info ":")]
      (when (and (pos? idx)
                 (< idx (dec (count user-info))))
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
    (let [pool (get-pool client)]
      [(.-host ^Client client) (.-port ^Client client) (get-id client)
       (when (instance? ConnectionPool pool)
         (.get ^AtomicLong (.-generation ^ConnectionPool pool)))
       pool])))

(defn- remember-admin-support!
  [client session result]
  (when (and session
             (= session (admin-session client))
             (set? (:admin-capabilities result)))
    (.set ^AtomicReference (.-admin-support (client-state client))
          {:session session :capabilities (:admin-capabilities result)})))

(defn- admin-support-for-pool?
  [client req pool]
  (let [{:keys [session capabilities]}
        (.get ^AtomicReference (.-admin-support (client-state client)))]
    (and session
         (identical? pool (peek session))
         (= session (admin-session client))
         (every? #(contains? capabilities %)
                 (:admin-required-capabilities req)))))

(defn- ensure-admin-support!
  [client req]
  (session/ensure-admin-support!
    client req #'request admin-session remember-admin-support!
    (fn [client req]
      (and (instance? Client client)
           (admin-support-for-pool? client req (get-pool client))))))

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
   (let [state  (client-state client)
         maintenance
         (cond-> maintenance
           (true? (:ha-peer-open? opts))
           (assoc :ha-peer-open? true))
         cache-options
         (merge (.get ^AtomicReference
                      (.-read-cache-options state))
                (:client-opts opts))

         _      (when-let [registry (get-in opts [:runtime-opts :udf-registry])]
                  (.put (native-reader-cache client) db-name
                        (udf/native-value-reader registry)))

         ;; Runtime handles belong to the caller and must never cross the wire.
         opts   (dissoc (or opts (get (.get index-open-options client)
                                      [db-name db-type]))
                        :runtime-opts :client-opts :ha-peer-open?)
         result (session/open-database!
                  request client db-name db-type schema opts return-db-info?
                  maintenance)]
     (when (#{c/db-store-kv c/db-store-datalog} db-type)
       (.putIfAbsent (client-read-caches client) db-name
                     (read-cache/read-cache
                       (or (:read-cache-limit cache-options)
                           (:cache-limit opts) 512)
                       (:read-cache-check-interval-ms cache-options))))
     (when (#{"engine" "index"} db-type)
       (remember-index-options! client
                                (if (= db-type "index")
                                  :new-vector-index :new-search-engine)
                                [db-name opts]))
     (cache-known-ha-db-endpoints!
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
  * `:time-out` bounds request transport and coordination waits, default 60000
    ms.
  Checkout, registration, renewal, reopening and retries of retryable
  `:server/busy` responses share its remaining budget, including without HA.
  Synchronous DNS and codec callbacks cannot be preempted, but their elapsed
  time
  consumes the budget and an overrun prevents further network work.
  * `:wire-compression` selects `:none` (default) or `:zstd`, in both
    directions.
  * `:wire-compression-threshold` sets the minimum serialized payload bytes.
  * `:wire-compression-level` sets the Zstd level (default 3).
  * `:max-message-size` limits received payloads before and after decompression
  (default 64 MiB, excluding the five-byte frame header).
  * `:read-cache-limit` bounds cached KV and schema results per database
  (default 512; 0 disables retention).
  * `:read-cache-check-interval-ms` allows cached KV and schema reads to reuse
  their last freshness check for this interval. When omitted, uses
  `constants/*remote-db-last-modified-check-interval-ms*` (default 0).
  These settings are captured at creation and retained when connections
  reconnect.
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
   (let [wire-options (p/client-wire-opts opts)
         uri          (URI. uri-str)
         {:keys [username password]}
         (parse-user-info uri)

         host         (.getHost uri)
         port         (parse-port uri)
         client-id    (authenticate host port username password time-out)
         pool         (new-connectionpool host port client-id pool-size time-out
                                          wire-options)]
     (initialize-client!
       pool
       #(->Client username password host port pool-size time-out client-id pool)
       (fn [client]
         (.set ^AtomicReference (.-read-cache-options (client-state client))
               (select-keys opts [:read-cache-limit
                                  :read-cache-check-interval-ms]))
         (set-client-ha-write-retry-settings! client time-out opts))))))

(defn ^:no-doc wire-client-options
  "Connection policy expressed as client options, for derived clients."
  [client]
  (when (instance? Client client)
    (let [opts    (pool-wire-options (get-pool client))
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
  (when-not (disconnected? client)
    (disconnect client)))

(defn ^:no-doc dedicated-transaction-client
  "Keep explicit transactions off the ordinary request pool, including a
  one-connection pool. Its slot is returned between transaction commands, so
  sharing it would let unrelated callers use the transaction owner's socket."
  [client]
  (if (instance? Client client)
    (let [^Client client client
          username       (.-username client)
          password       (.-password client)
          host           (.-host client)
          port           (.-port client)
          time-out       (.-time-out client)
          ha-settings    (client-ha-write-retry-settings client)
          client-id      (authenticate host port username password time-out)
          pool           (new-connectionpool
                           host port client-id 1 time-out
                           (pool-wire-options (get-pool client)))]
      (initialize-client!
        pool
        #(->Client username password host port 1 time-out client-id pool)
        #(-> %
             (set-client-ha-write-retry-settings! time-out ha-settings)
             (inherit-native-readers! client)
             (inherit-index-options! client)
             (as-> tx-client (sync-ha-routing! client tx-client)))))
    client))

;; we do input validation and normalization in the server, as
;; 3rd party clients may be written

(defn create-user
  "Create a user that can login. `username` will be converted to Kebab case
  (i.e. all lower case and words connected with dashes)."
  [client username password]
  (normal-request client :create-user [username password]))

(defn reset-password
  "Reset a user's password."
  [client username password]
  (normal-request client :reset-password [username password]))

(defn drop-user
  "Delete a user."
  [client username]
  (normal-request client :drop-user [username]))

(defn list-users
  "List all users."
  [client]
  (normal-request client :list-users []))

(defn create-role
  "Create a role. `role-key` is a keyword."
  [client role-key]
  (normal-request client :create-role [role-key]))

(defn drop-role
  "Delete a role. `role-key` is a keyword."
  [client role-key]
  (normal-request client :drop-role [role-key]))

(defn list-roles
  "List all roles."
  [client]
  (normal-request client :list-roles []))

(defn create-database
  "Create a database. `db-type` can be `:datalog` or `:key-value`.
  `db-name` will be converted to Kebab case (i.e. all lower case and
  words connected with dashes)."
  [client db-name db-type]
  (normal-request client :create-database [db-name db-type]))

(defn close-database
  "Force close a database. Connected clients that are using it
  will be disconnected.

  See [[disconnect-client]]"
  [client db-name]
  (normal-request client :close-database [db-name]))

(defn drop-database
  "Delete a database. May not be successful if currently in use.

  See [[close-database]]"
  [client db-name]
  (normal-request client :drop-database [db-name]))

(defn list-databases
  "List all databases."
  [client]
  (normal-request client :list-databases []))

(defn replica-status
  "Return async read-replica status for an open database."
  [client db-name]
  (normal-request client :replica-status [db-name]))

(defn ha-update-membership!
  "Operator-driven consensus HA membership update for an open database.

  `spec` may include `:ha-members`, `:ha-control-plane {:voters [...]}`,
  `:ha-control-plane-voters`, `:expected-membership-hash`, `:clear-leases?`,
  `:replace-voters?`, and `:timeout-ms`."
  [client db-name spec]
  (normal-request client :ha-update-membership! [db-name spec]))

(defn list-databases-in-use
  "List databases that are in use."
  [client]
  (normal-request client :list-databases-in-use []))

(defn ^:no-doc endpoint-request
  "Use this client's endpoint, without HA discovery or routing."
  ([client call args]
   (endpoint-request client {:type call :args args :writing? false}))
  ([client req]
   (let [session                                (admin-session client)
         {:keys [type message result err-data]} (request client req)]
     (if (= type :error-response)
       (raise-normal-request-error req message err-data nil)
       (do
         (when (= :admin-status (:type req))
           (remember-admin-support! client session result))
         result)))))

(defn admin-status
  "Inspect a named database on the contacted endpoint without opening it.
  Set :runtime? false for catalog identity and supported admin capabilities
  only."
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
    (call-with-request
      client req
      #(try (endpoint-request client req)
            (catch Exception e
              (throw
                (ex-info (ex-message e)
                         (assoc (ex-data e) :admin/maintenance-sent?
                                (cr/exchanged?)) e)))))))

(defn copy-to-file
  "Receive an LMDB payload into an explicit incomplete file using bounded
  memory.
  The parent directory must exist. Destination bytes may be truncated on a
  pre-header retry; after a header, failures never replay the transfer.

  Options: :compact?, :require-binary?, :sink-factory (Path -> owned
  SeekableByteChannel), and :version-file (defaults to VERSION beside the data
  file; nil skips it). VERSION uses the server's :copy-meta :storage-version,
  which must be present and valid. It is written only after integrity validation
  and successful sink close. Legacy base64 is retained for ordinary callers.
  :standalone? requires guarded standalone-copy support before any copy
  request."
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
     (call-with-request
       client req
       (fn []
         (file-copy/receive-file-response!
           req file version-file opts #(request client %)))))))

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
  (normal-request client :assign-role [role-key username]))

(defn withdraw-role
  "Withdraw a role from a user. "
  [client role-key username]
  (normal-request client :withdraw-role [role-key username]))

(defn list-user-roles
  "List the roles assigned to a user. "
  [client username]
  (normal-request client :list-user-roles [username]))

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
  (normal-request client :grant-permission
                  [role-key perm-act perm-obj perm-tgt]))

(defn revoke-permission
  "Revoke a permission from a role.

  See [[grant-permission]]."
  [client role-key perm-act perm-obj perm-tgt]
  (normal-request client :revoke-permission
                  [role-key perm-act perm-obj perm-tgt]))

(defn list-role-permissions
  "List the permissions granted to a role.

  See [[grant-permission]]."
  [client role-key]
  (normal-request client :list-role-permissions [role-key]))

(defn list-user-permissions
  "List the permissions granted to a user through the roles assigned."
  [client username]
  (normal-request client :list-user-permissions [username]))

(defn query-system
  "Issue arbitrary Datalog query to the system database on the server.
  Note that unlike `q` function, the arguments here should NOT include db,
  as the server will supply it."
  [client query & arguments]
  (normal-request client :query-system [query arguments]))

(defn show-clients
  "Show information about the currently connected clients on the server."
  [client]
  (normal-request client :show-clients []))

(defn disconnect-client
  "Force disconnect a client from the server."
  [client client-id]
  (assert (instance? UUID client-id) "")
  (normal-request client :disconnect-client [client-id]))

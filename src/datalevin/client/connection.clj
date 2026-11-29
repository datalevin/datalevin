;;
;; Copyright (c) Huahai Yang. All rights reserved.
;; The use and distribution terms for this software are covered by the
;; Eclipse Public License 2.0 (https://opensource.org/license/epl-2-0)
;; which can be found in the file LICENSE at the root of this distribution.
;; By using this software in any fashion, you are agreeing to be bound by
;; the terms of this license.
;; You must not remove this notice, or any other, from this software.
;;
;; Socket ownership, framing, wire negotiation, and registration.
;; Loaded by datalevin.client to keep its JVM class and Var names.
(in-ns 'datalevin.client)

#_{:clj-kondo/ignore [:duplicate-require]}
(require
  '[datalevin.buffer :as bf]
  '[datalevin.client.request :as cr]
  '[datalevin.client.transport :as transport]
  '[datalevin.constants :as c]
  '[datalevin.native-value :as nv]
  '[datalevin.prepared :as prepared]
  '[datalevin.protocol :as p]
  '[datalevin.protocol.context :as context]
  '[datalevin.util :refer [raise]])

(import
  '[java.net InetSocketAddress]
  '[java.nio ByteBuffer]
  '[java.nio.channels Selector SocketChannel]
  '[java.util LinkedHashMap]
  '[java.util.concurrent ConcurrentHashMap TimeUnit]
  '[java.util.concurrent.atomic AtomicBoolean AtomicReference]
  '[java.util.concurrent.locks ReentrantLock])

(defprotocol ^:no-doc IConnection
  (send-n-receive [conn msg]
    "Send a message to server and return the response, a blocking call")
  (send-only [conn msg] "Send a message without waiting for a response")
  (receive [conn] "Receive a message, a blocking call")
  (close [conn]))

(definterface IConnectionIO
  (exchange [message wire-options])
  (releaseBuffers []))

(defonce ^:private ^ConcurrentHashMap connection-wire-opts
  ;; Lifecycle/reset registry only. I/O reads the connection's own reference.
  (ConcurrentHashMap.))

(defn- clear-conn-wire-opts!
  [^SocketChannel ch]
  (.remove connection-wire-opts ch))

(defmacro ^:private with-connection-io
  [[lock closed released cleanup timeout] & body]
  `(let [^ReentrantLock lock# ~lock]
     (try
       (when-not (.tryLock lock# (cr/remaining-ms ~timeout)
                           TimeUnit/MILLISECONDS)
         (raise "Timeout waiting for connection I/O"
                {:error :socket/timeout}))
       (catch InterruptedException error#
         (.interrupt (Thread/currentThread))
         (throw error#)))
     (try
       (when (.get ^AtomicBoolean ~closed)
         (raise "Socket channel is closed." {}))
       ~@body
       (finally
         (try
           (when (and (.get ^AtomicBoolean ~closed)
                      (.compareAndSet ^AtomicBoolean ~released false true))
             ~cleanup)
           (finally (.unlock lock#)))))))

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
    (with-connection-io [io-lock closed context-closed
                         (.releaseBuffers this) time-out]
      (cr/with-wire-request msg
        (try
          (transport/exchange-request! this msg (.get wire-options)
                                       prepared-handles exchange-message!)
          (catch Exception e
            (when (nv/decoding-error? e) (throw e))
            (throw (ex-info (str "Error sending message and receiving response: "
                                 (ex-message e))
                            (assoc (ex-data e) :msg msg) e)))))))

  (send-only [this msg]
    (with-connection-io [io-lock closed context-closed (.releaseBuffers this)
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
      (with-connection-io [io-lock closed context-closed (.releaseBuffers this)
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
              (clear-conn-wire-opts! ch)))))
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
                                           (clear-conn-wire-opts! ch))))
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

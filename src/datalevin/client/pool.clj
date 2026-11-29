;;
;; Copyright (c) Huahai Yang. All rights reserved.
;; The use and distribution terms for this software are covered by the
;; Eclipse Public License 2.0 (https://opensource.org/license/epl-2-0)
;; which can be found in the file LICENSE at the root of this distribution.
;; By using this software in any fashion, you are agreeing to be bound by
;; the terms of this license.
;; You must not remove this notice, or any other, from this software.
;;
;; Connection checkout, replacement, and pool shutdown.
;; Loaded by datalevin.client to keep its JVM class and Var names.
(in-ns 'datalevin.client)

(alias 'client 'datalevin.client)

#_{:clj-kondo/ignore [:duplicate-require]}
(require
  '[datalevin.client.request :as cr]
  '[datalevin.protocol :as p]
  '[datalevin.util :refer [raise]])

(import
  '[java.nio ByteBuffer]
  '[java.nio.channels SocketChannel]
  '[java.util.concurrent ConcurrentHashMap]
  '[java.util.concurrent.atomic AtomicBoolean AtomicInteger AtomicLong AtomicReference])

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
  (let [^SocketChannel ch (.-ch conn)]
    (and (.isOpen ch)
         (try
           (let [blocking? (.isBlocking ch)
                 ^ByteBuffer probe (.-probe-bf conn)]
             (try
               (when blocking? (.configureBlocking ch false))
               (.clear probe)
               (zero? (.read ch probe))
               (finally
                 (when (and blocking? (.isOpen ch))
                   (.configureBlocking ch true)))))
           (catch Exception _ false)))))

(deftype ^:no-doc ConnectionSlot [^AtomicReference connection
                                  ^AtomicBoolean borrowed?])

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
    (locking this
      (when (.compareAndSet closed? false true)
        (locking waiters (.notifyAll waiters))
        (let [failure (volatile! nil)]
          (doseq [^ConnectionSlot slot slots]
            (when-let [conn (.getAndSet ^AtomicReference (.-connection slot)
                                        nil)]
              (try
                (client/close conn)
                (catch Throwable t
                  (if-let [primary @failure]
                    (when-not (identical? primary t)
                      (.addSuppressed ^Throwable primary t))
                    (vreset! failure t))))))
          (.clear owners)
          (.remove preferred)
          (when-let [t @failure] (throw t))))))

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

(defn- claim-connection-slot
  "Prefer this worker's last socket, without reserving it between requests."
  [^ConnectionPool pool]
  (let [^objects slots (.-slots pool)
        ^ThreadLocal preferred (.-preferred pool)
        index (.get preferred)
        ^ConnectionSlot previous (when index (aget slots (int index)))]
    (if (and previous
             (.compareAndSet ^AtomicBoolean (.-borrowed? previous) false true))
      previous
      (loop [i 0]
        (when (< i (alength slots))
          (let [^ConnectionSlot slot (aget slots i)]
            (if (.compareAndSet ^AtomicBoolean (.-borrowed? slot) false true)
              (do (.set preferred (Integer/valueOf (int i))) slot)
              (recur (inc i)))))))))

(defn- await-connection-slot
  [^ConnectionPool pool]
  (let [budget                 (cr/current)
        ^AtomicInteger waiters (.-waiters pool)
        deadline               (+ (System/nanoTime)
                                  (* 1000000 (long (.-time-out pool))))]
    (locking waiters
      (.incrementAndGet waiters)
      (try
        (loop []
          (cr/check! :checkout)
          (check-pool-open! pool)
          ;; Recheck after publishing the waiter so a concurrent release
          ;; between the first scan and this monitor cannot be lost.
          (or (claim-connection-slot pool)
              (let [remaining (- (if budget
                                   (min deadline (cr/deadline))
                                   deadline)
                                 (System/nanoTime))]
                (when (<= remaining 0)
                  (raise "Timeout in obtaining a connection" {}))
                (.wait waiters (quot remaining 1000000)
                       (int (rem remaining 1000000)))
                (recur))))
        (finally (.decrementAndGet waiters))))))

(defn- install-pool-connection!
  [^ConnectionPool pool ^ConnectionSlot slot conn]
  (let [^AtomicReference reference (.-connection slot)
        ^ConcurrentHashMap owners (.-owners pool)]
    (when-let [previous (.get reference)]
      (.incrementAndGet ^AtomicLong (.-generation pool))
      (.remove owners previous))
    (.put owners conn slot)
    (.set reference conn))
  conn)

(defn- replace-pool-connection
  [^ConnectionPool pool ^ConnectionSlot slot conn]
  (client/close conn)
  (let [replacement (client/new-registered-connection
                      (.-host pool) (.-port pool) (.-client-id pool)
                      (.-time-out pool) (.-wire-options pool))]
    (try
      ;; Registration can block. Only publication and shutdown share a monitor.
      (locking pool
        (cr/check! :registration)
        (check-pool-open! pool)
        (install-pool-connection! pool slot replacement))
      (catch Throwable t
        (cr/cleanup-after-failure! t #(client/close replacement))
        (throw t)))))

(defn- borrow-connection
  [^ConnectionPool pool probe?]
  (cr/check! :checkout)
  (check-pool-open! pool)
  (let [^ConnectionSlot slot (or (claim-connection-slot pool)
                                 (await-connection-slot pool))]
    (try
      (let [^datalevin.client.Connection conn
            (.get ^AtomicReference (.-connection slot))
            _ (check-pool-open! pool)
            conn (if (if probe?
                       (connection-ready? conn)
                       (.isOpen ^SocketChannel (.-ch conn)))
                   conn
                   (replace-pool-connection pool slot conn))]
        (check-pool-open! pool)
        conn)
      (catch Throwable t
        ;; Failed replacement retains the old slot, allowing a later borrower
        ;; to retry registration without shrinking the pool.
        (.set ^AtomicBoolean (.-borrowed? slot) false)
        (let [^AtomicInteger waiters (.-waiters pool)]
          (when (pos? (.get waiters))
            (locking waiters (.notify waiters))))
        (throw t)))))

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
                                               time-out wire-options)
         ^objects slots       (.-slots pool)]
     (try
       (dotimes [i pool-size]
         (let [conn (client/new-registered-connection host port client-id time-out
                                               wire-options)]
           (install-pool-connection! pool (aget slots i) conn)))
       pool
       (catch Throwable t
         ;; A server can disappear while the initial pool is being populated.
         ;; Do not leak connections that were established earlier in the loop.
         (cr/cleanup-after-failure! t #(close-pool pool))
         (throw t))))))

;;
;; Copyright (c) Huahai Yang. All rights reserved.
;; The use and distribution terms for this software are covered by the
;; Eclipse Public License 2.0 (https://opensource.org/license/epl-2-0)
;; which can be found in the file LICENSE at the root of this distribution.
;; By using this software in any fashion, you are agreeing to be bound by
;; the terms of this license.
;; You must not remove this notice, or any other, from this software.
;;
(ns ^:no-doc datalevin.client.connection
  "Socket I/O locking and connection-local wire state."
  (:require
   [datalevin.client.request :as cr]
   [datalevin.util :refer [raise]])
  (:import
   [java.nio ByteBuffer]
   [java.nio.channels SocketChannel]
   [java.util.concurrent ConcurrentHashMap TimeUnit]
   [java.util.concurrent.atomic AtomicBoolean]
   [java.util.concurrent.locks ReentrantLock]))

(defonce ^ConcurrentHashMap connection-wire-opts
  ;; Lifecycle/reset registry only. I/O reads the connection's own reference.
  (ConcurrentHashMap.))

(defn clear-wire-options!
  [^SocketChannel ch]
  (.remove connection-wire-opts ch))

(defmacro with-connection-io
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

(defn ready?
  "Probe an exclusively borrowed idle socket for a pending FIN."
  [^SocketChannel ch ^ByteBuffer probe]
  (and (.isOpen ch)
       (try
         (let [blocking? (.isBlocking ch)]
           (try
             (when blocking? (.configureBlocking ch false))
             (.clear probe)
             (zero? (.read ch probe))
             (finally
               (when (and blocking?
                          (.isOpen ch))
                 (.configureBlocking ch true)))))
         (catch Exception _ false))))

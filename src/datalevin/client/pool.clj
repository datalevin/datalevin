;;
;; Copyright (c) Huahai Yang. All rights reserved.
;; The use and distribution terms for this software are covered by the
;; Eclipse Public License 2.0 (https://opensource.org/license/epl-2-0)
;; which can be found in the file LICENSE at the root of this distribution.
;; By using this software in any fashion, you are agreeing to be bound by
;; the terms of this license.
;; You must not remove this notice, or any other, from this software.
;;
(ns ^:no-doc datalevin.client.pool
  "Connection slot selection, waiters, and pool shutdown."
  (:require
   [datalevin.client.request :as cr]
   [datalevin.util :refer [raise]])
  (:import
   [java.util.concurrent ConcurrentHashMap]
   [java.util.concurrent.atomic AtomicBoolean AtomicInteger]))

(defn claim-slot
  "Prefer the worker's last slot without reserving it between requests."
  [^objects slots ^ThreadLocal preferred try-claim!]
  (let [index    (.get preferred)
        previous (when index (aget slots (int index)))]
    (if (and previous
             (try-claim! previous))
      previous
      (loop [i 0]
        (when (< i (alength slots))
          (let [slot (aget slots i)]
            (if (try-claim! slot)
              (do (.set preferred (Integer/valueOf (int i))) slot)
              (recur (inc i)))))))))

(defn await-slot
  [^AtomicInteger waiters time-out check-open! claim!]
  (let [budget   (cr/current)
        deadline (+ (System/nanoTime) (* 1000000 (long time-out)))]
    (locking waiters
      (.incrementAndGet waiters)
      (try
        (loop []
          (cr/check! :checkout)
          (check-open!)
          ;; Recheck after publishing the waiter so a concurrent release
          ;; between the first scan and this monitor cannot be lost.
          (or (claim!)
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

(defn close!
  "Retire all transports after closing admission and waking pool waiters."
  [pool ^AtomicBoolean closed? ^AtomicInteger waiters slots
   ^ConcurrentHashMap owners ^ThreadLocal preferred take-connection!
   close-connection!]
  (locking pool
    (when (.compareAndSet closed? false true)
      (locking waiters (.notifyAll waiters))
      (let [failure (volatile! nil)]
        (doseq [slot slots]
          (when-let [conn (take-connection! slot)]
            (try
              (close-connection! conn)
              (catch Throwable t
                (if-let [primary @failure]
                  (when-not (identical? primary t)
                    (.addSuppressed ^Throwable primary t))
                  (vreset! failure t))))))
        (.clear owners)
        (.remove preferred)
        (when-let [t @failure] (throw t))))))

(defn replace-connection!
  [pool connection close-connection! register! publish!]
  (close-connection! connection)
  (let [replacement (register!)]
    (try
      ;; Registration can block. Only publication and shutdown share a monitor.
      (locking pool
        (cr/check! :registration)
        (publish! replacement))
      (catch Throwable t
        (cr/cleanup-after-failure! t #(close-connection! replacement))
        (throw t)))))

(defn borrow!
  [pool probe? {:keys [check-open! claim-slot! await-slot! slot-connection
                       usable? replace! abandon-slot!]}]
  (cr/check! :checkout)
  (check-open! pool)
  (let [slot (or (claim-slot! pool) (await-slot! pool))]
    (try
      (let [conn (slot-connection slot)
            _    (check-open! pool)
            conn (if (usable? conn probe?) conn (replace! pool slot conn))]
        (check-open! pool)
        conn)
      (catch Throwable t
        ;; Failed replacement leaves the slot available for another attempt.
        (abandon-slot! pool slot)
        (throw t)))))

(defn populate!
  [pool slots register! install! close-pool!]
  (try
    (doseq [slot slots]
      (install! pool slot (register!)))
    pool
    (catch Throwable t
      (cr/cleanup-after-failure! t #(close-pool! pool))
      (throw t))))

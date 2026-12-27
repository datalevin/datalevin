;;
;; Copyright (c) Huahai Yang. All rights reserved.
;; The use and distribution terms for this software are covered by the
;; Eclipse Public License 2.0 (https://opensource.org/license/epl-2-0)
;; which can be found in the file LICENSE at the root of this distribution.
;; By using this software in any fashion, you are agreeing to be bound by
;; the terms of this license.
;; You must not remove this notice, or any other, from this software.
;;
(ns ^:no-doc datalevin.server.event-loop
  "NIO selection, retry backoff and background maintenance loops."
  (:require
   [datalevin.server.connection :as connection]
   [datalevin.server.resources :as resources]
   [datalevin.util :refer [raise]]
   [taoensso.timbre :as log])
  (:import
   [java.nio.channels ClosedSelectorException SelectionKey Selector
    ServerSocketChannel]
   [java.util Iterator]
   [java.util.concurrent CountDownLatch TimeUnit]
   [java.util.concurrent.atomic AtomicBoolean]))

(defn event-loop-backoff-ms
  ^long [failures]
  (min 5000 (bit-shift-left 100 (min 6 (dec (long failures))))))

(defn- log-event-loop-error!
  [phase e failures delay-ms]
  (let [cause (or (ex-cause e) e)]
    (log/warn "Server event loop operation failed"
              {:phase phase :message (ex-message e)
               :cause (ex-message cause) :error-class (.getName (class cause))
               :consecutive-failures failures :retry-in-ms delay-ms})
    (when (= 1 failures)
      (log/warn e "Server operation failure" {:phase phase})))
  (log/debug e "Server event loop failure" {:phase phase}))

(defn- sweep-idle-sessions!
  [server sweep-state sweep!]
  (when (>= (System/nanoTime) (long (:next-ns @sweep-state)))
    (let [failure  (try
                     (sweep! server)
                     nil
                     (catch InterruptedException e (throw e))
                     (catch Exception e e))
          failures (if failure (inc (long (:failures @sweep-state))) 0)
          delay-ms (if failure (event-loop-backoff-ms failures) 1000)]
      (vreset! sweep-state {:failures failures
                           :next-ns (+ (System/nanoTime) (* 1000000 delay-ms))})
      (when failure
        (log-event-loop-error! :idle-sessions failure failures delay-ms)))))

(defn- handle-selected-keys
  [{:keys [^Selector selector server cleanup! accept! read!]}]
  (let [^Iterator iter     (.iterator (.selectedKeys selector))
        accept-error       (volatile! nil)]
    (while (.hasNext iter)
      (let [^SelectionKey skey (.next iter)]
        ;; Remove before invoking callbacks, even if a callback throws or
        ;; cancels the key. A bad connection must not prevent the next one.
        (.remove iter)
        (try
          (when (and (.isValid skey)
                     (.isAcceptable skey))
            (accept! server skey))
          (when (and (.isValid skey)
                     (.isReadable skey))
            (read! server skey))
          (catch ClosedSelectorException e (throw e))
          (catch InterruptedException e (throw e))
          (catch Exception e
            (if (instance? ServerSocketChannel (.channel skey))
              ;; Keep a usable listener and back off after serving other keys.
              (vreset! accept-error e)
              (do
                (resources/close-suppressing!
                  e #(cleanup! server skey))
                (resources/close-suppressing! e #(connection/close! skey))
                (log/warn "Closing failed client event"
                          {:message (ex-message e)})))))))
    (when-let [e @accept-error] (throw e))))

(defn- event-loop
  [ctx backoff-ms wait!]
  (let [^Selector selector     (:selector ctx)
        ^AtomicBoolean running (:running ctx)]
    (loop [failures 0]
      (when (.get running)
        (let [failure
              (try
                (when (.isInterrupted (Thread/currentThread))
                  (throw (InterruptedException.
                           "Server event loop interrupted")))
                (when-not (.isOpen selector) (throw (ClosedSelectorException.)))
                (when-not (.isOpen ^ServerSocketChannel
                                   (:listener ctx))
                  (raise "Server listener is closed"
                         {:error :server/listener-closed}))
                ;; Periodically detect listener closure even without traffic.
                (.select selector 1000)
                (when (.get running)
                  (handle-selected-keys ctx))
                nil
                (catch Exception e
                  (if (or (instance? ClosedSelectorException e)
                          (instance? InterruptedException e)
                          (not (.isOpen selector))
                          (not (.isOpen ^ServerSocketChannel
                                        (:listener ctx))))
                    (throw e)
                    e)))]
          (if failure
            (let [failures (inc failures)
                  delay-ms (long (backoff-ms failures))]
              (when (.get running)
                (log-event-loop-error! :network failure failures delay-ms)
                (wait! (:server ctx) delay-ms))
              (recur failures))
            (recur 0)))))))

(defn- fail-server!
  [ctx t message]
  (when (.compareAndSet ^AtomicBoolean (:running ctx) true false)
    (.countDown ^CountDownLatch (:event-loop-stop (:execution ctx)))
    (log/error t message)
    ;; Cleanup must not await its own executor, or take the lifecycle monitor
    ;; while a concurrent stop holds it and awaits that executor.
    (.start (Thread.
              ^Runnable #(try
                           ((:stop! ctx) (:server ctx))
                           (catch Throwable cleanup-error
                             (log/error cleanup-error
                                        "Server failure cleanup failed")))
              (str "datalevin-server-shutdown-" (:port ctx))))))

(defn run-session-maintenance!
  [ctx sweep!]
  ;; Session persistence and per-client locks can block. They must never own
  ;; the listener thread, even when a large batch expires after a quiet period.
  (let [state (volatile! {:failures 0 :next-ns (System/nanoTime)})]
    (try
      (while (.get ^AtomicBoolean (:running ctx))
        (when (.isInterrupted (Thread/currentThread))
          (throw (InterruptedException.
                   "Server session maintenance interrupted")))
        (sweep-idle-sessions! (:server ctx) state sweep!)
        (.await ^CountDownLatch (:event-loop-stop (:execution ctx))
                (long (max 1 (inc (quot (- (long (:next-ns @state))
                                          (System/nanoTime))
                                       1000000))))
                TimeUnit/MILLISECONDS))
      (catch Throwable t
        (fail-server! ctx
                      t (clojure.core/str
                          "Server session maintenance cannot continue; "
                          "shutting down"))))))

(defn run-connection-maintenance!
  [ctx]
  (let [{:keys [connection-keys connection-limits event-loop-stop]}
        (:execution ctx)
        shortest (min (long (:authentication-timeout-ms connection-limits))
                      (long (:read-timeout-ms connection-limits))
                      (long (:read-transaction-timeout-ms connection-limits))
                      (long (:write-timeout-ms connection-limits)))
        interval (max 1 (min 100 (quot shortest 4)))]
    (try
      (while (.get ^AtomicBoolean (:running ctx))
        (connection/expire! connection-keys)
        (.await ^CountDownLatch event-loop-stop (long interval)
                TimeUnit/MILLISECONDS))
      (catch Throwable t
        (when (.get ^AtomicBoolean (:running ctx))
          (fail-server!
            ctx t "Server connection maintenance failed; shutting down"))))))

(defn run-event-loop!
  [ctx backoff-ms wait!]
  (try
    (event-loop ctx backoff-ms wait!)
    (catch Throwable t
      (fail-server! ctx t
                    "Server event loop cannot continue; shutting down"))))

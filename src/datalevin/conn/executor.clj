;;
;; Copyright (c) Huahai Yang. All rights reserved.
;; The use and distribution terms for this software are covered by the
;; Eclipse Public License 2.0 (https://opensource.org/license/epl-2-0)
;; which can be found in the file LICENSE at the root of this distribution.
;; By using this software in any fashion, you are agreeing to be bound by
;; the terms of this license.
;; You must not remove this notice, or any other, from this software.
;;
(ns ^:no-doc datalevin.conn.executor
  "Shared executor for asynchronous Datalog transactions."
  (:require
   [datalevin.async :as a])
  (:import
   [datalevin.async AsyncExecutor]
   [java.util.concurrent ArrayBlockingQueue ConcurrentHashMap Executors
    LinkedBlockingQueue ThreadPoolExecutor ThreadPoolExecutor$CallerRunsPolicy
    TimeUnit]
   [java.util.concurrent.atomic AtomicBoolean]))

(defonce ^:private transact-async-executor-atom (atom nil))

(defn- new-transact-async-executor
  []
  (let [threads  (.availableProcessors (Runtime/getRuntime))
        workers  (ThreadPoolExecutor.
                   threads threads 0 TimeUnit/MILLISECONDS
                   (ArrayBlockingQueue. (* 4 threads))
                   (ThreadPoolExecutor$CallerRunsPolicy.))
        executor (a/->AsyncExecutor (Executors/newSingleThreadExecutor)
                                    workers
                                    (LinkedBlockingQueue.)
                                    (ConcurrentHashMap.)
                                    (AtomicBoolean. false)
                                    (a/new-backlog-semaphore))]
    (a/start executor)
    executor))

(defn get-executor
  []
  (locking transact-async-executor-atom
    (let [executor @transact-async-executor-atom]
      (if (and executor
               (a/running? executor))
        executor
        (let [executor (new-transact-async-executor)]
          (reset! transact-async-executor-atom executor)
          executor)))))

(defn shutdown!
  []
  (locking transact-async-executor-atom
    (when-let [executor @transact-async-executor-atom]
      (a/stop executor)
      (reset! transact-async-executor-atom nil)))
  nil)

(defn shutdown-if-idle!
  []
  (locking transact-async-executor-atom
    (when-let [^AsyncExecutor executor @transact-async-executor-atom]
      (let [^LinkedBlockingQueue event-queue (.-event-queue executor)
            workers                          (.-workers executor)
            ^ThreadPoolExecutor worker-pool
            (when (instance? ThreadPoolExecutor workers)
              workers)
            workers-idle?
            (if worker-pool
              (and (zero? (.getActiveCount worker-pool))
                   (.isEmpty (.getQueue worker-pool)))
              true)]
        (when (and (.isEmpty event-queue)
                   workers-idle?)
          (a/stop executor)
          (reset! transact-async-executor-atom nil)))))
  nil)

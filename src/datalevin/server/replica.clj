;;
;; Copyright (c) Huahai Yang. All rights reserved.
;; The use and distribution terms for this software are covered by the
;; Eclipse Public License 2.0 (https://opensource.org/license/epl-2-0)
;; which can be found in the file LICENSE at the root of this distribution.
;; By using this software in any fashion, you are agreeing to be bound by
;; the terms of this license.
;; You must not remove this notice, or any other, from this software.
;;
(ns ^:no-doc datalevin.server.replica
  "Background replica catch-up and source retention reporting."
  (:require
   [datalevin.ha.replication :as drep]
   [datalevin.ha.replication.store :as store]
   [datalevin.interface :as i]
   [datalevin.replica :as replica]
   [taoensso.timbre :as log])
  (:import
   [datalevin.interface ILMDB IStore]
   [datalevin.storage Store]
   [java.util.concurrent CountDownLatch ExecutorService TimeUnit]
   [java.util.concurrent.atomic AtomicBoolean]))

(defn store-open-opts
  [store]
  (cond
    (instance? IStore store) (i/opts store)
    (instance? ILMDB store)  (i/env-opts store)
    :else                    nil))

(defn- replica-runtime-opts
  [ctx m]
  (replica/normalized-opts
   (or (:replica-opts m)
       (some-> (:store m) store-open-opts)
       ((:current-runtime-opts ctx) m))))

(defn- mark-replica-status!
  [ctx status]
  ((:update-db! ctx)
   #(merge % (assoc status :replica-last-status-ms
                    (System/currentTimeMillis)))))

(defn- replica-status-error
  [^Throwable e]
  {:replica-degraded-reason (or (:type (ex-data e))
                                (:error (ex-data e))
                                :replica/sync-error)
   :replica-last-error      (or (ex-message e) (str e))})

(defn- refresh-replica-dt-db
  [m ctx]
  (let [store (:store m)]
    (if (instance? IStore store)
      (assoc m :dt-db ((:new-runtime-db ctx) store
                       ((:current-runtime-opts ctx) m)))
      m)))

(defn- apply-replica-record!
  [ctx record]
  ((:with-store-swap ctx)
    (fn []
      (let [next-state
            (binding [store/*ha-current-state-fn* (:state ctx)
                      store/*ha-with-local-store-swap-fn*
                      (fn [f] (f))
                      store/*ha-with-local-store-read-fn*
                      (fn [f] (f))]
              (drep/apply-ha-follower-txlog-record!
               ((:state ctx))
               record))
            applied-lsn (long (:lsn record))
            next-state  (-> next-state
                            (refresh-replica-dt-db ctx)
                            (assoc :replica-applied-lsn applied-lsn
                                   :replica-last-sync-ms
                                   (System/currentTimeMillis)
                                   :replica-degraded-reason nil
                                   :replica-last-error nil))]
        ((:update-db! ctx) (constantly next-state))
        applied-lsn))))

(defn- report-replica-floor-if-needed!
  [ctx source opts applied-lsn force?]
  (let [m             ((:state ctx))
        now           (System/currentTimeMillis)
        last-report   (long (or (:replica-last-floor-report-ms m) 0))
        report-every  (long (:replica/report-ms opts))
        should-report (or force?
                          (>= (- now last-report) report-every))]
    (when (and (pos? (long applied-lsn))
               should-report)
      (replica/report-floor! source opts applied-lsn)
      ((:update-db! ctx)
       #(assoc %
               :replica-last-floor-report-ms now
               :replica-last-floor-reported-lsn (long applied-lsn))))))

(defn- sync-replica-once!
  [ctx source]
  (let [m          ((:state ctx))
        opts       (replica-runtime-opts ctx m)
        store      (:store m)
        local-kv   (if (instance? Store store) (.-lmdb ^Store store) store)
        source-wm  (replica/source-watermarks source)
        durable    (long (replica/durable-lsn source-wm))
        source-max (long (or (:last-committed-lsn source-wm) durable))
        applied    (long (or (:replica-applied-lsn m)
                             (replica/local-applied-lsn local-kv)))
        next-lsn   (unchecked-inc applied)
        batch-size (long (:replica/batch-records opts))
        upto-lsn   (let [limit (unchecked-add
                                 next-lsn
                                 (unchecked-dec batch-size))]
                     (if (< durable limit) durable limit))]
    (mark-replica-status!
     ctx
     {:replica/source (:replica/source opts)
      :replica/id (:replica/id opts)
      :replica-source-durable-lsn durable
      :replica-source-committed-lsn source-max
      :replica-applied-lsn applied
      :replica-lag-lsn (let [lag (unchecked-subtract durable applied)]
                         (if (pos? lag) lag 0))})
    (if (> next-lsn upto-lsn)
      (do
        (report-replica-floor-if-needed! ctx source opts
                                         applied false)
        applied)
      (let [records (replica/fetch-records source next-lsn upto-lsn)]
        (replica/validate-contiguous-records! records next-lsn upto-lsn)
        (let [applied' (long (reduce (fn [_ record]
                                      (apply-replica-record! ctx record))
                                    applied
                                    records))]
          (report-replica-floor-if-needed! ctx source opts
                                           applied' true)
          (mark-replica-status!
           ctx
           {:replica/source (:replica/source opts)
            :replica/id (:replica/id opts)
            :replica-source-durable-lsn durable
            :replica-source-committed-lsn source-max
            :replica-applied-lsn applied'
            :replica-lag-lsn (let [lag (unchecked-subtract durable applied')]
                               (if (pos? lag) lag 0))
            :replica-degraded-reason nil
            :replica-last-error nil})
          applied')))))

(defn- sleep-replica-loop!
  [^AtomicBoolean running? poll-ms]
  (let [deadline (+ (System/currentTimeMillis) (long poll-ms))]
    (loop []
      (when (and (.get running?)
                 (< (System/currentTimeMillis) deadline))
        (Thread/sleep (min 50 (max 1 (- deadline
                                        (System/currentTimeMillis)))))
        (recur)))))

(defn- run-replica-sync-loop
  [ctx ^AtomicBoolean running? ^CountDownLatch stopped-latch]
  (try
    (loop [source nil]
      (if-not (.get running?)
        (when source
          (replica/close-source-kv! source))
        (let [m    ((:state ctx))
              opts (replica-runtime-opts ctx m)]
          (if-not opts
            (do
              (when source
                (replica/close-source-kv! source))
              (.set running? false))
            (let [poll-ms (long (:replica/poll-ms opts))
                  source' (or source
                              (try
                                (replica/open-source-kv opts)
                                (catch Throwable e
                                  (mark-replica-status!
                                   ctx (replica-status-error e))
                                  nil)))]
              (if-not source'
                (do
                  (sleep-replica-loop! running? poll-ms)
                  (recur nil))
                (let [next-source
                      (try
                        (sync-replica-once! ctx source')
                        source'
                        (catch Throwable e
                          (log/warn e "Replica sync failed"
                                    {:db-name (:db-name ctx)})
                          (mark-replica-status!
                           ctx (replica-status-error e))
                          (replica/close-source-kv! source')
                          nil))]
                  (sleep-replica-loop! running? poll-ms)
                  (recur next-source))))))))
    (finally
      (.countDown stopped-latch))))

(defn stop-replica-sync-loop
  [m]
  (when-let [^AtomicBoolean running? (:replica-loop-running? m)]
    (.set running? false))
  (when-let [^CountDownLatch stopped (:replica-loop-stopped-latch m)]
    (try
      (.await stopped 5000 TimeUnit/MILLISECONDS)
      (catch Throwable _
        nil))))

(defn ensure-replica-sync-loop
  [ctx]
  (let [m ((:state ctx))]
    (when (and (replica-runtime-opts ctx m)
               (not (some-> ^AtomicBoolean (:replica-loop-running? m) .get)))
      (let [running?      (AtomicBoolean. true)
            stopped-latch (CountDownLatch. 1)]
        ((:update-db! ctx)
         #(assoc %
                 :replica-loop-running? running?
                 :replica-loop-stopped-latch stopped-latch))
        (try
          (.execute ^ExecutorService (:executor ctx)
                    ^Runnable #(run-replica-sync-loop
                                 ctx running? stopped-latch))
          (catch Throwable t
            (.set running? false)
            (.countDown stopped-latch)
            (throw t)))))))

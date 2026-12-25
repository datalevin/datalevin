;;
;; Copyright (c) Huahai Yang. All rights reserved.
;; The use and distribution terms for this software are covered by the
;; Eclipse Public License 2.0 (https://opensource.org/license/epl-2-0)
;; which can be found in the file LICENSE at the root of this distribution.
;; By using this software in any fashion, you are agreeing to be bound by
;; the terms of this license.
;; You must not remove this notice, or any other, from this software.
;;
(ns ^:no-doc datalevin.kv.txlog.watermarks
  "WAL watermarks, read-only HA state and checkpoint reporting."
  (:require
   [clojure.string :as str]
   [datalevin.constants :as c]
   [datalevin.interface :as i]
   [datalevin.kv.txlog
    :refer [persisted-local-payload-lsn read-commit-marker-state
            txlog-config-enabled? txlog-rollout-mode]]
   [datalevin.lmdb :as l]
   [datalevin.txlog :as txlog]
   [datalevin.txlog.config :as tcfg]
   [datalevin.txlog.meta :as tmeta]
   [datalevin.txlog.sync :as sync]
   [datalevin.util :as u :refer [nonneg-long]]))

(defn- lmdb-sync-interval-ms
  [lmdb]
  (let [opts        (or (i/env-opts lmdb) {})
        interval-ms (:lmdb-sync-interval-ms opts)
        interval-s  (:lmdb-sync-interval opts)
        fallback-ms (long (* 1000 (long c/lmdb-sync-interval)))]
    (long (max 1
               (long
                 (cond
                   (number? interval-ms) (long interval-ms)
                   (number? interval-s)  (long (* 1000 (long interval-s)))
                   :else                 fallback-ms))))))

(defn- checkpoint-stale-threshold-ms
  [lmdb]
  (let [opts       (or (i/env-opts lmdb) {})
        configured (:wal-checkpoint-stale-threshold-ms opts)
        fallback   (long (* 2 (long (lmdb-sync-interval-ms lmdb))))]
    (long (max 1
               (if (number? configured)
                 (long configured)
                 fallback)))))

(defn- txlog-lag-alert-threshold-lsn
  [lmdb]
  (let [opts       (or (i/env-opts lmdb) {})
        configured (:wal-lag-alert-threshold-lsn opts)
        fallback   (* 2 (long (or (:wal-group-commit opts)
                                  c/*wal-group-commit*)))]
    (long (max 1
               (if (number? configured)
                 (long configured)
                 fallback)))))

(defn- txlog-vector-domain
  [db-dir fname index-info]
  (or (:domain index-info)
      (let [prefix (str db-dir u/+separator+)
            suffix c/vector-index-suffix]
        (when (and (string? fname)
                   (str/starts-with? fname prefix)
                   (str/ends-with? fname suffix)
                   (> (count fname) (+ (count prefix) (count suffix))))
          (subs fname (count prefix) (- (count fname) (count suffix)))))
      fname))

(defn- txlog-vector-checkpoint-summary
  [lmdb]
  (let [db-dir (i/env-dir lmdb)
        init   {:vec-checkpoint-count         0
                :vec-checkpoint-duration-ms   0
                :vec-checkpoint-bytes         0
                :vec-checkpoint-failure-count 0
                :vec-replay-lag-lsn           0
                :vec-checkpoint-domains       {}}]
    (reduce
      (fn [acc [fname vec-index]]
        (let [index-info (try
                           (i/vecs-info vec-index)
                           (catch Throwable _ nil))
              cp-state   (if (map? (:checkpoint index-info))
                           (:checkpoint index-info)
                           {})
              count      (nonneg-long (:vec-checkpoint-count cp-state))
              duration   (nonneg-long (:vec-checkpoint-duration-ms cp-state))
              bytes      (nonneg-long (:vec-checkpoint-bytes cp-state))
              failures   (nonneg-long (:vec-checkpoint-failure-count cp-state))
              replay-lag (nonneg-long (:vec-replay-lag-lsn cp-state))
              domain     (txlog-vector-domain db-dir fname index-info)]
          (-> acc
              (update :vec-checkpoint-count + count)
              (update :vec-checkpoint-duration-ms + duration)
              (update :vec-checkpoint-bytes + bytes)
              (update :vec-checkpoint-failure-count + failures)
              (update :vec-replay-lag-lsn max replay-lag)
              (assoc-in [:vec-checkpoint-domains domain]
                        {:vec-checkpoint-count         count
                         :vec-checkpoint-duration-ms   duration
                         :vec-checkpoint-bytes         bytes
                         :vec-checkpoint-failure-count failures
                         :vec-replay-lag-lsn           replay-lag}))))
      init
      (l/vector-indices-in-dir db-dir))))

(defn txlog-rollout-watermarks
  [lmdb rollout-mode]
  (let [write-path-enabled? (= :active rollout-mode)]
    (merge
     {:wal? true
      :rollout-mode rollout-mode
      :write-path-enabled? write-path-enabled?
      :rollback? (not write-path-enabled?)}
     (txlog-vector-checkpoint-summary lmdb))))

(defn- applied-watermark
  ^long [state marker-state]
  (long (or (:applied-lsn (:current marker-state))
            (some-> (:meta-last-applied-lsn state) deref)
            0)))

(defn local-applied-lsn
  "Return the active WAL's applied watermark, including a persisted commit
  marker."
  [lmdb]
  (when-let [state (txlog/state lmdb)]
    (applied-watermark state (read-commit-marker-state lmdb))))

(defn txlog-watermarks-map
  [lmdb state]
  (let [sync-state
        (sync/manager-state (:sync-manager state))
        vec-summary                       (txlog-vector-checkpoint-summary lmdb)
        rollout-mode                      (txlog-rollout-mode lmdb)
        write-path-enabled?               (= :active rollout-mode)
        marker-state                      (read-commit-marker-state lmdb)
        info-v                            (i/kv-info lmdb)
        info                              (if info-v @info-v {})
        now-ms                            (System/currentTimeMillis)
        last-applied                      (applied-watermark state marker-state)
        shared-durable
        (when (:writer-lock state)
          (get-in (tmeta/read-meta-file (:meta-path state))
                  [:current :last-durable-lsn]))
        next-lsn                          (max (inc last-applied)
                                               (long @(:next-lsn state)))
        last-committed                    (max 0 (dec next-lsn))
        last-durable                      (max (long (or shared-durable 0))
                                               (long (:last-durable-lsn
                                                       sync-state)))
        durable-applied-lag-lsn           (max 0 (- last-durable last-applied))

        durable-applied-lag-threshold-lsn (txlog-lag-alert-threshold-lsn lmdb)

        last-checkpoint-ms
        (some-> (:txlog-last-checkpoint-ms info) long)
        checkpoint-staleness-ms
        (when (some? last-checkpoint-ms)
          (long (max 0 (- (long now-ms) (long last-checkpoint-ms)))))
        checkpoint-stale-threshold-ms     (checkpoint-stale-threshold-ms lmdb)
        checkpoint-stale?
        (and (some? checkpoint-staleness-ms)
             (>= ^long checkpoint-staleness-ms
                 ^long checkpoint-stale-threshold-ms))]
    {:wal?                              true
     :rollout-mode                      rollout-mode
     :write-path-enabled?               write-path-enabled?
     :rollback?                         (not write-path-enabled?)
     :durability-profile                (:durability-profile state)
     :dir                               (:dir state)
     :segment-id                        (long @(:segment-id state))
     :next-lsn                          next-lsn
     :last-committed-lsn                (if (:writer-lock state) last-applied
                                          last-committed)
     :last-appended-lsn                 (max last-applied
                                             (long (:last-appended-lsn
                                                     sync-state)))
     :last-durable-lsn                  last-durable
     :last-applied-lsn                  last-applied
     :last-sync-ms                      (long (:last-sync-ms sync-state))
     :last-checkpoint-ms                last-checkpoint-ms
     :checkpoint-staleness-ms           checkpoint-staleness-ms
     :checkpoint-stale-threshold-ms     checkpoint-stale-threshold-ms
     :checkpoint-stale?                 (boolean checkpoint-stale?)
     :durable-applied-lag-lsn           durable-applied-lag-lsn
     :durable-applied-lag-threshold-lsn durable-applied-lag-threshold-lsn
     :durable-applied-lag-alert?
     (>= ^long durable-applied-lag-lsn
         ^long durable-applied-lag-threshold-lsn)

     :lmdb-sync-count              (long (or (:txlog-lmdb-sync-count info) 0))
     :pending-count                (long (:pending-count sync-state))
     :batched-sync-count           (long (or (:batched-sync-count sync-state)
                                             0))
     :avg-commit-wait-ms           (:avg-commit-wait-ms sync-state)
     :avg-commit-wait-ms-by-mode   (:avg-commit-wait-ms-by-mode sync-state)
     :avg-commit-wait-ms-by-reason (:avg-commit-wait-ms-by-reason sync-state)
     :segment-roll-count
     (long (or (some-> (:segment-roll-count state) deref) 0))
     :segment-roll-duration-ms
     (long (or (some-> (:segment-roll-duration-ms state) deref) 0))
     :segment-prealloc-success-count
     (long (or (some-> (:segment-prealloc-success-count state) deref) 0))
     :segment-prealloc-failure-count
     (long (or (some-> (:segment-prealloc-failure-count state) deref) 0))
     :append-p99-near-roll-ms
     (some-> (:append-p99-near-roll-ms state) deref long)
     :vec-checkpoint-count         (:vec-checkpoint-count vec-summary)
     :vec-checkpoint-duration-ms   (:vec-checkpoint-duration-ms vec-summary)
     :vec-checkpoint-bytes         (:vec-checkpoint-bytes vec-summary)
     :vec-checkpoint-failure-count
     (:vec-checkpoint-failure-count vec-summary)
     :vec-replay-lag-lsn           (:vec-replay-lag-lsn vec-summary)
     :vec-checkpoint-domains       (:vec-checkpoint-domains vec-summary)
     :sync-manager                 sync-state
     :commit-marker                marker-state
     :commit-marker?               (boolean (:commit-marker? state))
     :commit-marker-revision       (long @(:marker-revision state))}))

(defn read-only-ha-wal-opts [db]
  (let [info (some-> (i/kv-info db) deref)]
    (when (= :txlog/ha-node-standalone-write (:wal-read-only-reason info))
      (update info :wal-dir #(or % (str (:dir info) u/+separator+ "txlog"))))))

(defn read-only-applied-marker [db]
  (or (:current (read-commit-marker-state db))
      {:applied-lsn (persisted-local-payload-lsn db)}))

(defn local-txlog-watermarks [db]
  (if-let [state (txlog/state db)]
    (txlog-watermarks-map db state)
    (if-let [{dir :wal-dir :as info} (read-only-ha-wal-opts db)]
      (let [applied (:applied-lsn (read-only-applied-marker db))
            meta    (:current (tmeta/read-meta-file (tmeta/meta-path dir)))]
        {:wal? true
         :read-only? true
         :write-path-enabled? false
         :dir dir
         :durability-profile (tcfg/durability-profile info)
         :last-committed-lsn applied
         :last-applied-lsn applied
         :last-durable-lsn (long (or (:last-durable-lsn meta) 0))})
      (if (txlog-config-enabled? db)
        (txlog-rollout-watermarks db (txlog-rollout-mode db))
        {:wal? false}))))

(defn txlog-watermarks
  [db]
  (try
    (i/txlog-watermarks db)
    (catch IllegalArgumentException _
      (local-txlog-watermarks db))))

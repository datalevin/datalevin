;;
;; Copyright (c) Huahai Yang. All rights reserved.
;; The use and distribution terms for this software are covered by the
;; Eclipse Public License 2.0 (https://opensource.org/license/epl-2-0)
;; which can be found in the file LICENSE at the root of this distribution.
;; By using this software in any fashion, you are agreeing to be bound by
;; the terms of this license.
;; You must not remove this notice, or any other, from this software.
;;
(ns ^:no-doc datalevin.kv.recovery
  "WAL startup, snapshot restore, replay and follower mirroring."
  (:require
   [clojure.java.io :as io]
   [datalevin.constants :as c]
   [datalevin.custom-kv :as custom-kv]
   [datalevin.interface :as i]
   [datalevin.kv.encoding :as encoding]
   [datalevin.kv.snapshot
    :refer [copy-dir-contents! ensure-snapshot-bootstrap!
            list-snapshot-entries move-dir! snapshot-meta-file-name]]
   [datalevin.kv.txlog
    :refer [align-runtime-txlog-payload-floor!
            append-monotonic-payload-lsn-row apply-lmdb-after-txlog-append!
            close-txlog-state! enter-writer! finish-protocol-upgrade!
            init-txlog-state! marker-position persisted-local-payload-lsn
            persisted-payload-floor-lsn read-commit-marker-state
            refresh-runtime-marker-revision! sanitize-kv-info!
            start-snapshot-scheduler-hook! txlog-append-hooks
            txlog-config-enabled? txlog-mark-fatal!
            txlog-prepare-replay-dbis! txlog-replay-record!
            txlog-reset-pending! txlog-write-path-enabled?
            with-runtime-txlog-rollback
            with-write-txn-lock-before-runtime-txlog-state with-writer!
            write-txn-open?]]
   [datalevin.kv.txlog.records
    :refer [rows-vector txlog-record-lsn txlog-records
            txlog-records-for-recovery]]
   [datalevin.kv.txlog.watermarks
    :refer [read-only-applied-marker read-only-ha-wal-opts]]
   [datalevin.lmdb :as l]
   [datalevin.tx-group.phase :as phase]
   [datalevin.tx-state.protocol :as protocol]
   [datalevin.txlog :as txlog]
   [datalevin.txlog.codec :as tcodec]
   [datalevin.txlog.config :as tcfg]
   [datalevin.txlog.meta :as tmeta]
   [datalevin.txlog.recovery :as trec]
   [datalevin.txlog.segment :as tseg]
   [datalevin.txlog.writer-lock :as writer]
   [datalevin.util :as u :refer [raise]])
  (:import
   [java.nio.channels FileChannel FileLock]
   [org.eclipse.collections.impl.list.mutable FastList]))

(defn txlog-recovery-context
  [lmdb state]
  (let [marker-state       (read-commit-marker-state lmdb)
        marker-applied-lsn
        (long (or (some-> marker-state :current :applied-lsn) 0))
        local-marker?      (and (:commit-marker? state)
                                (pos? marker-applied-lsn))
        payload-floor-lsn  (long (if local-marker?
                                   (persisted-local-payload-lsn lmdb)
                                   (persisted-payload-floor-lsn lmdb)))
        recovery-floor-lsn (if local-marker?
                             marker-applied-lsn
                             (max marker-applied-lsn payload-floor-lsn))
        records            (txlog-records-for-recovery state recovery-floor-lsn)
        ;; WAL metadata can reach disk ahead of LMDB. Use the watermarks in
        ;; the recovered LMDB snapshot to determine what was materialized.
        fallback-applied-lsn
        (if (or (pos? payload-floor-lsn)
                (and (:commit-marker? state)
                     (not (:upgrading-markerless-wal? @(i/kv-info lmdb)))))
          payload-floor-lsn
          ;; Older stores with commit markers disabled may have no local floor.
          (long (or (some-> (:meta-last-applied-lsn state) deref) 0)))
        recovery           (trec/recovery-state
                            {:commit-marker? (:commit-marker? state)
                             :marker-state marker-state
                             :records records
                             :meta-last-applied-lsn fallback-applied-lsn
                             :next-lsn @(:next-lsn state)})]
    (assoc recovery
           :records records
           :marker-state marker-state
           :from-lsn (long (:applied-lsn recovery)))))

(defn verify-commit-marker-state
  [lmdb state]
  (let [{:keys [min-retained-lsn applied-lsn valid-marker marker-state]}
        (txlog-recovery-context lmdb state)]
    {:ok? true
     :min-retained-lsn min-retained-lsn
     :applied-lsn (long applied-lsn)
     :commit-marker marker-state
     :valid-marker valid-marker}))

(def ^:private txlog-recovery-reopen-opt-keys
  [:mapsize :max-readers :flags :max-dbs :temp? :key-compress :val-compress
   :wal?
   :wal-dir
   :wal-rollout-mode
   :wal-rollback?
   :wal-durability-profile
   :wal-commit-marker?
   :wal-commit-marker-version
   :wal-sync-mode
   :wal-group-commit
   :wal-group-commit-ms
   :wal-meta-flush-max-txs
   :wal-meta-flush-max-ms
   :wal-commit-wait-ms
   :wal-sync-adaptive?
   :wal-segment-max-bytes
   :wal-segment-max-ms
   :wal-segment-prealloc?
   :wal-segment-prealloc-mode
   :wal-segment-prealloc-bytes
   :wal-retention-bytes
   :wal-retention-ms
   :wal-retention-pin-backpressure-threshold-ms
   :wal-replica-floor-ttl-ms
   :wal-lag-alert-threshold-lsn
   :wal-checkpoint-stale-threshold-ms
   :wal-vec-checkpoint-interval-ms
   :wal-vec-max-lsn-delta
   :wal-vec-max-buffer-bytes
   :wal-vec-chunk-bytes
   :wal-replay-missing-dbi-policy
   :lmdb-sync-interval
   :lmdb-sync-interval-ms
   :snapshot-dir
   :snapshot-scheduler?
   :snapshot-compact?
   :snapshot-bootstrap-force?
   :snapshot-interval-ms
   :snapshot-max-lsn-delta
   :snapshot-max-log-bytes-delta
   :snapshot-max-age-ms
   :snapshot-offpeak-windows
   :snapshot-defer-on-contention?
   :snapshot-contention-thresholds
   :snapshot-contention-sample-max-age-ms
   :snapshot-defer-backoff-min-ms
   :snapshot-defer-backoff-max-ms])

(def ^:private txlog-recovery-lmdb-file-names
  #{c/data-file-name
    c/version-file-name
    protocol/write-protocol-file-name
    c/keycode-file-name
    c/valcode-file-name
    "lock.mdb"})

(def ^:private txlog-recovery-fallback-types
  #{:txlog/recovery-marker-invalid
    :txlog/recovery-floor-gap
    :txlog/corrupt
    :txlog/replay-missing-dbi})

(defn- snapshot-slot-lmdb-files
  [slot-path]
  (let [slot-file (io/file slot-path)]
    (->> (or (.listFiles slot-file) [])
         (filter #(.isFile ^java.io.File %))
         (remove #(= snapshot-meta-file-name (.getName ^java.io.File %)))
         vec)))

(defn- snapshot-slot-valid?
  [{:keys [path]}]
  (and (u/file-exists path)
       (u/file-exists (str path u/+separator+ c/data-file-name))))

(defn- copy-snapshot-lmdb-files!
  [env-dir snapshot-path]
  (let [files (snapshot-slot-lmdb-files snapshot-path)
        names (set (map #(.getName ^java.io.File %) files))]
    (when-not (contains? names c/data-file-name)
      (raise "Snapshot is missing LMDB data file"
             {:type :txlog/snapshot-missing-data-file
              :snapshot-path snapshot-path
              :required-file c/data-file-name}))
    (doseq [file-name txlog-recovery-lmdb-file-names
            :when (and (not (contains? names file-name))
                       (u/file-exists
                        (str env-dir u/+separator+ file-name)))]
      (io/delete-file (io/file env-dir file-name)))
    (doseq [^java.io.File f files]
      (u/copy-file (.getPath f)
                   (str env-dir u/+separator+ (.getName f))))))

(defn- txlog-recovery-work-root
  [env-dir snapshot]
  (str env-dir u/+separator+ ".txlog-recovery-"
       (System/currentTimeMillis) "-"
       (java.util.UUID/randomUUID) "-"
       (name (:slot snapshot))))

(defn- txlog-recovery-candidate-opts
  [reopen-opts candidate-dir]
  (assoc reopen-opts
         :wal-dir (str candidate-dir u/+separator+ "txlog")
         :snapshot-dir (str candidate-dir u/+separator+ "snapshots")
         :snapshot-scheduler? false
         :snapshot-bootstrap-force? false))

(defn- copy-txlog-dir!
  [src-env-dir dest-env-dir]
  (let [src (str src-env-dir u/+separator+ "txlog")
        dst (str dest-env-dir u/+separator+ "txlog")]
    (when (u/file-exists src)
      (copy-dir-contents! src dst))))

(defn- move-recovery-path-if-exists!
  [src dst]
  (when (u/file-exists src)
    (u/create-dirs (or (some-> (io/file dst) .getParent) dst))
    (move-dir! src dst)))

(defn- backup-current-recovery-files!
  [env-dir backup-dir]
  (u/create-dirs backup-dir)
  (doseq [file-name txlog-recovery-lmdb-file-names]
    (move-recovery-path-if-exists!
     (str env-dir u/+separator+ file-name)
     (str backup-dir u/+separator+ file-name)))
  (move-recovery-path-if-exists!
   (str env-dir u/+separator+ "txlog")
   (str backup-dir u/+separator+ "txlog")))

(defn- restore-recovery-backup!
  [env-dir backup-dir]
  (doseq [file-name txlog-recovery-lmdb-file-names]
    (let [dst (str env-dir u/+separator+ file-name)]
      (when (u/file-exists dst)
        (io/delete-file (io/file dst) true))))
  (let [txlog-dir (str env-dir u/+separator+ "txlog")]
    (when (u/file-exists txlog-dir)
      (u/delete-files txlog-dir)))
  (doseq [^java.io.File f (or (u/list-files backup-dir) [])]
    (move-dir! (.getPath f)
               (str env-dir u/+separator+ (.getName f)))))

(defn- install-recovery-candidate!
  [env-dir candidate-dir]
  (doseq [file-name txlog-recovery-lmdb-file-names
          :let [src (str candidate-dir u/+separator+ file-name)]
          :when (u/file-exists src)]
    (u/copy-file src (str env-dir u/+separator+ file-name)))
  (copy-txlog-dir! candidate-dir env-dir))

(defn- txlog-mark-recovery-source!
  [db snapshot cause]
  (when-let [info-v (i/kv-info db)]
    (vswap! info-v assoc
            :txlog-recovery-source
            (keyword (str "snapshot-" (name (:slot snapshot))))
            :txlog-recovery-snapshot-slot (:slot snapshot)
            :txlog-recovery-snapshot-path (:path snapshot)
            :txlog-recovery-cause-type
            (or (:type (ex-data cause))
                :unknown)))
  db)

(defn- promote-recovery-candidate!
  [env-dir reopen-opts snapshot cause candidate-dir work-root]
  (let [backup-dir (str work-root u/+separator+ "pre-recovery")]
    (backup-current-recovery-files! env-dir backup-dir)
    (try
      (install-recovery-candidate! env-dir candidate-dir)
      (try
        (let [reopened (txlog-mark-recovery-source!
                        (l/open-kv env-dir reopen-opts)
                        snapshot
                        cause)]
          (when (u/file-exists candidate-dir)
            (u/delete-files candidate-dir))
          reopened)
        (catch Exception e
          (restore-recovery-backup! env-dir backup-dir)
          (throw e)))
      (catch Exception e
        (when (u/file-exists backup-dir)
          (restore-recovery-backup! env-dir backup-dir))
        (throw e)))))

(defn- scan-txlog-segment-range
  [{:keys [id file]}]
  (let [path         (.getPath ^java.io.File file)
        scan         (tseg/truncate-partial-tail!
                      path {:allow-preallocated-tail? true})
        records      (:records scan)
        first-record (first records)
        last-record  (peek records)]
    {:segment-id (long id)
     :path path
     :file file
     :min-lsn (some-> first-record txlog-record-lsn long)
     :max-lsn (some-> last-record txlog-record-lsn long)
     :end-offset (tseg/segment-end-offset scan)}))

(defn- replayable-txlog-tail-for-snapshot
  [txlog-dir snapshot-lsn]
  (let [segments   (vec (tseg/segment-files txlog-dir))
        target-lsn (unchecked-inc (long snapshot-lsn))]
    (loop [remaining         (seq (rseq segments))
           kept              []
           expected-next-lsn nil]
      (if-let [segment (first remaining)]
        (let [{:keys [range error]}
              (try
                {:range (scan-txlog-segment-range segment)}
                (catch Exception e
                  {:error e}))]
          (cond
            error
            {:kept []}

            (nil? (:max-lsn range))
            (recur (next remaining) kept expected-next-lsn)

            (nil? expected-next-lsn)
            (if (<= (long (:max-lsn range)) (long snapshot-lsn))
              {:kept (vec (reverse kept))}
              (let [kept' (conj kept range)]
                (if (<= (long (:min-lsn range)) target-lsn)
                  {:kept (vec (reverse kept'))}
                  (recur (next remaining)
                         kept'
                         (long (:min-lsn range))))))

            (= (long (:max-lsn range))
               (dec ^long expected-next-lsn))
            (let [kept' (conj kept range)]
              (if (<= (long (:min-lsn range)) target-lsn)
                {:kept (vec (reverse kept'))}
                (recur (next remaining)
                       kept'
                       (long (:min-lsn range)))))

            :else
            {:kept []}))
        (if (seq kept)
          {:kept []}
          {:kept []})))))

(defn- reset-txlog-runtime-for-snapshot!
  [env-dir reopen-opts snapshot]
  (let [txlog-dir             (or (:wal-dir reopen-opts)
                                  (str env-dir u/+separator+ "txlog"))
        applied-lsn           (long (or (:applied-lsn snapshot) 0))
        {:keys [kept]}        (replayable-txlog-tail-for-snapshot
                               txlog-dir applied-lsn)
        keep-ids              (into #{} (map :segment-id) kept)
        active-segment        (peek kept)
        active-segment-id     (long (or (:segment-id active-segment) 1))
        active-segment-offset (long (or (:end-offset active-segment) 0))]
    (u/create-dirs txlog-dir)
    ;; Snapshot fallback should keep only a contiguous WAL suffix that starts at
    ;; the restored snapshot floor. Anything older is already covered by the
    ;; snapshot, and any gapped/corrupt suffix is safer to discard entirely.
    (doseq [{:keys [id file]} (tseg/segment-files txlog-dir)
            :when (not (contains? keep-ids (long id)))]
      (io/delete-file ^java.io.File file true))
    (doseq [{:keys [file]} (tseg/prepared-segment-files txlog-dir)]
      (io/delete-file ^java.io.File file true))
    (tmeta/write-meta-file!
     (tmeta/meta-path txlog-dir)
     {:last-committed-lsn applied-lsn
      :last-durable-lsn applied-lsn
      :last-applied-lsn applied-lsn
      :segment-id active-segment-id
      :segment-offset active-segment-offset
      :updated-ms (System/currentTimeMillis)})
    txlog-dir))

(defn- validate-snapshot-recovery-candidate!
  [env-dir reopen-opts snapshot work-root]
  (let [candidate-dir  (str work-root u/+separator+ "candidate")
        candidate-opts (txlog-recovery-candidate-opts reopen-opts
                                                      candidate-dir)]
    (u/create-dirs candidate-dir)
    (copy-snapshot-lmdb-files! candidate-dir (:path snapshot))
    (copy-txlog-dir! env-dir candidate-dir)
    (reset-txlog-runtime-for-snapshot! candidate-dir candidate-opts snapshot)
    (let [candidate (l/open-kv candidate-dir candidate-opts)]
      (try
        true
        (finally
          (try
            (i/close-kv candidate)
            (catch Exception _)))))
    candidate-dir))

(defn- txlog-reopen-opts
  [env-opts]
  (into {:txlog-recovery-fallback-attempted? true}
        (keep (fn [k]
                (when-let [v (get env-opts k)]
                  [k v])))
        txlog-recovery-reopen-opt-keys))

(defn- txlog-recovery-fallback-eligible?
  [e]
  (loop [t e]
    (if t
      (let [typ (:type (ex-data t))]
        (if (contains? txlog-recovery-fallback-types typ)
          true
          (recur (.getCause ^Throwable t))))
      false)))

(defn- restore-snapshot-open!
  [db cause]
  (let [opts       (i/env-opts db)
        attempted? (true? (:txlog-recovery-fallback-attempted? opts))]
    (when (and (txlog-config-enabled? db)
               (not attempted?)
               (txlog-recovery-fallback-eligible? cause))
      (let [snapshots     (->> (list-snapshot-entries db)
                               (filter snapshot-slot-valid?)
                               vec)
            env-dir       (i/env-dir db)
            reopen-opts   (cond-> (txlog-reopen-opts opts)
                            (:wal-writer-lock @(i/kv-info db))
                            (assoc :multi-process-writes? true))
            snapshot-info (mapv #(select-keys % [:slot :path :applied-lsn])
                                snapshots)]
        (when (seq snapshots)
          (close-txlog-state! db)
          (try
            (i/close-kv db)
            (catch Exception _))
          (loop [[snapshot & more] snapshots
                 failures          []]
            (if snapshot
              (let [work-root (txlog-recovery-work-root env-dir snapshot)
                    attempt
                    (try
                      (let [candidate-dir
                            (validate-snapshot-recovery-candidate!
                              env-dir reopen-opts snapshot work-root)]
                        {:reopened
                         (promote-recovery-candidate!
                           env-dir reopen-opts snapshot cause candidate-dir
                           work-root)})
                      (catch Exception e
                        (when (u/file-exists work-root)
                          (u/delete-files work-root))
                        {:error e}))]
                (if-let [reopened (:reopened attempt)]
                  reopened
                  (recur more
                         (conj failures
                               {:slot (:slot snapshot)
                                :path (:path snapshot)
                                :cause
                                (.getMessage ^Exception (:error attempt))}))))
              (raise "Txn-log recovery failed after snapshot restore attempts"
                     cause
                     {:type      :txlog/recovery-snapshot-failed
                      :snapshots snapshot-info
                      :failures  failures}))))))))

(defn recover-from-snapshot-open! [db cause]
  (when (and (txlog-recovery-fallback-eligible? cause)
             (seq (list-snapshot-entries db)))
    (let [dir     (i/env-dir db)
          lease   (:compat-open-lease @(i/kv-info db))
          shared? (and lease
                       (.isShared ^FileLock @(:lock lease)))]
      (protocol/with-replacement-lease!
        dir lease
        (fn []
          (when-let [reopened (restore-snapshot-open! db cause)]
            (try
              (when shared? (protocol/downgrade-compat-lease! lease dir))
              reopened
              (catch Throwable t (i/close-kv reopened) (throw t)))))))))

(defn ^:no-doc replay-txlog-rows!
  "Apply physical txlog payload rows without consuming a new local txlog LSN."
  [lmdb rows lsn]
  (let [rows   (rows-vector rows)
        record {:lsn (long lsn) :rows rows}
        result
        (binding [l/*raw-kv?* true]
          (with-runtime-txlog-rollback
            lmdb
            (fn []
              (txlog-prepare-replay-dbis! lmdb [record] (dec (long lsn)))
              (when (u/env-enabled? "HA_REPLAY_DEBUG")
                (binding [*out* *err*]
                  (prn {:ha-replay-debug true
                        :lsn             (long lsn)
                        :row-count       (count rows)
                        :row-types       (mapv class rows)
                        :rows            rows})))
              (i/transact-kv
                lmdb
                (encoding/storage-rows
                  (append-monotonic-payload-lsn-row lmdb rows (long lsn)))))))]
    (custom-kv/initialize! lmdb lmdb)
    result))

(defn- clean-open-recovery-fast-path
  [lmdb state]
  (when (:commit-marker? state)
    (when-let [last-record (:last-record-summary state)]
      (let [applied-lsn (long (or (some-> (:meta-last-applied-lsn state) deref)
                                  0))
            committed-lsn
            (max 0 (dec (long @(:next-lsn state))))]
        (when (= applied-lsn committed-lsn (long (:lsn last-record)))
          (when-let [marker (:current (read-commit-marker-state lmdb))]
            (when (and (= committed-lsn (long (:applied-lsn marker)))
                       (= (long (:segment-id last-record))
                          (long (:txlog-segment-id marker)))
                       (= (long (:offset last-record))
                          (long (:txlog-record-offset marker)))
                       (= (long (:checksum last-record))
                          (long (:txlog-record-crc marker))))
              (vreset! (:marker-revision state) (long (:revision marker)))
              {:from-lsn committed-lsn :last-record nil :replayed 0})))))))

(defn txlog-recover-on-open!
  [lmdb]
  (when-let [state (txlog/state lmdb)]
    (or (clean-open-recovery-fast-path lmdb state)
        (let [{:keys [records valid-marker marker-record from-lsn]}
              (txlog-recovery-context lmdb state)]
          (when (and (:commit-marker? state)
                     valid-marker)
            (vreset! (:marker-revision state) (long (:revision valid-marker))))
          (txlog-prepare-replay-dbis! lmdb records from-lsn)
          (let [replayed (->> records
                              (drop-while #(<= (long (:lsn %))
                                               (long from-lsn)))
                              (mapv #(txlog-replay-record! lmdb state %)))]
            (i/set-max-val-size lmdb (i/max-val-size lmdb))
            {:from-lsn (long from-lsn)
             :replayed (count replayed)
             ;; A crash can leave the native commit marker at the WAL
             ;; tail before the applied watermark reaches the metadata
             ;; file. Republish that verified record without replaying it.
             :last-record
             (or (peek replayed)
                 (when (and (:commit-marker? state)
                            valid-marker
                            (= (long (:applied-lsn valid-marker))
                               (dec (long @(:next-lsn state))))
                            (< (long @(:meta-last-applied-lsn state))
                               (long (:applied-lsn valid-marker))))
                   marker-record))})))))

(defn- sync-recovery-segments! [state]
  (doseq [{:keys [file]} (tseg/segment-files (:dir state))]
    (with-open [^FileChannel ch (tseg/open-segment-channel
                                 (.getPath ^java.io.File file))]
      (tseg/force-channel! ch (:sync-mode state)))))

(defn- txlog-recover-under-write-transaction!
  [lmdb state]
  (tmeta/with-recovery-lock
    state
    (fn []
      (when (:protocol-v2? state)
        (let [last (long (or (:lsn (:last-record-summary state)) 0))
              mgr  (:sync-manager state)]
          (when (> last (long @(:last-durable-lsn mgr)))
            (sync-recovery-segments! state)
            (vreset! (:last-durable-lsn mgr) last)
            (tmeta/publish-meta-durable! state last))))
      (let [{:keys [last-record] :as recovery} (txlog-recover-on-open! lmdb)]
        (when last-record
          (phase/phase! :before-recovery-meta-commit (:lsn last-record))
          (tmeta/publish-meta-commit!
            state {:lsn        (:lsn last-record)
                   :segment-id (:segment-id last-record)
                   :offset     (:offset last-record)
                   :synced?    true})
          (phase/phase! :after-recovery-meta-commit (:lsn last-record)))
        (dissoc recovery :last-record)))))

(defn- repair-open-marker! [lmdb state]
  ;; A copied payload may retain its floor after its source WAL was removed.
  ;; Re-anchor it to the local append position before publishing the handle.
  (when (:protocol-v2? state)
    (let [marker (:current (read-commit-marker-state lmdb))
          floor  (long (persisted-payload-floor-lsn lmdb))
          last   (:last-record-summary state)]
      (when (and (or (nil? marker)
                     (< (long (:applied-lsn marker)) floor)
                     (and (nil? last)
                          (pos? (long (or (:txlog-record-end marker) 0)))))
                 (i/get-value lmdb c/kv-info :wal-writer-protocol))
        (finish-protocol-upgrade! lmdb)))))

(defn- ensure-txlog-nosync-flag!
  [lmdb info-v]
  (let [info  @info-v
        flags (or (i/get-env-flags lmdb) #{})]
    (when (and (tcfg/enabled? info)
               (not (contains? flags :nosync))
               (not (some #{:rdonly :rdonly-env} flags)))
      (i/set-env-flags lmdb #{:nosync} true)
      true)))

(defn- initialize-txlog! [lmdb align-floor?]
   (when-let [info-v (i/kv-info lmdb)]
     (sanitize-kv-info! info-v)
     (ensure-txlog-nosync-flag! lmdb info-v)
     (when (and (tcfg/enabled? @info-v)
                (txlog-write-path-enabled? lmdb))
       (let [state (or (txlog/state lmdb)
                       (init-txlog-state! lmdb info-v))]
         (when-not (:txlog-recovered? @info-v)
           (txlog-recover-under-write-transaction! lmdb state)
           (align-runtime-txlog-payload-floor! lmdb)
           (repair-open-marker! lmdb state)
           (ensure-snapshot-bootstrap! lmdb state)
           (vswap! info-v assoc :txlog-recovered? true))
         ;; Explicit transactions defer the routine floor check until their
         ;; native writer is acquired. Initial recovery still aligns above.
         (when align-floor?
           (align-runtime-txlog-payload-floor! lmdb))
         (start-snapshot-scheduler-hook! lmdb)
         (or (txlog/state lmdb) state)))))

(defn ensure-txlog-ready!
  ([lmdb] (ensure-txlog-ready! lmdb true))
  ([lmdb align-floor?]
   (phase/phase! :ensure-txlog-ready lmdb)
   (if (:txlog-recovered? @(i/kv-info lmdb))
     (initialize-txlog! lmdb align-floor?)
     (with-writer! lmdb #(initialize-txlog! lmdb align-floor?)))))

(defn txlog-read-state [db]
  (or (txlog/state db)
      (when (txlog-write-path-enabled? db)
        (ensure-txlog-ready! db))
      (when-let [{dir :wal-dir} (read-only-ha-wal-opts db)]
        ;; Limit standalone reads to materialized records without recovering
        ;; the WAL or opening a channel for writes.
        {:dir dir
         :read-applied-marker
         (fn []
           (let [{sid :txlog-segment-id :as marker}
                 (read-only-applied-marker db)]
             (if (and sid
                      (not (.isFile (io/file (tseg/segment-path dir sid)))))
               (dissoc marker :txlog-segment-id)
               marker)))})))

(defn txlog-runtime-state
  [lmdb]
  (when (txlog-write-path-enabled? lmdb)
    (or (txlog/state lmdb)
        (ensure-txlog-ready! lmdb))))

(defn- open-native-with-txlog!
  "Prepare WAL state and validate the recovery floor in the new writer snapshot.
  The caller holds the environment write lock for the transaction lifetime."
  [lmdb]
  (when (txlog-write-path-enabled? lmdb)
    (ensure-txlog-ready! lmdb false))
  (let [wdb (i/open-transact-kv lmdb)]
    (try
      (when (txlog-write-path-enabled? lmdb)
        (txlog-reset-pending! (i/kv-info lmdb))
        (align-runtime-txlog-payload-floor! wdb true))
      wdb
      (catch Throwable t
        ;; The enclosing transaction macro has not received the writer yet.
        (l/abort-open-transaction-kv! lmdb t)
        (throw t)))))

(defn open-transact-with-txlog! [lmdb]
  (let [lock (enter-writer! lmdb)]
    (try
      (let [wdb (open-native-with-txlog! lmdb)]
        (when lock (vswap! (i/kv-info lmdb) assoc :manual-writer-lock lock))
        wdb)
      (catch Throwable t
        (when lock (writer/leave! lock))
        (throw t)))))

(defn- txlog-record-at-lsn
  [state record-lsn]
  (let [record-lsn (long record-lsn)]
    (some (fn [record]
            (when (= record-lsn (long (:lsn record)))
              record))
          (txlog-records state record-lsn record-lsn))))

(defn- txlog-record-replay-summary
  [record]
  (select-keys record [:lsn :segment-id :offset :checksum :ha-term
                       :tx-kind :payload-bytes :path]))

(defn- comparable-txlog-record?
  [local incoming]
  (let [local-checksum    (some-> (:checksum local) long)
        incoming-checksum (some-> (:checksum incoming) long)
        local-term        (some-> (:ha-term local) long)
        incoming-term     (some-> (:ha-term incoming) long)]
    (and (= (long (:lsn local)) (long (:lsn incoming)))
         (= local-term incoming-term)
         (if (and (some? local-checksum)
                  (some? incoming-checksum))
           (= local-checksum incoming-checksum)
           (= (rows-vector (:rows local))
              (rows-vector (or (:rows incoming) (:ops incoming))))))))

(defn- assert-skipped-replay-record-matches-local!
  [lmdb state record expected-lsn]
  (let [record-lsn        (long (:lsn record))
        local-record      (txlog-record-at-lsn state record-lsn)
        local-term        (some-> (:ha-term local-record) long)
        incoming-term     (some-> (:ha-term record) long)
        local-payload-lsn (long (persisted-local-payload-lsn lmdb))
        materialized-without-local-wal?
        (and (nil? local-record)
             (<= record-lsn local-payload-lsn))]
    (when (and (or (some? local-term) (some? incoming-term))
               (not materialized-without-local-wal?)
               (not (and local-record
                         (comparable-txlog-record? local-record record))))
      (raise "Follower replay found divergent local txn-log record"
             {:type              :txlog/ha-replay-divergent-local-record
              :error             :ha/txlog-divergent-local-record
              :expected-lsn      expected-lsn
              :record-lsn        record-lsn
              :local-payload-lsn local-payload-lsn
              :local-record      (some-> local-record
                                         txlog-record-replay-summary)
              :incoming-record   (txlog-record-replay-summary record)}))))

(defn ^:no-doc mirror-replayed-txlog-record!
  "Append a replicated HA record into the local txlog at the same LSN and
  apply its payload to LMDB. This keeps promoted followers on the same WAL
  sequence and preserves source records for downstream followers.

  `preapply-rows` may be a collection or a zero-argument function. Functions
  are evaluated under the replay write lock so read-dependent cleanup rows are
  derived from the state immediately preceding this record. Set
  `:replay-skipped?` when an existing local LSN may represent a different
  local-only record and an incoming payload newer than the materialized floor
  must still be applied."
  ([lmdb record]
   (mirror-replayed-txlog-record! lmdb record nil))
  ([lmdb record preapply-rows]
   (mirror-replayed-txlog-record! lmdb record preapply-rows nil))
  ([lmdb record preapply-rows {:keys [replay-skipped?]}]
   ;; Replay mutates both the runtime txlog metadata and LMDB itself. Keep the
   ;; same lock order as close/transact paths so follower replay cannot deadlock
   ;; with concurrent write-txn close on the same store.
   (with-write-txn-lock-before-runtime-txlog-state
     lmdb
     (fn []
       (let [preapply-rows    (if (fn? preapply-rows)
                                (preapply-rows)
                                preapply-rows)
             record-rows      (cond
                                (vector? (:rows record))     (:rows record)
                                (sequential? (:rows record))
                                (vec (:rows record))
                                (vector? (:ops record))      (:ops record)
                                (sequential? (:ops record))  (vec (:ops record))
                                :else                        nil)
             preapply-rows    (rows-vector preapply-rows)
             materialize-rows (if (seq preapply-rows)
                                (into preapply-rows record-rows)
                                record-rows)]
         (when-not record-rows
           (raise "Follower replay record is missing payload rows"
                  {:type   :txlog/ha-replay-missing-rows
                   :record (select-keys record [:lsn :segment-id :offset])}))
         (if-let [state (txlog-runtime-state lmdb)]
           (let [record-lsn        (long (:lsn record))
                 local-payload-lsn (long (persisted-local-payload-lsn lmdb))
                 expected-lsn0     (long @(:next-lsn state))
                 expected-lsn      (if (> record-lsn expected-lsn0)
                                     (do
                                       ;; Snapshot bootstrap and reopen paths
                                       ;; can
                                       ;; advance the persisted payload floor
                                       ;; before
                                       ;; the in-memory txlog cursor catches up.
                                       ;; Realign once from kv-info before
                                       ;; treating a
                                       ;; one-step-ahead follower record as a
                                       ;; hard
                                       ;; replay gap.
                                       (align-runtime-txlog-payload-floor! lmdb)
                                       (long @(:next-lsn state)))
                                     expected-lsn0)]
             (when (> record-lsn expected-lsn)
               (raise
                 "Follower replay local txn-log cursor does not match "
                 "record LSN"
                 {:type         :txlog/ha-replay-lsn-mismatch
                  :expected-lsn expected-lsn
                  :record-lsn   record-lsn}))
             (if (< record-lsn expected-lsn)
               (do
                 (assert-skipped-replay-record-matches-local!
                   lmdb state record expected-lsn)
                 ;; A lagging advisory follower cursor can ask for a record
                 ;; whose payload is already materialized. Reapplying that
                 ;; older physical payload would regress cardinality-one
                 ;; values even though the payload floor remains monotonic.
                 ;; Only repair the crash window where WAL is ahead of LMDB.
                 (if (and replay-skipped?
                          (> record-lsn local-payload-lsn))
                   (do
                     (replay-txlog-rows! lmdb materialize-rows record-lsn)
                     {:lsn       record-lsn
                      :skipped?  true
                      :replayed? true})
                   {:lsn      record-lsn
                    :skipped? true}))
               (do
                 (txlog-prepare-replay-dbis!
                   lmdb
                   [(assoc record :rows materialize-rows)]
                   (dec record-lsn))
                 (let [record-rows (rows-vector record-rows)
                       materialized-rows
                       (if (seq preapply-rows)
                         (rows-vector materialize-rows)
                         record-rows)
                       append-res
                       (txlog/append-durable!
                         state (tcodec/compact-replay-rows record-rows)
                         (assoc txlog-append-hooks
                                :ha-term (some-> (:ha-term record) long)
                                :replay-tx-time (or (:tx-time record)
                                                    (:ts record))))]
                   (when-not (= record-lsn (long (:lsn append-res)))
                     (raise "Follower replay appended unexpected txn-log LSN"
                            {:type         :txlog/ha-replay-lsn-mismatch
                             :expected-lsn record-lsn
                             :actual-lsn   (:lsn append-res)}))
                   (let [state (refresh-runtime-marker-revision! lmdb state)
                         marker-entry
                         (txlog/next-commit-marker-entry
                           (:commit-marker? state)
                           (long @(:marker-revision state))
                           (marker-position state append-res))
                         rows
                         (append-monotonic-payload-lsn-row
                           lmdb materialized-rows record-lsn)]
                     (when marker-entry
                       (.add ^FastList rows (:row marker-entry)))
                     (apply-lmdb-after-txlog-append! lmdb state rows)
                     (txlog/commit-finished! state marker-entry)
                     (txlog/note-commit-applied! state append-res)
                     append-res)))))
           (replay-txlog-rows! lmdb materialize-rows (:lsn record))))))))

(defn batchable-replay-record?
  "Whether replay can share a transaction without refreshing store metadata."
  [record]
  (let [rows (or (:rows record) (:ops record))]
    (and (sequential? rows)
         (every? (fn [[op dbi]]
                   (and (#{:put :del :put-list :del-list} op)
                        (not (#{c/kv-info c/schema c/opts} dbi))))
                 rows))))

(defn ^:no-doc mirror-replayed-txlog-records!
  "Mirror new data records with one WAL append group and one LMDB transaction.
  `preapply-fn` receives the writing KV handle and each record, so cleanup reads
  see preceding records in this transaction. Existing LSNs and
  catalog changes retain single-record replay and its divergence checks."
  [lmdb records preapply-fn]
  (with-write-txn-lock-before-runtime-txlog-state
    lmdb
    (fn []
      (let [records (mapv #(assoc % :rows (or (:rows %) (:ops %))) records)
            state   (txlog-runtime-state lmdb)]
        (when state
          (when (and (seq records)
                     (> (long (:lsn (first records)))
                        (long @(:next-lsn state))))
            (align-runtime-txlog-payload-floor! lmdb)))
        (if (and state
                 (> (count records) 1)
                 (not (write-txn-open? lmdb))
                 (every? batchable-replay-record? records)
                 (= (long (:lsn (first records))) (long @(:next-lsn state))))
          (do
            (with-runtime-txlog-rollback
              lmdb
              #(txlog-prepare-replay-dbis!
                 lmdb records (dec (long (:lsn (first records))))))
            (let [append-res   (txlog/append-replay-batch!
                                 state records txlog-append-hooks)
                  state        (refresh-runtime-marker-revision! lmdb state)
                  marker-entry (txlog/next-commit-marker-entry
                                 (:commit-marker? state)
                                 (long @(:marker-revision state))
                                 (marker-position state append-res))]
              (try
                (binding [l/*raw-kv?* true]
                  (with-runtime-txlog-rollback
                    lmdb
                    (fn []
                      ;; Resize retries repeat materialization only. The WAL
                      ;; group already owns its LSNs and must not be appended
                      ;; twice.
                      ;; Replay already owns durable WAL positions. Use the
                      ;; native transaction with resize retries, bypassing the
                      ;; independent collector that appends local write bodies.
                      (l/with-compatibility-transaction-kv [writing lmdb]
                        (doseq [record records]
                          (let [cleanup (when preapply-fn
                                          (preapply-fn writing record))
                                rows    (into (rows-vector cleanup)
                                              (:rows record))]
                            (i/transact-kv writing rows)))
                        (let [^FastList rows (append-monotonic-payload-lsn-row
                                               writing [] (:lsn append-res))]
                          (when marker-entry (.add rows (:row marker-entry)))
                          (i/transact-kv writing rows))))))
                (catch Exception e
                  (txlog-mark-fatal! state e)
                  (throw e)))
              (txlog/commit-finished! state marker-entry)
              (txlog/note-commit-applied! state append-res)
              append-res))
          (reduce (fn [_ record]
                    (mirror-replayed-txlog-record!
                      lmdb record
                      (when preapply-fn #(preapply-fn lmdb record))
                      {:replay-skipped? true}))
                  nil records))))))

;;
;; Copyright (c) Huahai Yang. All rights reserved.
;; The use and distribution terms for this software are covered by the
;; Eclipse Public License 2.0 (https://opensource.org/license/epl-2-0)
;; which can be found in the file LICENSE at the root of this distribution.
;; By using this software in any fashion, you are agreeing to be bound by
;; the terms of this license.
;; You must not remove this notice, or any other, from this software.
;;
(ns ^:no-doc datalevin.txlog
  "WAL runtime state, append coordination, segment rotation, and sync."
  (:require
   [datalevin.binding.cpp]
   [clojure.java.io :as io]
   [datalevin.constants :as c]
   [datalevin.interface :as i]
   [datalevin.lmdb]
   [datalevin.tx-state.lifetime :as lifetime]
   [datalevin.tx-group.phase :as phase]
   [datalevin.txlog.append :as append]
   [datalevin.txlog.codec :as tcodec]
   [datalevin.txlog.config :as config]
   [datalevin.txlog.meta :as tmeta]
   [datalevin.txlog.roll :as roll]
   [datalevin.txlog.segment :as tseg]
   [datalevin.txlog.spool :as spool]
   [datalevin.txlog.sync :as sync]
   [datalevin.txlog.transfer :as transfer]
   [datalevin.util :as u :refer [raise]]
   [taoensso.timbre :as log])
  (:import
   [java.io File]
   [java.nio ByteBuffer]
   [java.nio.channels FileChannel FileLock OverlappingFileLockException]
   [java.util.concurrent.locks ReentrantLock]
   [org.eclipse.collections.impl.list.mutable FastList]))

(defn- control
  "Active WAL runtime control supplies I/O lifetime, append-admission checks
  and terminal failure notification."
  [state]
  (some-> (:runtime-control state) deref))

(defmacro ^:private with-wal-use [state & body]
  `(if-let [guard# (:io-lifetime (control ~state))]
     (lifetime/with-use guard# ~@body)
     (do ~@body)))

(defn- scanned-record-summary
  [^long segment-id ^String path record]
  (let [payload (tcodec/decode-commit-row-payload-header
                 ^bytes (:body record))
        lsn     (long (or (:lsn payload) 0))]
    (when-not (pos? lsn)
      (raise "Txn-log payload missing valid positive LSN"
             {:type :txlog/corrupt
              :segment-id segment-id
              :path path
              :offset (long (:offset record))
              :record record}))
    {:lsn lsn
     :segment-id segment-id
     :offset (long (:offset record))
     :checksum (long (:checksum record))}))

(defn- scan-closed-segment-last-record-summary-once
  [^long segment-id ^File file allow-preallocated-tail?]
  (let [path (.getPath file)
        last-record-summary-v
        (volatile! nil)
        scan (tseg/scan-segment
              path
              {:allow-preallocated-tail? allow-preallocated-tail?
               :collect-records? false
               :on-record
               (fn [record]
                 (vreset! last-record-summary-v
                          (scanned-record-summary
                           segment-id path record)))})]
    (assoc scan :last-record-summary @last-record-summary-v)))

(defn- repair-closed-segment-tail-summary!
  [^long segment-id ^File file cause]
  (let [path (.getPath file)
        repaired
        (try
          (scan-closed-segment-last-record-summary-once
           segment-id file true)
          (catch Exception e
            (if cause
              (throw cause)
              (throw e))))]
    (if (:preallocated-tail? repaired)
      (do
        (tseg/truncate-partial-tail!
         path
         {:allow-preallocated-tail? true
          :collect-records? false})
        (scan-closed-segment-last-record-summary-once
         segment-id file false))
      (if cause
        (throw cause)
        (raise "Partial tail found on closed txn-log segment"
               {:type :txlog/corrupt
                :path path})))))

(defn- scan-closed-segment-last-record-summary!
  [^long segment-id ^File file]
  (try
    (let [{:keys [partial-tail?] :as result}
          (scan-closed-segment-last-record-summary-once
           segment-id file false)]
      (if partial-tail?
        (repair-closed-segment-tail-summary! segment-id file nil)
        result))
    (catch Exception e
      (repair-closed-segment-tail-summary! segment-id file e))))

(defn- latest-closed-record-summary!
  [closed-segments]
  (loop [segments (seq (rseq (vec closed-segments)))]
    (when-let [{:keys [id file]} (first segments)]
      (let [summary (:last-record-summary
                     (scan-closed-segment-last-record-summary!
                      (long id)
                      ^File file))]
        (if summary
          summary
          (recur (next segments)))))))

(defn- scan-active-segment!
  [active-id active-path sync-on-write?]
  (when-not (.exists (io/file active-path))
    (with-open [^FileChannel _ch
                (tseg/open-segment-channel active-path sync-on-write?)]
      nil))
  (let [last-record (volatile! nil)
        scan
        (tseg/truncate-partial-tail!
          active-path
          {:allow-preallocated-tail? true
           :collect-records? false
           :on-record
           (fn [record]
             (let [payload (tcodec/decode-commit-row-payload-header
                             ^bytes (:body record))
                   lsn     (long (or (:lsn payload) 0))]
               (when-not (pos? lsn)
                 (raise "Txn-log payload missing valid positive LSN"
                        {:type :txlog/corrupt
                         :segment-id (long active-id)
                         :path active-path
                         :offset (long (:offset record))
                         :record record}))
               (vreset! last-record
                        {:lsn lsn
                         :segment-id (long active-id)
                         :offset (long (:offset record))
                         :checksum (long (:checksum record))})))})]
    [(tseg/segment-end-offset scan) @last-record]))

(defn- retained-bytes
  [segments active-id active-offset]
  (let [closed-bytes        (reduce
                              (fn [acc {:keys [id file]}]
                                (if (= ^long (long id) ^long active-id)
                                  acc
                                  (+ ^long acc ^long (.length ^File file))))
                              0 segments)]
    (+ ^long closed-bytes ^long active-offset)))

(defn- recover-watermarks
  [info dir meta-cur last-record]
  (let [last-from-seg       (long (or (:lsn last-record) 0))
        meta-committed-lsn  (long (or (:last-committed-lsn meta-cur) 0))
        meta-durable-lsn    (long (or (:last-durable-lsn meta-cur) 0))
        meta-applied-lsn    (long (or (:last-applied-lsn meta-cur) 0))
        ;; Only the private snapshot/WAL opener supplies this already verified
        ;; floor. It preserves LSNs when retention has removed covered segments.
        last-committed
        (long (max last-from-seg
                   (long (or (:wal-recovery-floor info) 0))))
        last-durable        (if (:wal-writer-protocol info)
                              (min last-committed meta-durable-lsn)
                              (max (min last-committed meta-durable-lsn)
                                   last-from-seg
                                   (long (or (:wal-recovery-floor info) 0))))
        last-applied        (long (min last-committed
                                       (max 0 meta-applied-lsn)))
        startup-watermark-warning
        (when (or (> meta-committed-lsn last-from-seg)
                  (> meta-durable-lsn last-from-seg)
                  (> meta-applied-lsn last-from-seg))
          {:type :txlog/meta-watermark-overclaim
           :dir dir
           :meta-last-committed-lsn meta-committed-lsn
           :meta-last-durable-lsn meta-durable-lsn
           :meta-last-applied-lsn meta-applied-lsn
           :scanned-last-lsn last-from-seg
           :recovered-last-committed-lsn last-committed
           :recovered-last-durable-lsn last-durable
           :recovered-last-applied-lsn last-applied})]
    {:last-committed-lsn last-committed
     :last-durable-lsn last-durable
     :last-applied-lsn last-applied
     :warning startup-watermark-warning}))

(defn- segment-state
  [info dir active-id active-offset ch now last-committed meta-path]
  (let [prealloc-mode (config/segment-prealloc-mode info)
        prealloc?     (and (config/segment-prealloc? info)
                           (not= prealloc-mode :none))]
    {:dir dir
     :writer-lock (:wal-writer-lock info)
     :protocol-v2? (boolean (:wal-writer-protocol info))
     :next-segment-file (volatile! nil)
     :tail-probe (when (:wal-writer-lock info)
                   (ByteBuffer/allocate tcodec/record-header-size))
     :fault-context
     (select-keys
       info
       [:db-identity
        :ha-node-id
        :db-name])

     :meta-path meta-path
     :meta-channel (volatile! nil)
     :meta-lock-channel (volatile! nil)
     :meta-lock-path (tmeta/meta-lock-path dir)
     :sync-lock-path (tmeta/sync-lock-path dir)
     :sync-lock-channel (volatile! nil)
     :recovery-lock-path (tmeta/recovery-lock-path dir)
     :maintenance-lock-path (tmeta/maintenance-lock-path dir)
     :segment-id (volatile! active-id)
     :segment-created-ms (volatile! now)
     :segment-channel (volatile! ch)
     :segment-offset (volatile! active-offset)
     ;; Only completed preparation in this live owner can prove a next
     ;; segment empty. Reopening never restores this single-use proof.
     :prepared-next-segment (volatile! nil)
     :append-lock (Object.)
     :runtime-control (volatile! nil)
     :segment-roll-lock (ReentrantLock.)
     :next-lsn (volatile! (inc (long last-committed)))
     :segment-max-bytes (long (config/segment-max-bytes info))
     :segment-max-ms (long (config/segment-max-ms info))
     :segment-prealloc? prealloc?
     :segment-prealloc-mode prealloc-mode
     :segment-prealloc-bytes (long (config/segment-prealloc-bytes info))}))

(defn- durability-state
  [info profile sync-mode* sync-on-write? meta-cur marker-cur last-sync-ms
   {:keys [last-applied-lsn last-durable-lsn last-committed-lsn]}]
  {:durability-profile profile
   :sync-mode sync-mode*
   :sync-on-write? sync-on-write?
   :commit-marker? (config/commit-marker? info)
   :commit-marker-version (long (config/commit-marker-version info))
   :meta-last-applied-lsn (volatile! last-applied-lsn)
   :meta-revision (volatile! (long (or (:revision meta-cur) -1)))
   :meta-flush-max-txs (long (config/meta-flush-max-txs info))
   :meta-flush-max-ms (long (config/meta-flush-max-ms info))
   :meta-dirty? (volatile! false)
   :meta-commits-since-flush (volatile! 0)
   :meta-last-flush-ms (volatile! last-sync-ms)
   :marker-revision
   (volatile!
     (or
       (:revision marker-cur)
       -1))

   ;; Last successful LMDB commit: transaction ID, marker revision,
   ;; payload LSN. Accessed only while holding the environment write lock.
   :lmdb-commit-metadata (long-array [-1 -1 0])
   :commit-metadata-write (tcodec/new-commit-metadata)
   ;; Committed LMDB snapshot ID and its full recovery floor, including
   ;; snapshot metadata. Also guarded by the environment write lock.
   :lmdb-runtime-floor (long-array [-1 0])
   :kv-encode-buffer (volatile! nil)
   :commit-wait-ms (long (config/commit-wait-ms info))

   :sync-manager
   (sync/new-manager
     {:last-durable-lsn last-durable-lsn
      :last-appended-lsn last-committed-lsn
      :last-sync-ms last-sync-ms
      :group-commit (long (config/group-commit info))
      :group-commit-ms (long (config/group-commit-ms info))
      :sync-adaptive? (config/sync-adaptive? info)
      ;; Buffered private fsync can combine adjacent
      ;; records in one force. DSYNC already pays the
      ;; durability cost at append, so it does not collect
      ;; here.
      :collect-window-ns
      (if sync-on-write?
        0
        sync/collect-window-ns)

      ;; Prepared WAL batches use full-prefix accounting.
      :full-prefix?
      (boolean
        (:wal-full-prefix? info))})})

(defn- retention-state
  [total-bytes last-record-summary startup-watermark-warning]
  {:segment-roll-count (volatile! 0)
   :segment-roll-duration-ms (volatile! 0)
   :segment-prealloc-success-count (volatile! 0)
   :segment-prealloc-failure-count (volatile! 0)
   :append-near-roll-durations
   (volatile! (roll/new-samples))

   :append-near-roll-sorted-durations
   (volatile! (roll/new-stats))

   :append-p99-near-roll-ms (volatile! nil)
   :retention-backpressure-last-check-ms (volatile! 0)
   :retention-backpressure-state (volatile! nil)
   :retention-backpressure-blocked-since-ms (volatile! nil)
   :segment-summaries-cache (volatile! {})
   :txlog-records-cache
   (volatile! {})

   :txlog-transfer-cache (transfer/create-cache)
   :retention-total-bytes (volatile! total-bytes)
   ;; Preserve the tail record summary so a clean reopen can validate the
   ;; current commit marker without walking the full retained WAL again.
   :last-record-summary last-record-summary
   :startup-warnings
   (cond-> []
     startup-watermark-warning
     (conj
       startup-watermark-warning))

   :fatal-error (volatile! nil)})

(defn- repair-watermarks!
  [{:keys [dir meta-path meta-revision meta-last-applied-lsn]}
   {:keys [warning] :as watermarks} active-id active-offset now]
  (try
    (tseg/with-file-lock
      (tmeta/meta-lock-path dir)
      (fn []
        (let [written
              (tmeta/write-meta-file!
                meta-path
                (assoc (dissoc watermarks :warning)
                       :segment-id active-id :segment-offset active-offset
                       :updated-ms now)
                {:sync-mode :none})]
          (vreset! meta-revision (long (:revision written)))
          (vreset! meta-last-applied-lsn (long (:last-applied-lsn written))))))
    (catch Exception e
      (log/warn e "Failed to repair txn-log meta watermarks after WAL scan"
                warning))))

(defn init-runtime-state
  [info marker-state]
  (config/validate-runtime-config! info)
  (let [dir         (or (:wal-dir info) (str (:dir info) u/+separator+ "txlog"))
        _           (u/create-dirs dir)
        segments    (tseg/segment-files dir)
        closed      (vec (butlast segments))
        active-id   (if (seq segments) (:id (last segments)) 1)
        active-path (tseg/segment-path dir active-id)
        profile     (config/durability-profile info)
        mode        (config/sync-mode info)
        sync?       (config/sync-on-write? profile mode)
        [offset active-record]
        (scan-active-segment! active-id active-path sync?)
        total       (retained-bytes segments active-id offset)
        meta-path   (tmeta/meta-path dir)
        meta-cur    (:current (tmeta/read-meta-file meta-path))
        last-record (or active-record (latest-closed-record-summary! closed))
        {:keys [warning last-committed-lsn] :as watermarks}
        (recover-watermarks info dir meta-cur last-record)
        _           (when warning
                      (log/warn
                        (str "Txn-log meta watermarks exceed scanned WAL; "
                             "using segment scan")
                        warning))
        last-sync   (long (or (:updated-ms meta-cur)
                              (System/currentTimeMillis)))
        now         (System/currentTimeMillis)
        ch          (tseg/open-segment-channel active-path sync?)
        state
        (merge
          (segment-state info dir active-id offset ch now last-committed-lsn
                         meta-path)
          (durability-state info profile mode sync? meta-cur
                            (:current marker-state) last-sync watermarks)
          (retention-state total last-record warning))]
    (when warning
      (repair-watermarks! state watermarks active-id offset now))
    {:dir dir :state state}))

(defn- roll-size
  "Return the logical tail to truncate to if this segment can rotate.
  Recheck under the append lock after preparing the replacement, since the
  segment may have grown or acquired a pending sync in the meantime."
  [state ^FileChannel channel now-ms]
  (when-not (some-> (:sync-manager state) sync/pending?)
    (let [size (if-let [offset (:segment-offset state)]
                 (long @offset)
                 (.size channel))]
      (when (roll/should-roll-segment?
              size (long @(:segment-created-ms state)) now-ms state)
        size))))

(defn maybe-roll-segment!
  [state now-ms]
  (when (roll/candidate? state now-ms)
    (let [roll-once!
          (fn []
            (let [append-lock (or (:append-lock state) state)
                  roll-candidate
                  (locking append-lock
                    (let [ch @(:segment-channel state)]
                      (when (roll-size state ch now-ms)
                        {:segment-id (long @(:segment-id state))
                         :channel ch})))]
              (when-let [{:keys [segment-id channel]} roll-candidate]
                (let [roll-start-ms        (System/currentTimeMillis)
                      next-id              (inc ^long segment-id)
                      dir                  (:dir state)
                      tmp-path
                      (tseg/prepared-segment-path dir next-id)
                      next-path            (tseg/segment-path dir next-id)
                      tmp-file             (io/file tmp-path)
                      next-file            (io/file next-path)
                      tmp-exists?          (.exists tmp-file)
                      next-exists?         (.exists next-file)
                      prepared
                      (tseg/take-prepared-segment-proof! state next-id)
                      final-path
                      (tseg/activate-next-segment! dir next-id)
                      preserve-preallocated-tail?
                      (and (tseg/preallocation-enabled-state? state)
                           tmp-exists?
                           (not next-exists?))
                      next-offset          (tseg/activated-segment-offset
                                            final-path
                                            preserve-preallocated-tail?
                                            prepared)
                      ^FileChannel next-ch (tseg/open-segment-channel
                                            next-path
                                            (boolean (:sync-on-write? state)))
                      swapped?             (volatile! false)]
                  (try
                    (let [swap-result
                          (locking append-lock
                            (when (and (= segment-id @(:segment-id state))
                                       (identical? channel
                                                   @(:segment-channel state)))
                              (when-let [size (roll-size state channel now-ms)]
                                (vreset! swapped? true)
                                (vreset! (:segment-id state) next-id)
                                (vreset! (:segment-channel state) next-ch)
                                (when-let [offset (:segment-offset state)]
                                  (vreset! offset next-offset))
                                (vreset! (:segment-created-ms state) now-ms)
                                {:old-channel channel
                                 :old-bytes   size})))]
                      (if-let [{:keys [old-channel old-bytes]} swap-result]
                        (do
                          (try
                            (.truncate ^FileChannel old-channel ^long old-bytes)
                            (tseg/force-channel! old-channel (:sync-mode state))
                            (finally
                              (.close ^FileChannel old-channel)))
                          (tseg/inc-volatile-long! (:segment-roll-count state))
                          (tseg/add-volatile-long!
                           (:segment-roll-duration-ms state)
                           (- (System/currentTimeMillis) roll-start-ms))
                          (tseg/ensure-next-segment-prepared! state))
                        (.close next-ch)))
                    (catch Exception e
                      (when-not @swapped?
                        (try
                          (.close next-ch)
                          (catch Exception _)))
                      (throw e)))))))]
      (if-let [^ReentrantLock roll-lock (:segment-roll-lock state)]
        (when (.tryLock roll-lock)
          (try
            (roll-once!)
            (finally
              (.unlock roll-lock))))
        (locking state
          (roll-once!))))))

(defn- try-acquire-reusable-file-lock!
  [^String path ^FileChannel ch]
  (when-let [lock (try
                    (.tryLock ch)
                    (catch OverlappingFileLockException _
                      nil))]
    {:channel ch
     :lock lock
     :path path
     :close-channel? false}))

(defn- try-acquire-sync-lock!
  [state]
  (let [path (:sync-lock-path state)]
    (if-let [channel-v (:sync-lock-channel state)]
      (let [^FileChannel ch
            (locking channel-v
              (or @channel-v
                  (vreset! channel-v (tseg/open-lock-channel path))))]
        (try-acquire-reusable-file-lock! path ch))
      (tseg/try-acquire-file-lock! path))))

(defn- release-sync-lock!
  [{:keys [lock close-channel?] :as lock-state}]
  (if (= false close-channel?)
    (when lock
      (try
        (.release ^FileLock lock)
        (catch Exception _)))
    (tseg/release-file-lock! lock-state)))

(defn- mark-meta-dirty!
  [state]
  (when-let [dirty-v (:meta-dirty? state)]
    (vreset! dirty-v true)))

(defn flush-meta!
  ([state] (flush-meta! state true))
  ([state force?]
   (let [dirty-v      (:meta-dirty? state)
         commits-v    (:meta-commits-since-flush state)
         commits      (long (or (some-> commits-v deref) 0))
         max-txs      (long (or (:meta-flush-max-txs state) 0))
         max-ms       (long (or (:meta-flush-max-ms state) 0))
         last-flush-v (:meta-last-flush-ms state)
         now-ms       (System/currentTimeMillis)
         elapsed-ms   (max 0 (- ^long now-ms
                                ^long (long (or (some-> last-flush-v deref)
                                                now-ms))))
         txs-due?     (and (pos? max-txs)
                           (>= ^long commits ^long max-txs))
         time-due?    (and (pos? max-ms)
                           (>= ^long elapsed-ms ^long max-ms))]
     (when (and (some-> dirty-v deref)
                (or force? txs-due? time-due?))
       (let [written (tmeta/publish-meta-current! state)]
         (when dirty-v
           (vreset! dirty-v false))
         (when commits-v
           (vreset! commits-v 0))
         (when last-flush-v
           (vreset! last-flush-v now-ms))
         written)))))

(defn note-commit-applied!
  [state {:keys [lsn]}]
  (when-let [last-applied-v (:meta-last-applied-lsn state)]
    (when (> (long lsn) (long @last-applied-v))
      (vreset! last-applied-v (long lsn))
      ;; Append and sync completion also dirty metadata. Count the applied
      ;; transaction once, independently of those watermark changes.
      (when-let [commits-v (:meta-commits-since-flush state)]
        (vreset! commits-v (inc (long @commits-v))))))
  (mark-meta-dirty! state)
  (flush-meta! state false))

(defn commit-marker-key-for-revision
  [revision]
  (if (zero? (bit-and (long revision) 0x1))
    c/wal-marker-a
    c/wal-marker-b))

(defn next-commit-marker-entry
  ([commit-state append-info]
   (next-commit-marker-entry
    (:commit-marker? commit-state)
    (:marker-revision commit-state)
    append-info))
  ([commit-marker? marker-revision append-info]
   (when commit-marker?
     (let [revision (inc (long marker-revision))
           marker   {:revision revision
                     :applied-lsn (long (:lsn append-info))
                     :txlog-segment-id (long (:segment-id append-info))
                     :txlog-record-offset (long (:offset append-info))
                     :txlog-record-crc (long (or (:checksum append-info) 0))
                     :txlog-record-end (:end-offset append-info)
                     :updated-ms (long (or (:now-ms append-info)
                                           (System/currentTimeMillis)))}
           slot     (tcodec/encode-commit-marker-slot marker)
           row      [:put c/kv-info
                     (commit-marker-key-for-revision revision)
                     slot :keyword :bytes]]
       {:revision revision
        :marker marker
        :row row}))))

(defn prepare-commit-rows
  [commit-state append-info rows]
  (let [^FastList rows0 (tcodec/ensure-fast-list rows)
        applied-prefix-count
        (.size rows0)
        marker-entry    (next-commit-marker-entry commit-state append-info)]
    (when marker-entry
      (.add rows0 (:row marker-entry)))
    {:rows rows0
     :applied-prefix-count applied-prefix-count
     :marker-entry marker-entry}))

(defn state
  [db]
  (some-> (i/kv-info db) deref :txlog-state))

(defn enabled-state
  [db]
  (or (state db)
      (raise "Txn-log is not enabled for this LMDB"
             {:type :txlog/not-enabled})))

(defn bind-runtime-control!
  "Bind the WAL-only runtime-control reference for the new write protocol.

  The reference supplies only WAL I/O lifetime, append-admission checking and
  terminal failure notification; it cannot capture pending roots, application
  ranges or completion indexes. Returns the previous reference."
  [state control]
  (let [slot     (:runtime-control state)
        previous @slot]
    (vreset! slot control)
    previous))

(defn runtime-control
  "The currently bound WAL-only runtime-control reference, or nil."
  [state]
  (some-> (:runtime-control state) deref))

(defn- notify-runtime-failure! [state error]
  (when-let [failed (:on-failure! (control state))]
    (failed error)))

(defn- append-record-under-lock!
  [state ^ByteBuffer body
   {:keys [throw-if-fatal! before-append! mark-fatal! replay-tx-time]}]
  (when-let [check (:check-admission! (control state))]
    (check))
  (when-let [failure (some-> (:fatal-error state) deref)]
    (throw (ex-info "Txn-log runtime is in fatal state" {:type :txlog/fatal}
                    failure)))
  (when throw-if-fatal!
    (throw-if-fatal! state))
  (when before-append!
    (before-append! state))
  (let [lsn-v           (:next-lsn state)
        lsn             (long @lsn-v)
        now             (System/currentTimeMillis)
        sync-manager    (:sync-manager state)
        _               (when-not sync-manager
                          (raise "Txn-log sync manager is not available"
                                 {:type :txlog/no-sync-manager}))
        _               (sync/ensure-healthy! sync-manager)
        ^long sid       @(:segment-id state)
        ^FileChannel ch @(:segment-channel state)
        _               (when-not ch
                          (raise "Txn-log segment channel is not available"
                                 {:type :txlog/no-segment-channel}))
        segment-offset  (:segment-offset state)
        offset          (long (if segment-offset
                                @segment-offset
                                (.size ch)))
        append-start-ms now
        near-roll?      (roll/near-roll-append? state offset)
        _
        ;; The source time participates in the WAL checksum. Keep local time
        ;; for durability tracking even when mirroring an older record.
        (tcodec/patch-commit-row-payload-buffer-header!
          body lsn (long (or replay-tx-time now)))
        append-res
        (try
          (tseg/write-record-at! ch offset body)
          (catch Throwable e
            ;; A partial record cannot be reused by another caller.
            ;; Recovery owns the tail once any append I/O fails.
            (when-let [fatal (:fatal-error state)] (vreset! fatal e))
            (notify-runtime-failure! state e)
            (when mark-fatal! (mark-fatal! state e))
            (throw e)))
        next-offset     (+ offset (long (:size append-res)))]
    (when segment-offset
      (vreset! segment-offset next-offset))
    (when-let [total-bytes-v (:retention-total-bytes state)]
      (vreset! total-bytes-v (+ ^long @total-bytes-v
                                ^long (:size append-res))))
    (vreset! lsn-v (inc lsn))
    (mark-meta-dirty! state)
    (append/create lsn sid ch sync-manager append-start-ms
                   (lifetime/deadline (:commit-wait-ms state))
                   (:commit-wait-ms state) near-roll? [append-res])))

(defn- register-append!
  [state batch request-count]
  ;; Publish under the insertion lock, before rotation or another appender can
  ;; observe the new tail. Durability ownership is claimed after handoff.
  (sync/append-transition!
   (append/sync-manager batch) (append/last-lsn batch) (append/started-ms batch)
   {:force? (not= :relaxed (:durability-profile state))
    :begin? false
    :request-count (long (if (not= :relaxed (:durability-profile state))
                           1 request-count))})
  batch)

(defn- append-prepared-record!
  [state rows hooks]
  (let [spooled?         (spool/spool? rows)
        opts             {:ha-term (:ha-term hooks)}
        ^ByteBuffer body (if spooled?
                           (spool/payload-buffer! rows opts)
                           (tcodec/encode-commit-row-payload-buffer
                             0 0 rows opts))
        append-lock      (or (:append-lock state) state)]
    (try
      (locking append-lock
        (let [batch (append-record-under-lock! state body hooks)]
          ;; Engine-owned pending state must become visible before another
          ;; caller can capture this LSN in a flush target. No durability or
          ;; native work is permitted in this callback.
          (try
            (when-let [publish (:register-append! hooks)] (publish state batch))
            (register-append! state batch (long (or (:request-count hooks) 1)))
            (catch Throwable e
              (when-let [fatal (:fatal-error state)] (vreset! fatal e))
              (notify-runtime-failure! state e)
              (throw e)))))
      (finally
        (if spooled?
          (spool/release-payload-buffer! body)
          (tcodec/release-commit-row-payload-buffer! body))))))

(defn- before-sync-round! [state round hook]
  (let [f (:before-sync! (control state))]
    (when f (f state round))
    ;; Standalone admin writes share these hooks with the batch runtime.
    (when (and hook
               (not (identical? f hook))) (hook state round))))

(defn- after-sync-round! [state round hook]
  (when (:writer-lock state)
    (tmeta/publish-meta-durable! state (:target-lsn round)))
  (when-let [f (:after-sync! (control state))]
    (f state round))
  (when hook (hook state round)))

(defn- capture-sync-round-prefix
  [state ch round]
  (if-let [capture (:capture-sync-prefix!
                    (control state))]
    (let [target (long (capture state round ch))]
      (when (or (< target (long (:target-lsn round)))
                (> target (long @(:last-appended-lsn (:sync-manager state)))))
        (raise "Sync prefix is outside the appended range"
               {:type :txlog/invalid-sync-prefix
                :target-lsn target :claimed-lsn (:target-lsn round)}))
      (if (= target (long (:target-lsn round)))
        round
        (assoc round :target-lsn target)))
    round))

(defn- fail-sync-round!
  [state manager mark-fatal! error]
  (try
    (when mark-fatal! (mark-fatal! state error))
    (finally
      (sync/complete-sync-failure! manager error false)
      (notify-runtime-failure! state error)))
  (throw error))

(defn- sync-prefix!
  "Return the completion time for the captured prefix. A competing sync may
  already have made it durable while this caller waited for the lock."
  [state ^FileChannel ch manager round before-sync!]
  (cond
    (:sync-on-write? state)
    (let [done-ms (System/currentTimeMillis)]
      (before-sync-round! state round before-sync!)
      (mark-meta-dirty! state)
      (sync/record-fsync-ms! manager 0 false)
      done-ms)

    (<= (long (:target-lsn round)) (long @(:last-durable-lsn manager)))
    (System/currentTimeMillis)

    :else
    (do
      (before-sync-round! state round before-sync!)
      (let [start-ms (System/currentTimeMillis)]
        (tseg/force-segment! state ch (:sync-mode state))
        (let [done-ms (System/currentTimeMillis)]
          (mark-meta-dirty! state)
          (sync/record-fsync-ms! manager (- done-ms start-ms) false)
          done-ms)))))

(defn- perform-sync-round*
  [state ^FileChannel ch manager round
   {:keys [mark-fatal! before-sync! after-sync!]}]
  (when (:target-lsn round)
    (let [on-write? (:sync-on-write? state)
          lock      (when-not on-write? (try-acquire-sync-lock! state))]
      (if (or on-write? lock)
        (try
          (let [round   (capture-sync-round-prefix state ch round)
                target  (:target-lsn round)
                reason  (:reason round)
                done-ms (sync-prefix! state ch manager round before-sync!)]
            (sync/complete-sync-success! manager target done-ms reason false)
            (after-sync-round! state round after-sync!)
            {:target-lsn target :sync-done-ms done-ms :sync-reason reason})
          (catch Throwable e
            (fail-sync-round! state manager mark-fatal! e))
          (finally
            (when lock (release-sync-lock! lock))))
        (sync/defer-sync-attempt! manager)))))

(defn- perform-sync-round!
  [state ^FileChannel ch sync-manager round hooks]
  ;; Collection and request preparation happen before append publication. A
  ;; durability owner only flushes the appended prefix; it never runs arbitrary
  ;; later request bodies or waits for a collector leader to finish them.
  (try
    (when-let [check (:check-admission! (control state))]
      (check))
    (catch Throwable e
      (fail-sync-round! state sync-manager (:mark-fatal! hooks) e)))
  (perform-sync-round* state ch sync-manager round hooks))

(defn- more-work-predicate
  "Engine hook: true while the collector still has queued or in-flight work.
  Nil when the engine has not opted into adaptive collection."
  [state]
  (:sync-more-work? (control state)))

(defn- wait-strict-durable!
  ([state ^FileChannel ch sync-manager lsn timeout-ms hooks]
   (wait-strict-durable! state ch sync-manager lsn timeout-ms hooks nil))
  ([state ^FileChannel ch sync-manager lsn timeout-ms hooks initial-sync-begin]
   (let [lsn        (long lsn)
         timeout-ms (long timeout-ms)
         deadline   (long (or (::wait-deadline-ns hooks)
                              (lifetime/deadline timeout-ms)))]
     (loop [last-sync-ms     nil
            last-sync-reason nil
            sync-begin       initial-sync-begin]
       ;; Settle a claimed sync round before returning or timing out.
       (if sync-begin
         (let [sync-res (perform-sync-round! state ch sync-manager sync-begin
                                             hooks)]
           (when-not sync-res
             (sync/await-durable-retry-window!
              sync-manager lsn
              (max 0 (min 5 (quot (- deadline (lifetime/nano-time)) 1000000)))))
           (recur (or (:sync-done-ms sync-res) last-sync-ms)
                  (or (:sync-reason sync-res) last-sync-reason) nil))
         (if (<= lsn (long @(:last-durable-lsn sync-manager)))
           {:sync-done-ms last-sync-ms
            :sync-reason (or last-sync-reason
                             @(:last-sync-reason sync-manager))}
           (let [remaining-ns (- deadline (lifetime/nano-time))
                 remaining    (max 0 (quot (+ remaining-ns 999999) 1000000))]
             (when-not (pos? remaining-ns)
               (raise "Timed out waiting for durable LSN"
                      {:type :txlog/commit-timeout :lsn lsn
                       :timeout-ms timeout-ms}))
             (if-let [round (do (sync/await-sync-collection!
                                 sync-manager (more-work-predicate state))
                                (sync/begin-sync! sync-manager lsn))]
               (recur last-sync-ms last-sync-reason round)
               (do
                 (sync/await-durable-or-sync-available!
                  sync-manager lsn remaining deadline)
                 (recur last-sync-ms last-sync-reason nil))))))))))

(defn- append-durable-relaxed!
  [state batch lsn hooks]
  (let [ch           (append/channel batch)
        sync-manager (append/sync-manager batch)
        sync-begin   (sync/begin-append! sync-manager lsn false nil)
        sync-res     (when sync-begin
                       (perform-sync-round! state
                                            ch
                                            sync-manager
                                            sync-begin
                                            hooks))
        synced?      (or (some? sync-res)
                         (<= ^long lsn
                             ^long @(:last-durable-lsn sync-manager)))
        sync-done-ms (:sync-done-ms sync-res)]
    (when (append/near-roll? batch)
      (roll/record-append-ms!
       state
       (- (long (or sync-done-ms
                    (System/currentTimeMillis)))
          (long (append/started-ms batch)))))
    synced?))

(defn- complete-sync-on-write!
  "Run runtime hooks outside the manager lock for an owned DSYNC append."
  [state manager round append-start-ms
   {:keys [before-sync! after-sync! mark-fatal!]}]
  (try
    (before-sync-round! state round before-sync!)
    (let [done-ms (System/currentTimeMillis)]
      (mark-meta-dirty! state)
      (sync/complete-on-write! manager round append-start-ms done-ms)
      (after-sync-round! state round after-sync!)
      done-ms)
    (catch Throwable e
      (fail-sync-round! state manager mark-fatal! e))))

(defn- append-durable-strict!
  [state batch lsn deadline-ns hooks]
  (let [ch              (append/channel batch)
        sync-manager    (append/sync-manager batch)
        timeout-ms      (long (append/timeout-ms batch))
        append-start-ms (long (append/started-ms batch))
        hooks           (assoc hooks ::wait-deadline-ns deadline-ns)
        _
        (when (and (>= (lifetime/nano-time) (long deadline-ns))
                   (> (long lsn) (long @(:last-durable-lsn sync-manager))))
          (raise "Timed out waiting for durable LSN"
                 {:type :txlog/commit-timeout :lsn lsn
                  :timeout-ms timeout-ms}))
        sync-begin      (sync/begin-append! sync-manager lsn true
                                            (more-work-predicate state))
        done-ms
        (if (and (:sync-on-write? state)
                 (pos? (long timeout-ms))
                 sync-begin)
          ;; This caller owns sync completion and its DSYNC append has already
          ;; returned. Another sync owner still uses waiting below. Hooks remain
          ;; outside both WAL/manager locks.
          (complete-sync-on-write! state sync-manager sync-begin
                                   append-start-ms hooks)
          (let [{:keys [sync-done-ms sync-reason]}
                (wait-strict-durable! state ch sync-manager lsn timeout-ms hooks
                                      sync-begin)
                done-ms (or sync-done-ms (System/currentTimeMillis))]
            (sync/record-commit-wait-ms!
              sync-manager (- (long done-ms) append-start-ms) sync-reason false)
            done-ms))]
    (when (append/near-roll? batch)
      (roll/record-append-ms! state (- (long done-ms) append-start-ms)))
    true))

(defn- per-tx-durable-profile-state?
  [state]
  (not= :relaxed (:durability-profile state)))

(defn append-pending!
  "Insert a transaction and return a singleton append batch without a sync wait.
  Encoding is outside the insertion lock; LSN, file order, and appended progress
  are published together inside it. Synchronous-write channels still perform
  their configured I/O during append. Shared-WAL callers must retain the
  existing
  external process-ownership protocol."
  [state rows hooks]
  (with-wal-use state
    (maybe-roll-segment! state (System/currentTimeMillis))
    (append-prepared-record! state rows hooks)))

(defn complete-prefix!
  "Complete an appended LSN under the WAL durability policy, using shared batch
  context and the caller's deadline. Returns whether that LSN is durable. No
  per-request receipt is constructed; call outside insertion/collector locks."
  [state batch lsn deadline-ns hooks]
  (when-not (identical? (:sync-manager state) (append/sync-manager batch))
    (raise "Txn-log append batch belongs to another runtime"
           {:type :txlog/foreign-receipt}))
  (append/record-info batch lsn)
  (with-wal-use state
    (if (per-tx-durable-profile-state? state)
      (append-durable-strict! state batch lsn deadline-ns hooks)
      (append-durable-relaxed! state batch lsn hooks))))

(defn- wal-ownership-deadline
  ^long [state deadline-ns]
  (if (pos? (long (or deadline-ns 0)))
    (long deadline-ns)
    (lifetime/deadline (:commit-wait-ms state))))

(defn- claim-wal-ownership!
  "Claim the runtime's exclusive WAL execution ownership.

  The inline leader and the worker both claim this before append or force, so no
  append can run during a force. Waits under the manager monitor until the
  current owner releases, bounded by `deadline-ns` (zero uses the configured
  commit wait). Returns the owner token."
  [state deadline-ns]
  (let [manager         (:sync-manager state)
        ^Object monitor (:monitor manager)
        deadline        (wal-ownership-deadline state deadline-ns)
        token           (Object.)]
    (locking monitor
      (loop []
        (sync/ensure-healthy! manager)
        (let [remaining (- deadline (lifetime/nano-time))]
          (cond
            (not (pos? remaining))
            (raise "Timed out waiting for WAL ownership"
                   {:type :txlog/commit-timeout
                    :error :txlog/wal-ownership-timeout})

            (nil? @(:wal-owner manager))
            (do (vreset! (:wal-owner manager) token) token)

            :else
            (do (.wait monitor (max 1 (quot remaining 1000000)))
                (recur))))))))

(defn- release-wal-ownership!
  [state token]
  (let [manager         (:sync-manager state)
        ^Object monitor (:monitor manager)]
    (locking monitor
      (when (identical? token @(:wal-owner manager))
        (vreset! (:wal-owner manager) nil)
        (.notifyAll monitor)))))

(defn with-wal-owner!
  "Run lifecycle maintenance under the same exclusive owner as append/force.
  Used by private snapshot retention; no native ownership is acquired here."
  [state deadline-ns f]
  (let [token (claim-wal-ownership! state deadline-ns)]
    (try (f) (finally (release-wal-ownership! state token)))))

(defn- complete-policy-holding!
  "Policy body for a caller that already holds exclusive WAL ownership."
  [state batch deadline-ns]
  (if (per-tx-durable-profile-state? state)
    (let [deadline (if (pos? (long deadline-ns))
                     (long deadline-ns)
                     (lifetime/deadline (:commit-wait-ms state)))]
      (complete-prefix! state batch (append/last-lsn batch) deadline nil))
    (with-wal-use state
      (<= (long (append/last-lsn batch))
          (long @(:last-durable-lsn (:sync-manager state)))))))

(defn- policy-outcome-error
  "Classify a failure after record writing by the durability actually reached.

  A failure before D reached this record's LSN leaves durability unknown
  (`:indeterminate`). A failure after D advanced, such as an after-sync hook,
  still means the record is durable (`:committed`). The original cause, its data
  and the record's identity (segment, offset, checksum) are preserved."
  [batch cause]
  (let [lsn      (long (append/last-lsn batch))
        manager  (append/sync-manager batch)
        durable? (boolean
                  (and manager
                       (<= lsn (long @(:last-durable-lsn manager)))))
        identity (merge {:lsn lsn}
                        (try
                          (let [info (append/record-info batch lsn)]
                            {:segment-id (append/segment-id batch)
                             :offset (:offset info)
                             :checksum (:checksum info)})
                          (catch Throwable _ nil)))]
    (ex-info (if durable?
               "WAL durability confirmed but policy completion failed"
               "WAL policy completion failed; durability unconfirmed")
             (merge (ex-data cause)
                    identity
                    {:error (if durable? :txlog/write-committed
                                :txlog/write-indeterminate)
                     :outcome (if durable? :committed :indeterminate)
                     :wal-status (if durable? :durable :appended)
                     :txlog-lsn lsn
                     :retryable? false})
             cause)))

(defn complete-policy!
  "WAL-only completion for one appended group under its configured policy.

  Returns true when the record is policy-complete: strict/extra require
  durability at the configured strength; relaxed follows the count/time policy.
  `deadline-ns` is the caller's absolute monotonic deadline, or zero for the
  runtime's configured commit-wait window. The append batch must belong to this
  runtime; call outside insertion/collector locks.

  This standalone form claims ownership for the policy step alone. Production
  WAL branches append and complete policy as one span (`begin-prepared-group!` /
  `finish-prepared-group!`) so a force cannot claim ownership in between.

  Relaxed completion never forces or waits: the append already registered the
  record and, when a count/time trigger was due, left the manager's
  pending-force flag set for the maintenance owner. It returns whether the
  record is already durable, so native commit can proceed on an appended but
  not-yet-durable record per the relaxed loss window."
  ([state batch]
   (complete-policy! state batch 0))
  ([state batch deadline-ns]
   (when-not (identical? (:sync-manager state) (append/sync-manager batch))
     (raise "Txn-log append batch belongs to another runtime"
            {:type :txlog/foreign-receipt}))
   (append/record-info batch (append/last-lsn batch))
   (let [token (claim-wal-ownership! state deadline-ns)]
     (try
       (complete-policy-holding! state batch deadline-ns)
       (catch Throwable t
         (throw (policy-outcome-error batch t)))
       (finally
         (release-wal-ownership! state token))))))

(defn complete-append!
  "Complete through the batch's last LSN and return its commit metadata for
  native/legacy callers. Engine waiters use complete-prefix! directly."
  [state batch hooks]
  (let [lsn     (append/last-lsn batch)
        synced? (complete-prefix! state batch lsn (append/deadline-ns batch)
                                  hooks)]
    (assoc (append/commit-info batch lsn) :synced? synced?)))

(defn append-identity
  "Stable record coordinates from a successful append, for reconciliation."
  ([batch]
   (when batch (append-identity batch (append/last-lsn batch))))
  ([batch lsn]
   (when batch
     (let [result (append/record-info batch lsn)]
       {:lsn (long lsn) :segment-id (append/segment-id batch)
        :offset (:offset result) :checksum (:checksum result)}))))

(defn durable-append?
  "Verify a failed request's own record, not just its tentative LSN. This
  bounded read is only on the error/reconciliation path, never normal commit."
  ([state batch]
   (boolean (and batch
                 (durable-append? state batch (append/last-lsn batch)))))
  ([state batch lsn]
   (boolean
    (when (and batch
               (identical? (:sync-manager state) (append/sync-manager batch))
               (<= (long lsn)
                   (long @(:last-durable-lsn (:sync-manager state)))))
      (try
        ;; Own a separate read handle: runtime I/O may already be fenced while
        ;; an application owner is unwinding. No live append handle is used.
        (let [identity (append-identity batch lsn)
              offset   (long (:offset identity))
              size     (long (:size (append/record-info batch lsn)))
              path     (tseg/segment-path (:dir state) (:segment-id identity))
              record   (first (:records
                               (tseg/scan-segment path
                                                  {:start-offset offset
                                                   :max-offset (+ offset
                                                                  size)})))]
          (and record
               (= identity (scanned-record-summary (:segment-id identity) path
                                                   record))))
        (catch Exception _ false))))))

(defn prepare-append-body
  "Serialize canonical rows without assigning their ordered LSN or timestamp.
  Returns independently owned bytes, safe to hand to another thread after the
  encoder's thread-local scratch is reused. Input validation belongs to the
  producer and must precede this call; preparation does not append anything."
  ^bytes [rows hooks]
  (tcodec/encode-commit-row-payload 0 0 rows {:ha-term (:ha-term hooks)}))

(defn- append-write-error
  "Preserve the attempted record's coordinates when writing may have started.
  No append descriptor or complete-record/durability claim is available yet."
  [lsn segment-id offset cause]
  (ex-info "WAL append failed; record completion and durability are unconfirmed"
           (merge (ex-data cause)
                  {:error :txlog/write-indeterminate :outcome :indeterminate
                   :lsn lsn :txlog-lsn lsn :segment-id segment-id :offset offset
                   :retryable? false})
           cause))

(defn- fail-append!
  "Fence the runtime and report an append failure without losing its cause or
  outcome if a failure notification itself throws."
  [state hooks cause error]
  (when-let [fatal (:fatal-error state)] (vreset! fatal cause))
  (try
    (notify-runtime-failure! state error)
    (when-let [mark (:mark-fatal! hooks)] (mark state cause))
    (finally (throw error))))

(defn append-prepared-batch-pending!
  "Append a collected group as one record/LSN. Prepared bodies from
  prepare-append-body contribute their encoded rows in request order. The
  preparation owner fixes expected-lsn; row serialization precedes collection
  for blind requests, and only the combined header is stamped at insertion.
  Byte writes stay serialized; durability ownership is acquired later.
  Return one shared append descriptor; register-appends! publishes it with all
  roots/entries before advertising the prefix. Inputs remain unchanged and may
  be reused; callers must not modify them while insertion is in progress.
  No per-transaction durability receipts."
  [state expected-lsn bodies {:keys [before-append! register-appends!]
                              :as hooks}]
  (let [body-count (count bodies)]
    (when (zero? body-count)
      (throw (IllegalArgumentException.
               "A prepared WAL batch cannot be empty")))
    (with-wal-use state
      (let [expected-lsn (long expected-lsn)
            group        (tcodec/prepare-commit-row-group bodies)
            now          (System/currentTimeMillis)]
        (maybe-roll-segment! state now)
        (locking (or (:append-lock state) state)
          (when-let [check (:check-admission! (control state))]
            (check))
          (when-let [error (some-> (:fatal-error state) deref)]
            (throw (ex-info "Txn-log runtime is in fatal state"
                            {:type :txlog/fatal} error)))
          (when-let [check (:throw-if-fatal! hooks)] (check state))
          (when-not (= expected-lsn (long @(:next-lsn state)))
            (raise "Prepared WAL prefix changed before insertion"
                   {:type :txlog/stale-preparation :outcome :not-committed}))
          (let [^FileChannel ch @(:segment-channel state)
                sid             (long @(:segment-id state))
                offset          (long @(:segment-offset state))
                manager         (:sync-manager state)]
            (sync/ensure-healthy! manager)
            (when before-append! (before-append! state))
            (let [result (try
                           (tseg/write-prepared-record-at! ch offset group
                                                           expected-lsn now
                                                           (:commit-position
                                                             hooks) sid)
                           (catch Throwable e
                             (fail-append! state hooks e
                                           (if (runtime-control state)
                                             (append-write-error
                                               expected-lsn sid offset e)
                                             e))))
                  end    (+ (long (:offset result)) (long (:size result)))
                  deadline
                  (lifetime/deadline (:commit-wait-ms state))
                  batch  (append/create expected-lsn sid ch manager now deadline
                                        (:commit-wait-ms state) false [result]
                                        (::ownership-token hooks))]
              (try
                (vreset! (:segment-offset state) end)
                (when-let [total (:retention-total-bytes state)]
                  (vreset! total (+ (long @total) (- end offset))))
                (vreset! (:next-lsn state) (inc expected-lsn))
                (mark-meta-dirty! state)
                (when register-appends! (register-appends! state batch))
                ;; One physical record still represents every logical request
                ;; for the relaxed/adaptive group-commit threshold.
                (sync/append-transition!
                  manager expected-lsn now
                  {:force?        (not= :relaxed (:durability-profile state))
                   :begin?        false
                   :request-count (or (:request-count hooks) body-count)})
                batch
                (catch Throwable e
                  (fail-append! state hooks e
                                (if (runtime-control state)
                                  (policy-outcome-error batch e)
                                  e)))))))))))

(defn append-batch-pending!
  "Serialize and append a sealed preparation group as one record and LSN.
  Producers with state-independent input should prepare bodies before taking
  preparation ownership and use append-prepared-batch-pending! directly."
  [state expected-lsn rows hooks]
  (append-prepared-batch-pending!
   state expected-lsn (mapv #(prepare-append-body % hooks) rows) hooks))

(defn append-prepared-group!
  "WAL-only insertion for the new write protocol.

  Writes one complete group record at `expected-lsn` and registers its logical
  weight exactly once, with no pending-engine callback, native application or
  durability wait. `bodies` are independently owned prepared row bodies, one per
  logical request, in dispatch order. Returns the shared append descriptor; pass
  it to `complete-policy!`. Requires a private WAL and a bound runtime control."
  [state expected-lsn bodies]
  (when-not (some? @(:runtime-control state))
    (raise "WAL-only insertion requires a bound runtime control"
           {:type :txlog/no-runtime-control}))
  (let [ctl   (runtime-control state)
        token (claim-wal-ownership! state 0)]
    (try
      (append-prepared-batch-pending!
       state expected-lsn bodies
       {:throw-if-fatal! (:throw-if-fatal! ctl)
        :before-append! (:before-append! ctl)
        :mark-fatal! (:mark-fatal! ctl)})
      (finally
        (release-wal-ownership! state token)))))

(defn begin-prepared-group!
  "Claim WAL ownership and append one prepared group, retaining ownership for
  the
  matching `finish-prepared-group!`.

  The pair is one ownership span, so a maintenance force cannot claim ownership
  between the append and its policy completion: it waits for the span to finish,
  and relaxed policy completion is published before the force runs. Returns the
  append descriptor carrying this span's ownership token. Requires a private WAL
  and a bound runtime control.

  `deadline-ns` bounds the ownership wait with the batch's original deadline.
  When supplied, `phase-context` observes :wal-appended inside the ownership
  guard, so even an after-append observer failure releases the claim.
  `request-count` preserves logical sync-threshold weight when encoding has
  combined several requests into fewer bodies; it defaults to the body count."
  ([state expected-lsn bodies]
   (begin-prepared-group! state expected-lsn bodies 0 nil))
  ([state expected-lsn bodies deadline-ns]
   (begin-prepared-group! state expected-lsn bodies deadline-ns nil))
  ([state expected-lsn bodies deadline-ns phase-context]
   (begin-prepared-group! state expected-lsn bodies deadline-ns phase-context
                          (count bodies)))
  ([state expected-lsn bodies deadline-ns phase-context request-count]
   (begin-prepared-group! state expected-lsn bodies deadline-ns phase-context
                          request-count nil))
  ([state expected-lsn bodies deadline-ns phase-context request-count position]
   (when-not (some? @(:runtime-control state))
     (raise "WAL-only insertion requires a bound runtime control"
            {:type :txlog/no-runtime-control}))
   (let [ctl   (runtime-control state)
         token (try
                 (claim-wal-ownership! state deadline-ns)
                 (catch Throwable t
                   ;; Unlike policy/force waits, this wait precedes any append.
                   (throw (ex-info "WAL append ownership was not acquired"
                                   (assoc (ex-data t) :outcome :not-committed
                                          :retryable? false)
                                   t))))]
     (try
       (let [batch (append-prepared-batch-pending!
                    state expected-lsn bodies
                    {::ownership-token token
                     :commit-position position
                     :request-count request-count
                     :throw-if-fatal! (:throw-if-fatal! ctl)
                     :before-append! (:before-append! ctl)
                     :mark-fatal! (:mark-fatal! ctl)})]
         (when phase-context
           (try (phase/phase! :wal-appended phase-context)
                (catch Throwable t
                  (throw (ex-info "WAL appended but policy completion failed"
                                  {:error :txlog/write-indeterminate
                                   :outcome :indeterminate
                                   :txlog-lsn expected-lsn :retryable? false}
                                  t)))))
         batch)
       (catch Throwable t
         (release-wal-ownership! state token)
         ;; Failures during or after record writing already carry their outcome.
         ;; All other failures here precede this request's record write.
         (throw (if (:outcome (ex-data t))
                  t
                  (ex-info "WAL append rejected before record writing"
                           (assoc (ex-data t) :outcome :not-committed
                                  :retryable? false)
                           t))))))))

(defn finish-prepared-group!
  "Complete policy for an append from `begin-prepared-group!` and release the
  span's WAL ownership. Returns the durability status; see `complete-policy!`.
  A stale or standalone append cannot finish another span. The span's claim is
  released even when receipt validation or policy completion throws."
  [state batch deadline-ns]
  (let [token   (append/ownership-token batch)
        manager (:sync-manager state)]
    (try
      (when-not (identical? manager (append/sync-manager batch))
        (raise "Txn-log append batch belongs to another runtime"
               {:type :txlog/foreign-receipt}))
      (append/record-info batch (append/last-lsn batch))
      (locking (:monitor manager)
        (when-not (and (some? token)
                       (identical? token @(:wal-owner manager)))
          (raise "Txn-log append no longer owns its WAL span"
                 {:type :txlog/stale-wal-ownership})))
      (try
        (complete-policy-holding! state batch deadline-ns)
        (catch Throwable t
          (throw (policy-outcome-error batch t))))
      (finally
        (release-wal-ownership! state token)))))

(defn append-durable!
  [state rows hooks]
  (complete-append! state (append-pending! state rows hooks) hooks))

(defn append-replay-batch!
  "Append consecutive source records to a private WAL, sharing its durability
  boundary while retaining each LSN and term. Returns the final record's append
  info. The caller holds the store writer lock through materialization. Segment
  size is a soft limit: a fetched batch, like a single record, can cross it."
  [state records {:keys [throw-if-fatal! before-append! mark-fatal!] :as hooks}]
  (when (seq records)
    (maybe-roll-segment! state (System/currentTimeMillis))
    (let [append
          (locking (or (:append-lock state) state)
            (when throw-if-fatal! (throw-if-fatal! state))
            (let [first-lsn       (long @(:next-lsn state))
                  now             (System/currentTimeMillis)
                  bodies
                  (mapv (fn [^long index record]
                          (let [lsn (+ first-lsn index)]
                            (when-not (= lsn (long (:lsn record)))
                              (raise
                                "Follower replay batch has a nonconsecutive LSN"
                                {:type :txlog/ha-replay-lsn-mismatch
                                 :expected-lsn lsn :record-lsn (:lsn record)}))
                            (tcodec/encode-commit-row-payload
                             lsn (long (or (:tx-time record) (:ts record) now))
                             (tcodec/compact-replay-rows (:rows record))
                             {:ha-term (:ha-term record)})))
                        (range (count records)) records)
                  ^FileChannel ch @(:segment-channel state)
                  sid             (long @(:segment-id state))
                  offset          (long @(:segment-offset state))
                  manager         (:sync-manager state)]
              (when-not (and ch
                             manager)
                (raise "Txn-log replay runtime is not available"
                       {:type :txlog/no-replay-runtime}))
              (when before-append! (before-append! state))
              (let [results (try
                              (tseg/write-records-at! ch offset bodies)
                              (catch Exception e
                                ;; A partial gathered write may contain complete
                                ;; records. Only recovery may reuse this tail.
                                (when mark-fatal! (mark-fatal! state e))
                                (throw e)))
                    last-result
                    (peek results)
                    end     (+ (long (:offset last-result))
                               (long (:size last-result)))
                    lsn     (long (:lsn (peek records)))]
                (vreset! (:segment-offset state) end)
                (when-let [total (:retention-total-bytes state)]
                  (vreset! total (+ (long @total) (- end offset))))
                (vreset! (:next-lsn state) (inc lsn))
                (mark-meta-dirty! state)
                (register-append!
                 state
                 (append/create first-lsn sid ch manager now
                                (lifetime/deadline (:commit-wait-ms state))
                                (:commit-wait-ms state)
                                (roll/near-roll-append? state offset) results)
                 1))))]
      (complete-append! state append hooks))))

(defn force-sync!
  [state hooks]
  (with-wal-use state
  (let [sync-manager (:sync-manager state)
        timeout-ms   (long (:commit-wait-ms state))
        before       (sync/manager-state sync-manager)
        target-lsn   (long (:last-appended-lsn before))
        durable-lsn  (long (:last-durable-lsn before))]
    (when (> target-lsn durable-lsn)
      (let [^FileChannel ch
            @(:segment-channel state)
            _          (when-not ch
                         (raise "Txn-log segment channel is not available"
                                {:type :txlog/no-segment-channel}))
            _          (when-let [before-claim (:before-force-claim! hooks)]
                         (before-claim state target-lsn))
            sync-begin (sync/begin-append! sync-manager target-lsn true nil)]
        (wait-strict-durable! state ch sync-manager target-lsn timeout-ms hooks
                              sync-begin)))
    (flush-meta! state true)
    (let [after (sync/manager-state sync-manager)]
      {:target-lsn target-lsn
       :last-appended-lsn (long (:last-appended-lsn after))
       :last-durable-lsn (long (:last-durable-lsn after))
       :pending-count (long (:pending-count after))
       :synced? (<= target-lsn (long (:last-durable-lsn after)))}))))

(defn force-through!
  "Force the WAL through `target-lsn` under an absolute deadline.

  Used by explicit sync, snapshots, rotation and graceful close. Existing
  appended work may finish; the returned map reports durable progress. The force
  is a no-op when `target-lsn` is already durable. `deadline-ns` is a monotonic
  absolute deadline, or zero for the runtime's configured commit-wait window."
  ([state target-lsn deadline-ns]
   (force-through! state target-lsn deadline-ns true))
  ([state target-lsn deadline-ns force-meta?]
  (when-not (some? @(:runtime-control state))
    (raise "WAL-only force requires a bound runtime control"
           {:type :txlog/no-runtime-control}))
  (let [token (claim-wal-ownership! state deadline-ns)]
    (try
      (with-wal-use state
        (let [sync-manager (:sync-manager state)
              timeout-ms   (long (:commit-wait-ms state))
              target-lsn   (long target-lsn)
              deadline     (if (pos? (long deadline-ns))
                             (long deadline-ns)
                             (lifetime/deadline timeout-ms))
              before       (sync/manager-state sync-manager)
              durable-lsn  (long (:last-durable-lsn before))]
          (when (> target-lsn durable-lsn)
            (let [^FileChannel ch
                  @(:segment-channel state)
                  _          (when-not ch
                               (raise "Txn-log segment channel is not available"
                                      {:type :txlog/no-segment-channel}))
                  sync-begin
                  (sync/begin-append! sync-manager target-lsn true nil)]
              (wait-strict-durable! state ch sync-manager target-lsn timeout-ms
                                    {::wait-deadline-ns deadline}
                                    sync-begin)))
          (flush-meta! state force-meta?)
          (let [after (sync/manager-state sync-manager)]
            {:target-lsn target-lsn
             :last-appended-lsn (long (:last-appended-lsn after))
             :last-durable-lsn (long (:last-durable-lsn after))
             :pending-count (long (:pending-count after))
             :synced? (<= target-lsn (long (:last-durable-lsn after)))})))
      (finally
        (release-wal-ownership! state token))))))

(defn pending-sync?
  "WAL-only diagnostic: whether appends left a force armed for maintenance.

  Reads the manager's append-policy flag; it never forces, waits or inspects
  application state."
  [state]
  (boolean (some-> ^clojure.lang.IDeref (:sync-requested? (:sync-manager state))
                   deref)))

(defn service-pending-sync!
  "Service an armed WAL force from the maintenance owner.

  Returns the force result map when a force was armed and performed, or nil when
  nothing was armed or the prefix was already durable. A commandeered-but-stale
  flag is cleared when the whole appended prefix is already durable, so a worker
  cannot spin on a settled request. `deadline-ns` is an absolute monotonic
  deadline, or zero for the runtime's configured commit-wait window. Requires a
  bound runtime control and runs outside insertion/collector locks."
  [state deadline-ns]
  (when-let [manager (:sync-manager state)]
    (let [target (locking (:monitor manager)
                   (when @(:sync-requested? manager)
                     (let [appended (long @(:last-appended-lsn manager))
                           durable  (long @(:last-durable-lsn manager))]
                       ;; Append publication uses this monitor too. Clear only
                       ;; when the current prefix, rather than a stale target,
                       ;; is durable.
                       (if (<= appended durable)
                         (do (vreset! (:sync-requested? manager) false)
                             (vreset! (:sync-request-reason manager) nil))
                         appended))))]
      (when target
        (force-through! state target deadline-ns false)))))

(defn maintenance-deadline-ns
  "Absolute monotonic deadline for the next relaxed WAL maintenance, or 0.

  Due now when a force is already armed; otherwise the relaxed idle time
  trigger's deadline while unsynced work remains. Returns 0 when nothing is
  pending, when the runtime is unhealthy (a force failure fences waiting), or
  when the time trigger is disabled (`:wal-group-commit-ms 0`). Pure read of
  manager state; the maintenance owner uses it to bound its timed wait."
  ^long [state]
  (let [manager (:sync-manager state)]
    (if-not (and manager
                 (boolean @(:healthy? manager)))
      0
      (let [appended        (long @(:last-appended-lsn manager))
            durable         (long @(:last-durable-lsn manager))
            unsynced        (long @(:unsynced-count manager))
            group-commit-ms (long @(:group-commit-ms manager))]
        (cond
          (<= appended durable) 0
          (boolean @(:sync-requested? manager)) (lifetime/nano-time)
          (and (pos? unsynced)
               (pos? group-commit-ms))
          (let [due-in-ms (- (+ (long @(:last-sync-ms manager)) group-commit-ms)
                             (System/currentTimeMillis))
                now       (lifetime/nano-time)]
            (if (pos? due-in-ms)
              (+ now (* 1000000 due-in-ms))
              now))
          :else 0)))))

(defn service-maintenance!
  "Drive relaxed WAL maintenance and force any due prefix.

  Re-evaluates the count/time trigger, then forces the armed prefix. Returns the
  force result map, or nil when nothing was due. The maintenance owner calls
  this between batch tasks and after its timed wait; it requires a bound runtime
  control and runs outside insertion/collector locks."
  [state deadline-ns]
  (sync/request-sync-if-needed! (:sync-manager state))
  (service-pending-sync! state deadline-ns))

(defn commit-finished!
  [state marker-entry]
  (when marker-entry
    (vreset! (:marker-revision state) (long (:revision marker-entry)))))

(ns ^:no-doc datalevin.kv.txlog
  "WAL writer admission, commit metadata and transactional writes."
  (:require
   [clojure.java.io :as io]
   [datalevin.binding.cpp :as cpp]
   [datalevin.constants :as c]
   [datalevin.interface :as i]
   [datalevin.kv.encoding :as encoding]
   [datalevin.kv.txlog.records :refer [marker-end txlog-record-entry]]
   [datalevin.lmdb :as l]
   [datalevin.tx-group.compat :as group]
   [datalevin.tx-group.phase :as phase]
   [datalevin.txlog :as txlog]
   [datalevin.txlog.append :as append]
   [datalevin.txlog.codec :as tcodec]
   [datalevin.txlog.config :as tcfg]
   [datalevin.txlog.meta :as tmeta]
   [datalevin.txlog.segment :as tseg]
   [datalevin.txlog.spool :as spool]
   [datalevin.txlog.sync :as sync]
   [datalevin.txlog.writer-lock :as writer]
   [datalevin.util :as u :refer [raise]])
  (:import
   [datalevin.binding.cpp Rtx]
   [datalevin.cpp Txn]
   [java.nio ByteBuffer]
   [java.nio.channels FileChannel]
   [datalevin.kv.encoding WriteBatch]
   [datalevin.lmdb DatomKVTxData]
   [org.eclipse.collections.impl.list.mutable FastList]))

(defonce ^:private snapshot-scheduler-hooks*
  (atom {:start nil :stop nil}))

(defn set-snapshot-scheduler-hooks!
  "Register the snapshot scheduler start/stop functions."
  [start-fn stop-fn]
  (reset! snapshot-scheduler-hooks* {:start start-fn :stop stop-fn})
  nil)

(defn start-snapshot-scheduler-hook!
  [lmdb]
  (when-let [f (:start @snapshot-scheduler-hooks*)]
    (f lmdb)))

(defn- stop-snapshot-scheduler-hook!
  [info-v]
  (when-let [f (:stop @snapshot-scheduler-hooks*)]
    (f info-v)))

(def ^:dynamic *commit-payload-ha-term*
  "Compatibility API context. The low-level WAL receives :ha-term explicitly."
  nil)

(def ^:dynamic *after-txlog-append-fn*
  nil)

(def ^:dynamic *wal-snapshot-copy-failpoint*
  nil)

(def ^:dynamic *wal-copy-backup-pin-failpoint*
  nil)

(def ^:dynamic *wal-copy-backup-pin-observer*
  nil)

(def ^:dynamic *wal-copy-backup-pin-enabled?*
  true)

(defn- mark-lmdb-checkpoint!
  [lmdb]
  (let [now-ms (System/currentTimeMillis)]
    (when-let [info-v (i/kv-info lmdb)]
      (vswap! info-v
              (fn [m]
                (-> m
                    (assoc :txlog-last-checkpoint-ms now-ms
                           :txlog-last-lmdb-sync-ms now-ms
                           :txlog-last-lmdb-sync-error nil)
                    (update :txlog-lmdb-sync-count (fnil inc 0))))))
    now-ms))

(defonce ^:private storage-fault-hook* (atom nil))

(defn force-lmdb-sync-now!
  [lmdb]
  (try
    (when-let [f @storage-fault-hook*]
      (f (merge (select-keys (or (i/env-opts lmdb) {})
                             [:db-identity :ha-node-id :db-name])
                {:stage :lmdb-sync})))
    (i/sync lmdb 1)
    (mark-lmdb-checkpoint! lmdb)
    (catch Exception e
      (when-let [info-v (i/kv-info lmdb)]
        (vswap! info-v assoc :txlog-last-lmdb-sync-error (.getMessage e)))
      (throw e))))

(defn set-storage-fault-hook!
  "Install a testing hook that can block or fail specific write-path stages.
   The hook receives a context map with at least `:stage`, `:db-identity`,
   `:ha-node-id`, and `:db-name` when available."
  [f]
  (reset! storage-fault-hook* f))

(defn clear-storage-fault-hook! [] (reset! storage-fault-hook* nil))

(defn- maybe-run-storage-fault-context!
  [fault-context stage extra]
  (when-let [f @storage-fault-hook*]
    (f (merge fault-context {:stage stage} extra))))

(defn- maybe-run-storage-fault-lmdb!
  [lmdb stage extra]
  (maybe-run-storage-fault-context!
    (select-keys (or (i/env-opts lmdb) {})
                 [:db-identity :ha-node-id :db-name])
    stage extra))

(defn rdonly-env?
  [lmdb]
  (let [flags (or (:flags (i/env-opts lmdb)) #{})]
    (boolean (some #{:rdonly :rdonly-env} flags))))

(defn kv-info-value
  [lmdb k]
  (try
    (i/get-value lmdb c/kv-info k :keyword :data)
    (catch Exception _
      nil)))

(defn- txlog-read-marker-slot
  [lmdb marker-key]
  (when-let [slot (i/get-value lmdb c/kv-info marker-key :keyword :bytes)]
    (try
      (tcodec/decode-commit-marker-slot-bytes slot)
      (catch Exception _
        nil))))

(defn read-commit-marker-state
  [lmdb]
  (let [slot-a  (txlog-read-marker-slot lmdb c/wal-marker-a)
        slot-b  (txlog-read-marker-slot lmdb c/wal-marker-b)
        current (tmeta/newer-slot slot-a slot-b)]
    {:slot-a  slot-a
     :slot-b  slot-b
     :current current}))

(defn- commit-marker-applied-lsn
  [lmdb]
  (long (or (some-> (read-commit-marker-state lmdb)
                    :current
                    :applied-lsn)
            0)))

(defn refresh-runtime-marker-revision!
  [lmdb state]
  (when (:commit-marker? state)
    (let [marker-state (read-commit-marker-state lmdb)]
      (vreset! (:marker-revision state)
               (long (or (get-in marker-state [:current :revision]) -1)))))
  state)

(defn sanitize-kv-info!
  [info-v]
  (vswap! info-v dissoc c/wal-marker-a c/wal-marker-b)
  info-v)

(defn write-txn-open?
  [lmdb]
  (let [tx-v (l/write-txn lmdb)]
    (and (some? tx-v)
         (some? @tx-v))))

(defn txlog-config-enabled?
  [lmdb]
  (when-let [info-v (i/kv-info lmdb)]
    (tcfg/enabled? @info-v)))

(def txlog-rollout-mode-values #{:active :rollback})

(defn- normalize-txlog-rollout-mode
  [v]
  (cond
    (keyword? v) v
    (string? v) (keyword v)
    :else nil))

(defn txlog-rollout-mode
  [lmdb]
  (let [opts                (or (l/read-env-opts lmdb) {})
        rollout-specified?  (contains? opts :wal-rollout-mode)
        rollback-specified? (contains? opts :wal-rollback?)
        rollback?           (if (contains? opts :wal-rollback?)
                              (boolean (:wal-rollback? opts))
                              (boolean c/*wal-rollback?*))
        requested           (or (:wal-rollout-mode opts)
                                (when rollback? :rollback)
                                c/*wal-rollout-mode*)
        mode                (normalize-txlog-rollout-mode requested)]
    (when-not (contains? txlog-rollout-mode-values mode)
      (raise "Unsupported txn-log rollout mode"
             {:wal-rollout-mode requested
              :allowed txlog-rollout-mode-values}))
    (when (and rollout-specified?
               rollback-specified?
               rollback?
               (not= :rollback mode))
      (raise "Conflicting txn-log rollout options"
             {:wal-rollout-mode (:wal-rollout-mode opts)
              :wal-rollback? (:wal-rollback? opts)
              :expected-mode :rollback}))
    mode))

(defn txlog-write-path-enabled?
  [lmdb]
  (and (txlog-config-enabled? lmdb)
       (= :active (txlog-rollout-mode lmdb))))

(defn- ensure-pending-fast-list!
  ^FastList [info-v]
  (let [pending (:txlog-pending-ops @info-v)]
    (if (instance? FastList pending)
      pending
      (let [^FastList normalized (tcodec/ensure-fast-list pending)]
        (vswap! info-v assoc :txlog-pending-ops normalized)
        normalized))))

(defn txlog-reset-pending!
  [info-v]
  ;; Cleanup must allow the caller to abort its native transaction.
  (let [pending (:txlog-pending-ops @info-v)]
    (when (spool/spool? pending)
      (u/close-quietly! pending)))
  (vswap! info-v assoc :txlog-pending-ops (FastList.))
  (when-let [arena (:kv-encode-buffer (:txlog-state @info-v))]
    (encoding/reset-arena! arena)))

(defn txlog-add-pending!
  [info-v rows]
  (if (spool/spool? (:txlog-pending-ops @info-v))
    (let [pending (spool/append! (:txlog-pending-ops @info-v) rows)]
      (when-let [arena (:kv-encode-buffer (:txlog-state @info-v))]
        (encoding/reset-arena! arena))
      pending)
    (let [^FastList pending (ensure-pending-fast-list! info-v)]
      (if (instance? java.util.Collection rows)
        (.addAll pending ^java.util.Collection rows)
        (doseq [row rows]
          (.add pending row)))
      pending)))

(defn txlog-spool-pending!
  "Encode an explicit bulk transaction's pending rows into a spillable buffer.
  Subsequent writes share the buffer until the transaction commits or aborts."
  [lmdb]
  (when (txlog-write-path-enabled? lmdb)
    (let [info-v  (i/kv-info lmdb)
          pending (:txlog-pending-ops @info-v)]
      (when-not (spool/spool? pending)
        (let [buffer (spool/create!)]
          (try
            (spool/append! buffer (or pending []))
            (catch Throwable failure
              (try
                (.close ^java.io.Closeable buffer)
                (catch Throwable cleanup (.addSuppressed failure cleanup)))
              (throw failure)))
          (vswap! info-v assoc :txlog-pending-ops buffer)
          (when-let [arena (:kv-encode-buffer (:txlog-state @info-v))]
            (encoding/reset-arena! arena)))))))

(defn txlog-pending-rows
  [info-v]
  (let [pending (:txlog-pending-ops @info-v)]
    (if (spool/spool? pending) pending (ensure-pending-fast-list! info-v))))

(defn txlog-mark-fatal!
  [state ex]
  (let [retryable?
        (loop [e ex]
          (when e
            (if (or (l/resized? e)
                    (= :ha/write-rejected
                       (:error (ex-data ^Throwable e))))
              true
              (recur (.getCause ^Throwable e)))))]
    (when (and (not retryable?)
               (:fatal-error state))
      (vreset! (:fatal-error state) ex))))

(defn txlog-throw-if-fatal!
  [state]
  (when-let [fatal @(:fatal-error state)]
    (raise "Txn-log runtime is in fatal state"
           {:type :txlog/fatal
            :cause (.getMessage ^Exception fatal)})))

(defn txlog-force-sync!
  [state]
  (txlog-throw-if-fatal! state)
  (txlog/force-sync!
   state
   {:mark-fatal! txlog-mark-fatal!
    :before-sync!
    (fn [state sync-begin]
      (maybe-run-storage-fault-context!
       (:fault-context state)
       :txlog-force-sync
       {:target-lsn (:target-lsn sync-begin)
        :reason (:reason sync-begin)
        :sync-mode (:sync-mode state)}))}))

(defn init-txlog-state!
  ([lmdb]
   (when-let [info-v (i/kv-info lmdb)]
     (init-txlog-state! lmdb info-v)))
  ([lmdb info-v]
   (sanitize-kv-info! info-v)
   (let [info @info-v]
     (when (tcfg/enabled? info)
       (let [marker (read-commit-marker-state lmdb)
             {:keys [dir state]}
             (txlog/init-runtime-state info marker)
             state (cond-> state
                     (:protocol-v2? state)
                     (assoc :read-applied-marker
                            #(get (read-commit-marker-state lmdb) :current)))]
         (vswap! info-v assoc
                 :wal-dir dir
                 :txlog-state state
                 :txlog-pending-ops (FastList.))
         state)))))

(defn close-txlog-state!
  [db-or-info]
  (let [info-v (if (and (instance? clojure.lang.IDeref db-or-info)
                        (instance? clojure.lang.IAtom db-or-info))
                 db-or-info
                 (i/kv-info db-or-info))]
    (when (some? info-v)
      (when-let [state (:txlog-state @info-v)]
        (stop-snapshot-scheduler-hook! info-v)
        (try
          (txlog/flush-meta! state)
          (catch Exception _))
        (locking (or (:append-lock state) state)
          (doseq [k [:segment-channel :sync-lock-channel
                     :meta-lock-channel :meta-channel]]
            (when-let [slot (get state k)]
              (when-let [^FileChannel ch @slot]
                (vreset! slot nil)
                (try (.close ch) (catch Exception _))))))
        (txlog-reset-pending! info-v)
        (vswap! info-v dissoc
                :txlog-state
                :txlog-pending-ops
                :txlog-recovered?
                :snapshot-scheduler-lock
                :snapshot-scheduler-future
                :snapshot-scheduler-last-run-ms
                :snapshot-scheduler-last-success-ms
                :snapshot-scheduler-last-trigger
                :snapshot-scheduler-last-trigger-details
                :snapshot-scheduler-last-defer-ms
                :snapshot-scheduler-last-defer-reason
                :snapshot-scheduler-last-defer-trigger
                :snapshot-scheduler-last-defer-details
                :snapshot-scheduler-defer-since-ms
                :snapshot-scheduler-next-eligible-ms
                :snapshot-scheduler-defer-backoff-ms
                :snapshot-scheduler-last-defer-duration-ms
                :snapshot-scheduler-defer-duration-ms
                :snapshot-scheduler-defer-count
                :snapshot-scheduler-run-count
                :snapshot-scheduler-last-run-start-ms
                :snapshot-scheduler-last-run-finished-ms
                :snapshot-scheduler-last-run-duration-ms
                :snapshot-scheduler-run-duration-ms
                :snapshot-scheduler-max-age-breach-count
                :snapshot-scheduler-last-max-age-breach-ms
                :snapshot-scheduler-failure-count
                :snapshot-scheduler-consecutive-failure-count
                :snapshot-scheduler-last-failure-ms
                :txlog-last-checkpoint-ms
                :txlog-last-lmdb-sync-ms
                :txlog-last-lmdb-sync-error
                :txlog-lmdb-sync-count
                :snapshot-scheduler-last-error)))))

(defn close-failed-open!
  [db]
  (close-txlog-state! db)
  (try
    (i/close-kv db)
    (catch Exception _))
  nil)

(defn- payload-lsn-row
  [lsn]
  (l/kv-tx :put c/kv-info c/wal-local-payload-lsn (long lsn) :keyword :data))

(defn- append-payload-lsn-row
  (^FastList [rows lsn]
   (append-payload-lsn-row rows lsn true))
  (^FastList [rows lsn persist?]
   (let [^FastList rows* (tcodec/ensure-fast-list rows)]
     (when persist?
       (.add rows* (payload-lsn-row lsn)))
     rows*)))

(defn persisted-payload-floor-lsn
  [lmdb]
  (long
   (max
    (long (or (try
                (i/get-value lmdb
                             c/kv-info
                             c/wal-local-payload-lsn
                             :keyword
                             :data)
                (catch Throwable _
                  nil))
              0))
    (long (or (try
                (i/get-value lmdb
                             c/kv-info
                             c/wal-snapshot-current-lsn
                             :keyword
                             :data)
                (catch Throwable _
                  nil))
              0)))))

(defn persisted-local-payload-lsn
  [lmdb]
  (long
   (or (try
         (i/get-value lmdb
                      c/kv-info
                      c/wal-local-payload-lsn
                      :keyword
                      :data)
         (catch Throwable _
           nil))
       0)))

(defn- payload-marker-lsn
  [lmdb lsn]
  (long (max (long lsn)
             (long (persisted-local-payload-lsn lmdb)))))

(defn append-monotonic-payload-lsn-row
  [lmdb rows lsn]
  (append-payload-lsn-row rows (payload-marker-lsn lmdb lsn)))

(def ^:private txlog-replay-missing-dbi-policies
  #{:error :open-default})

(defn- txlog-replay-missing-dbi-policy
  [lmdb]
  (let [policy (or (:wal-replay-missing-dbi-policy (i/env-opts lmdb))
                   :error)]
    (if (contains? txlog-replay-missing-dbi-policies policy)
      policy
      :error)))

(defn- txlog-note-replay-warning!
  [lmdb warning]
  (when-let [info-v (i/kv-info lmdb)]
    (vswap! info-v update :txlog-replay-warnings (fnil conj []) warning)))

(defn- txlog-replay-dbi!
  [lmdb dbi-name info]
  (or (try
        (i/get-dbi lmdb dbi-name false)
        (catch Exception _
          nil))
      (if-let [opts (get-in info [:dbis dbi-name])]
        (i/open-dbi lmdb dbi-name opts)
        (case (txlog-replay-missing-dbi-policy lmdb)
          :open-default
          (do
            (txlog-note-replay-warning!
             lmdb
             {:type :txlog/replay-missing-dbi-open-default
              :dbi dbi-name})
            (i/open-dbi lmdb dbi-name))

          (raise "DBI is not available for txn-log replay"
                 {:dbi dbi-name :type :txlog/replay-missing-dbi})))))

(defn- replay-note-kv-info-update!
  [info-v ^datalevin.lmdb.KVTxData tx]
  (when (= c/kv-info (.-dbi-name tx))
    (let [op (.-op tx)
          k  (.-k tx)
          v  (.-v tx)]
      (cond
        (and (= op :put)
             (vector? k)
             (= 2 (count k))
             (= :dbis (nth k 0))
             (string? (nth k 1))
             (map? v))
        (do (vswap! info-v assoc-in [:dbis (nth k 1)] v)
            (when (or (:key-type v) (:value-type v))
              (vswap! info-v update :custom-dbis (fnil conj #{}) (nth k 1))))

        (and (= op :del)
             (vector? k)
             (= 2 (count k))
             (= :dbis (nth k 0))
             (string? (nth k 1)))
        (do (vswap! info-v update :dbis dissoc (nth k 1))
            (vswap! info-v update :custom-dbis disj (nth k 1)))

        (and (= op :put)
             (= k :max-val-size))
        (vswap! info-v assoc :max-val-size v)

        :else nil))))

(defn txlog-prepare-replay-dbis!
  [lmdb records from-lsn]
  (let [info-v         (i/kv-info lmdb)
        replay-records (drop-while #(<= (long (:lsn %)) (long from-lsn))
                                   records)]
    (doseq [record replay-records
            t      (:rows record)]
      (let [^datalevin.lmdb.KVTxData tx (l/->kv-tx-data t)
            dbi-name                    (.-dbi-name tx)]
        (replay-note-kv-info-update! info-v tx)
        (when (not= dbi-name c/kv-info)
          (txlog-replay-dbi! lmdb dbi-name @info-v))))))

;; Shared-tail reconciliation runs under writer admission and replays
;; physical rows with the same rollback guard used during startup recovery.
(declare with-runtime-txlog-rollback)

(defn txlog-replay-record!
  "Materialize an existing WAL record without entering the local append path."
  [lmdb state record]
  (let [append-res {:lsn        (:lsn record)
                    :segment-id (:segment-id record)
                    :offset     (:offset record)
                    :checksum   (:checksum record)}
        append-res (cond-> append-res
                     (:protocol-v2? state)
                     (assoc :end-offset (:next-offset record)))
        {:keys [rows marker-entry]}
        (txlog/prepare-commit-rows
          {:commit-marker?  (:commit-marker? state)
           :marker-revision (long @(:marker-revision state))}
          append-res (:rows record))
        rows       (append-monotonic-payload-lsn-row
                     lmdb rows (:lsn record))]
    (maybe-run-storage-fault-lmdb!
      lmdb :txlog-replay {:lsn        (:lsn record)
                          :segment-id (:segment-id record)})
    ;; A KV wrapper must apply these physical rows directly, preserving their
    ;; storage validation marker instead of encoding and appending them again.
    (binding [l/*raw-kv?* true]
      (with-runtime-txlog-rollback
        lmdb
        #(i/transact-kv lmdb (encoding/storage-rows rows))))
    (txlog/commit-finished! state marker-entry)
    record))

(defn- probe-tail?
  [state offset]
  (let [^ByteBuffer probe (:tail-probe state)
        ^FileChannel ch   @(:segment-channel state)]
    (.clear probe)
    (let [n (.read ch probe (long offset))]
      (and (pos? n)
           (loop [i 0]
             (cond
               (= i n) false
               (zero? (.get probe (int i))) (recur (inc i))
               :else true))))))

(defn- select-segment! [state sid]
  (when-not (= sid @(:segment-id state))
    (let [path (tseg/segment-path (:dir state) sid)
          _    (when-not (.isFile (io/file path))
                 (raise "Missing WAL segment" {:path path :segment-id sid}))
          old  @(:segment-channel state)
          ch   (tseg/open-segment-channel path (:sync-on-write? state))]
      (vreset! (:segment-channel state) ch)
      (vreset! (:segment-id state) sid)
      (vreset! (:segment-created-ms state) (System/currentTimeMillis))
      (.close ^FileChannel old))))

(defn- recover-shared-tail! [lmdb state sid offset next-lsn]
  (let [dir  (:dir state)
        path (tseg/segment-path dir sid)
        scan (tseg/truncate-partial-tail!
               path {:start-offset offset :allow-preallocated-tail? true})
        rows (:records scan)]
    (select-segment! state sid)
    (when (seq rows)
      (tseg/force-segment! state @(:segment-channel state) (:sync-mode state)))
    (let [next-lsn
          (reduce
            (fn [expected raw]
              (let [record (txlog-record-entry sid path raw)]
                (when-not (= expected (:lsn record))
                  (raise "Noncontiguous WAL after commit marker"
                         {:expected expected :lsn (:lsn record)}))
                (txlog-prepare-replay-dbis! lmdb [record] (dec (long expected)))
                (txlog-replay-record! lmdb state record)
                (inc (long expected))))
            next-lsn rows)
          next-id (inc (long sid))]
      (vreset! (:segment-offset state) (:valid-end scan))
      (if (.isFile (io/file (tseg/segment-path dir next-id)))
        (recur lmdb state next-id 0 next-lsn)
        next-lsn))))

(defn- reconcile-writer! [lmdb state]
  (let [^longs cache (:lmdb-commit-metadata state)
        own?    (and (instance? datalevin.binding.cpp.CppLMDB lmdb)
                     (= (inc (aget cache 2)) @(:next-lsn state))
                     (= (aget cache 0) (cpp/committed-txn-id lmdb)))
        marker  (when-not own? (:current (read-commit-marker-state lmdb)))
        _       (when (and (not own?)
                           (nil? marker)
                           (i/get-value lmdb c/kv-info :wal-writer-protocol))
                  (raise "Missing shared WAL commit marker; reopen for recovery"
                         {:type :txlog/recovery-marker-invalid}))
        applied (if own? (aget cache 2) (long (or (:applied-lsn marker) 0)))
        next    (inc applied)
        changed (and (not own?)
                     (not= next @(:next-lsn state)))
        sid     (long (if changed (or (:txlog-segment-id marker) 1)
                        @(:segment-id state)))
        offset  (long (if changed
                        (marker-end state marker)
                        @(:segment-offset state)))
        next-path (:next-segment-file state)
        [cached-id file] @next-path
        file    (if (= cached-id sid) file
                  (let [file (io/file (tseg/segment-path (:dir state)
                                                          (inc sid)))]
                    (vreset! next-path [sid file])
                    file))
        roll?   (.isFile ^java.io.File file)]
    (when (or changed roll? (probe-tail? state offset))
      (txlog/with-wal-owner!
        state 0
        (fn []
          (vreset! (:prepared-next-segment state) nil)
          (vreset! (:segment-summaries-cache state) {})
          (vreset! (:txlog-records-cache state) {})
          (when-not own?
            (vreset! (:marker-revision state)
                     (long (or (:revision marker) -1))))
          (select-segment! state sid)
          (when (> offset (.size ^FileChannel @(:segment-channel state)))
            (raise "WAL commit marker is beyond its segment"
                   {:type :txlog/recovery-marker-invalid :segment-id sid
                    :end-offset offset}))
          ;; Rotation forced the preceding segments before closing them.
          ;; A foreign relaxed writer may have left this segment unsynced.
          (when (> applied (long (or (get-in (tmeta/read-meta-file
                                               (:meta-path state))
                                             [:current :last-durable-lsn]) 0)))
            (tseg/force-channel! @(:segment-channel state) (:sync-mode state)))
          (let [next (if (or roll? (probe-tail? state offset))
                       (recover-shared-tail! lmdb state sid offset next)
                       (do (vreset! (:segment-offset state) offset) next))
                last (dec (long next))
                mgr  (:sync-manager state)]
            (vreset! (:next-lsn state) next)
            (vreset! (:meta-last-applied-lsn state) last)
            (locking (:monitor mgr)
              (vreset! (:last-appended-lsn mgr) last)
              (vreset! (:last-durable-lsn mgr) last))
            (tmeta/publish-meta-durable! state last)))))))

(defn enter-writer! [lmdb]
  (when-let [lock (:wal-writer-lock @(i/kv-info lmdb))]
    (when (and (:manual-writer-lock @(i/kv-info lmdb))
               (not (writer/owned-by-caller? lock)))
      (raise "Native writer is already owned"
             {:error :txlog/application-writer-in-use :applied? false
              :outcome :not-committed :retryable? true}))
    (let [outer? (writer/enter! lock)]
      (try
        (when (and outer? (:txlog-recovered? @(i/kv-info lmdb)))
          (reconcile-writer! lmdb (txlog/state lmdb)))
        lock
        (catch Throwable t (writer/leave! lock) (throw t))))))

(defn with-writer! [lmdb f]
  (if-let [lock (enter-writer! lmdb)]
    (try (f) (finally (writer/leave! lock)))
    (f)))

(defn with-runtime-txlog-state-guard
  [lmdb f]
  (if-let [info-v (i/kv-info lmdb)]
    (locking info-v
      (f))
    (f)))

(defn with-write-txn-lock-before-runtime-txlog-state
  [lmdb f]
  (locking (l/write-txn lmdb)
    (with-writer! lmdb #(with-runtime-txlog-state-guard lmdb f))))

(defn with-runtime-txlog-rollback
  [lmdb f]
  ;; This helper eventually routes through LMDB write APIs. Acquire the write
  ;; transaction lock before the runtime txlog metadata guard so all
  ;; write-capable
  ;; paths use a consistent lock order.
  (with-write-txn-lock-before-runtime-txlog-state
    lmdb
    (fn []
      (if-let [info-v (i/kv-info lmdb)]
        (let [info @info-v]
          (if (true? (:wal? info))
            (let [had-rollout?  (contains? info :wal-rollout-mode)
                  had-rollback? (contains? info :wal-rollback?)
                  prev-rollout  (:wal-rollout-mode info)
                  prev-rollback (:wal-rollback? info)]
              ;; Local metadata bookkeeping should not consume replicated WAL
              ;; LSNs used by HA promotion and follower catch-up checks. Guard
              ;; the override so admin APIs do not observe the transient
              ;; rollback mode.
              (vswap! info-v assoc :wal-rollout-mode :rollback
                      :wal-rollback? true)
              (try
                (f)
                (finally
                  (vswap! info-v
                          (fn [m]
                            (cond-> m
                              had-rollout?
                              (assoc :wal-rollout-mode prev-rollout)

                              (not had-rollout?)
                              (dissoc :wal-rollout-mode)

                              had-rollback?
                              (assoc :wal-rollback? prev-rollback)

                              (not had-rollback?)
                              (dissoc :wal-rollback?)))))))
            (f)))
        (f)))))

(defn ^:no-doc transact-kv-without-txlog!
  "Apply local metadata rows without consuming a local txlog LSN."
  [lmdb tx-data]
  (with-runtime-txlog-rollback
    lmdb
    #(i/transact-kv lmdb tx-data)))

(defn finish-protocol-upgrade!
  "Write the first shared marker and protocol flag in one native transaction.
  Crash recovery has already brought LMDB through the last complete record."
  [lmdb]
  (let [state    (txlog/state lmdb)
        last     (:last-record-summary state)
        floor    (long (or (persisted-payload-floor-lsn lmdb) 0))
        record?  (and last
                      (>= (long (:lsn last)) floor))
        marker   {:revision (inc (long @(:marker-revision state)))
                  :applied-lsn (max floor (long (or (:lsn last) 0)))
                  :txlog-segment-id (if record? (:segment-id last)
                                      @(:segment-id state))
                  :txlog-record-offset (if record? (:offset last)
                                         @(:segment-offset state))
                  :txlog-record-crc (if record? (:checksum last) 0)}
        end      (if record? (marker-end state marker)
                   @(:segment-offset state))
        marker   (assoc marker :txlog-record-end end)
        key      (txlog/commit-marker-key-for-revision (:revision marker))
        wal-dir  (.getCanonicalFile (io/file (:dir state)))
        default  (.getCanonicalFile (io/file (i/env-dir lmdb) "txlog"))]
    (i/transact-kv lmdb (cond-> [[:put c/kv-info :wal-writer-protocol 1]
                         [:del c/kv-info :wal? :keyword]
                         [:put c/kv-info :wal? true]
                         [:put c/kv-info :wal-commit-marker? true]
                         [:put c/kv-info key (tcodec/encode-commit-marker-slot
                                               marker) :keyword :bytes]]
                          (not= wal-dir default)
                          (conj [:put c/kv-info :wal-dir (.getPath wal-dir)])))
    (vreset! (:marker-revision state) (:revision marker))))

(defn- ensure-tx-dbi
  [dbi-name tx]
  (let [^datalevin.lmdb.KVTxData tx tx]
    (if (or (nil? dbi-name) (some? (.-dbi-name tx)))
      tx
      (datalevin.lmdb.KVTxData.
       (.-op tx) dbi-name (.-k tx) (.-v tx)
       (.-kt tx) (.-vt tx) (.-flags tx)))))

(defn- add-canonical-kvtx!
  [^FastList out dbi-name t kt vt]
  (if (instance? DatomKVTxData t)
    (do
      (when dbi-name
        (raise "Internal datom transaction cannot use an explicit DBI"
               {:dbi-name dbi-name}))
      (.add out t))
    (.add out (cond
                (instance? datalevin.lmdb.KVTxData t)
                (ensure-tx-dbi dbi-name t)
                dbi-name (l/->kv-tx-data t dbi-name kt vt)
                :else (l/->kv-tx-data t))))
  out)

(defn- canonicalize-input-kvtxs
  [dbi-name txs kt vt]
  (letfn [(canonical-kvtx-list?
            [xs]
            (when (instance? java.util.List xs)
              (let [^java.util.List lst xs
                    n                   (.size lst)]
                (loop [i 0]
                  (if (< i n)
                    (let [x (.get lst i)]
                      (cond
                        (instance? DatomKVTxData x)
                        (if (nil? dbi-name) (recur (inc i)) false)

                        (instance? datalevin.lmdb.KVTxData x)
                        (let [^datalevin.lmdb.KVTxData tx x]
                          (if (or (nil? dbi-name) (some? (.-dbi-name tx)))
                            (recur (inc i))
                            false))
                        :else false))
                    true)))))]
    (if (canonical-kvtx-list? txs)
      txs
      (let [^FastList out
            (if (instance? java.util.Collection txs)
              (FastList. (.size ^java.util.Collection txs))
              (FastList.))]
        (if (instance? java.util.List txs)
          (let [^java.util.List tx-list txs
                n                       (.size tx-list)]
            (dotimes [i n]
              (add-canonical-kvtx! out dbi-name (.get tx-list i) kt vt)))
          (doseq [t txs]
            (add-canonical-kvtx! out dbi-name t kt vt)))
        out))))

(def txlog-append-hooks
  {:throw-if-fatal! txlog-throw-if-fatal!
   :mark-fatal!     txlog-mark-fatal!
   :before-append!
   (fn [state]
     (maybe-run-storage-fault-context!
       (:fault-context state) :txlog-append {:sync-mode (:sync-mode state)}))
   :before-sync!
   (fn [state sync-begin]
     (maybe-run-storage-fault-context!
       (:fault-context state) :txlog-sync {:target-lsn (:target-lsn sync-begin)
                                           :reason     (:reason sync-begin)
                                           :sync-mode  (:sync-mode state)}))})

(defn- refresh-commit-metadata!
  ^long [lmdb state ^Txn txn ^long txn-id]
  (let [^longs cache (:lmdb-commit-metadata state)]
    (if (and cache
             (= (dec txn-id) (aget cache 0))
             (not (.hasKvInfoChanges txn)))
      (do
        (vreset! (:marker-revision state) (aget cache 1))
        (aget cache 2))
      ;; A foreign/raw commit, or a metadata write in this transaction, may
      ;; have advanced either marker. Read the writer's own snapshot so local
      ;; metadata changes are included as well. Aborts never publish this cache.
      (let [wdb (if (l/writing? lmdb) lmdb (l/mark-write lmdb))]
        (refresh-runtime-marker-revision! wdb state)
        (persisted-local-payload-lsn wdb)))))

(defn- cache-commit-metadata!
  [state txn-id marker-entry payload-lsn metadata-changed?]
  (when-let [^longs cache (:lmdb-commit-metadata state)]
    (aset cache 0 (long txn-id))
    (aset cache 1 (long (or (:revision marker-entry) -1)))
    (aset cache 2 (long payload-lsn)))
  (when-let [^longs cache (:lmdb-runtime-floor state)]
    ;; Only the internal marker/payload rows changed recovery metadata. A user
    ;; metadata write (including a deletion) requires a fresh read next time.
    (when (and (not metadata-changed?)
               (= (dec (long txn-id)) (aget cache 0)))
      (aset cache 0 (long txn-id))
      (aset cache 1 (max (aget cache 1) (long payload-lsn))))))

(defn marker-position [state append-res]
  (if (:protocol-v2? state)
    (assoc append-res :end-offset
           (+ (long (:offset append-res)) (long (:size append-res))))
    append-res))

(defn write-batch-commit-metadata!
  "Stage the WAL record position in an owned collector transaction.
  Return the state published only after native commit."
  [lmdb state token]
  (when token
    (when-let [lock (:writer-lock state)] (writer/check-held! lock))
    (let [^Txn txn          (.-txn ^Rtx @(l/write-txn lmdb))
          txn-id            (.id txn)
          append-res        (marker-position state (append/marker-info token))
          metadata-changed? (.hasKvInfoChanges txn)
          payload-lsn
          (max (long (:lsn append-res))
               (refresh-commit-metadata! lmdb state txn txn-id))
          metadata
          (tcodec/prepare-commit-metadata!
            (:commit-metadata-write state) payload-lsn
            (when (:commit-marker? state)
              (inc (long @(:marker-revision state)))) append-res)]
      (phase/phase! :before-commit-metadata token)
      (i/transact-kv lmdb metadata)
      (phase/phase! :after-commit-metadata token)
      {:txn-id            txn-id
       :marker-entry      (when (:commit-marker? state) metadata)
       :payload-lsn       payload-lsn
       :metadata-changed? metadata-changed?
       :append-res        append-res})))

(defn finish-batch-commit!
  "Publish the existing metadata caches after the collector's native commit."
  [state {:keys [txn-id marker-entry payload-lsn metadata-changed? append-res]
          :as   metadata}]
  (when metadata
    (txlog/commit-finished! state marker-entry)
    (cache-commit-metadata!
      state txn-id marker-entry payload-lsn metadata-changed?)
    (txlog/note-commit-applied! state append-res)))

(defn- persisted-runtime-floor-lsn
  [lmdb]
  (long
   (max
    (long (commit-marker-applied-lsn lmdb))
    (long (persisted-payload-floor-lsn lmdb)))))

(defn- transaction-runtime-floor-lsn
  ^long [lmdb state]
  (let [^Txn txn          (.-txn ^Rtx @(l/write-txn lmdb))
        snapshot-id       (dec (.id txn))
        ^longs cache      (:lmdb-runtime-floor state)
        metadata-changed? (.hasKvInfoChanges txn)]
    (if (and cache
             (not metadata-changed?)
             (= snapshot-id (aget cache 0)))
      (aget cache 1)
      (let [floor-lsn (long (persisted-runtime-floor-lsn lmdb))]
        ;; Read through the acquired writer, never a reader opened before it.
        ;; Only committed metadata may be remembered across an abort.
        (when (and cache
                   (not metadata-changed?))
          (aset cache 0 snapshot-id)
          (aset cache 1 floor-lsn))
        floor-lsn))))

(defn align-runtime-txlog-payload-floor!
  ([lmdb] (align-runtime-txlog-payload-floor! lmdb false))
  ([lmdb transaction?]
   (with-runtime-txlog-state-guard
     lmdb
     (fn []
       (when (i/kv-info lmdb)
         (when-let [state (txlog/state lmdb)]
           (let [floor-lsn        (if transaction?
                                    (transaction-runtime-floor-lsn lmdb state)
                                    (long (persisted-runtime-floor-lsn lmdb)))
                 target-next-lsn  (unchecked-inc floor-lsn)
                 current-next-lsn (long @(:next-lsn state))]
             (when (> target-next-lsn current-next-lsn)
               ;; Snapshot-installed followers can restore LMDB payload state
               ;; ahead of their local txlog files. Align the runtime cursor to
               ;; the restored payload floor so the next mirrored HA record can
               ;; append contiguously without inventing placeholder WAL rows.
               (let [last-applied-v (:meta-last-applied-lsn state)

                     _
                     (when (and last-applied-v
                                (> floor-lsn (long @last-applied-v)))
                       (vreset! last-applied-v floor-lsn))

                     sync-manager   (:sync-manager state)
                     now-ms         (System/currentTimeMillis)]
                 (vreset! (:next-lsn state) target-next-lsn)
                 (vreset! (:last-appended-lsn sync-manager) floor-lsn)
                 (when-not (:writer-lock state)
                   (vreset! (:last-durable-lsn sync-manager) floor-lsn))
                 (vreset! (:last-sync-ms sync-manager)
                          (long (max now-ms
                                     (long @(:last-sync-ms sync-manager)))))
                 (vreset! (:unsynced-count sync-manager) 0)
                 (sync/reset-group-counts! sync-manager)
                 (vreset! (:sync-requested? sync-manager) false)
                 (vreset! (:sync-request-reason sync-manager) nil)
                 (vreset! (:sync-in-progress? sync-manager) false)
                 (vreset! (:healthy? sync-manager) true)
                 (vreset! (:failure sync-manager) nil))))))))))

(defn release-manual-writer! [lmdb]
  (let [info (i/kv-info lmdb)]
    (when-let [lock (:manual-writer-lock @info)]
      (when (writer/owned-by-caller? lock)
        (vswap! info dissoc :manual-writer-lock)
        (writer/leave! lock)))))

(defn apply-lmdb-after-txlog-append!
  [lmdb state rows]
  ;; These rows have already been assigned a durable WAL position. Apply them
  ;; to LMDB without routing back through the live txlog path, otherwise we
  ;; consume an extra local LSN while materializing the same record.
  (with-runtime-txlog-rollback
    lmdb
    (fn []
      (try
        (u/repeat-try-catch
         c/+in-tx-overflow-times+
         l/resized?
         (i/transact-kv lmdb rows))
        (catch Exception e
          (txlog-mark-fatal! state e)
          (throw e))))))

(defn close-with-txlog!
  [lmdb state]
  (let [info-v (i/kv-info lmdb)]
    (if (write-txn-open? lmdb)
      (let [pending (txlog-pending-rows info-v)]
        (try
          (when (spool/spool? pending) (spool/check! pending))
          (if (pos? (count pending))
            ;; HA commit admission cannot safely reject after we append durable
            ;; txn-log payload, because followers may replay the payload even if
            ;; the local LMDB commit is later aborted. Run that check before the
            ;; append and suppress the lower-level duplicate invocation. The
            ;; post-append publish hook runs only after LMDB close commits
            ;; below,
            ;; so authority watermarks never advertise uncommitted local state.
            ;; HA runners collect confirmation here and wait only after commit
            ;; execution has released its monitors and server transaction slot.
            (let [_                 (when-let [f cpp/*before-write-commit-fn*]
                                      (f {:operation :close-transact-kv}))

                  append-res
                  (txlog/append-durable!
                    state pending
                    (assoc txlog-append-hooks
                           :ha-term *commit-payload-ha-term*
                           :request-count (group/request-count)))
                  ^Txn txn          (.-txn ^Rtx @(l/write-txn lmdb))
                  txn-id            (.id txn)
                  metadata-changed? (.hasKvInfoChanges txn)
                  payload-lsn       (max (long (:lsn append-res))
                                         (refresh-commit-metadata!
                                           lmdb state txn txn-id))
                  commit-metadata
                  (tcodec/prepare-commit-metadata!
                    (:commit-metadata-write state) payload-lsn
                    (when (:commit-marker? state)
                      (inc (long @(:marker-revision state))))
                    (marker-position state append-res))
                  marker-entry      (when (:commit-marker? state)
                                      commit-metadata)
                  status
                  (try
                    ;; Keep the raw write wrapper's error and resize handling.
                    ;; A resize retries the complete transaction and WAL
                    ;; payload.
                    (when-let [lock (:writer-lock state)]
                      (writer/check-held! lock))
                    (i/transact-kv lmdb commit-metadata)
                    (let [status (binding [cpp/*before-write-commit-fn* nil]
                                   (i/close-transact-kv lmdb))]
                      (when (= status :committed)
                        (txlog/commit-finished! state marker-entry)
                        (cache-commit-metadata! state txn-id marker-entry
                                                payload-lsn metadata-changed?)
                        (txlog/note-commit-applied! state append-res))
                      (when-not (write-txn-open? lmdb)
                        (txlog-reset-pending! info-v))
                      status)
                    (catch Exception e
                      (txlog-mark-fatal! state e)
                      (throw e)))]
              (when (= status :committed)
                (when-let [after-append! *after-txlog-append-fn*]
                  (after-append!
                    {:operation  :close-transact-kv
                     :txlog-lsn  (long (:lsn append-res))
                     :append-res append-res})))
              status)
            (let [status (i/close-transact-kv lmdb)]
              (when-not (write-txn-open? lmdb)
                (txlog-reset-pending! info-v))
              status))
          (catch Exception e
            (when (write-txn-open? lmdb)
              (try
                (i/abort-transact-kv lmdb)
                (catch Exception _))
              (try
                (i/close-transact-kv lmdb)
                (catch Exception _)))
            (when-not (write-txn-open? lmdb)
              (txlog-reset-pending! info-v))
            (throw e))))
      (i/close-transact-kv lmdb))))

(defn transact-with-txlog!
  [lmdb state dbi-name txs k-type v-type]
  (let [datom-txs? (l/datom-kv-txs? txs)
        tx-data    (canonicalize-input-kvtxs dbi-name txs k-type v-type)
        ^WriteBatch batch
        (when (and (not datom-txs?)
                   (pos? (.size ^java.util.List tx-data))
                   (:kv-encode-buffer state))
          (encoding/write-batch tx-data (:kv-encode-buffer state)))
        lmdb-txs   (or batch (if datom-txs? txs tx-data))
        pending    (if batch (.-encoded batch) tx-data)]
    (if (pos? (.size ^java.util.List tx-data))
      (if (write-txn-open? lmdb)
        (let [info-v (i/kv-info lmdb)
              res
              (try
                (i/transact-kv lmdb lmdb-txs)
                (catch Exception e
                  ;; Map growth replaces the native writer. A remote retry
                  ;; reuses the open transaction and replays the whole body.
                  (when (l/resized? e) (txlog-reset-pending! info-v))
                  (throw e)))]
          (txlog-add-pending! info-v pending)
          res)
        (let [wdb (i/open-transact-kv lmdb)]
          (try
            (let [res (i/transact-kv wdb lmdb-txs)]
              (when-not (= :transacted res)
                (raise "Unexpected LMDB transactional write result"
                       {:type   :txlog/unexpected-transact-result
                        :result res}))
              (txlog-add-pending! (i/kv-info lmdb) pending)
              (let [status (close-with-txlog! lmdb state)]
                (when-not (= :committed status)
                  (raise "Unexpected LMDB transactional close result"
                         {:type   :txlog/unexpected-close-result
                          :result status}))
                :transacted))
            (catch Exception e
              (try
                (i/abort-transact-kv lmdb)
                (catch Exception _))
              (try
                (i/close-transact-kv lmdb)
                (catch Exception _))
              (when-not (write-txn-open? lmdb)
                (txlog-reset-pending! (i/kv-info lmdb)))
              (throw e)))))
      (i/transact-kv lmdb dbi-name txs k-type v-type))))

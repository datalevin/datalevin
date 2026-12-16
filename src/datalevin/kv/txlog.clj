(ns ^:no-doc datalevin.kv.txlog
  "Txn-log record reading, caching, recovery, append, and retention support."
  (:require
   [datalevin.tx-group.compat :as group]
   [clojure.java.io :as io]
   [clojure.string :as str]
   [datalevin.binding.cpp :as cpp]
   [datalevin.constants :as c]
   [datalevin.custom-kv :as custom-kv]
   [datalevin.interface :as i]
   [datalevin.kv.encoding :as encoding]
   [datalevin.kv.snapshot
    :refer [copy-dir-contents! list-snapshot-entries
            move-dir! snapshot-compact? snapshot-current-slot
            snapshot-max-age-ms snapshot-meta-file-name
            snapshot-previous-slot snapshot-root-dir
            snapshot-slot-path update-snapshot-slot-meta!
            write-snapshot-meta!]]
   [datalevin.lmdb :as l]
   [datalevin.txlog :as txlog]
   [datalevin.tx-state.protocol :as protocol]
   [datalevin.txlog.append :as append]
   [datalevin.txlog.codec :as tcodec]
   [datalevin.txlog.spool :as spool]
   [datalevin.txlog.writer-lock :as writer]
   [datalevin.txlog.transfer :as transfer]
   [datalevin.util :as u :refer [raise]])
  (:import
   [datalevin.binding.cpp Rtx]
   [datalevin.cpp Txn]
   [java.nio ByteBuffer]
   [java.nio.channels FileChannel FileLock]
   [datalevin.kv.encoding WriteBatch]
   [datalevin.lmdb DatomKVTxData]
   [org.eclipse.collections.impl.list.mutable FastList]))

(declare txlog-retention-state-map delete-txlog-segment!
         txlog-snapshot-floor-state txlog-recovery-context txlog-force-sync!
         txlog-config-enabled? txlog-rollout-mode txlog-rollout-watermarks
         ensure-txlog-ready! txlog-write-path-enabled? write-txn-open?
         txlog-watermarks-map txlog-update-snapshot-floor-state!
         txlog-clear-snapshot-floor-state! txlog-update-replica-floor-state!
         txlog-clear-replica-floor-state! txlog-pin-backup-floor-state!
         txlog-unpin-backup-floor-state! reset-txlog-runtime-for-snapshot!
         txlog-mark-recovery-source! persisted-payload-floor-lsn
         persisted-local-payload-lsn
         persisted-runtime-floor-lsn start-snapshot-scheduler-hook!
         stop-snapshot-scheduler-hook! create-snapshot-now! txlog-watermarks
         close-failed-open! recover-from-snapshot-open! txlog-vector-floor-state
         txlog-backup-pin-floor-state txlog-replica-floor-state
         read-commit-marker-state txlog-copy-with-backup-pin!
         with-runtime-txlog-state-guard
         with-write-txn-lock-before-runtime-txlog-state
         txlog-vector-floor-state txlog-backup-pin-floor-state
         txlog-replica-floor-state txlog-recovery-context
         reset-txlog-runtime-for-snapshot! txlog-mark-recovery-source!
         persisted-payload-floor-lsn persisted-runtime-floor-lsn
         txlog-watermarks txlog-rollout-mode txlog-rollout-watermarks
         txlog-config-enabled? txlog-write-path-enabled? write-txn-open?
         txlog-watermarks-map txlog-snapshot-floor-state
         txlog-update-snapshot-floor-state! txlog-clear-snapshot-floor-state!
         txlog-update-replica-floor-state! txlog-clear-replica-floor-state!
         txlog-pin-backup-floor-state! txlog-unpin-backup-floor-state!)

(defonce ^:private snapshot-scheduler-hooks*
  (atom {:start nil :stop nil}))

(defn set-snapshot-scheduler-hooks!
  "Register the snapshot scheduler start/stop functions."
  [start-fn stop-fn]
  (reset! snapshot-scheduler-hooks* {:start start-fn :stop stop-fn})
  nil)

(defn- start-snapshot-scheduler-hook!
  [lmdb]
  (when-let [f (:start @snapshot-scheduler-hooks*)]
    (f lmdb)))

(defn- stop-snapshot-scheduler-hook!
  [info-v]
  (when-let [f (:stop @snapshot-scheduler-hooks*)]
    (f info-v)))


(defn ensure-fast-list
  ^FastList [x]
  (cond
    (instance? FastList x)
    x

    (instance? java.util.Collection x)
    (FastList. ^java.util.Collection x)

    (nil? x)
    (FastList.)

    :else
    (let [^FastList out (FastList.)]
      (doseq [v x]
        (.add out v))
      out)))

(defn rows-vector
  [rows]
  (cond
    (vector? rows)
    rows

    (nil? rows)
    []

    :else
    (vec rows)))

(defn- txlog-record-payload
  [record]
  (try
    (let [payload (txlog/decode-commit-row-payload ^bytes (:body record))]
      (when-not (map? payload)
        (raise "Malformed txn-log payload" {:record record}))
      payload)
    (catch Exception e
      (raise "Malformed txn-log payload"
             e
             {:type :txlog/corrupt
              :record record}))))

(defn- txlog-record-payload-header
  [record]
  (try
    (let [payload (txlog/decode-commit-row-payload-header
                   ^bytes (:body record))]
      (when-not (map? payload)
        (raise "Malformed txn-log payload" {:record record}))
      payload)
    (catch Exception e
      (raise "Malformed txn-log payload"
             e
             {:type :txlog/corrupt
              :record record}))))

(defn txlog-record-lsn
  [record]
  (let [payload (txlog-record-payload-header record)
        lsn     (long (or (:lsn payload) 0))]
    (when-not (pos? lsn)
      (raise "Txn-log payload missing valid positive LSN"
             {:type :txlog/corrupt
              :record record}))
    lsn))

(defn- txlog-record-entry
  ([segment-id path record]
   (txlog-record-entry segment-id path record true))
  ([segment-id path record include-rows?]
   (let [payload       (if include-rows?
                         (txlog-record-payload record)
                         (txlog-record-payload-header record))
         lsn           (long (or (:lsn payload) 0))
         tx-time       (long (or (:tx-time payload)
                                 (:ts payload)
                                 0))
         ha-term       (some-> (:ha-term payload) long)
         rows          (when include-rows?
                         (rows-vector (:ops payload)))
         tx-kind       (when include-rows?
                         (txlog/classify-record-kind rows))
         payload-bytes (long (or (:body-len record)
                                 (some-> ^bytes (:body record) alength)
                                 0))
         next-offset   (long (or (:next-offset record)
                                 (+ (long (:offset record))
                                    txlog/record-header-size
                                    payload-bytes)))]
     (when-not (pos? lsn)
       (raise "Txn-log payload missing valid positive LSN"
              {:type   :txlog/corrupt
               :record record}))
     (cond-> {:lsn lsn
              :tx-time tx-time
              :segment-id (long segment-id)
              :offset (long (:offset record))
              :next-offset next-offset
              :checksum (long (:checksum record))
              :path path}
       include-rows?
       (assoc :tx-kind tx-kind
              :rows rows)

       (pos? payload-bytes)
       (assoc :payload-bytes payload-bytes)

       (some? ha-term)
       (assoc :ha-term ha-term)))))

(defn- txlog-segment-scan-bytes
  [state segment-id file-bytes]
  (let [active-segment-id     (some-> state :segment-id deref long)
        active-segment-offset (some-> state :segment-offset deref long)]
    (if (and (some? active-segment-id)
             (= (long segment-id) active-segment-id)
             (some? active-segment-offset))
      (long (min (long file-bytes)
                 (long active-segment-offset)))
      (long file-bytes))))

(defn- txlog-segment-records
  [segment start-offset scan-bytes upto]
  (let [{:keys [id file]} segment
        segment-id        (long id)
        path              (.getPath ^java.io.File file)
        start-offset      (long (max 0 (long (or start-offset 0))))
        scan-bytes        (long (max start-offset (long (or scan-bytes 0))))
        acc               (FastList.)
        scan
        (txlog/scan-segment
          path
          {:allow-preallocated-tail? true
           :start-offset             start-offset
           :max-offset               scan-bytes
           :collect-records?         false
           :on-record
           (fn [record]
             (let [entry (txlog-record-entry segment-id path record false)]
               (.add acc entry)
               ;; Keep one successor for sequence validation, but do not
               ;; read the rest of the segment just to index a small page.
               (when (and (some? upto)
                          (> (long (:lsn entry)) (long upto)))
                 (reduced nil))))})]
    {:records    (vec acc)
     :scan-bytes (if (:stopped? scan) (:valid-end scan) scan-bytes)
     :bounded?   (boolean (:stopped? scan))}))

(defn- txlog-records-cache-max-segments
  []
  (let [n (long c/*wal-records-cache-segments*)]
    (if (neg? n) 0 n)))

(defn- limit-txlog-records-cache-map
  ([cache] (limit-txlog-records-cache-map cache nil))
  ([cache preferred-id]
   (let [cache        (or cache {})
         max-segments (long (txlog-records-cache-max-segments))]
     (cond
       (zero? max-segments)
       {}

       (<= (long (count cache)) max-segments)
       cache

       :else
       (let [preferred? (contains? cache preferred-id)
             keep-ids
             (cond-> (into #{}
                           (take-last
                             (int (if preferred? (dec max-segments)
                                      max-segments))
                             (remove #{preferred-id} (sort (keys cache)))))
               preferred? (conj preferred-id))]
         (reduce-kv
           (fn [acc sid entry]
             (if (contains? keep-ids sid)
               (assoc acc sid entry)
               acc))
           {} cache))))))

(defn- txlog-segment-cache-valid?
  [entry path file-bytes modified-ms active-segment? active-offset]
  (and entry
       (= path (:path entry))
       (if (and active-segment?
                (some? active-offset))
         (= (long (min (long file-bytes)
                       (long active-offset)))
            (long (or (:scan-bytes entry) -1)))
         (and
           ;; Active-segment scans can race a stale runtime offset and cache a
              ;; partial record set for bytes that are already visible on disk.
              ;; Once that segment closes, do not trust the cached entry unless
              ;; it covered the full file at cache time.
           (= (long (or (:scan-bytes entry)
                        (:file-bytes entry)
                        -1))
              (long (:file-bytes entry)))
           (= file-bytes (long (:file-bytes entry)))
           (= modified-ms (long (:modified-ms entry)))))))

(defn- txlog-segment-cache-extendable?
  [entry path file-bytes modified-ms active-segment? active-offset]
  (let [active?          (and active-segment?
                              (some? active-offset))
        target-scan-bytes
        (if active?
          (long (min (long file-bytes) (long active-offset)))
          (long file-bytes))
        scan-bytes       (some-> (:scan-bytes entry) long)
        records          (:records entry)
        last-next-offset (some-> records peek :next-offset long)]
    (and entry
         (or active?
             ;; A bounded prefix of an unchanged closed segment is also safe
             ;; to extend. Never mistake that prefix for a complete index.
             (and (:bounded? entry)
                  (= file-bytes (:file-bytes entry))
                  (= modified-ms (:modified-ms entry))))
         (= path (:path entry))
         (some? scan-bytes)
         (<= ^long scan-bytes ^long target-scan-bytes)
         (<= ^long scan-bytes ^long file-bytes)
         (or (zero? ^long scan-bytes)
             (= ^long scan-bytes ^long (or last-next-offset -1))))))

(defn- txlog-segment-cache-entry
  [state segment upto]
  (let [{:keys [id file]} segment
        path              (.getPath ^java.io.File file)
        file-bytes        (long (.length ^java.io.File file))
        modified-ms       (long (.lastModified ^java.io.File file))
        scan-bytes        (txlog-segment-scan-bytes state (long id) file-bytes)
        scan              (txlog-segment-records segment 0 scan-bytes upto)]
    (assoc scan
           :segment-id (long id)
           :path path
           :file-bytes file-bytes
           :modified-ms modified-ms
           :min-lsn (some-> scan :records first :lsn long))))

(defn- txlog-extend-segment-cache-entry
  [state segment cached upto]
  (let [{:keys [id file]} segment
        segment-id        (long id)
        path              (.getPath ^java.io.File file)
        file-bytes        (long (.length ^java.io.File file))
        modified-ms       (long (.lastModified ^java.io.File file))
        scan-bytes        (txlog-segment-scan-bytes state segment-id file-bytes)
        cached-scan-bytes (long (:scan-bytes cached))
        scan
        (if (< ^long cached-scan-bytes ^long scan-bytes)
          (txlog-segment-records segment cached-scan-bytes scan-bytes upto)
          {:records [] :scan-bytes scan-bytes :bounded? false})
        records           (into (vec (:records cached)) (:records scan))]
    (assoc scan
           :segment-id segment-id
           :path path
           :file-bytes file-bytes
           :modified-ms modified-ms
           :min-lsn (some-> records first :lsn long)
           :records records)))

(defn- txlog-segment-records-entry
  ([state segment cache-v upto]
   (txlog-segment-records-entry state segment cache-v upto true))
  ([state segment cache-v upto cache-result?]
   (if cache-v
     (let [{:keys [id file]}     segment
           segment-id            (long id)
           path                  (.getPath ^java.io.File file)
           file-bytes            (long (.length ^java.io.File file))
           modified-ms           (long (.lastModified ^java.io.File file))
           active-segment-id     (some-> state :segment-id deref long)
           active-segment-offset (some-> state :segment-offset deref long)
           active-segment?       (and (some? active-segment-id)
                                      (= segment-id active-segment-id))
           cache0                (or @cache-v {})
           cached                (get cache0 segment-id)
           extendable?           (txlog-segment-cache-extendable?
                                   cached path file-bytes modified-ms
                                   active-segment? active-segment-offset)]
       (if (or (txlog-segment-cache-valid?
                 cached path file-bytes modified-ms active-segment?
                 active-segment-offset)
               (and extendable?
                    (some? upto)
                    (some? (:min-lsn cached))
                    (> (long (:lsn (peek (:records cached)))) (long upto))))
         cached
         (let [entry (if extendable?
                       (txlog-extend-segment-cache-entry
                         state segment cached upto)
                       (txlog-segment-cache-entry state segment upto))]
           ;; A follower may be far behind the newest cached segments. Keep its
           ;; working prefix instead of evicting it immediately by segment ID.
           (when (and cache-result?
                      ;; A segment strictly beyond the page supplies only a
                      ;; validation successor, just like a boundary probe.
                      (or (nil? upto) (nil? (:min-lsn entry))
                          (<= (long (:min-lsn entry)) (long upto))))
             (vreset! cache-v
                      (limit-txlog-records-cache-map
                        (assoc cache0 segment-id entry) segment-id)))
           entry)))
     (txlog-segment-cache-entry state segment upto))))

(defn- prune-txlog-records-cache!
  [cache-v segments]
  (when cache-v
    (let [cache0 (or @cache-v {})]
      (when (seq cache0)
        (let [segment-ids (into #{} (map (comp long :id)) segments)
              cache1      (reduce-kv
                            (fn [acc sid entry]
                              (if (contains? segment-ids sid)
                                (assoc acc sid entry)
                                acc))
                            {} cache0)
              cache2      (limit-txlog-records-cache-map cache1)]
          (when (not= cache0 cache2)
            (vreset! cache-v cache2)))))))

(defn- txlog-record-lower-bound-index
  [records lsn]
  (let [records (if (vector? records) records (vec records))
        lsn     (long lsn)]
    (loop [lo (long 0)
           hi (long (count records))]
      (if (< ^long lo ^long hi)
        (let [mid     (long (quot (+ ^long lo ^long hi) 2))
              mid-lsn (long (:lsn (nth records mid)))]
          (if (< ^long mid-lsn ^long lsn)
            (recur (inc ^long mid) hi)
            (recur lo mid)))
        lo))))

(defn- txlog-safe-inc-lsn
  [lsn]
  (if (= (long lsn) Long/MAX_VALUE)
    Long/MAX_VALUE
    (inc (long lsn))))

(defn- txlog-record-window
  [records from upto include-predecessor? include-successor?]
  (let [records (if (vector? records) records (vec records))
        n       (long (count records))
        start0  (long (txlog-record-lower-bound-index records from))
        start   (long (if include-predecessor?
                        (if (pos? ^long start0) (dec ^long start0) 0)
                        start0))
        end0    (long (if (and (some? upto)
                               (< (long upto) Long/MAX_VALUE))
                        (txlog-record-lower-bound-index
                          records
                          (txlog-safe-inc-lsn upto))
                        n))
        end     (long (if (and include-successor?
                               (some? upto))
                        (min ^long n (inc ^long end0))
                        end0))
        end     (long (if (< ^long end ^long start) start end))]
    (subvec records start end)))

(defn- txlog-segments-through
  [state segments cache-v upto]
  ;; Segment starts are ordered by LSN, including copied rollover boundaries.
  ;; Probe only the first record, retaining the first segment above the bound
  ;; so sequence validation can still see a successor across a segment boundary.
  (let [n      (count segments)
        starts (volatile! {})
        next-start
        (fn [index]
          (loop [index (long index)]
            (when (< index n)
              (let [lsn (if (contains? @starts index)
                          (get @starts index)
                          (let [entry (txlog-segment-records-entry
                                        state (nth segments index)
                                        cache-v 0 false)
                                lsn   (:min-lsn entry)]
                            ;; Probes must not evict the follower's
                            ;; working segment from a small cache.
                            (vswap! starts assoc index lsn)
                            lsn))]
                (if lsn
                  [index lsn]
                  (recur (inc index)))))))
        end    (loop [lo (long 0)
                      hi (long n)]
                 (if (< lo hi)
                   (let [mid         (quot (+ lo hi) 2)
                         [index lsn] (next-start mid)]
                     (if (and lsn
                              (<= (long lsn) (long upto)))
                       (recur (inc (long index)) hi)
                       (recur lo mid)))
                   lo))]
    (if-let [[index] (next-start end)]
      (subvec segments 0 (inc (long index)))
      segments)))

(defn- collect-txlog-records
  [state segments cache-v from upto trim-terminal?]
  (let [from (long from)]
    (loop [remaining              (seq (rseq segments))
           collected              '()
           earliest-collected-lsn nil]
      (if-let [segment (first remaining)]
        (let [{:keys [records]}
              (txlog-segment-records-entry state segment cache-v upto)
              records'
              (if (and (seq records)
                       (some? earliest-collected-lsn))
                ;; Segment rollover and snapshot fallback can retain an
                ;; overlapping boundary record in both the older and
                ;; newer segment. Keep the newer copy and trim the
                ;; older prefix so sequence validation still catches
                ;; real gaps without failing on duplicate boundaries.
                (subvec records 0 (txlog-record-lower-bound-index
                                    records earliest-collected-lsn))
                records)
              earliest'  (or (some-> records' first :lsn long)
                             earliest-collected-lsn)
              terminal?  (and (some? earliest')
                              (<= ^long earliest' from))
              records''  (if trim-terminal?
                           (txlog-record-window records' from upto true true)
                           records')
              collected' (if (seq records')
                           (cons records'' collected)
                           collected)]
          (if terminal?
            (mapcat identity collected')
            (recur (next remaining) collected' earliest')))
        (mapcat identity collected)))))

(defn- validate-txlog-record-sequence!
  [records]
  (loop [prev    nil
         records (seq records)]
    (when-let [record (first records)]
      (let [lsn (:lsn record)]
        (when (or (not (pos? ^long lsn))
                  (and prev
                       (not= lsn (inc ^long prev))))
          (raise "Txn-log sequence is invalid"
                 {:type         :txlog/corrupt
                  :previous-lsn prev
                  :lsn          lsn
                  :record       record}))
        (recur lsn (next records))))))

(defn- assert-hydrated-record-matches-summary!
  [summary record]
  (let [expected-lsn      (some-> (:lsn summary) long)
        actual-lsn        (some-> (:lsn record) long)
        expected-checksum (some-> (:checksum summary) long)
        actual-checksum   (some-> (:checksum record) long)]
    (when (or (not= expected-lsn actual-lsn)
              (and (some? expected-checksum)
                   (some? actual-checksum)
                   (not= expected-checksum actual-checksum)))
      (raise "Txn-log record index no longer matches segment contents"
             {:type     :txlog/corrupt
              :expected summary
              :actual   (select-keys record [:lsn :segment-id :offset :checksum
                                             :path])}))))

(defn- hydrate-txlog-record-group
  [records encoded?]
  (let [records (vec records)]
    (if (and (not encoded?)
             (every? #(contains? % :rows) records))
      records
      (let [{:keys [path offset]} (first records)
            end-offset            (:next-offset (peek records))
            segment-id            (:segment-id (first records))]
        (when (or (nil? path)
                  (nil? offset)
                  (nil? end-offset)
                  (nil? segment-id))
          (raise "Txn-log record cache entry is missing segment offsets"
                 {:type   :txlog/corrupt
                  :record (first records)}))
        (let [by-offset (into {}
                              (map (fn [record]
                                     [(long (:offset record)) record]))
                              records)
              acc       (FastList.)]
          (txlog/scan-segment
            path
            {:allow-preallocated-tail? true
             :start-offset             (long offset)
             :max-offset               (long end-offset)
             :collect-records?         false
             :on-record
             (fn [record]
               (when-let [summary (get by-offset (long (:offset record)))]
                 (let [hydrated
                       (cond-> (txlog-record-entry
                                 (long segment-id) path record (not encoded?))
                         encoded? (assoc :body (:body record)
                                         :major (:major record)
                                         :flags (:flags record)))]
                   (assert-hydrated-record-matches-summary!
                     summary hydrated)
                   (.add acc hydrated))))})
          (let [hydrated (vec acc)]
            (when-not (= (count records) (count hydrated))
              (raise "Txn-log record hydration missed indexed records"
                     {:type     :txlog/corrupt
                      :path     path
                      :expected (mapv :offset records)
                      :actual   (mapv :offset hydrated)}))
            hydrated))))))

(defn- hydrate-txlog-records
  ([records] (hydrate-txlog-records records false))
  ([records encoded?]
   (->> records
        (partition-by (juxt :segment-id :path))
        (mapcat #(hydrate-txlog-record-group % encoded?))
        vec)))

(defn- read-record-window
  [state from-lsn upto-lsn recovery? hydrate]
  (let [dir     (:dir state)
        cache-v (:txlog-records-cache state)
        from    (long (max 0 (long (or from-lsn 0))))
        upto    (some-> upto-lsn long)]
    (when (and (some? upto)
               (< ^long upto from))
      (raise "Invalid txlog range: upto-lsn is smaller than from-lsn"
             {:type     :txlog/invalid-range
              :from-lsn from
              :upto-lsn upto}))
    (loop [retries-left (if cache-v 1 0)]
      (let [segments (cond->> (txlog/segment-files dir)
                       (:read-through-segment state)
                       (take-while #(<= (long (:id %))
                                        (long (:read-through-segment state))))
                       true vec)
            _        (prune-txlog-records-cache! cache-v segments)
            selected-segments
            (if (some? upto)
              (txlog-segments-through state segments cache-v upto)
              segments)
            raw-records
            (vec (collect-txlog-records
                   state selected-segments cache-v from upto
                   (not recovery?)))
            ;; `from-lsn` is inclusive for the public txn-log APIs. Recovery
            ;; keeps the retained segment prefix so marker references and
            ;; snapshot floors can be validated before replay drops applied
            ;; records.
            validation-records
            (if recovery?
              raw-records
              (txlog-record-window raw-records from upto true true))
            selected-records
            (if recovery?
              validation-records
              (txlog-record-window validation-records from upto false false))
            [records error]
            (try
              (validate-txlog-record-sequence!
                validation-records)
              [(hydrate selected-records) nil]
              (catch clojure.lang.ExceptionInfo e
                [nil e]))]
        (if error
          (if (and (pos? retries-left)
                   cache-v
                   (= :txlog/corrupt (:type (ex-data error))))
            (do
              ;; Segment scans can be cached off a stale active/closed boundary.
              ;; When sequence validation fails, drop the cache once and rescan
              ;; from disk before surfacing corruption.
              (vreset! cache-v {})
              (recur 0))
            (throw error))
          (do
            (prune-txlog-records-cache! cache-v segments)
            records))))))

(declare marker-end)

(defn- txlog-records-read [state from upto recovery? hydrate]
  (if-let [read-marker (when-not recovery? (:read-applied-marker state))]
    (let [marker (read-marker)
          applied (long (or (:applied-lsn marker) 0))
          upper (min applied (long (or upto applied)))]
      (when (and upto
                 (< (long upto) (max 0 (long (or from 0)))))
        (raise "Invalid txlog range: upto-lsn is smaller than from-lsn"
               {:type :txlog/invalid-range :from-lsn from :upto-lsn upto}))
      (if (< upper (max 1 (long (or from 0))))
        (hydrate [])
        (let [view (if-let [sid (:txlog-segment-id marker)]
                     (assoc state :read-through-segment sid
                            :segment-id (volatile! sid)
                            :segment-offset
                            (volatile! (marker-end state marker)))
                     state)]
          (read-record-window view from upper false hydrate))))
    (read-record-window state from upto recovery? hydrate)))

(defn committed-txlog-records
  [state from upto]
  (txlog-records-read state from upto false hydrate-txlog-records))

(defn txlog-records
  ([state]
   (txlog-records state nil))
  ([state from-lsn]
   (txlog-records state from-lsn nil))
  ([state from-lsn upto-lsn]
   (read-record-window state from-lsn upto-lsn false hydrate-txlog-records)))

(defn txlog-record-batch
  "Read a bounded, encoded WAL batch. Validate the current retained record
  window before cache lookup so reuse cannot conceal retention or truncation."
  [state from-lsn upto-lsn]
  (when-not (integer? upto-lsn)
    (raise "WAL transfer requires an upper LSN bound"
           {:type :txlog/invalid-range}))
  (txlog-records-read
    state from-lsn upto-lsn false
    (fn [records]
      (transfer/cached-batch
        (:txlog-transfer-cache state) records
        #(transfer/encode-batch (hydrate-txlog-records records true))))))

(defn txlog-records-for-recovery
  [state from-lsn]
  (txlog-records-read state from-lsn nil true hydrate-txlog-records))

(defn- read-only-ha-wal-opts [db]
  (let [info (some-> (i/kv-info db) deref)]
    (when (= :txlog/ha-node-standalone-write (:wal-read-only-reason info))
      (update info :wal-dir #(or % (str (:dir info) u/+separator+ "txlog"))))))

(defn- read-only-applied-marker [db]
  (or (:current (read-commit-marker-state db))
      {:applied-lsn (persisted-local-payload-lsn db)}))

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
                      (not (.isFile (io/file (txlog/segment-path dir sid)))))
               (dissoc marker :txlog-segment-id)
               marker)))})))

(defn local-txlog-watermarks [db]
  (if-let [state (txlog/state db)]
    (txlog-watermarks-map db state)
    (if-let [{dir :wal-dir :as info} (read-only-ha-wal-opts db)]
      (let [applied (:applied-lsn (read-only-applied-marker db))
            meta    (:current (txlog/read-meta-file (txlog/meta-path dir)))]
        {:wal? true
         :read-only? true
         :write-path-enabled? false
         :dir dir
         :durability-profile (txlog/durability-profile info)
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

(def ^:dynamic *commit-payload-ha-term*
  "Compatibility API context. The low-level WAL receives :ha-term explicitly."
  nil)

(def ^:dynamic *after-txlog-append-fn*
  nil)

(def ^:dynamic *wal-snapshot-copy-failpoint*
  nil)

(defn- maybe-run-txn-log-snapshot-copy-failpoint!
  [context]
  (when (fn? *wal-snapshot-copy-failpoint*)
    (*wal-snapshot-copy-failpoint* context)))

(def ^:dynamic *wal-copy-backup-pin-failpoint*
  nil)

(def ^:dynamic *wal-copy-backup-pin-observer*
  nil)

(def ^:dynamic *wal-copy-backup-pin-enabled?*
  true)

(defn maybe-notify-txn-log-copy-backup-pin-observer!
  [context]
  (when (fn? *wal-copy-backup-pin-observer*)
    (*wal-copy-backup-pin-observer* context)))

(defn maybe-run-txn-log-copy-backup-pin-failpoint!
  [context]
  (when (fn? *wal-copy-backup-pin-failpoint*)
    (*wal-copy-backup-pin-failpoint* context)))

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

(defn- snapshot-bootstrap-force?
  [lmdb]
  (let [opts (or (i/env-opts lmdb) {})]
    (if (contains? opts :snapshot-bootstrap-force?)
      (boolean (:snapshot-bootstrap-force? opts))
      true)))

(defn rdonly-env?
  [lmdb]
  (let [flags (or (:flags (i/env-opts lmdb)) #{})]
    (boolean (some #{:rdonly :rdonly-env} flags))))

(defn- ensure-txlog-nosync-flag!
  [lmdb info-v]
  (let [info  @info-v
        flags (or (i/get-env-flags lmdb) #{})]
    (when (and (txlog/enabled? info)
               (not (contains? flags :nosync))
               (not (some #{:rdonly :rdonly-env} flags)))
      (i/set-env-flags lmdb #{:nosync} true)
      true)))

(defn snapshot-source-ready?
  [lmdb]
  (let [dir (i/env-dir lmdb)]
    (and (u/file-exists (str dir u/+separator+ c/data-file-name))
         (u/file-exists (str dir u/+separator+ c/version-file-name)))))

(defn- write-snapshot!
  [lmdb]
  (let [state          (txlog/enabled-state lmdb)
        _              (txlog-force-sync! state)
        _              (force-lmdb-sync-now! lmdb)
        watermarks     (txlog-watermarks-map lmdb state)
        applied-lsn    (long (or (:last-applied-lsn watermarks) 0))
        root-dir       (snapshot-root-dir lmdb)
        compact?       (snapshot-compact? lmdb)
        current-path   (snapshot-slot-path root-dir snapshot-current-slot)
        previous-path  (snapshot-slot-path root-dir snapshot-previous-slot)
        snapshot-id    (str (System/currentTimeMillis) "-"
                            (java.util.UUID/randomUUID))
        started-ms     (System/currentTimeMillis)
        tmp-path       (snapshot-slot-path root-dir (str ".tmp-" snapshot-id))

        snapshot-pin-floor-state
        (txlog-snapshot-floor-state lmdb (or (i/env-opts lmdb) {}) applied-lsn)

        pin-floor-lsn  (long (:floor-lsn snapshot-pin-floor-state))
        pin-id         (str "snapshot-build/" snapshot-id)
        pin-ttl-ms     (long (max 60000 (long (snapshot-max-age-ms lmdb))))
        pin-expires-ms (long (+ (long started-ms) pin-ttl-ms))]
    (u/create-dirs root-dir)
    (when (u/file-exists tmp-path)
      (u/delete-files tmp-path))
    (txlog-pin-backup-floor-state! lmdb pin-id pin-floor-lsn pin-expires-ms)
    (try
      (maybe-run-txn-log-snapshot-copy-failpoint!
        {:lmdb           lmdb
         :snapshot-id    snapshot-id
         :pin-id         pin-id
         :pin-floor-lsn  pin-floor-lsn
         :pin-expires-ms pin-expires-ms
         :applied-lsn    applied-lsn})
      (binding [*wal-copy-backup-pin-enabled?* false]
        (i/copy lmdb tmp-path compact?))
      (let [completed-ms (System/currentTimeMillis)
            meta
            {:snapshot-id        snapshot-id
             :slot               :current
             :created-ms         completed-ms
             :started-ms         started-ms
             :completed-ms       completed-ms
             :source-dir         (i/env-dir lmdb)
             :applied-lsn        applied-lsn
             :last-durable-lsn   (long (or (:last-durable-lsn
                                            watermarks)
                                           0))
             :last-committed-lsn (long (or (:last-committed-lsn
                                            watermarks)
                                           0))
             :snapshot-compact?  compact?}]
        (write-snapshot-meta! tmp-path meta)
        (when (u/file-exists previous-path)
          (u/delete-files previous-path))
        (when (u/file-exists current-path)
          (move-dir! current-path previous-path)
          (update-snapshot-slot-meta! previous-path :previous))
        (move-dir! tmp-path current-path)
        (let [snapshot-floor (txlog-update-snapshot-floor-state!
                               lmdb applied-lsn nil)
              snapshots      (list-snapshot-entries lmdb)]
          {:ok?            true
           :snapshot-dir   root-dir
           :snapshot       (first snapshots)
           :snapshots      snapshots
           :snapshot-floor snapshot-floor
           :backup-pin     {:pin-id     pin-id
                            :floor-lsn  pin-floor-lsn
                            :expires-ms pin-expires-ms}
           :compact?       compact?
           :watermarks     watermarks}))
      (catch Exception e
        (when (u/file-exists tmp-path)
          (u/delete-files tmp-path))
        (throw e))
      (finally
        (try
          (txlog-unpin-backup-floor-state! lmdb pin-id)
          (catch Exception e
            (when-let [info-v (i/kv-info lmdb)]
              (vswap! info-v assoc :snapshot-last-backup-unpin-error
                      (.getMessage e)))))))))

(declare with-writer!)

(defn create-snapshot-now! [lmdb]
  (locking (l/write-txn lmdb)
    (with-writer! lmdb #(write-snapshot! lmdb))))

(defn prepare-copy-backup-pin!
  "Acquire an ordinary copy pin under the caller's writer admission. Standalone
  capture disables pins; its fixed LMDB reader never needs source WAL."
  [lmdb raw-lmdb dest compact?]
  (when (and *wal-copy-backup-pin-enabled?*
             (txlog-write-path-enabled? raw-lmdb))
    (with-write-txn-lock-before-runtime-txlog-state
      raw-lmdb
      (fn []
        (when (write-txn-open? raw-lmdb)
          (raise "Cannot copy LMDB while write transaction is open"
                 {:type     :txlog/copy-write-transaction-open
                  :dest     dest
                  :compact? compact?}))
        (let [state          (txlog/enabled-state raw-lmdb)
              _              (txlog-force-sync! state)
              _              (force-lmdb-sync-now! raw-lmdb)
              watermarks     (txlog-watermarks-map raw-lmdb state)
              applied-lsn    (long (or (:last-applied-lsn watermarks) 0))
              snapshot-pin-floor-state
              (txlog-snapshot-floor-state
                raw-lmdb (or (i/env-opts raw-lmdb) {}) applied-lsn)

              pin-floor-lsn  (long (:floor-lsn
                                    snapshot-pin-floor-state))
              started-ms     (System/currentTimeMillis)
              pin-id         (str "backup-copy/" started-ms "-"
                                  (java.util.UUID/randomUUID))
              pin-ttl-ms     (long (max 60000
                                        (long (snapshot-max-age-ms
                                                raw-lmdb))))
              pin-expires-ms (long (+ (long started-ms) pin-ttl-ms))]
          (txlog-pin-backup-floor-state!
            raw-lmdb pin-id pin-floor-lsn pin-expires-ms)
          {:lmdb           lmdb
           :dest           dest
           :compact?       compact?
           :pin-id         pin-id
           :pin-floor-lsn  pin-floor-lsn
           :pin-expires-ms pin-expires-ms
           :applied-lsn    applied-lsn
           :started-ms     started-ms})))))


(defn notify-copy-backup-pin!
  "Run ordinary copy pin observers after ownership has been recorded by caller."
  [context]
  (when context
    (maybe-notify-txn-log-copy-backup-pin-observer! context)
    (maybe-run-txn-log-copy-backup-pin-failpoint! context)))

(defn txlog-copy-with-backup-pin!
  [lmdb raw-lmdb dest compact?]
  (if-let [context (prepare-copy-backup-pin!
                     lmdb raw-lmdb dest (boolean compact?))]
    (let [compact? (boolean compact?)]
      (try
        (notify-copy-backup-pin! context)
        (i/copy raw-lmdb dest compact?)
        (let [completed-ms (System/currentTimeMillis)]
          {:started-ms   (:started-ms context)
           :completed-ms completed-ms
           :duration-ms  (max 0
                              (- completed-ms (long (:started-ms context))))
           :compact?     compact?
           :backup-pin   {:pin-id     (:pin-id context)
                          :floor-lsn  (:pin-floor-lsn context)
                          :expires-ms (:pin-expires-ms context)}})
        (finally
          (try
            (txlog-unpin-backup-floor-state! raw-lmdb (:pin-id context))
            (catch Exception e
              (when-let [info-v (i/kv-info raw-lmdb)]
                (vswap! info-v assoc :copy-last-backup-unpin-error
                        (.getMessage e))))))))
    (i/copy raw-lmdb dest compact?)))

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
      (txlog/decode-commit-marker-slot-bytes slot)
      (catch Exception _
        nil))))

(defn read-commit-marker-state
  [lmdb]
  (let [slot-a  (txlog-read-marker-slot lmdb c/wal-marker-a)
        slot-b  (txlog-read-marker-slot lmdb c/wal-marker-b)
        current (txlog/newer-commit-marker slot-a slot-b)]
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

(defn- sanitize-kv-info!
  [info-v]
  (vswap! info-v dissoc c/wal-marker-a c/wal-marker-b)
  info-v)

(defn- ensure-pending-fast-list!
  ^FastList [info-v]
  (let [pending (:txlog-pending-ops @info-v)]
    (if (instance? FastList pending)
      pending
      (let [^FastList normalized (ensure-fast-list pending)]
        (vswap! info-v assoc :txlog-pending-ops normalized)
        normalized))))

(defn txlog-reset-pending!
  [info-v]
  (when (spool/spool? (:txlog-pending-ops @info-v))
    (spool/close-quietly! (:txlog-pending-ops @info-v)))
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

(defn- nonneg-long [x] (long (max 0 (long (or x 0)))))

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
        (txlog/sync-manager-state (:sync-manager state))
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
          (get-in (txlog/read-meta-file (:meta-path state))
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

(defn verify-commit-marker-state
  [lmdb state]
  (let [{:keys [min-retained-lsn applied-lsn valid-marker marker-state]}
        (txlog-recovery-context lmdb state)]
    {:ok? true
     :min-retained-lsn min-retained-lsn
     :applied-lsn (long applied-lsn)
     :commit-marker marker-state
     :valid-marker valid-marker}))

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
        recovery           (txlog/recovery-state
                            {:commit-marker? (:commit-marker? state)
                             :marker-state marker-state
                             :records records
                             :meta-last-applied-lsn fallback-applied-lsn
                             :next-lsn @(:next-lsn state)})]
    (assoc recovery
           :records records
           :marker-state marker-state
           :from-lsn (long (:applied-lsn recovery)))))

(defn init-txlog-state!
  ([lmdb]
   (when-let [info-v (i/kv-info lmdb)]
     (init-txlog-state! lmdb info-v)))
  ([lmdb info-v]
   (sanitize-kv-info! info-v)
   (let [info @info-v]
     (when (txlog/enabled? info)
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

(defn- scan-txlog-segment-range
  [{:keys [id file]}]
  (let [path         (.getPath ^java.io.File file)
        scan         (txlog/truncate-partial-tail!
                      path {:allow-preallocated-tail? true})
        records      (:records scan)
        first-record (first records)
        last-record  (peek records)]
    {:segment-id (long id)
     :path path
     :file file
     :min-lsn (some-> first-record txlog-record-lsn long)
     :max-lsn (some-> last-record txlog-record-lsn long)
     :end-offset (txlog/segment-end-offset scan)}))

(defn- replayable-txlog-tail-for-snapshot
  [txlog-dir snapshot-lsn]
  (let [segments   (vec (txlog/segment-files txlog-dir))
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
    (doseq [{:keys [id file]} (txlog/segment-files txlog-dir)
            :when (not (contains? keep-ids (long id)))]
      (io/delete-file ^java.io.File file true))
    (doseq [{:keys [file]} (txlog/prepared-segment-files txlog-dir)]
      (io/delete-file ^java.io.File file true))
    (txlog/write-meta-file!
     (txlog/meta-path txlog-dir)
     {:last-committed-lsn applied-lsn
      :last-durable-lsn applied-lsn
      :last-applied-lsn applied-lsn
      :segment-id active-segment-id
      :segment-offset active-segment-offset
      :updated-ms (System/currentTimeMillis)})
    txlog-dir))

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

(defn- txlog-prepare-replay-dbis!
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

(declare append-payload-lsn-row)
(declare append-monotonic-payload-lsn-row)
(declare align-runtime-txlog-payload-floor!)

(declare with-runtime-txlog-rollback)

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
        (let [{:keys [records valid-marker from-lsn]}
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
            {:from-lsn    (long from-lsn)
             :last-record (peek replayed)
             :replayed    (count replayed)})))))

(defn- sync-recovery-segments! [state]
  (doseq [{:keys [file]} (txlog/segment-files (:dir state))]
    (with-open [^FileChannel ch (txlog/open-segment-channel
                                 (.getPath ^java.io.File file))]
      (txlog/force-channel! ch (:sync-mode state)))))

(defn- txlog-recover-under-write-transaction!
  [lmdb state]
  (txlog/with-recovery-lock
    state
    (fn []
      (when (:protocol-v2? state)
        (let [last (long (or (:lsn (:last-record-summary state)) 0))
              mgr  (:sync-manager state)]
          (when (> last (long @(:last-durable-lsn mgr)))
            (sync-recovery-segments! state)
            (vreset! (:last-durable-lsn mgr) last)
            (txlog/publish-meta-durable! state last))))
      (let [{:keys [last-record] :as recovery} (txlog-recover-on-open! lmdb)]
        (when last-record
          (txlog/publish-meta-commit!
            state {:lsn        (:lsn last-record)
                   :segment-id (:segment-id last-record)
                   :offset     (:offset last-record)
                   :synced?    true}))
        (dissoc recovery :last-record)))))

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
    (let [path (txlog/segment-path (:dir state) sid)
          _    (when-not (.isFile (io/file path))
                 (raise "Missing WAL segment" {:path path :segment-id sid}))
          old  @(:segment-channel state)
          ch   (txlog/open-segment-channel path (:sync-on-write? state))]
      (vreset! (:segment-channel state) ch)
      (vreset! (:segment-id state) sid)
      (vreset! (:segment-created-ms state) (System/currentTimeMillis))
      (.close ^FileChannel old))))

(defn- marker-end [state marker]
  (or (:txlog-record-end marker)
      (when marker
        ;; A v1 marker references the start of its record.
        (let [sid  (:txlog-segment-id marker)
              path (txlog/segment-path (:dir state) sid)
              end  (volatile! nil)]
          (txlog/scan-segment
            path {:start-offset (:txlog-record-offset marker)
                  :collect-records? false
                  :on-record #(reduced (vreset! end (:next-offset %)))})
          (or @end (raise "WAL marker references a missing record" marker))))
      0))

(defn- recover-shared-tail! [lmdb state sid offset next-lsn]
  (let [dir  (:dir state)
        path (txlog/segment-path dir sid)
        scan (txlog/truncate-partial-tail!
               path {:start-offset offset :allow-preallocated-tail? true})
        rows (:records scan)]
    (select-segment! state sid)
    (when (seq rows)
      (txlog/force-segment! state @(:segment-channel state) (:sync-mode state)))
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
      (if (.isFile (io/file (txlog/segment-path dir next-id)))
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
                  (let [file (io/file (txlog/segment-path (:dir state)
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
          (when (> applied (long (or (get-in (txlog/read-meta-file
                                               (:meta-path state))
                                             [:current :last-durable-lsn]) 0)))
            (txlog/force-channel! @(:segment-channel state) (:sync-mode state)))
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
            (txlog/publish-meta-durable! state last)))))))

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

(defn- ensure-snapshot-bootstrap!
  [lmdb state]
  ;; VERSION is published before creating a new environment. Defer bootstrap
  ;; until a subsequent open, as when VERSION was published after startup.
  (when (and (not (:defer-snapshot-bootstrap? (l/read-env-opts lmdb)))
             (snapshot-bootstrap-force? lmdb)
             (not (rdonly-env? lmdb))
             (snapshot-source-ready? lmdb))
    (let [snapshots             (list-snapshot-entries lmdb)
          persisted-current-lsn (some-> (kv-info-value
                                          lmdb c/wal-snapshot-current-lsn)
                                        long)
          applied-lsn           (long (or (:last-applied-lsn
                                           (txlog-watermarks-map lmdb state))
                                          0))
          restored-snapshot?    (and (some? persisted-current-lsn)
                                     (or (empty? snapshots)
                                         (> (long persisted-current-lsn)
                                            applied-lsn)))]
      ;; Restored HA snapshot copies persist the snapshot floor in kv-info but
      ;; can reopen without a matching txlog history. Treat an already-persisted
      ;; floor that is ahead of the recovered local LSN as bootstrapped rather
      ;; than synthesizing a new snapshot at a lower applied LSN during open.
      (when (and (not restored-snapshot?)
                 (< (count snapshots) 1))
        (create-snapshot-now! lmdb))
      (when (and (not restored-snapshot?)
                 (< (count (list-snapshot-entries lmdb)) 2))
        (create-snapshot-now! lmdb)))))

(defn- initialize-txlog! [lmdb align-floor?]
   (when-let [info-v (i/kv-info lmdb)]
     (sanitize-kv-info! info-v)
     (ensure-txlog-nosync-flag! lmdb info-v)
     (when (and (txlog/enabled? @info-v)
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
   (if (:txlog-recovered? @(i/kv-info lmdb))
     (initialize-txlog! lmdb align-floor?)
     (with-writer! lmdb #(initialize-txlog! lmdb align-floor?)))))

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
    (let [tx (if (instance? datalevin.lmdb.KVTxData t)
               t
               (if dbi-name
                 (l/->kv-tx-data t kt vt)
                 (l/->kv-tx-data t)))]
      (.add out (ensure-tx-dbi dbi-name tx))))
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

(defn- payload-lsn-row
  [lsn]
  (l/kv-tx :put c/kv-info c/wal-local-payload-lsn (long lsn) :keyword :data))

(defn- append-payload-lsn-row
  (^FastList [rows lsn]
   (append-payload-lsn-row rows lsn true))
  (^FastList [rows lsn persist?]
   (let [^FastList rows* (ensure-fast-list rows)]
     (when persist?
       (.add rows* (payload-lsn-row lsn)))
     rows*)))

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

(declare close-with-txlog!)

(defn write-txn-open?
  [lmdb]
  (let [tx-v (l/write-txn lmdb)]
    (and (some? tx-v)
         (some? @tx-v))))

(defn txlog-config-enabled?
  [lmdb]
  (when-let [info-v (i/kv-info lmdb)]
    (txlog/enabled? @info-v)))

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

(defn txlog-runtime-state
  [lmdb]
  (when (txlog-write-path-enabled? lmdb)
    (or (txlog/state lmdb)
        (ensure-txlog-ready! lmdb))))

(defn- persisted-payload-floor-lsn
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

(defn- persisted-local-payload-lsn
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

(defn- append-monotonic-payload-lsn-row
  [lmdb rows lsn]
  (append-payload-lsn-row rows (payload-marker-lsn lmdb lsn)))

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

(defn- marker-position [state append-res]
  (if (:protocol-v2? state)
    (assoc append-res :end-offset
           (+ (long (:offset append-res)) (long (:size append-res))))
    append-res))

(defn ^:redef write-batch-commit-metadata!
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
      (i/transact-kv lmdb metadata)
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
                 (txlog/reset-group-counts! sync-manager)
                 (vreset! (:sync-requested? sync-manager) false)
                 (vreset! (:sync-request-reason sync-manager) nil)
                 (vreset! (:sync-in-progress? sync-manager) false)
                 (vreset! (:healthy? sync-manager) true)
                 (vreset! (:failure sync-manager) nil))))))))))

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

(defn- maybe-domain-name
  [x]
  (cond
    (string? x)  x
    (keyword? x) (u/keyword->string x)
    (symbol? x)  (str x)
    :else        nil))

(defn- dbi-open?
  [lmdb dbi-name]
  (try
    (boolean (i/get-dbi lmdb dbi-name false))
    (catch Exception _
      false)))

(defn txlog-snapshot-floor-state
  [lmdb info applied-lsn]
  (txlog/snapshot-floor-state
   (or (kv-info-value lmdb c/wal-snapshot-current-lsn)
       (get info :wal-snapshot-current-lsn))
   (or (kv-info-value lmdb c/wal-snapshot-previous-lsn)
       (get info :wal-snapshot-previous-lsn))
   applied-lsn
   c/wal-snapshot-current-lsn
   c/wal-snapshot-previous-lsn))

(defn- configured-vector-domains
  [lmdb]
  (if (dbi-open? lmdb c/opts)
    (try
      (let [domains (i/get-value lmdb c/opts :vector-domains :attr :data)]
        (cond
          (map? domains)
          (->> (keys domains)
               (keep maybe-domain-name)
               set)

          (sequential? domains)
          (->> domains
               (keep maybe-domain-name)
               set)

          :else #{}))
      (catch Exception _
        #{}))
    #{}))

(defn- vector-meta-state
  [lmdb]
  (if (dbi-open? lmdb c/vec-meta-dbi)
    (try
      (->> (i/get-range lmdb c/vec-meta-dbi [:all] :string :data)
           (keep
            (fn [[domain meta]]
              (when (and (string? domain)
                         (map? meta))
                [domain meta])))
           (into {}))
      (catch Exception _
        {}))
    {}))

(defn txlog-vector-floor-state
  [lmdb info]
  (txlog/vector-floor-state
   (vector-meta-state lmdb)
   (configured-vector-domains lmdb)
   (or (kv-info-value lmdb :wal-vector-floor-lsn)
       (get info :wal-vector-floor-lsn))
   :wal-vector-floor-lsn))

(defn txlog-replica-floor-state
  [lmdb info]
  (txlog/replica-floor-state
   (or (kv-info-value lmdb c/wal-replica-floors)
       (get info :wal-replica-floors))
   (long (or (:wal-replica-floor-ttl-ms info)
             c/*wal-replica-floor-ttl-ms*))
   (System/currentTimeMillis)
   (or (kv-info-value lmdb :wal-replica-floor-lsn)
       (get info :wal-replica-floor-lsn))
   :wal-replica-floor-lsn))

(defn txlog-backup-pin-floor-state
  [lmdb info]
  (txlog/backup-pin-floor-state
   (or (kv-info-value lmdb c/wal-backup-pins)
       (get info :wal-backup-pins))
   (System/currentTimeMillis)
   (or (kv-info-value lmdb :wal-backup-pin-floor-lsn)
       (get info :wal-backup-pin-floor-lsn))
   :wal-backup-pin-floor-lsn))

(defn ^:redef kv-info-map-value
  [lmdb k]
  (txlog/parse-floor-provider-map (kv-info-value lmdb k) k))

(defn ^:redef with-runtime-txlog-state-guard
  [lmdb f]
  (if-let [info-v (i/kv-info lmdb)]
    (locking info-v
      (f))
    (f)))

(defn ^:redef with-write-txn-lock-before-runtime-txlog-state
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

(defn ^:redef write-kv-info-map!
  [lmdb k m]
  (with-runtime-txlog-rollback
    lmdb
    #(if (seq m)
       (i/transact-kv lmdb c/kv-info [[:put k m]] :keyword :data)
       (i/transact-kv lmdb c/kv-info [[:del k]] :keyword :data)))
  m)

(defn update-kv-info-map-plan!
  [lmdb k plan-f]
  ;; Floor-provider bookkeeping writes through the wrapped LMDB path, so it must
  ;; share the same tx-v -> kv-info lock order as normal transaction close.
  (with-write-txn-lock-before-runtime-txlog-state
    lmdb
    (fn []
      (let [res (plan-f (kv-info-map-value lmdb k))]
        (write-kv-info-map! lmdb k (:entries res))
        (dissoc res :entries)))))

(defn txlog-update-snapshot-floor-state!
  [lmdb snapshot-lsn previous-snapshot-lsn]
  (let [res (txlog/snapshot-floor-update-plan
              snapshot-lsn previous-snapshot-lsn
              (kv-info-value lmdb c/wal-snapshot-current-lsn)
              (kv-info-value lmdb c/wal-snapshot-previous-lsn)
              c/wal-snapshot-current-lsn c/wal-snapshot-previous-lsn)]
    (i/transact-kv lmdb c/kv-info (:txs res) :keyword :data)
    (dissoc res :txs)))

(defn txlog-clear-snapshot-floor-state!
  [lmdb]
  (let [res (txlog/snapshot-floor-clear-plan
             (kv-info-value lmdb c/wal-snapshot-current-lsn)
             (kv-info-value lmdb c/wal-snapshot-previous-lsn)
             c/wal-snapshot-current-lsn
             c/wal-snapshot-previous-lsn)]
    (i/transact-kv lmdb c/kv-info (:txs res) :keyword :data)
    (dissoc res :txs)))

(defn txlog-update-replica-floor-state!
  [lmdb replica-id applied-lsn]
  (assoc
    (update-kv-info-map-plan!
      lmdb c/wal-replica-floors
      (fn [entries]
        (txlog/replica-floor-update-plan
          replica-id
          applied-lsn
          (System/currentTimeMillis)
          entries
          c/wal-replica-floors)))
    ;; Followers must schedule heartbeats against the leader's retention TTL.
    :ttl-ms (long (or (:wal-replica-floor-ttl-ms @(i/kv-info lmdb))
                      c/*wal-replica-floor-ttl-ms*))))

(defn txlog-clear-replica-floor-state!
  [lmdb replica-id]
  (update-kv-info-map-plan!
    lmdb c/wal-replica-floors
    (fn [entries]
      (txlog/replica-floor-clear-plan
        replica-id
        entries
        c/wal-replica-floors))))

(defn txlog-pin-backup-floor-state!
  [lmdb pin-id floor-lsn expires-ms]
  (update-kv-info-map-plan!
    lmdb c/wal-backup-pins
    (fn [entries]
      (txlog/backup-pin-floor-update-plan
        pin-id floor-lsn expires-ms
        (System/currentTimeMillis)
        entries c/wal-backup-pins))))

(defn txlog-unpin-backup-floor-state!
  [lmdb pin-id]
  (update-kv-info-map-plan!
    lmdb c/wal-backup-pins
    (fn [entries]
      (txlog/backup-pin-floor-clear-plan
        pin-id
        entries
        c/wal-backup-pins))))

;;
;; Copyright (c) Huahai Yang. All rights reserved.
;; The use and distribution terms for this software are covered by the
;; Eclipse Public License 2.0 (https://opensource.org/license/epl-2-0)
;; which can be found in the file LICENSE at the root of this distribution.
;; By using this software in any fashion, you are agreeing to be bound by
;; the terms of this license.
;; You must not remove this notice, or any other, from this software.
;;
(ns ^:no-doc datalevin.kv.txlog.records
  "WAL record windows, segment caching and hydration."
  (:require
   [datalevin.constants :as c]
   [datalevin.txlog.codec :as tcodec]
   [datalevin.txlog.segment :as tseg]
   [datalevin.txlog.transfer :as transfer]
   [datalevin.util :refer [raise]])
  (:import
   [org.eclipse.collections.impl.list.mutable FastList]))

(defn rows-vector
  [rows]
  (cond
    (vector? rows)
    rows

    (nil? rows)
    []

    :else
    (vec rows)))

(defn- corrupt-record-data
  [segment-id path record]
  (cond-> {:type :txlog/corrupt :record record}
    (some? segment-id)
    (assoc :segment-id segment-id :path path :offset (:offset record))))

(defn- txlog-record-payload
  [segment-id path record decode]
  (let [payload
        (try
          (decode ^bytes (:body record))
          (catch Exception e
            (throw (ex-info "Malformed txn-log payload"
                            (corrupt-record-data segment-id path record)
                            e))))]
    (when-not (map? payload)
      (raise "Malformed txn-log payload"
             (corrupt-record-data segment-id path record)))
    (when-not (pos? (long (or (:lsn payload) 0)))
      (raise "Txn-log payload missing valid positive LSN"
             (corrupt-record-data segment-id path record)))
    payload))

(defn txlog-record-lsn
  "Read a validated LSN without decoding the operations."
  (^long [record]
   (txlog-record-lsn nil nil record))
  (^long [segment-id path record]
   (let [payload (txlog-record-payload
                   segment-id path record
                   tcodec/decode-commit-row-payload-header)]
     (long (:lsn payload)))))

(defn txlog-record-entry
  ([segment-id path record]
   (txlog-record-entry segment-id path record true))
  ([segment-id path record include-rows?]
   (let [decode        (if include-rows?
                         tcodec/decode-commit-row-payload
                         tcodec/decode-commit-row-payload-header)
         payload       (txlog-record-payload segment-id path record decode)
         tx-time       (long (or (:tx-time payload)
                                 (:ts payload)
                                 0))
         ha-term       (some-> (:ha-term payload) long)
         rows          (when include-rows?
                         (rows-vector (:ops payload)))
         tx-kind       (when include-rows?
                         (tcodec/classify-record-kind rows))
         payload-bytes (long (or (:body-len record)
                                 (some-> ^bytes (:body record) alength)
                                 0))
         next-offset   (long (or (:next-offset record)
                                 (+ (long (:offset record))
                                    tcodec/record-header-size
                                    payload-bytes)))]
     (cond-> {:lsn (long (:lsn payload))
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
        (tseg/scan-segment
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
          (tseg/scan-segment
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
      (let [segments (cond->> (tseg/segment-files dir)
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

(defn marker-end [state marker]
  (or (:txlog-record-end marker)
      (when marker
        ;; A v1 marker references the start of its record.
        (let [sid  (:txlog-segment-id marker)
              path (tseg/segment-path (:dir state) sid)
              end  (volatile! nil)]
          (tseg/scan-segment
            path {:start-offset (:txlog-record-offset marker)
                  :collect-records? false
                  :on-record #(reduced (vreset! end (:next-offset %)))})
          (or @end (raise "WAL marker references a missing record" marker))))
      0))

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

;;
;; Copyright (c) Huahai Yang. All rights reserved.
;; The use and distribution terms for this software are covered by the
;; Eclipse Public License 2.0 (https://opensource.org/license/epl-2-0)
;; which can be found in the file LICENSE at the root of this distribution.
;; By using this software in any fashion, you are agreeing to be bound by
;; the terms of this license.
;; You must not remove this notice, or any other, from this software.
;;
(ns ^:no-doc datalevin.vector
  "Vector indexing and search"
  (:require
   [datalevin.inline :as inl]
   [datalevin.kv :as kv]
   [datalevin.lmdb :as l]
   [datalevin.query.snapshot :as snapshot]
   [datalevin.secondary-index :as si]
   [datalevin.util :as u :refer [raise]]
   [datalevin.spill :as sp]
   [datalevin.constants :as c]
   [datalevin.async :as a]
   [datalevin.bits :as b]
   [datalevin.interface :as i]
   [datalevin.txlog :as txlog]
   [clojure.string :as s]
   [taoensso.nippy :as nippy])
  (:import
   [datalevin.dtlvnative DTLV DTLV$usearch_index_t]
   [datalevin.cpp VecIdx VecIdx$SearchResult VecIdx$IndexInfo]
   [datalevin.spill SpillableMap]
   [datalevin.async IAsyncWork]
   [datalevin.interface IAdmin IVectorIndex]
   [java.io File FileOutputStream FileInputStream DataOutputStream
    DataInputStream]
   [java.util ArrayList Arrays List Map]
   [java.util.concurrent.atomic AtomicLong]
   [java.util.concurrent.locks ReentrantReadWriteLock]
   [org.bytedeco.javacpp BytePointer]))

(def ^:dynamic *mutation-observer*
  "Optional phase observer for deterministic vector mutation contention tests."
  nil)

(defn- observe-mutation! [phase index]
  (when *mutation-observer* (*mutation-observer* phase index)))

(defn- metric-key->type
  [k]
  (int (case k
         :custom      DTLV/usearch_metric_unknown_k
         :cosine      DTLV/usearch_metric_cos_k
         :dot-product DTLV/usearch_metric_ip_k
         :euclidean   DTLV/usearch_metric_l2sq_k
         :haversine   DTLV/usearch_metric_haversine_k
         :divergence  DTLV/usearch_metric_divergence_k
         :pearson     DTLV/usearch_metric_pearson_k
         :jaccard     DTLV/usearch_metric_jaccard_k
         :hamming     DTLV/usearch_metric_hamming_k
         :tanimoto    DTLV/usearch_metric_tanimoto_k
         :sorensen    DTLV/usearch_metric_sorensen_k)))

(defn- scalar-kind
  [k]
  (int (case k
         :custom  DTLV/usearch_scalar_unknown_k
         :double  DTLV/usearch_scalar_f64_k
         :float   DTLV/usearch_scalar_f32_k
         :float16 DTLV/usearch_scalar_f16_k
         :int8    DTLV/usearch_scalar_i8_k
         :byte    DTLV/usearch_scalar_b1_k)))

(defn index-fname
  [lmdb domain]
  (str (i/env-dir lmdb) u/+separator+ domain c/vector-index-suffix))

(defn- create-index
  [dimensions metric-key quantization connectivity expansion-add
   expansion-search]
  (VecIdx/create
    ^long dimensions
    ^int (metric-key->type metric-key)
    ^int (scalar-kind quantization)
    ^long connectivity
    ^long expansion-add
    ^long expansion-search))

(defn- ->array
  [quantization vec-data]
  (if (instance? List vec-data)
    (case quantization
      :double       (VecIdx/toDoubleArray ^List vec-data)
      :float        (VecIdx/toFloatArray ^List vec-data)
      :float16      (VecIdx/toShortArray ^List vec-data)
      (:int8 :byte) (VecIdx/toByteArray ^List vec-data))
    (case quantization
      :double       (double-array vec-data)
      :float        (float-array vec-data)
      :float16      (short-array vec-data)
      (:int8 :byte) (byte-array vec-data))))

(defn- arr-len
  [quantization arr]
  (case quantization
    :double       (alength ^doubles arr)
    :float        (alength ^floats arr)
    :float16      (alength ^shorts arr)
    (:int8 :byte) (alength ^bytes arr)))

(defn- validate-arr
  [^long dimensions quantization arr]
  (if (== dimensions ^long (arr-len quantization arr))
    arr
    (raise "Expect a " dimensions " dimensions vector" {})))

(defn- vec->arr
  [^long dimensions quantization vec-data]
  (if (u/array? vec-data)
    (validate-arr dimensions quantization vec-data)
    (if (== dimensions (count vec-data))
      (->array quantization vec-data)
      (raise "Expect a " dimensions " dimensions vector" {}))))

(defn- add
  [index quantization ^long k arr]
  (case quantization
    :double  (VecIdx/addDouble index k ^doubles arr)
    :float   (VecIdx/addFloat index k ^floats arr)
    :float16 (VecIdx/addShort index k ^shorts arr)
    :int8    (VecIdx/addInt8 index k ^bytes arr)
    :byte    (VecIdx/addByte index k ^bytes arr)))

(defn- remove-id
  [index ^long k]
  (VecIdx/remove index k))

(defn- search
  [index query quantization top]
  (case quantization
    :double  (VecIdx/searchDouble index query top)
    :float   (VecIdx/searchFloat index query top)
    :float16 (VecIdx/searchShort index query top)
    :int8    (VecIdx/searchInt8 index query top)
    :byte    (VecIdx/searchByte index query top)))

(defn- get-vec*
  [index id quantization dimensions]
  (case quantization
    :double  (VecIdx/getDouble index id (int dimensions))
    :float   (VecIdx/getFloat index id (int dimensions))
    :float16 (VecIdx/getShort index id (int dimensions))
    :int8    (VecIdx/getInt8 index id (int dimensions))
    :byte    (VecIdx/getByte index id (int dimensions))))

(defn- open-dbi
  [lmdb vecs-dbi]
  (assert (not (i/closed-kv? lmdb)) "LMDB env is closed.")

  ;; vec-ref -> vec-ids
  (i/open-list-dbi lmdb vecs-dbi {:key-size c/+max-key-size+
                                  :val-size c/+id-bytes+}))

(defn- init-vecs
  [lmdb vecs-dbi & [existing]]
  (let [vecs   (or existing (sp/new-spillable-map))
        max-id (volatile! 0)
        load   (fn [kv]
                 (let [ref (b/read-buffer (l/k kv) :data)
                       id  (b/read-buffer (l/v kv) :id)]
                   (when (< ^long @max-id ^long id) (vreset! max-id id))
                   (.put ^SpillableMap vecs id ref)))]
    (i/visit-list-range lmdb vecs-dbi load [:all] :data [:all] :id)
    [@max-id vecs]))

(defn- vec-temp-dir
  [lmdb]
  (let [dir (File. (str (i/env-dir lmdb) u/+separator+ "tmp"))]
    (.mkdirs dir)
    dir))

(defn- txn-log-enabled?
  [lmdb]
  (true? (:wal? (i/env-opts lmdb))))

(defn- vec-checkpoint-max-buffer-bytes
  [lmdb]
  (let [opts      (or (i/env-opts lmdb) {})
        requested (or (:wal-vec-max-buffer-bytes opts)
                      (:vec-max-buffer-bytes opts)
                      c/*wal-vec-max-buffer-bytes*
                      c/*vec-max-buffer-bytes*)]
    (long (max 1 (long requested)))))

(defn- vec-checkpoint-chunk-bytes
  [lmdb]
  (let [opts      (or (i/env-opts lmdb) {})
        requested (or (:wal-vec-chunk-bytes opts)
                      (:vec-chunk-bytes opts)
                      c/*wal-vec-chunk-bytes*
                      c/*vec-chunk-bytes*)]
    (long (max 1 (long requested)))))

(defn- vec-checkpoint-interval-ms
  [lmdb]
  (let [opts      (or (i/env-opts lmdb) {})
        requested (or (:wal-vec-checkpoint-interval-ms opts)
                      c/*wal-vec-checkpoint-interval-ms*)]
    (long (max 1 (long requested)))))

(defn- vec-checkpoint-max-lsn-delta
  [lmdb]
  (let [opts      (or (i/env-opts lmdb) {})
        requested (or (:wal-vec-max-lsn-delta opts)
                      c/*wal-vec-max-lsn-delta*)]
    (long (max 1 (long requested)))))

(def ^:dynamic *wal-vector-apply-failpoint*
  nil)

(defn- mark-txlog-fatal!
  [lmdb ex]
  (when-let [state (txlog/state lmdb)]
    (when-let [fatal (:fatal-error state)]
      (vreset! fatal ex))
    true))

(defn- wal-vector-apply-failed!
  [lmdb operation ex-data cause]
  ;; An enclosing writer has only staged these rows. Abort it even if
  ;; the caller catches the exception. Cleanup restores the shared graph.
  (when (l/writing? lmdb)
    (try
      (i/abort-transact-kv lmdb)
      (catch Throwable t (.addSuppressed ^Throwable cause t)))
    (throw cause))
  (let [ex (ex-info "Txn-log vector apply failed after LMDB commit"
                    (merge {:type :txn/commit-unknown
                            :operation operation}
                           ex-data)
                    cause)]
    (mark-txlog-fatal! lmdb ex)
    (throw ex)))

(defn- maybe-run-txn-log-vector-apply-failpoint!
  [lmdb operation context]
  (when (and (txn-log-enabled? lmdb)
             (fn? *wal-vector-apply-failpoint*))
    (*wal-vector-apply-failpoint* operation context)))

(defn- decode-marker-slot-safe
  [slot]
  (when (bytes? slot)
    (try
      (txlog/decode-commit-marker-slot-bytes slot)
      (catch Exception _
        nil))))

(defn- marker-applied-lsn
  [lmdb]
  (let [slot-a (decode-marker-slot-safe
                (i/get-value lmdb c/kv-info c/wal-marker-a
                             :keyword :bytes))
        slot-b (decode-marker-slot-safe
                (i/get-value lmdb c/kv-info c/wal-marker-b
                             :keyword :bytes))
        curr   (cond
                 (and slot-a
                      slot-b)
                 (if (>= ^long (:revision slot-a)
                         ^long (:revision slot-b))
                   slot-a
                   slot-b)
                 slot-a slot-a
                 slot-b slot-b
                 :else nil)]
    (long (or (:applied-lsn curr) 0))))

(defn- txlog-state-next-lsn
  [lmdb]
  (try
    (when-let [state (txlog/state lmdb)]
      (when-let [next-lsn-v (:next-lsn state)]
        (let [next-lsn @next-lsn-v]
          (when (some? next-lsn)
            (long next-lsn)))))
    (catch Exception _
      nil)))

(defn- txn-log-next-lsn
  [lmdb]
  (when (txn-log-enabled? lmdb)
    (let [state-next  (txlog-state-next-lsn lmdb)
          marker-next (unchecked-add (long (marker-applied-lsn lmdb)) 1)]
      (long (or state-next marker-next 1)))))

(defn- txn-log-applied-lsn
  [lmdb]
  (when (txn-log-enabled? lmdb)
    (long (marker-applied-lsn lmdb))))

(defn- meta-map
  [v]
  (if (map? v) v {}))

(defn- maybe-long
  [x]
  (when (some? x) (long x)))

(defn- nonneg-long
  [x]
  (long (max 0 (long (or x 0)))))

(defn- current-snapshot-lsn
  [meta]
  (txlog/parse-optional-floor-lsn
   (or (:current-snapshot-lsn meta)
       (:vec-current-snapshot-lsn meta))
   [:vec-meta :current-snapshot-lsn]))

(defn- previous-snapshot-lsn
  [meta]
  (txlog/parse-optional-floor-lsn
   (or (:previous-snapshot-lsn meta)
       (:vec-previous-snapshot-lsn meta))
   [:vec-meta :previous-snapshot-lsn]))

(defn- replay-floor-lsn
  [meta]
  (txlog/parse-optional-floor-lsn
   (:vec-replay-floor-lsn meta)
   [:vec-meta :vec-replay-floor-lsn]))

(defn- checkpoint-stats-snapshot
  [checkpoint-stats total-bytes]
  (let [m     (if (some? checkpoint-stats) @checkpoint-stats {})
        bytes (or (:vec-checkpoint-bytes m) total-bytes)]
    {:vec-checkpoint-count (nonneg-long (:vec-checkpoint-count m))
     :vec-checkpoint-duration-ms
     (nonneg-long (:vec-checkpoint-duration-ms m))
     :vec-checkpoint-bytes (when (some? bytes) (nonneg-long bytes))
     :vec-checkpoint-failure-count
     (nonneg-long (:vec-checkpoint-failure-count m))}))

(defn- checkpoint-replay-lag-lsn
  [lmdb meta]
  (when (txn-log-enabled? lmdb)
    (let [applied-lsn  (txn-log-applied-lsn lmdb)
          replay-floor (replay-floor-lsn meta)]
      (if (and (number? applied-lsn)
               (number? replay-floor))
        ;; Replay lag is defined as retained vector delta count from replay
        ;; floor.
        (nonneg-long (inc (- ^long applied-lsn ^long replay-floor)))
        0))))

(defn- checkpoint-state
  [lmdb meta checkpoint-stats]
  (let [m     (meta-map meta)
        stats (checkpoint-stats-snapshot checkpoint-stats
                                         (maybe-long (:total-bytes m)))]
    {:current-snapshot-lsn  (current-snapshot-lsn m)
     :previous-snapshot-lsn (previous-snapshot-lsn m)
     :vec-replay-floor-lsn  (replay-floor-lsn m)
     :chunk-count           (maybe-long (:chunk-count m))
     :total-bytes           (maybe-long (:total-bytes m))
     :last-checkpoint-ms    (maybe-long (:last-checkpoint-ms m))
     :checksum              (:checksum m)
     :version               (:version m)
     :vec-checkpoint-count  (:vec-checkpoint-count stats)
     :vec-checkpoint-duration-ms (:vec-checkpoint-duration-ms stats)
     :vec-checkpoint-bytes  (:vec-checkpoint-bytes stats)
     :vec-checkpoint-failure-count (:vec-checkpoint-failure-count stats)
     :vec-replay-lag-lsn    (checkpoint-replay-lag-lsn lmdb m)}))

(defn- snapshot-covers-lsn?
  [meta lsn]
  (let [current  (current-snapshot-lsn meta)
        previous (previous-snapshot-lsn meta)]
    (or (and (some? current)
             (>= ^long current ^long lsn))
        (and (some? previous)
             (>= ^long previous ^long lsn)))))

(defn- replay-floor-meta
  [meta commit-lsn]
  (let [meta0      (meta-map meta)
        old-replay (replay-floor-lsn meta0)]
    (if (snapshot-covers-lsn? meta0 commit-lsn)
      meta0
      (assoc meta0 :vec-replay-floor-lsn
             (long (if (some? old-replay)
                     (min ^long old-replay ^long commit-lsn)
                     commit-lsn))))))

(defn- graph-revision ^long [metadata]
  (long (or (:vec-revision metadata) 0)))

(defn- pending-revisions [metadata]
  (range (inc (long (or (:vec-snapshot-revision metadata) 0)))
         (inc (graph-revision metadata))))

;; Nonnegative chunk numbers hold the checkpoint. A negative number holds
;; one batch of changes made since that checkpoint, in application order.
(defn- change-key [domain ^long revision]
  [domain (- revision)])

(defn- discard-changes! [^List txs domain metadata]
  (doseq [revision (pending-revisions metadata)]
    (.add txs (l/kv-tx :del c/vec-index-dbi (change-key domain revision)
                       :data))))

(defn- checkpoint-meta
  [old-meta chunk-count total-bytes target-lsn]
  (let [now-ms      (System/currentTimeMillis)
        meta0       (-> (meta-map old-meta)
                        (dissoc :vec-current-snapshot-lsn
                                :vec-previous-snapshot-lsn))
        old-current (current-snapshot-lsn meta0)
        old-replay  (replay-floor-lsn meta0)
        meta1       (assoc meta0
                           :vec-snapshot-revision (graph-revision meta0)
                           :chunk-count chunk-count
                           :total-bytes total-bytes
                           :last-checkpoint-ms now-ms)
        meta2       (if (some? target-lsn)
                      (cond-> (assoc meta1 :current-snapshot-lsn target-lsn)
                        (some? old-current)
                        (assoc :previous-snapshot-lsn old-current))
                      meta1)]
    (if (and (some? old-replay)
             (some? target-lsn)
             (>= ^long target-lsn ^long old-replay))
      (dissoc meta2 :vec-replay-floor-lsn)
      meta2)))

(defn- checkpoint-to-lmdb
  [lmdb ^DTLV$usearch_index_t index ^String domain & [index-opts]]
  (let [target-lsn  (txn-log-applied-lsn lmdb)
        total-bytes (VecIdx/serializedLength index)
        chunk-size  (long (vec-checkpoint-chunk-bytes lmdb))
        safe-buffer (long (min (long (vec-checkpoint-max-buffer-bytes lmdb))
                               (long Integer/MAX_VALUE)))
        old-meta    (i/get-value lmdb c/vec-meta-dbi domain :string :data)
        old-chunks  (long (or (:chunk-count old-meta) 0))
        chunk-count (long (Math/ceil (/ (double total-bytes)
                                        (double chunk-size))))
        txs         (java.util.ArrayList.)]
    ;; Remove prior chunks in the same LMDB write txn so stale chunks are not
    ;; kept.
    (discard-changes! txs domain old-meta)
    (dotimes [i old-chunks]
      (.add txs (l/kv-tx :del c/vec-index-dbi [domain i] :data)))
    (if (<= total-bytes safe-buffer)
      ;; Buffer mode: serialize to native memory, copy to JVM byte[] and chunk.
      (let [buf (BytePointer. (long total-bytes))]
        (try
          (VecIdx/saveBuffer index buf total-bytes)
          (let [all-bytes (byte-array (int total-bytes))]
            (.get buf all-bytes)
            (dotimes [i chunk-count]
              (let [offset-l (unchecked-multiply (long i) (long chunk-size))
                    offset   (int offset-l)
                    end      (int (min (unchecked-add offset-l
                                                     (long chunk-size))
                                       total-bytes))
                    chunk    (Arrays/copyOfRange all-bytes offset end)]
                (.add txs (l/kv-tx :put c/vec-index-dbi
                                   [domain i] chunk :data :bytes)))))
          (finally
            (.close buf))))
      ;; File-spool mode: avoid very large contiguous buffers.
      (let [tmp-file (File/createTempFile "vec-checkpoint-" ".tmp"
                                          (vec-temp-dir lmdb))]
        (try
          (VecIdx/save index (.getAbsolutePath tmp-file))
          (with-open [fis (FileInputStream. tmp-file)]
            (let [read-buf (byte-array (int (min (long chunk-size)
                                             (long Integer/MAX_VALUE))))]
              (loop [chunk-id 0]
                (let [n (.read fis read-buf)]
                  (when (pos? n)
                    (let [chunk (Arrays/copyOf read-buf n)]
                      (.add txs (l/kv-tx :put c/vec-index-dbi
                                         [domain chunk-id] chunk :data :bytes))
                      (recur (inc chunk-id))))))))
          (finally
            (.delete tmp-file)))))
    (.add txs (l/kv-tx :put c/vec-meta-dbi domain
                       (cond-> (checkpoint-meta old-meta chunk-count total-bytes
                                                target-lsn)
                         index-opts (assoc :index-opts index-opts))
                       :string :data))
    (i/transact-kv lmdb txs)
    {:chunk-count chunk-count
     :total-bytes (long total-bytes)
     :target-lsn target-lsn}))

(defn- load-checkpoint!
  [lmdb ^DTLV$usearch_index_t index ^String domain meta-val]
  (when (:total-bytes meta-val)
    (let [total-bytes (long (:total-bytes meta-val))
          chunk-count (long (:chunk-count meta-val))
          safe-buffer (long (min (long (vec-checkpoint-max-buffer-bytes lmdb))
                                 (long Integer/MAX_VALUE)))]
      (if (<= total-bytes safe-buffer)
        ;; Buffer mode: load chunks into one byte[] then call native load.
        (let [all-bytes (byte-array (int total-bytes))]
          (loop [i      0,
                 offset 0]
            (when (< i chunk-count)
              (let [chunk0       (or (i/get-value lmdb c/vec-index-dbi
                                                  [domain i] :data :bytes)
                                     (raise "Missing vector blob chunk in LMDB"
                                            {:domain domain :chunk-id i}))
                    ^bytes chunk chunk0
                    len          (alength chunk)]
                (System/arraycopy ^bytes chunk 0 ^bytes all-bytes
                                  (int offset) len)
                (recur (inc i) (+ offset (long len))))))
          (let [buf (BytePointer. all-bytes)]
            (try
              (VecIdx/loadBuffer index buf total-bytes)
              (finally
                (.close buf)))))
        ;; File-spool mode: materialize chunks to a temp file then load.
        (let [tmp-file (File/createTempFile "vec-load-" ".tmp"
                                            (vec-temp-dir lmdb))]
          (try
            (with-open [fos (FileOutputStream. tmp-file)]
              (dotimes [i chunk-count]
                (let [chunk0 (or (i/get-value lmdb c/vec-index-dbi
                                              [domain i] :data :bytes)
                                 (raise "Missing vector blob chunk in LMDB"
                                        {:domain domain :chunk-id i}))
                      ^bytes chunk
                      chunk0]
                  (.write ^FileOutputStream fos chunk))))
            (VecIdx/load index (.getAbsolutePath tmp-file))
            (finally
              (.delete tmp-file)))))
      true)))

(defn- replay-changes! [lmdb index domain quantization metadata]
  (doseq [revision (pending-revisions metadata)]
    (let [changes (i/get-value lmdb c/vec-index-dbi
                               (change-key domain revision) :data :data)]
      (when-not changes
        (raise "Missing vector index changes"
               {:domain domain :revision revision}))
      (doseq [[id arr] changes]
        (if arr
          (add index quantization id arr)
          (remove-id index id))))))

(defn- clear-domain!
  [lmdb ^String domain vecs-dbi vecs]
  (when-let [meta-val (i/get-value lmdb c/vec-meta-dbi domain :string :data)]
    (let [chunk-count (long (or (:chunk-count meta-val) 0))
          txs         (java.util.ArrayList.)]
      ;; Publish the empty reference table and graph in the same commit.
      (doseq [[_ ref] vecs]
        (.add txs (l/kv-tx :del vecs-dbi ref :data)))
      (discard-changes! txs domain meta-val)
      (dotimes [i chunk-count]
        (.add txs (l/kv-tx :del c/vec-index-dbi [domain i] :data)))
      (.add txs (l/kv-tx :del c/vec-meta-dbi domain :string))
      (i/transact-kv lmdb txs))))

(defn- checkpoint-stats-success!
  [checkpoint-stats total-bytes duration-ms completed-ms]
  (when (some? checkpoint-stats)
    (swap! checkpoint-stats
           (fn [m]
             (let [m (or m {})]
               (-> m
                   (update :vec-checkpoint-count (fnil inc 0))
                   (update :vec-checkpoint-duration-ms
                           (fnil + 0)
                           (nonneg-long duration-ms))
                   (assoc :vec-checkpoint-bytes (nonneg-long total-bytes)
                          :last-checkpoint-ms (nonneg-long completed-ms))))))))

(defn- checkpoint-stats-failure!
  [checkpoint-stats]
  (when (some? checkpoint-stats)
    (swap! checkpoint-stats update :vec-checkpoint-failure-count (fnil inc 0))))

(defn- checkpoint-last-checkpoint-ms
  [meta checkpoint-stats]
  (or (maybe-long (:last-checkpoint-ms meta))
      (some-> checkpoint-stats deref :last-checkpoint-ms maybe-long)))

(defn- auto-checkpoint?
  [lmdb domain checkpoint-stats]
  (if-not (txn-log-enabled? lmdb)
    true
    (let [meta               (meta-map (i/get-value lmdb c/vec-meta-dbi domain
                                                    :string :data))
          now-ms             (System/currentTimeMillis)
          snapshot-lsn       (current-snapshot-lsn meta)
          applied-lsn        (txn-log-applied-lsn lmdb)
          max-lsn-delta      (vec-checkpoint-max-lsn-delta lmdb)
          interval-ms        (vec-checkpoint-interval-ms lmdb)
          lag-lsn            (when (some? applied-lsn)
                               (if (some? snapshot-lsn)
                                 (nonneg-long (- ^long applied-lsn
                                                 ^long snapshot-lsn))
                                 (nonneg-long (inc ^long applied-lsn))))
          lag-trigger?       (and (some? lag-lsn)
                                  (>= ^long lag-lsn ^long max-lsn-delta))
          last-checkpoint-ms (checkpoint-last-checkpoint-ms
                               meta checkpoint-stats)
          interval-trigger?  (or (nil? last-checkpoint-ms)
                                 (>= (- now-ms ^long last-checkpoint-ms)
                                     ^long interval-ms))]
      (or (nil? snapshot-lsn)
          lag-trigger?
          interval-trigger?))))

(defn- accept-all?
  [_]
  true)

(def default-search-opts {:display    :refs
                          :top        10
                          :vec-filter accept-all?})

(defn- search-refs
  [^SpillableMap vecs ^longs keys ^floats dists]
  (let [n   (alength keys)
        res (ArrayList. n)]
    (dotimes [j n]
      (when-let [ref (.get vecs (aget keys j))]
        (.add res (if dists [ref (aget dists j)] ref))))
    res))

(defn- filter-refs [^ArrayList results display vec-filter]
  (when-not (identical? vec-filter accept-all?)
    (.removeIf results
      (reify java.util.function.Predicate
        (test [_ item]
          (not (vec-filter (if (= display :refs) item (first item))))))))
  results)

(defn- legacy-giant-ref
  [vec-ref]
  (when (and (vector? vec-ref)
             (identical? :g (first vec-ref))
             (< 3 (count vec-ref)))
    [:g (second vec-ref)]))

(defn- stored-vec-entry
  [lmdb vecs-dbi vec-ref]
  (let [ids (vec (i/get-list lmdb vecs-dbi vec-ref :data :id))]
    (if (seq ids)
      [vec-ref ids]
      (if-let [legacy-ref (legacy-giant-ref vec-ref)]
        (let [legacy-ids (vec (i/get-list lmdb vecs-dbi legacy-ref :data :id))]
          (if (seq legacy-ids)
            [legacy-ref legacy-ids]
            [vec-ref ids]))
        [vec-ref ids]))))

(defn vec-save-key
  "Stable async work key for a vector save without retaining its filename."
  [fname]
  (->> fname hash (str "vec-save-") keyword))

(defn reset-vec-save-cache!
  "Compatibility helper. Vector-save work keys are no longer cached."
  []
  nil)

(def ^:dynamic *submit-async-vec-save*
  (fn [work]
    (a/exec (a/get-executor) work)))

(defn submit-async-vec-save!
  [work]
  (*submit-async-vec-save* work))

(deftype AsyncVecSave [lmdb-lock vec-index lmdb ^String domain checkpoint-stats
                       fname ^ReentrantReadWriteLock vec-lock]
  IAsyncWork
  (work-key [_] (vec-save-key fname))
  (do-work [_]
    ;; Keep lock order as LMDB -> vector-lock to avoid deadlocks with
    ;; datalog tx path that already holds LMDB write lock while adding vectors.
    (locking lmdb-lock
      (let [rlock (.readLock vec-lock)]
        (when (.tryLock rlock)
          (try
            (when (and (nil? @lmdb-lock)
                       (not (i/vec-closed? vec-index))
                       (auto-checkpoint? lmdb domain checkpoint-stats))
              (i/persist-vecs vec-index))
            (catch Throwable _)
            (finally
              (.unlock rlock)))))))
  (combine [_] first)
  (callback [_] nil))

(defn- check-current-reader! [lmdb domain]
  ;; An inherited KV cursor may even predate a checkpoint of the same
  ;; graph revision. Reusing its metadata would lose the new replay floor.
  (when-not (or (l/writing? lmdb) (snapshot/reader-current? lmdb))
    (raise "Cannot modify a vector index from a stale snapshot"
           {:domain domain :error :vector/stale-snapshot})))

(declare new-vector-index index-options restore-graph! read-graph write-changes!
         undo-changes! schedule-checkpoint! close-index! check-options!
         check-readable!)

(defn- with-graph-read
  ([vi lmdb sync? lock f]
   (with-graph-read vi lmdb sync? lock f identity))
  ([vi lmdb sync? ^ReentrantReadWriteLock lock f finish]
   (check-readable! vi)
   (snapshot/with-index-reader lmdb sync?
     (fn []
       (let [rlock (.readLock lock)]
         (.lock rlock)
         ;; User filters may wait for a writer or issue another search.
         (finish (try (f) (finally (.unlock rlock)))))))))

(deftype VectorIndex [lmdb
                      closed?
                      ^AtomicLong handles
                      ^long loaded-at
                      closed-at
                      ^DTLV$usearch_index_t index
                      ^String fname
                      ^String domain
                      ^long dimensions
                      ^clojure.lang.Keyword metric-type
                      ^clojure.lang.Keyword quantization
                      ^long connectivity
                      ^long expansion-add
                      ^long expansion-search
                      ^String vecs-dbi
                      ^SpillableMap vecs     ; vec-id -> vec-ref
                      ^AtomicLong max-vec
                      ^Map search-opts
                      checkpoint-stats
                      sync?
                      ^AtomicLong revision
                      ^ReentrantReadWriteLock vec-lock]
  l/ITransactionState
  (restore-transaction-state! [this db]
    (restore-graph! this db))

  IVectorIndex
  (add-vec [this vec-ref vec-data]
    (l/assert-writable! lmdb)
    (let [vec-arr (vec->arr dimensions quantization vec-data)
          wlock   (.writeLock vec-lock)
          vec-id  (volatile! nil)]
      (observe-mutation! :before-vector-lock this)
      (.lock wlock)
      (try
        (observe-mutation! :vector-locked this)
        (when (.vec-closed? this)
          (raise "Vector index is closed." {:domain domain}))
        (let [id (.incrementAndGet max-vec)]
          (vreset! vec-id id)
          (when (write-changes!
                  this [(l/kv-tx :put vecs-dbi vec-ref id :data :id)]
                  [[id vec-arr]])
            (try
              (maybe-run-txn-log-vector-apply-failpoint!
               lmdb :add-vec
               {:domain domain :vec-ref vec-ref :vec-id id})
              (add index quantization id vec-arr)
              (.put vecs id vec-ref)
              (catch Throwable e
                (if (txn-log-enabled? lmdb)
                  (wal-vector-apply-failed!
                   lmdb :add-vec
                   {:domain domain
                    :vec-ref vec-ref
                    :vec-id id}
                   e)
                  (do
                    (try
                      (undo-changes! this
                        [(l/kv-tx :del-list vecs-dbi vec-ref [id] :data :id)])
                      (catch Throwable rollback-e
                        (throw (ex-info "Fail to rollback vector ref mapping"
                                        {:vec-ref vec-ref :vec-id id}
                                        rollback-e))))
                    (throw (ex-info "Fail to add vector after LMDB apply"
                                    {:vec-ref vec-ref :vec-id id}
                                    e))))))))
        (finally
          (.unlock wlock)))
      (schedule-checkpoint! this)
      @vec-id))

  (get-vec [this vec-ref]
    (with-graph-read this lmdb sync? vec-lock
      (fn []
        (let [ids   (i/get-list lmdb vecs-dbi vec-ref :data :id)
              graph (or (first (read-graph this)) index)]
          (mapv #(get-vec* graph % quantization dimensions) ids)))))

  (remove-vec [this vec-ref]
    (l/assert-writable! lmdb)
    (let [wlock    (.writeLock vec-lock)
          removed? (volatile! false)]
      (observe-mutation! :before-vector-lock this)
      (.lock wlock)
      (try
        (observe-mutation! :vector-locked this)
        (when (.vec-closed? this)
          (raise "Vector index is closed." {:domain domain}))
        (let [[stored-ref ids] (stored-vec-entry lmdb vecs-dbi vec-ref)]
          (vreset! removed? (boolean (seq ids)))
          (when (and @removed?
                     (write-changes! this [(l/kv-tx :del vecs-dbi stored-ref)]
                                     (mapv #(vector % nil) ids)))
            (try
              (maybe-run-txn-log-vector-apply-failpoint!
               lmdb :remove-vec
               {:domain domain :vec-ref stored-ref :ids ids})
              (doseq [^long id ids]
                (remove-id index id))
              (doseq [^long id ids]
                (.remove vecs id))
              (catch Throwable e
                (if (txn-log-enabled? lmdb)
                  (wal-vector-apply-failed!
                   lmdb :remove-vec
                   {:domain domain
                    :vec-ref stored-ref
                    :ids ids}
                   e)
                  (do
                    (when (seq ids)
                      (try
                        (undo-changes! this
                          [(l/kv-tx :put-list vecs-dbi stored-ref ids
                                    :data :id)])
                        (catch Throwable rollback-e
                          (throw (ex-info "Fail to rollback vector ref mapping"
                                          {:vec-ref stored-ref :ids ids}
                                          rollback-e)))))
                    (throw (ex-info "Fail to remove vector after LMDB apply"
                                    {:vec-ref stored-ref :ids ids}
                                    e))))))))
        (finally
          (.unlock wlock)))
      (when @removed?
        (schedule-checkpoint! this))
      nil))

  (persist-vecs [this]
    (l/assert-writable! lmdb)
    (let [lock (.readLock vec-lock)]
      (.lock lock)
      (try
        (when-not (.vec-closed? this)
          (check-current-reader! lmdb domain)
          ;; A transferred writer can see its own uncommitted metadata.
          ;; Check the graph against the committed handle before saving.
          (when (or (l/writing? lmdb)
                    (not= (.get revision)
                          (graph-revision
                            (i/get-value lmdb c/vec-meta-dbi domain
                                         :string :data))))
            (raise "Cannot checkpoint an uncommitted vector index"
                   {:domain domain :error :vector/uncommitted}))
          (let [started-ms (System/currentTimeMillis)
                opts       (index-options this)
                result     (checkpoint-to-lmdb lmdb index domain opts)
                completed  (System/currentTimeMillis)]
            (checkpoint-stats-success!
              checkpoint-stats (:total-bytes result)
              (nonneg-long (- completed started-ms)) completed)))
        (catch Throwable e
          (checkpoint-stats-failure! checkpoint-stats)
          (throw e))
        (finally (.unlock lock)))))

  (close-vecs [this] (close-index! this false))

  (vec-closed? [_]
    (or (some? @closed-at)
        (boolean (and closed?
                      @closed?))))

  (clear-vecs [this] (close-index! this true))

  (vecs-info [this]
    (with-graph-read this lmdb sync? vec-lock
      (fn []
        (let [graph                  (or (first (read-graph this)) index)
              ^VecIdx$IndexInfo info (VecIdx/info graph)
              meta-val               (i/get-value lmdb c/vec-meta-dbi domain
                                                  :string :data)]
          {:size             (.getSize info)
           :memory           (.getMemory info)
           :capacity         (.getCapacity info)
           :hardware         (.getHardware info)
           :filename         fname
           :domain           domain
           :dimensions       dimensions
           :metric-type      metric-type
           :quantization     quantization
           :connectivity     connectivity
           :expansion-add    expansion-add
           :expansion-search expansion-search
           :checkpoint
           (checkpoint-state lmdb meta-val checkpoint-stats)}))))

  (vec-indexed? [this vec-ref]
    (check-readable! this)
    (i/get-value lmdb vecs-dbi vec-ref))

  (search-vec [this query-vec]
    (.search-vec this query-vec {}))
  (search-vec [this query-vec {:keys [display top vec-filter]
                               :or   {display    (:display search-opts)
                                      top        (:top search-opts)
                                      vec-filter (:vec-filter search-opts)}}]
    (with-graph-read this lmdb sync? vec-lock
      (fn []
        (let [[graph refs]             (read-graph this)
              refs                     (or refs vecs)
              query                    (vec->arr dimensions quantization
                                                 query-vec)
              ^VecIdx$SearchResult res (search (or graph index) query
                                               quantization (int top))
              ^longs keys              (.getKeys res)]
          (search-refs refs keys (case display
                                   :refs nil
                                   :refs+dists (.getDists res)))))
      #(filter-refs % display vec-filter)))

  IAdmin
  (re-index [this opts]
    (l/assert-writable! lmdb)
    (when (.vec-closed? this)
      (raise "Vector index is closed." {:domain domain}))
    (try
      (let [dfname (str fname ".dump")
            dos    (DataOutputStream. (FileOutputStream. ^String dfname))]
        (nippy/freeze-to-out!
          dos (for [[vec-id vec-ref] vecs]
                [vec-ref (get-vec* index vec-id quantization dimensions)]))
        (.flush dos)
        (.close dos)
        (.clear-vecs this)
        (let [new (new-vector-index lmdb opts)
              dis (DataInputStream. (FileInputStream. ^String dfname))]
          (doseq [[vec-ref vec-data] (nippy/thaw-from-in! dis)]
            (i/add-vec new vec-ref vec-data))
          (.close dis)
          (u/delete-files dfname)
          new))
      (catch Exception e
        (raise "Unable to re-index vectors. " e {:dir (i/env-dir lmdb)})))))

(defn- check-readable! [^VectorIndex vi]
  ;; Only snapshots predating a domain close can still use its old rows.
  (when (i/vec-closed? vi)
    (let [revision (snapshot/revision (.-lmdb vi))
          closed   @(.-closed-at vi)
          local    (.-closed? vi)]
      (when-not (and (.-sync? vi)
                     (not (some-> local deref))
                     revision
                     closed
                     (< (long revision) (long closed)))
        (raise "Vector index is closed." {:domain (.-domain vi)})))))

(defn- close-index! [^VectorIndex vi clear?]
  (let [lmdb                (.-lmdb vi)
        lock                (.writeLock ^ReentrantReadWriteLock (.-vec-lock vi))
        ^AtomicLong handles (.-handles vi)
        closed?             (.-closed? vi)
        fname               (.-fname vi)]
    (l/assert-writable! lmdb)
    (.lock lock)
    (try
      (locking (l/write-txn lmdb)
        (when-not (i/vec-closed? vi)
          ;; The registry owns one reference. Environment shutdown and
          ;; clear close the entire domain, even with other handles open.
          (if (and closed?
                   (not clear?)
                   (> (.get handles) 2))
            (do (vreset! closed? true)
                (.decrementAndGet handles))
            (do
              (i/persist-vecs vi)
              (when clear?
                (clear-domain! lmdb (.-domain vi) (.-vecs-dbi vi)
                               (.-vecs vi)))
              (vreset! (.-closed-at vi) (snapshot/committed-revision lmdb))
              (swap! l/vector-indices dissoc fname)
              (VecIdx/free (.-index vi))
              (.empty ^SpillableMap (.-vecs vi))
              (when (and clear?
                         (u/file-exists fname))
                (u/delete-files fname))))))
      (finally (.unlock lock)))
    nil))

(defn- schedule-checkpoint! [^VectorIndex vi]
  ;; A transaction handle expires on commit. Run the asynchronous save
  ;; through the registered handle for this same graph.
  (when-let [^VectorIndex owner (get @l/vector-indices (.-fname vi))]
    (when (identical? (.-index owner) (.-index vi))
      (let [lmdb (.-lmdb owner)]
        (submit-async-vec-save!
          (AsyncVecSave. (l/write-txn lmdb) owner lmdb (.-domain owner)
                         (.-checkpoint-stats owner) (.-fname owner)
                         (.-vec-lock owner)))))))

(defn- index-options [^VectorIndex vi]
  {:domain           (.-domain vi)
   :dimensions       (.-dimensions vi)
   :metric-type      (.-metric-type vi)
   :quantization     (.-quantization vi)
   :connectivity     (.-connectivity vi)
   :expansion-add    (.-expansion-add vi)
   :expansion-search (.-expansion-search vi)})

(defn- write-changes!
  "Store the changes and the reference mappings in the same transaction.
  Return true when the caller still needs to update the native graph."
  [^VectorIndex vi rows changes]
  (let [lmdb     (.-lmdb vi)
        domain   (.-domain vi)
        old      (i/get-value lmdb c/vec-meta-dbi domain :string :data)
        revision (inc (graph-revision old))
        lsn      (txn-log-next-lsn lmdb)
        ;; A backup can reopen a domain before its first checkpoint.
        metadata (cond-> (assoc old :vec-revision revision)
                   (not (:index-opts old))
                   (assoc :index-opts (index-options vi))
                   lsn (replay-floor-meta lsn))
        txs      (ArrayList. ^java.util.Collection rows)]
    (check-current-reader! lmdb domain)
    (when-not (== (graph-revision old) (.get ^AtomicLong (.-revision vi)))
      (raise "Cannot modify a vector index from a stale snapshot"
             {:domain domain :error :vector/stale-snapshot}))
    (when (l/writing? lmdb)
      (l/enlist-transaction-state! @(l/write-txn lmdb) (.-vec-lock vi) vi))
    (.add txs (l/kv-tx :put c/vec-index-dbi (change-key domain revision)
                       changes :data :data))
    (.add txs (l/kv-tx :put c/vec-meta-dbi domain metadata :string :data))
    (i/transact-kv lmdb txs)
    ;; Map growth can replay these very rows and restore the graph before
    ;; transact-kv returns. Applying them again would duplicate native IDs.
    (not (== revision (.getAndSet ^AtomicLong (.-revision vi) revision)))))

(defn- undo-changes!
  "Compensate a non-WAL native apply failure along with its mapping rows."
  [^VectorIndex vi rows]
  (let [lmdb     (.-lmdb vi)
        domain   (.-domain vi)
        revision (.get ^AtomicLong (.-revision vi))
        metadata (i/get-value lmdb c/vec-meta-dbi domain :string :data)
        txs      (ArrayList. ^java.util.Collection rows)]
    (.add txs (l/kv-tx :del c/vec-index-dbi (change-key domain revision)
                       :data))
    (.add txs (l/kv-tx :put c/vec-meta-dbi domain
                       (assoc metadata :vec-revision (dec revision))
                       :string :data))
    (i/transact-kv lmdb txs)
    (.decrementAndGet ^AtomicLong (.-revision vi))))

(defn- empty-graph [^VectorIndex vi]
  (create-index (.-dimensions vi) (.-metric-type vi) (.-quantization vi)
                (.-connectivity vi) (.-expansion-add vi)
                (.-expansion-search vi)))

(defn- restore-graph!
  "Rebuild shared state after rollback or replay of a resized writer."
  [^VectorIndex vi db]
  (let [lock (.writeLock ^ReentrantReadWriteLock (.-vec-lock vi))]
    (.lock lock)
    (try
      (let [domain   (.-domain vi)
            index    (.-index vi)
            metadata (i/get-value db c/vec-meta-dbi domain :string :data)
            vecs     (.-vecs vi)]
        (when-not (load-checkpoint! db index domain metadata)
          ;; Transfer views share this native handle. Reset it in place.
          (let [empty (empty-graph vi)]
            (try
              (let [size (VecIdx/serializedLength empty)]
                (with-open [buffer (BytePointer. size)]
                  (VecIdx/saveBuffer empty buffer size)
                  (VecIdx/loadBuffer index buffer size)))
              (finally (VecIdx/free empty)))))
        (replay-changes! db index domain (.-quantization vi) metadata)
        (.empty ^SpillableMap vecs)
        (init-vecs db (.-vecs-dbi vi) vecs)
        (.set ^AtomicLong (.-revision vi) (graph-revision metadata)))
      (finally (.unlock lock)))))

(defn- read-graph
  "Called under the graph read lock. An inherited reader may already
  predate the live graph when the public read transaction begins."
  [^VectorIndex vi]
  (let [lmdb    (.-lmdb vi)
        closed? (i/vec-closed? vi)
        scope   (and (.-sync? vi)
                     (l/read-context lmdb))]
    (when closed? (check-readable! vi))
    (when scope
      (let [domain   (.-domain vi)
            metadata (i/get-value lmdb c/vec-meta-dbi domain :string :data)]
        ;; Clearing and recreating a domain can reuse revision numbers.
        (when (or closed?
                  (and (not (l/writing? lmdb))
                       (< (long (snapshot/revision lmdb)) (.-loaded-at vi)))
                  (not= (.get ^AtomicLong (.-revision vi))
                        (graph-revision metadata)))
          (l/read-index scope (.-vec-lock vi)
            (fn []
              (check-options! (index-options vi) (:index-opts metadata))
              (let [graph (empty-graph vi)]
                (try
                  (load-checkpoint! lmdb graph domain metadata)
                  (replay-changes! lmdb graph domain
                                   (.-quantization vi) metadata)
                  [graph (second (init-vecs lmdb (.-vecs-dbi vi)))]
                  (catch Throwable t
                    (VecIdx/free graph)
                    (throw t)))))
            (fn [[graph refs]]
              (VecIdx/free graph)
              (.empty ^SpillableMap refs))))))))

(defn- rollback-add-vecs!
  [vi raw-index ^SpillableMap vecs vecs-dbi ^objects refs ^longs ids
   applied n domain]
  (let [applied        (long applied)
        n              (long n)
        rollback-error (volatile! nil)
        rollback       (ArrayList. (int n))]
    (dotimes [idx n]
      (.add rollback
            (l/kv-tx :del-list vecs-dbi (aget refs idx)
                     [(aget ids idx)] :data :id)))
    (try
      (undo-changes! vi rollback)
      (catch Throwable e
        (vreset! rollback-error e)))
    (dotimes [idx applied]
      (let [id (aget ids idx)]
        (try
          (remove-id raw-index id)
          (catch Throwable e
            (when-not @rollback-error
              (vreset! rollback-error e)))
          (finally
            (.remove vecs id)))))
    (when-let [e @rollback-error]
      (throw (ex-info "Fail to rollback vector batch"
                      {:domain domain :count n :applied applied}
                      e)))))

(def ^:private max-add-batch-size 4096)

(defn add-vecs
  "Add a batch of `[vec-ref vec-data]` pairs to a local vector index."
  [index entries]
  (if-not (instance? VectorIndex index)
    (doseq [[vec-ref vec-data] entries]
      (i/add-vec index vec-ref vec-data))
    (let [^VectorIndex index index
          ^List entries      (if (instance? List entries)
                               entries
                               (vec entries))
          n                  (.size entries)
          batch-size         (long max-add-batch-size)]
      (cond
        (zero? n) nil

        (= 1 n)
        (let [entry (.get entries 0)]
          (i/add-vec index (nth entry 0) (nth entry 1)))

        (> n batch-size)
        (loop [start (long 0)]
          (when (< start (long n))
            (let [end (Math/min (long n) (+ start batch-size))]
              (add-vecs index (.subList entries (int start) (int end)))
              (recur end))))

        :else
        (let [dimensions   (.-dimensions index)
              quantization (.-quantization index)
              refs         (object-array n)
              arrays       (object-array n)]
          ;; Validate and convert every value before changing either index.
          (dotimes [idx n]
            (let [entry (.get entries idx)]
              (aset refs idx (nth entry 0))
              (aset arrays idx
                    (vec->arr dimensions quantization (nth entry 1)))))
          (let [lmdb      (.-lmdb index)
                raw-index (.-index index)
                vecs-dbi  (.-vecs-dbi index)
                vecs      (.-vecs index)
                max-vec   (.-max-vec index)
                domain    (.-domain index)
                ^ReentrantReadWriteLock vec-lock
                (.-vec-lock index)
                wlock     (.writeLock vec-lock)
                ids       (long-array n)
                txs       (ArrayList. (unchecked-inc-int n))]
            (.lock wlock)
            (try
              (when (i/vec-closed? index)
                (raise "Vector index is closed." {:domain domain}))
              (l/assert-writable! lmdb)
              (dotimes [idx n]
                (let [id (.incrementAndGet ^AtomicLong max-vec)]
                  (aset-long ids idx id)
                  (.add txs (l/kv-tx :put vecs-dbi (aget refs idx) id
                                     :data :id))))
              (when (write-changes! index txs
                      (mapv #(vector (aget ids %) (aget arrays %)) (range n)))
                (let [applied (long-array 1)]
                  (try
                    (dotimes [idx n]
                      (let [vec-ref (aget refs idx)
                            id      (aget ids idx)]
                        (maybe-run-txn-log-vector-apply-failpoint!
                         lmdb :add-vec
                         {:domain domain :vec-ref vec-ref :vec-id id})
                        (add raw-index quantization id (aget arrays idx))
                        (.put ^SpillableMap vecs id vec-ref)
                        (aset-long applied 0 (unchecked-inc-int idx))))
                    (catch Throwable e
                      (if (txn-log-enabled? lmdb)
                        (let [idx     (min (aget applied 0) (dec n))
                              vec-ref (aget refs idx)
                              id      (aget ids idx)]
                          (wal-vector-apply-failed!
                           lmdb :add-vec
                           {:domain domain :vec-ref vec-ref :vec-id id}
                           e))
                        (do
                          (rollback-add-vecs!
                           index raw-index vecs vecs-dbi refs ids
                           (aget applied 0) n domain)
                          (throw
                           (ex-info "Fail to add vector batch after LMDB apply"
                                    {:domain domain :count n
                                     :applied (aget applied 0)}
                                    e))))))))
              (finally
                (.unlock wlock)))
            (schedule-checkpoint! index)
            nil))))))

(def default-opts {:metric-type      c/default-metric-type
                   :quantization     c/default-quantization
                   :connectivity     c/default-connectivity
                   :expansion-add    c/default-expansion-add
                   :expansion-search c/default-expansion-search
                   :search-opts      default-search-opts})

(defn- domain-view
  [^VectorIndex old lmdb closed? search-opts sync?]
  (->VectorIndex lmdb closed? (.-handles old) (.-loaded-at old)
                 (.-closed-at old)
                 (.-index old) (.-fname old) (.-domain old)
                 (.-dimensions old) (.-metric-type old) (.-quantization old)
                 (.-connectivity old) (.-expansion-add old)
                 (.-expansion-search old) (.-vecs-dbi old)
                 (.-vecs old) (.-max-vec old) search-opts
                 (.-checkpoint-stats old) sync?
                 (.-revision old) (.-vec-lock old)))

(defn transfer [^VectorIndex old lmdb]
  (domain-view old lmdb (.-closed? old) (.-search-opts old) (.-sync? old)))

(defn- check-options! [opts stored]
  (doseq [[k v] stored]
    (when (and (contains? opts k)
               (not= (get opts k) v))
      (raise "Incompatible vector index option"
             {:option k :requested (get opts k) :stored v}))))

(defn- load-index
  [lmdb opts vecs-dbi fname create?]
  (let [domain   (:domain opts)
        metadata (i/get-value lmdb c/vec-meta-dbi domain :string :data)
        stored   (:index-opts metadata)
        _        (check-options! opts stored)
        {:keys [dimensions metric-type quantization connectivity
                expansion-add expansion-search search-opts]}
        (merge default-opts stored opts)
        index    (create-index dimensions metric-type quantization
                               connectivity expansion-add expansion-search)]
    (try
      (when (and (not (load-checkpoint! lmdb index domain metadata))
                 create?
                 (u/file-exists fname))
        (VecIdx/load index fname)
        (checkpoint-to-lmdb lmdb index domain)
        (u/delete-files fname))
      (replay-changes! lmdb index domain quantization metadata)
      (let [[max-id vecs] (init-vecs lmdb vecs-dbi)
            stats         (atom {:vec-checkpoint-count 0
                                 :vec-checkpoint-duration-ms 0
                                 :vec-checkpoint-bytes
                                 (nonneg-long (or (:total-bytes metadata) 0))
                                 :vec-checkpoint-failure-count 0})]
        (->VectorIndex (kv/environment-view lmdb) nil (AtomicLong. 1)
                       (snapshot/committed-revision lmdb) (volatile! nil)
                       index fname domain
                       dimensions metric-type quantization connectivity
                       expansion-add expansion-search vecs-dbi vecs
                       (AtomicLong. max-id) search-opts stats
                       (si/sync-indexing? opts)
                       (AtomicLong. (graph-revision metadata))
                       (ReentrantReadWriteLock.)))
      (catch Throwable t
        (VecIdx/free index)
        (throw t)))))

(defn- load-domain
  [lmdb opts fname create?]
  (let [domain   (:domain opts)
        vecs-dbi (str domain "/" c/vec-refs)
        dbis     [vecs-dbi c/vec-index-dbi c/vec-meta-dbi]
        existing (set (i/list-dbis lmdb))]
    (when (or create?
              (and (every? existing dbis)
                   (or (not (u/file-exists fname))
                       (some? (i/get-value lmdb c/vec-meta-dbi domain
                                           :string :data)))))
      (doseq [dbi dbis]
        (cond
          (existing dbi) (i/get-dbi lmdb dbi false)
          (= vecs-dbi dbi) (open-dbi lmdb dbi)
          :else (i/open-dbi lmdb dbi)))
      ;; A legacy file needs a checkpoint on the writer's own thread.
      (when (and create?
                 (u/file-exists fname))
        (l/assert-writable! lmdb)
        (check-current-reader! lmdb domain))
      (let [index (snapshot/initialize-live-index
                    lmdb #(load-index lmdb opts vecs-dbi fname create?))]
        (swap! l/vector-indices assoc fname index)
        index))))

(defn new-vector-index*
  ([lmdb opts] (new-vector-index* lmdb opts true))
  ([lmdb opts create?]
   (assert (:dimensions opts) ":dimensions is required")
   (let [domain (str (get opts :domain c/default-domain))
         opts   (assoc opts :domain domain)
         fname  (index-fname lmdb domain)]
     ;; Serialize opening with checkpoint and close. Every handle for a
     ;; domain must use the same graph, revision and vector ID allocator.
     (locking (l/write-txn lmdb)
       (let [^VectorIndex old (get @l/vector-indices fname)]
         (when-let [^VectorIndex owner
                    (if (and old
                             (identical? (i/kv-info lmdb)
                                         (i/kv-info (.-lmdb old)))
                             (not (i/vec-closed? old)))
                      old
                      (load-domain lmdb opts fname create?))]
           (check-options! opts (index-options owner))
           (if create?
             (let [closed?     (when-not (l/writing? lmdb) (volatile! false))
                   search-opts (merge default-search-opts (:search-opts opts))
                   view        (domain-view owner lmdb closed? search-opts
                                            (si/sync-indexing? opts))]
               ;; A writer borrows the graph only until commit or abort.
               (when closed?
                 (.incrementAndGet ^AtomicLong (.-handles owner)))
               view)
             owner)))))))

(defn ^:no-doc open-vector-index
  "Borrow a live domain or open existing storage without creating DBIs or
  migrating a legacy file. Return nil when initialization requires a write."
  [lmdb opts]
  (new-vector-index* lmdb opts false))

(defn new-vector-index
  [lmdb opts]
  (if (inl/implements-protocol? i/IRemoteKV lmdb)
    (i/remote-new-vector-index lmdb opts)
    (new-vector-index* lmdb opts)))

(defn attr-domain [attr] (s/replace (u/keyword->string attr) "/" "_"))

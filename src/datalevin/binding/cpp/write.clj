;;
;; Copyright (c) Huahai Yang. All rights reserved.
;; The use and distribution terms for this software are covered by the
;; Eclipse Public License 2.0 (https://opensource.org/license/epl-2-0)
;; which can be found in the file LICENSE at the root of this distribution.
;; By using this software in any fashion, you are agreeing to be bound by
;; the terms of this license.
;; You must not remove this notice, or any other, from this software.
;;
(ns ^:no-doc datalevin.binding.cpp.write
  "Datom and KV write path for the native LMDB binding."
  (:require
   [datalevin.binding.cpp.buffer]
   [datalevin.binding.cpp.cardinality :as card]
   [datalevin.bits :as b]
   [datalevin.constants :as c]
   [datalevin.kv.encoding :as encoding]
   [datalevin.lmdb :as l]
   [datalevin.tx-group.phase :as phase]
   [datalevin.txlog.codec :as tcodec]
   [datalevin.util :refer [raise]]
   [datalevin.validate :as vld])
  (:import
   [datalevin.dtlvnative DTLV]
   [datalevin.cpp BufVal Cursor Dbi Txn Util]
   [datalevin.binding.cpp.buffer DBI IEncodedInput IMultipleBuffer IWriteCursor]
   [datalevin.kv.encoding CommitMetadata FrozenEAV WriteBatch StorageRows]
   [datalevin.lmdb DatomKVTxData KVTxData]
   [datalevin.utl BitOps ByteKeySort RowRegions]
   [java.nio ByteBuffer]
   [java.util Arrays Comparator HashMap Iterator List RandomAccess]
   [java.util.function Consumer]
   [org.eclipse.collections.impl.list.mutable FastList]))

(def ^:private ^:const ave-multiple-min-items 2)
(def ^:private ^:const ave-multiple-max-items 65536)

(def ^:private ^:const datom-run-min-items 256)

(defonce ^:private write-observer-reader* (atom nil))
(defonce ^:private write-flags-observer-reader* (atom nil))

(defn set-write-observer-readers!
  "Register thunks returning the current write observers. The observers are
  bound at the `datalevin.binding.cpp` level for compatibility."
  [write-fn flags-fn]
  (reset! write-observer-reader* write-fn)
  (reset! write-flags-observer-reader* flags-fn))

(defn- write-observer
  []
  (when-let [f @write-observer-reader*]
    (f)))

(defn- write-flags-observer
  []
  (when-let [f @write-flags-observer-reader*]
    (f)))

(defn- put-tx
  [^DBI dbi txn ^KVTxData tx]
  (case (.-op tx)
    :clear    (do (Util/checkRc (DTLV/mdb_drop (.get ^Txn txn)
                                               (.get ^Dbi (.-db dbi)) 0))
                  (when (= c/ave (.dbi-name dbi))
                    (card/clear-counts! (.-lmdb dbi) txn)))
    :put      (do (.put-key dbi (.-k tx) (.-kt tx))
                  (when (= c/ave (.dbi-name dbi))
                    (card/before-add! dbi txn))
                  (.put-val dbi (.-v tx) (.-vt tx))
                  (if-let [f (.-flags tx)]
                    (.put dbi txn f)
                    (.put dbi txn)))
    :del      (do (.put-key dbi (.-k tx) (.-kt tx))
                  (if (= c/ave (.dbi-name dbi))
                    (card/delete! dbi txn true)
                    (.del dbi txn)))
    :put-list (let [vs (.-v tx)]
                (.put-key dbi (.-k tx) (.-kt tx))
                (when (and (= c/ave (.dbi-name dbi))
                           (seq vs))
                  (card/before-add! dbi txn))
                (doseq [v vs]
                  (.put-val dbi v (.-vt tx))
                  (.put dbi txn)))
    :del-list (let [vs         (.-v tx)
                    vt         (.-vt tx)
                    ^BufVal kp (.-kp dbi)]
                (.put-key dbi (.-k tx) (.-kt tx))
                (doseq [v vs]
                  (.put-val dbi v vt)
                  (if (= c/ave (.dbi-name dbi))
                    (card/delete! dbi txn false)
                    (do
                      (.del dbi txn false)
                      ;; A missing value may replace the native key pointer.
                      (.reset kp)))))))

(declare transact-datom-list*)

(defn- eav-kv-row?
  [tx]
  (and (instance? KVTxData tx)
       (let [^KVTxData tx tx]
         (and (= c/eav (.-dbi-name tx))
              (= :id (.-kt tx))
              (= :raw (.-vt tx))
              (nil? (.-flags tx))
              (case (.-op tx)
                :put (bytes? (.-v tx))
                :del-list (let [vs (.-v tx)]
                            (and (vector? vs)
                                 (= 1 (count vs))
                                 (bytes? (nth vs 0))))
                false)))))

(defn- eav-row?
  [tx]
  (or (instance? FrozenEAV tx) (eav-kv-row? tx)))

(defn- eav-row-run?
  [^List rows ^long start]
  (and (eav-row? (.get rows start))
       (eav-row? (.get rows (inc start)))
       (eav-row? (.get rows (+ start 2)))
       (eav-row? (.get rows (+ start 3)))))

(defn- eav-op-run?
  [^objects ops ^long start]
  (and (eav-kv-row? (aget ops (inc start)))
       (eav-kv-row? (aget ops (+ start 3)))
       (eav-kv-row? (aget ops (+ start 5)))
       (eav-kv-row? (aget ops (+ start 7)))
       ;; Prepared operations retain their resolved DBI, not just its name.
       (identical? (aget ops start) (aget ops (+ start 2)))
       (identical? (aget ops start) (aget ops (+ start 4)))
       (identical? (aget ops start) (aget ops (+ start 6)))))

(defn- delete-eav!
  "Keep space only for an adjacent put in the same physical EAV run."
  [^DBI eav txn ^bytes replacement]
  (if replacement
    (.delWithHint eav txn (alength replacement))
    (.del eav txn false))
  ;; A missing duplicate can overwrite the native key pointer.
  (.reset ^BufVal (.-kp eav)))

(defn- eav-replacement
  "Return the raw bytes of the next put at this entity, if any."
  [^long e tx]
  (cond
    (instance? FrozenEAV tx)
    (let [^FrozenEAV tx tx]
      (when (and (.-added? tx)
                 (== e (.-e tx)))
        (.-avg tx)))

    (eav-kv-row? tx)
    (let [^KVTxData tx tx]
      (when (and (= :put (.-op tx))
                 (== e (long (.-k tx))))
        (.-v tx)))))

(defn- put-eav-row!
  "Apply one validated EAV-only row, sharing a cursor for longer runs."
  [^DBI eav txn ^Cursor cur tx following]
  (let [compact? (instance? FrozenEAV tx)
        e        (if compact?
                   (.-e ^FrozenEAV tx)
                   (long (.-k ^KVTxData tx)))
        added?   (if compact?
                   (.-added? ^FrozenEAV tx)
                   (= :put (.-op ^KVTxData tx)))]
    (.putKeyId eav e)
    (if compact?
      (.put-val eav (.-avg ^FrozenEAV tx) :raw)
      (let [^KVTxData tx tx]
        (.put-val eav (if added? (.-v tx) (nth (.-v tx) 0)) :raw)))
    (if added?
      (if cur (.put cur (int 0)) (.put eav txn))
      (delete-eav! eav txn (eav-replacement e following)))))

(defn- put-eav-rows!
  "Apply a contiguous run of validated EAV-only rows with one write cursor.
  Preserve input order in row lists or interleaved prepared DBI/operation
  arrays."
  ([^List rows start ^DBI eav txn]
   (with-open [^Cursor cur (.writeCursor ^IWriteCursor eav txn)]
     (loop [i (long start)]
       (if (and (< i (.size rows))
                (eav-row? (.get rows i)))
         (do
           (put-eav-row! eav txn cur (.get rows i)
                         (when (< (inc i) (.size rows))
                           (.get rows (inc i))))
           (recur (unchecked-inc i)))
         i))))
  ([^objects ops start ^DBI eav txn n]
   (with-open [^Cursor cur (.writeCursor ^IWriteCursor eav txn)]
     (let [n (long n)]
       (loop [i (long start)]
         (if (and (< i n)
                  (identical? eav (aget ops i))
                  (eav-kv-row? (aget ops (inc i))))
           (do
             (put-eav-row! eav txn cur (aget ops (inc i))
                           (when (and (< (+ i 2) n)
                                      (identical? eav (aget ops (+ i 2))))
                             (aget ops (+ i 3))))
             (recur (+ i 2)))
           i))))))

(defn- apply-kv-run!
  "Consume a KV row or a contiguous run of owned EAV-only writes. These
  rows are barriers between indexed datom runs, including in scalar order."
  [^List rows i ^HashMap dbis txn validate? row]
  (let [i        (long i)
        tx       (if validate? (l/->kv-tx-data row) row)
        compact? (instance? FrozenEAV tx)
        name     (if compact? c/eav (.-dbi-name ^KVTxData tx))
        ^DBI dbi (or (.get dbis name) (raise name " is not open" {}))]
    (when validate?
      (vld/validate-kv-tx-data tx (.-validate-data? dbi)))
    (if (and (not validate?)
             (<= (+ i 4) (.size rows))
             (eav-row-run? rows i))
      (put-eav-rows! rows i dbi txn)
      (do
        (if (or compact? (and (not validate?) (eav-kv-row? tx)))
          (put-eav-row! dbi txn nil tx
                        (when (< (inc i) (.size rows))
                          (.get rows (inc i))))
          (put-tx dbi txn tx))
        (unchecked-inc i)))))

(defn- transact-kv-rows*
  "Apply the KV portion of a row list after any datom index passes. Only
  preparation-validated EAV runs batch; other rows keep ordinary KV semantics."
  [^List rows ^HashMap dbis txn validate?]
  (if (instance? RowRegions rows)
    ;; Grouped requests retain separate owned lists. Walk each region directly
    ;; instead of paying a binary search for every row in the combined view.
    (.forEachRegion ^RowRegions rows
                    (reify Consumer
                      (accept [_ region]
                        (transact-kv-rows* region dbis txn validate?))))
    (let [n (.size rows)]
      (loop [i 0]
        (when (< i n)
          (let [t (.get rows i)]
            (if (instance? DatomKVTxData t)
              (recur (unchecked-inc i))
              (recur (long (apply-kv-run! rows i dbis txn validate? t))))))))))

(defn apply-frozen-rows*
  "Apply validated KV and datom rows in an owned transaction.
  Reuse native operation semantics without generic row conversion or
  validation."
  [^List rows ^HashMap dbis ^Txn txn]
  (when rows
    ;; Collection classifies the rows too; a separate detection pass would
    ;; repeat that work for KV-only batches and batches with a late datom.
    (transact-datom-list* rows dbis txn false)))

(defn- put-captured-tx
  [^DBI dbi txn ^KVTxData tx ^WriteBatch batch]
  (case (.-op tx)
    :put
    (do
      (.put-key dbi (.-k tx) (.-kt tx))
      (when (= c/ave (.dbi-name dbi)) (card/before-add! dbi txn))
      (.put-val dbi (.-v tx) (.-vt tx))
      (let [row (encoding/capture batch tx
                                  (.encodedKeyInput ^IEncodedInput dbi)
                                  (.encodedValueInput ^IEncodedInput dbi))]
        (if-let [flags (.-flags tx)] (.put dbi txn flags) (.put dbi txn))
        row))
    :del
    (do
      (.put-key dbi (.-k tx) (.-kt tx))
      (let [row (encoding/capture
                  batch tx (.encodedKeyInput ^IEncodedInput dbi) nil)]
        (if (= c/ave (.dbi-name dbi))
          (card/delete! dbi txn true)
          (.del dbi txn))
        row))
    ;; List operations encode a collection in WAL and individual elements in
    ;; LMDB. Preserve that format and their existing per-element write behavior.
    (do (put-tx dbi txn tx) tx)))

(defn- transact-captured*
  [^WriteBatch batch ^HashMap dbis txn]
  (let [^List rows        (.-rows batch)
        ^FastList encoded (.-encoded batch)]
    (dotimes [index (.size rows)]
      (let [^KVTxData tx (.get rows index)
            name         (.-dbi-name tx)
            ^DBI dbi     (or (.get dbis name) (raise name " is not open" {}))]
        (vld/validate-kv-tx-data tx (.-validate-data? dbi))
        (.add encoded (put-captured-tx dbi txn tx batch))))))

(defn- encoded-metadata-key
  [key]
  (let [buffer (ByteBuffer/allocate c/+max-key-size+)]
    (b/put-buffer buffer key :keyword)
    (.flip buffer)
    (b/get-bytes buffer)))

(def ^:private payload-lsn-key (encoded-metadata-key c/wal-local-payload-lsn))
(def ^:private marker-a-key (encoded-metadata-key c/wal-marker-a))
(def ^:private marker-b-key (encoded-metadata-key c/wal-marker-b))

(defn- transact-commit-metadata*
  [^CommitMetadata metadata ^HashMap dbis txn]
  ;; Reuse the open DBI and its input buffers; kv-info is never compressed.
  ;; Resolve once from the handle cache so drop/reopen cannot leave a stale DBI.
  (let [^DBI dbi      (or (.get dbis c/kv-info)
                          (raise c/kv-info " is not open" {}))
        ^longs fields (.-fields metadata)
        revision      (aget fields 0)]
    (.put-key dbi payload-lsn-key :raw)
    (.put-val dbi (aget fields 6) :data)
    (.put dbi txn)
    (when (not (neg? revision))
      (let [^ByteBuffer slot (tcodec/write-commit-marker-slot!
                               (.-slot metadata) fields)]
        (.put-key dbi
                  (if (zero? (bit-and revision 1)) marker-a-key marker-b-key)
                  :raw)
        (.put-val dbi (.array slot) :bytes)
        (.put dbi txn)))))

(defn- datom-replacement
  "Pair only consecutive, unconditional rows in execution order."
  [^DatomKVTxData tx following]
  (when (and (not (.-no-overwrite? tx))
             (instance? DatomKVTxData following))
    (let [^DatomKVTxData following following]
      (when (and (.-added? following)
                 (not (.-no-overwrite? following))
                 (== (.-e tx) (.-e following)))
        (.-avg following)))))

(defn- put-ave-datom-tx
  [^DBI ave txn ^DatomKVTxData tx]
  (.put-key ave (.-avg tx) :raw)
  (when (.-added? tx) (card/before-add! ave txn))
  (.putValId ave (.-e tx))
  (if (.-added? tx)
    (.put ave txn)
    (card/delete! ave txn false)))

(defn- put-eav-datom-tx
  [^DBI eav txn ^DatomKVTxData tx following]
  (let [e   (.-e tx)
        avg (.-avg tx)]
    (.putKeyId eav e)
    (.put-val eav avg :raw)
    (if (.-added? tx)
      (.put eav txn)
      (delete-eav! eav txn (datom-replacement tx following)))))

(defn- put-datom-tx
  [ave eav txn tx following]
  (put-ave-datom-tx ave txn tx)
  (put-eav-datom-tx eav txn tx following))

(defn- put-eav-datom-append-tx
  [^DBI eav ^Cursor cur ^DatomKVTxData tx ^long flags]
  (let [e   (.-e tx)
        avg (.-avg tx)]
    (.putKeyId eav e)
    (.put-val eav avg :raw)
    (.put cur (int flags))))

(defn- last-id-key
  [^Cursor cur]
  (when (.seek cur DTLV/MDB_LAST)
    (long (b/read-buffer (.outBuf ^BufVal (.key cur)) :id))))

(defn- appendable-new-eav-batch?
  ^Boolean [^objects datoms ^long n ^Cursor cur ^Boolean add-only?]
  (and add-only?
       (pos? n)
       (let [first-e (.-e ^DatomKVTxData (aget datoms 0))
             last-e  (last-id-key cur)]
         (or (nil? last-e) (> first-e (long last-e))))))

(def ^:private datom-eav-comparator
  (reify Comparator
    (compare [_ x y]
      (let [^DatomKVTxData x x
            ^DatomKVTxData y y
            c                (Long/compare (.-e x) (.-e y))]
        (if (zero? c)
          (BitOps/compareBytes (.-avg x) (.-avg y))
          c)))))

(def ^:private datom-ave-comparator
  (reify Comparator
    (compare [_ x y]
      (let [^DatomKVTxData x x
            ^DatomKVTxData y y
            c                (BitOps/compareBytes (.-avg x) (.-avg y))]
        (if (zero? c)
          (Long/compare (.-e x) (.-e y))
          c)))))

(defn- ave-multiple-run-end
  ^long [^objects datoms ^long start ^long n]
  (let [^DatomKVTxData first-tx (aget datoms (int start))]
    (if (.-no-overwrite? first-tx)
      (unchecked-inc start)
      (let [^bytes avg (.-avg first-tx)]
        (loop [i (unchecked-inc start)]
          (if (< i n)
            (let [^DatomKVTxData tx (aget datoms (int i))]
              (if (and (not (.-no-overwrite? tx))
                       (zero? (BitOps/compareBytes avg (.-avg tx))))
                (recur (unchecked-inc i))
                i))
            i))))))

(defn- put-ave-multiple-chunk!
  [^Cursor cur ^objects datoms start item-count flags ^BufVal values]
  (let [start          (long start)
        item-count     (long item-count)
        flags          (long flags)
        end            (+ start item-count)
        ^ByteBuffer bf (.inBuf values)]
    (.clear bf)
    (loop [i start]
      (when (< i end)
        (.putLong bf (.-e ^DatomKVTxData (aget datoms (int i))))
        (recur (unchecked-inc i))))
    (.flip bf)
    (.reset values)
    (let [written (.putMultiple cur values (long c/+id-bytes+) item-count
                                (int flags))]
      (when-not (= item-count written)
        (raise "LMDB wrote only part of an AVE MDB_MULTIPLE batch"
               {:expected item-count :written written})))))

(defn- put-ave-multiple-run!
  [^Cursor cur ^objects datoms start end flags ^BufVal values
   observer flags-observer]
  (let [start (long start)
        end   (long end)
        flags (long flags)]
    (loop [i start]
      (when (< i end)
        (let [item-count (long
                           (min (long ave-multiple-max-items) (- end i)))]
          (put-ave-multiple-chunk! cur datoms i item-count flags values)
          (when observer (observer item-count))
          (when flags-observer (flags-observer item-count flags))
          (recur (+ i item-count)))))))

(defn- put-ave-added-datom!
  [^DBI ave ^Cursor cur ^DatomKVTxData tx flags]
  (let [flags (long flags)
        flags (if (.-no-overwrite? tx)
                (bit-or flags DTLV/MDB_NOOVERWRITE)
                flags)]
    (.putValId ave (.-e tx))
    (if (.-no-overwrite? tx)
      (when-not (.tryPut cur (int flags))
        (raise "Blind unique value already exists"
                   {:type l/blind-unique-collision-type}))
      (.put cur (int flags)))))

(defn- put-ave-added-segment!
  [^DBI ave ^Cursor cur ^objects datoms start end flags
   observer flags-observer]
  (let [start      (long start)
        end        (long end)
        item-count (- end start)
        flags      (long flags)]
    (when (pos? item-count)
      (if (>= item-count (long ave-multiple-min-items))
        (let [buffer-size    (* (long c/+id-bytes+)
                                (min (long ave-multiple-max-items) item-count))
              ^BufVal values (.multipleValBuffer
                               ^IMultipleBuffer ave buffer-size)]
          ;; AVE values are fixed-width entity IDs, so one sorted
          ;; (attribute, value) segment crosses JNI in one MDB_MULTIPLE call.
          (put-ave-multiple-run!
            cur datoms start end flags values observer flags-observer))
        (loop [i start]
          (when (< i end)
            (put-ave-added-datom!
              ave cur ^DatomKVTxData (aget datoms (int i)) flags)
            (recur (unchecked-inc i))))))))

(defn- prepare-ave-run!
  "Encode the shared key once. Reuse the duplicate boundary lookup for
  counting when the run is eligible for an append-only tail."
  [^DBI ave ^Cursor cur txn ^objects datoms start end all-new-entities?]
  (let [start             (long start)
        end               (long end)
        ^DatomKVTxData tx (aget datoms (int start))]
    (.put-key ave (.-avg tx) :raw)
    (if (or all-new-entities?
            (< (- end start) (long ave-multiple-min-items)))
      (do
        (card/before-add! ave txn)
        (if all-new-entities? start end))
      (if (.seek cur DTLV/MDB_SET)
        (do
          (card/record! ave txn 0)
          (when-not (.seek cur DTLV/MDB_LAST_DUP)
            (raise "Unable to read the last AVE duplicate" {}))
          (let [last-e (.getLong ^ByteBuffer (.outBuf ^BufVal (.val cur)))]
            (.reset ^BufVal (.key cur))
            (.reset ^BufVal (.val cur))
            (loop [i start]
              (if (and (< i end)
                       (<= (.-e ^DatomKVTxData (aget datoms (int i))) last-e))
                (recur (unchecked-inc i))
                i))))
        (do
          (card/record! ave txn 1)
          start)))))

(defn- put-ave-add-only-runs!
  [^DBI ave ^Cursor cur txn ^objects datoms n
   ^Boolean all-new-entities? observer flags-observer]
  (let [n (long n)]
    (loop [i 0]
      (when (< i n)
        (let [^DatomKVTxData tx (aget datoms (int i))]
          (if (.-no-overwrite? tx)
            ;; Unique keys were inserted before the EAV pass.
            (recur (unchecked-inc i))
            (let [end          (ave-multiple-run-end datoms i n)
                  append-start (prepare-ave-run! ave cur txn datoms i end
                                                 all-new-entities?)]
              (put-ave-added-segment!
                ave cur datoms i append-start (int 0) observer flags-observer)
              (put-ave-added-segment!
                ave cur datoms append-start end DTLV/MDB_APPENDDUP
                observer flags-observer)
              (recur end))))))))

(defn add-only-datom-batch?
  ^Boolean [^java.util.List txs]
  (if (instance? RowRegions txs)
    ;; Region lookup is logarithmic. Traverse its owned lists sequentially.
    (let [iterator (.iterator txs)]
      (loop [saw-datom? false]
        (if (.hasNext iterator)
          (let [tx (.next iterator)]
            (if (instance? DatomKVTxData tx)
              (if (.-added? ^DatomKVTxData tx)
                (recur true)
                false)
              (recur saw-datom?)))
          saw-datom?)))
    (loop [i          0
           saw-datom? false]
      (if (< i (.size txs))
        (let [tx (.get txs i)]
          (if (instance? DatomKVTxData tx)
            (if (.-added? ^DatomKVTxData tx)
              (recur (unchecked-inc i) true)
              false)
            (recur (unchecked-inc i) saw-datom?)))
        saw-datom?))))

(defn transact1*
  [txs ^DBI dbi txn kt vt]
  (let [validate? (.-validate-data? dbi)]
    (doseq [t txs]
      (let [tx (l/->kv-tx-data t kt vt)]
        (vld/validate-kv-tx-data tx validate?)
        (put-tx dbi txn tx)))))

(defn- transact-datom-seq*
  [xs ^HashMap dbis txn]
  (loop [xs  (seq xs)
         ave nil
         eav nil]
    (when xs
      (let [t (first xs)]
        (if (instance? DatomKVTxData t)
          (let [^DBI ave* (or ave (.get dbis c/ave)
                              (raise c/ave " is not open" {}))
                ^DBI eav* (or eav (.get dbis c/eav)
                              (raise c/eav " is not open" {}))]
            (put-datom-tx ave* eav* txn t nil)
            (recur (next xs) ave* eav*))
          (let [^KVTxData tx (l/->kv-tx-data t)
                dbi-name     (.-dbi-name tx)
                ^DBI dbi     (or (.get dbis dbi-name)
                                 (raise dbi-name " is not open" {}))
                validate?    (.-validate-data? dbi)]
            (vld/validate-kv-tx-data tx validate?)
            (put-tx dbi txn tx)
            (recur (next xs) ave eav)))))))

(defn- datom-txs
  "Collect datoms and classify the same prefix. Return nil when a retraction
  requires scalar input order; KV-only input never allocates a datom array."
  [^List txs stop-on-retract?]
  (let [n                  (.size txs)
        ;; Region iteration visits owned lists directly instead of performing
        ;; a binary search for each row in the combined view.
        ^Iterator iterator (.iterator txs)]
    (loop [j            0
           ^objects out nil
           all-added?   true]
      (if (.hasNext iterator)
        (let [tx (.next iterator)]
          (if (instance? DatomKVTxData tx)
            (let [added? (.-added? ^DatomKVTxData tx)]
              (when-not (and stop-on-retract?
                             (not added?))
                (let [^objects out (or out (object-array n))]
                  (aset out j tx)
                  (recur (unchecked-inc j) out (and all-added?
                                                    added?)))))
            (recur j out all-added?)))
        [out j (= j n) (and (pos? j)
                            all-added?)]))))

(defn- reserve-unique-datoms!
  "Insert unique AVE keys before touching other rows. On a collision remove
   only keys inserted by this attempt, leaving the enclosing writer usable."
  [^DBI ave txn ^objects datoms n]
  (with-open [^Cursor cur (.writeCursor ^IWriteCursor ave txn)]
    (let [n (long n)]
      (loop [i 0]
        (when (< i n)
          (let [^DatomKVTxData tx (aget datoms i)]
            (when (.-no-overwrite? tx)
              (try
                (.put-key ave (.-avg tx) :raw)
                (put-ave-added-datom! ave cur tx (int 0))
                (card/record! ave txn 1)
                (catch Exception e
                  (when (l/blind-unique-collision? e)
                    (dotimes [j i]
                      (let [^DatomKVTxData previous (aget datoms j)]
                        (when (.-no-overwrite? previous)
                          (.put-key ave (.-avg previous) :raw)
                          (.del ave txn))))
                    (throw (ex-info (ex-message e)
                                    (assoc (ex-data e)
                                           :unique-inserts-rolled-back? true)
                                    e)))
                  (throw e))))
            (recur (unchecked-inc i))))))))

(defn- sort-fused-ave-datoms!
  [^objects datoms ^long n]
  (if (< n 8192)
    (Arrays/parallelSort datoms 0 (int n) datom-ave-comparator)
    ;; EAV sorting has already ordered equal AVG keys by EID. Stable byte-key
    ;; sorting retains that tie-break without repeatedly comparing row objects.
    (let [^objects keys (make-array (Class/forName "[B") (int n))]
      (dotimes [i (int n)]
        (aset keys i (.-avg ^DatomKVTxData (aget datoms i))))
      (ByteKeySort/sort datoms keys (int n)))))

(defn- ave-added-run-end
  ^long [^objects datoms ^long start ^long n]
  (let [^bytes avg (.-avg ^DatomKVTxData (aget datoms start))]
    (loop [end (inc start)]
      (if (< end n)
        (let [^DatomKVTxData tx (aget datoms end)]
          (if (and (.-added? tx)
                   (not (.-no-overwrite? tx))
                   (< (.-e ^DatomKVTxData (aget datoms (dec end))) (.-e tx))
                   (zero? (BitOps/compareBytes avg (.-avg tx))))
            (recur (unchecked-inc end))
            end))
        end))))

(defn- transact-datom-index-passes*
  [^objects datoms n ^HashMap dbis txn ^Boolean add-only?]
  (let [^DBI ave (or (.get dbis c/ave) (raise c/ave " is not open" {}))
        ^DBI eav (or (.get dbis c/eav) (raise c/eav " is not open" {}))
        n        (int n)]
    (Arrays/sort datoms 0 n datom-eav-comparator)
    (let [fused?
          (and add-only?
               (loop [i 0]
                 (when (< i n)
                   (or (.-no-overwrite? ^DatomKVTxData (aget datoms i))
                       (recur (unchecked-inc i))))))

          ;; Retain EAV order while unique AVE reservations run in key order.
          ;; A collision must leave EAV untouched so the writer remains usable.
          ^objects eav-datoms (if fused? (Arrays/copyOf datoms n) datoms)

          _                   (when fused?
                                (sort-fused-ave-datoms! datoms n)
                                (reserve-unique-datoms! ave txn datoms n))
          all-new-entities?
          (with-open [^Cursor cur (.writeCursor ^IWriteCursor eav txn)]
            (let [append? (appendable-new-eav-batch?
                            eav-datoms n cur add-only?)]
              (if append?
                (loop [i          0
                       previous-e Long/MIN_VALUE]
                  (when (< i n)
                    (let [^DatomKVTxData tx (aget eav-datoms i)
                          e                 (.-e tx)]
                      (put-eav-datom-append-tx
                        eav cur tx
                        (if (= e previous-e)
                          DTLV/MDB_APPENDDUP
                          DTLV/MDB_APPEND))
                      (recur (unchecked-inc i) e))))
                (dotimes [i n]
                  (let [^DatomKVTxData tx (aget eav-datoms i)]
                    (if (.-added? tx)
                      (do
                        (.putKeyId eav (.-e tx))
                        (.put-val eav (.-avg tx) :raw)
                        (.put cur (int 0)))
                      (put-eav-datom-tx eav txn tx
                                        (when (< (inc i) n)
                                          (aget eav-datoms (inc i))))))))
              append?))
          observer            (write-observer)
          flags-observer      (write-flags-observer)]
      (when-not fused? (Arrays/parallelSort datoms 0 n datom-ave-comparator))
      (with-open [^Cursor cur (.multipleWriteCursor ^IMultipleBuffer ave txn)]
        (if add-only?
          (put-ave-add-only-runs!
            ave cur txn datoms n all-new-entities? observer flags-observer)
          (loop [i 0]
            (when (< i n)
              (let [^DatomKVTxData tx (aget datoms i)]
                (if (and (.-dupfixed? ave)
                         (.-added? tx)
                         (not (.-no-overwrite? tx)))
                  (let [end          (ave-added-run-end datoms i n)
                        append-start (prepare-ave-run! ave cur txn datoms i
                                                       end false)]
                    ;; Existing duplicate IDs need idempotent scalar puts.
                    (loop [j i]
                      (when (< j (long append-start))
                        (put-ave-added-datom! ave cur (aget datoms j) (int 0))
                        (recur (unchecked-inc j))))
                    (put-ave-added-segment!
                      ave cur datoms append-start end DTLV/MDB_APPENDDUP
                      observer flags-observer)
                    (recur end))
                  (do
                    (if (.-added? tx)
                      (do
                        (.put-key ave (.-avg tx) :raw)
                        (card/before-add! ave txn)
                        (put-ave-added-datom! ave cur tx (int 0)))
                      (put-ave-datom-tx ave txn tx))
                    (recur (unchecked-inc i))))))))))))

(defn- unconditional-datom?
  [tx]
  (and (instance? DatomKVTxData tx)
       (not (.-no-overwrite? ^DatomKVTxData tx))))

(defn- wide-datom-run?
  "Narrow replacements cost less in scalar order. Require two attribute
  transitions on the leading entity before paying for both index sorts."
  [^DatomKVTxData first-tx second-tx third-tx]
  (and (unconditional-datom? second-tx)
       (unconditional-datom? third-tx)
       (let [^DatomKVTxData second-tx second-tx
             ^DatomKVTxData third-tx  third-tx
             ^bytes first-avg         (.-avg first-tx)
             ^bytes third-avg         (.-avg third-tx)]
         (and (== (.-e first-tx) (.-e second-tx) (.-e third-tx))
              (or (.-added? first-tx) (.-added? second-tx) (.-added? third-tx))
              ;; Physical AVG keys begin with the four-byte attribute ID.
              (<= 4 (alength first-avg))
              (<= 4 (alength third-avg))
              (not (zero?
                     (Arrays/compareUnsigned first-avg 0 4 third-avg 0 4)))))))

(defn- datom-run-end
  "Find the next KV or conditional-write barrier in either physical layout."
  (^long [^List rows ^long start]
   (loop [end (unchecked-inc start)]
     (if (and (< end (.size rows))
              (unconditional-datom? (.get rows end)))
       (recur (unchecked-inc end))
       end)))
  (^long [^objects ops ^long start ^long n]
   (loop [end (+ start 2)]
     (if (and (< end n)
              (unconditional-datom? (aget ops (inc end))))
       (recur (+ end 2))
       end))))

(defn- transact-datom-run*
  "Batch one contiguous unconditional run. Stable EAV and AVE sorts retain
  input order for equal physical facts, including repeated add/delete cycles.
  KV rows and conditional unique inserts remain barriers."
  ([^List rows start ^HashMap dbis txn]
   (let [start (long start)
         end   (datom-run-end rows start)
         n     (- end start)]
     (if (and (>= n datom-run-min-items)
              (.-dupfixed? ^DBI (.get dbis c/ave))
              (wide-datom-run? (.get rows start) (.get rows (inc start))
                               (.get rows (+ start 2))))
       (let [datoms (object-array n)]
         (dotimes [j n] (aset datoms j (.get rows (+ start j))))
         (transact-datom-index-passes* datoms n dbis txn false))
       (let [^DBI ave (or (.get dbis c/ave) (raise c/ave " is not open" {}))
             ^DBI eav (or (.get dbis c/eav) (raise c/eav " is not open" {}))]
         (dotimes [j n]
           (let [i (+ start j)]
             (put-datom-tx ave eav txn (.get rows i)
                           (when (< (inc i) end) (.get rows (inc i))))))))
     end))
  ([^objects ops start ^HashMap dbis txn n]
   (let [start (long start)
         end   (datom-run-end ops start (long n))
         count (quot (- end start) 2)]
     (if (and (>= count datom-run-min-items)
              (.-dupfixed? ^DBI (.get dbis c/ave))
              (wide-datom-run? (aget ops (inc start)) (aget ops (+ start 3))
                               (aget ops (+ start 5))))
       (let [datoms (object-array count)]
         (dotimes [j count] (aset datoms j (aget ops (+ start (* 2 j) 1))))
         (transact-datom-index-passes* datoms count dbis txn false))
       (let [^DBI ave (or (.get dbis c/ave) (raise c/ave " is not open" {}))
             ^DBI eav (or (.get dbis c/eav) (raise c/eav " is not open" {}))]
         (dotimes [j count]
           (let [i (+ start (* 2 j) 1)]
             (put-datom-tx ave eav txn (aget ops i)
                           (when (< (+ i 2) end) (aget ops (+ i 2))))))))
     end)))

(defn- transact-datom-rows-scalar*
  "Apply barrier-separated runs, retaining input order for each physical fact."
  [^List txs ^HashMap dbis txn validate?]
  ;; A mixed batch needs an indexed row plus four EAV rows to batch at all.
  (if (and (instance? RowRegions txs)
           (>= (.size txs) 5))
    (.forEachRegion ^RowRegions txs
                    (reify Consumer
                      (accept [_ region]
                        (transact-datom-rows-scalar*
                          region dbis txn validate?))))
    (let [n (.size txs)]
      (loop [i   0
             ave nil
             eav nil]
        (when (< i n)
          (let [t (.get txs i)]
            (if (instance? DatomKVTxData t)
              (if (and (<= (+ i datom-run-min-items) n)
                       (unconditional-datom? t))
                (recur (long (transact-datom-run* txs i dbis txn)) ave eav)
                (let [^DBI ave* (or ave (.get dbis c/ave)
                                    (raise c/ave " is not open" {}))
                      ^DBI eav* (or eav (.get dbis c/eav)
                                    (raise c/eav " is not open" {}))]
                  (put-datom-tx ave* eav* txn t
                                (when (< (inc i) n) (.get txs (inc i))))
                  (recur (unchecked-inc i) ave* eav*)))
              (recur (long (apply-kv-run! txs i dbis txn validate? t))
                     ave eav))))))))

(defn- transact-datom-list*
  ([txs dbis txn] (transact-datom-list* txs dbis txn true))
  ([^java.util.List txs ^HashMap dbis txn validate?]
  (if-let [[^objects datoms n all-datoms? all-added?]
           (datom-txs txs (not c/*ordered-datom-writes?*))]
    (do
      (when (pos? (long n))
        (transact-datom-index-passes* datoms n dbis txn all-added?))
      ;; Metadata and other KV rows retain input order after the datom passes.
      (when-not all-datoms?
        (transact-kv-rows* txs dbis txn validate?)))
    (transact-datom-rows-scalar* txs dbis txn validate?))))

(defn transact*
  [txs ^HashMap dbis txn]
  (phase/phase! :before-native-write txs)
  (let [storage? (instance? StorageRows txs)
        txs      (if storage? (.-rows ^StorageRows txs) txs)]
   (cond
    (instance? CommitMetadata txs)
    (transact-commit-metadata* txs dbis txn)

    (instance? WriteBatch txs)
    (transact-captured* txs dbis txn)

    (instance? java.util.List txs)
    (let [^java.util.List tx-list txs]
      (if (and (pos? (.size tx-list))
               (instance? DatomKVTxData (.get tx-list 0)))
        (transact-datom-list* tx-list dbis txn)
        (doseq [t tx-list]
          (let [^KVTxData tx (l/->kv-tx-data t)
                dbi-name     (.-dbi-name tx)
                ^DBI dbi     (or (.get dbis dbi-name)
                                 (raise dbi-name " is not open" {}))
                validate?    (.-validate-data? dbi)]
            (if storage?
              (vld/validate-storage-tx-data tx validate?)
              (vld/validate-kv-tx-data tx validate?))
            (put-tx dbi txn tx)))))
    :else
    (let [xs (seq txs)]
      (if (instance? DatomKVTxData (first xs))
        (transact-datom-seq* xs dbis txn)
        (doseq [t xs]
          (let [^KVTxData tx (l/->kv-tx-data t)
                dbi-name     (.-dbi-name tx)
                ^DBI dbi     (or (.get dbis dbi-name)
                                 (raise dbi-name " is not open" {}))
                validate?    (.-validate-data? dbi)]
            (if storage?
              (vld/validate-storage-tx-data tx validate?)
              (vld/validate-kv-tx-data tx validate?))
            (put-tx dbi txn tx))))))))

(defn- prepared-add-only-datoms?
  [^objects ops]
  (let [n (alength ops)]
    (loop [i 1]
      (if (< i n)
        (let [tx (aget ops i)]
          (if (and (instance? DatomKVTxData tx)
                   (not (.-added? ^DatomKVTxData tx)))
            false
            (recur (+ i 2))))
        true))))

(defn- prepared-datom-txs
  [^objects ops]
  (let [n            (alength ops)
        ^objects out (object-array (quot n 2))]
    (loop [i 0
           j 0]
      (if (< i n)
        (let [tx (aget ops (unchecked-inc i))]
          (if (instance? DatomKVTxData tx)
            (do
              (aset out j tx)
              (recur (+ i 2) (unchecked-inc j)))
            (recur (+ i 2) j)))
        [out j]))))

(defn- put-prepared-kv!
  "Use the same hint for short EAV pairs outside a cursor run."
  [^objects ops ^long i txn]
  (let [^DBI dbi     (aget ops i)
        ^KVTxData tx (aget ops (inc i))]
    (if (and (= :del-list (.-op tx))
             (< (+ i 2) (alength ops))
             (identical? dbi (aget ops (+ i 2)))
             (eav-kv-row? tx))
      (put-eav-row! dbi txn nil tx (aget ops (+ i 3)))
      (put-tx dbi txn tx))))

(defn- transact-prepared-datom-ops-scalar!*
  [^objects ops ^HashMap dbis txn]
  (let [n (alength ops)]
    (loop [i   0
           ave nil
           eav nil]
      (when (< i n)
        (let [^DBI dbi (aget ops i)
              tx       (aget ops (unchecked-inc i))]
          (if (instance? DatomKVTxData tx)
            (if (and (<= (+ i (* 2 datom-run-min-items)) n)
                     (unconditional-datom? tx))
              (recur (long (transact-datom-run* ops i dbis txn n)) ave eav)
              (let [^DBI ave* (or ave (.get dbis c/ave)
                                  (raise c/ave " is not open" {}))
                    ^DBI eav* (or eav (.get dbis c/eav)
                                  (raise c/eav " is not open" {}))]
                (put-datom-tx ave* eav* txn tx
                              (when (< (+ i 2) n) (aget ops (+ i 3))))
                (recur (+ i 2) ave* eav*)))
            (if (and (<= (+ i 8) n)
                     (eav-op-run? ops i))
              (recur (long (put-eav-rows! ops i dbi txn n)) ave eav)
              (do
                (put-prepared-kv! ops i txn)
                (recur (+ i 2) ave eav)))))))))

(defn- transact-prepared-datom-ops*
  [^objects ops ^HashMap dbis txn]
  ;; Scalar updates consume ops directly; only index passes need a datom array.
  (let [add-only? (prepared-add-only-datoms? ops)]
    (if (or c/*ordered-datom-writes?* add-only?)
      (let [[^objects datoms n] (prepared-datom-txs ops)]
        (transact-datom-index-passes* datoms n dbis txn add-only?)
        (loop [i 0]
          (when (< i (alength ops))
            (let [tx (aget ops (unchecked-inc i))]
              (when-not (instance? DatomKVTxData tx)
                (put-prepared-kv! ops i txn))
              (recur (+ i 2))))))
      (transact-prepared-datom-ops-scalar!* ops dbis txn))))

(defn transact-prepared-ops*
  [^objects ops ^HashMap dbis txn]
  (let [n (alength ops)]
    (if (and (pos? n)
             (instance? DatomKVTxData (aget ops 1)))
      (transact-prepared-datom-ops* ops dbis txn)
      (loop [i 0]
        (when (< i n)
          (put-prepared-kv! ops i txn)
          (recur (+ i 2)))))))

(defn prepare-kvtx-ops
  [txs ^HashMap dbis dbi-name kt vt]
  (if (and (instance? List txs)
           (instance? RandomAccess txs))
    (let [^List tx-list txs
          n             (.size tx-list)
          ^objects out  (object-array (* 2 n))]
      (if dbi-name
        (let [^DBI dbi  (or (.get dbis dbi-name)
                            (raise dbi-name " is not open" {}))
              validate? (.-validate-data? dbi)]
          (loop [i 0
                 j 0]
            (when (< i n)
              (let [^KVTxData tx (l/->kv-tx-data (.get tx-list i) kt vt)]
                (vld/validate-kv-tx-data tx validate?)
                (aset out j dbi)
                (aset out (unchecked-inc j) tx)
                (recur (unchecked-inc i) (+ j 2))))))
        (if (and (pos? n)
                 (instance? DatomKVTxData (.get tx-list 0)))
          (loop [i 0
                 j 0]
            (when (< i n)
              (let [t (.get tx-list i)]
                (if (instance? DatomKVTxData t)
                  (do
                    (aset out j nil)
                    (aset out (unchecked-inc j) t))
                  (let [^KVTxData tx (l/->kv-tx-data t)
                        dbi-name*    (.-dbi-name tx)
                        ^DBI dbi     (or (.get dbis dbi-name*)
                                         (raise dbi-name* " is not open" {}))
                        validate?    (.-validate-data? dbi)]
                    (vld/validate-kv-tx-data tx validate?)
                    (aset out j dbi)
                    (aset out (unchecked-inc j) tx)))
                (recur (unchecked-inc i) (+ j 2)))))
          (loop [i 0
                 j 0]
            (when (< i n)
              (let [^KVTxData tx (l/->kv-tx-data (.get tx-list i))
                    dbi-name*    (.-dbi-name tx)
                    ^DBI dbi     (or (.get dbis dbi-name*)
                                     (raise dbi-name* " is not open" {}))
                    validate?    (.-validate-data? dbi)]
                (vld/validate-kv-tx-data tx validate?)
                (aset out j dbi)
                (aset out (unchecked-inc j) tx)
                (recur (unchecked-inc i) (+ j 2)))))))
      out)
    (let [^FastList out (FastList.)]
      (if dbi-name
        (let [^DBI dbi  (or (.get dbis dbi-name)
                            (raise dbi-name " is not open" {}))
              validate? (.-validate-data? dbi)]
          (doseq [t txs]
            (let [^KVTxData tx (l/->kv-tx-data t kt vt)]
              (vld/validate-kv-tx-data tx validate?)
              (.add out dbi)
              (.add out tx))))
        (let [xs (seq txs)]
          (if (instance? DatomKVTxData (first xs))
            (doseq [t xs]
              (if (instance? DatomKVTxData t)
                (do
                  (.add out nil)
                  (.add out t))
                (let [^KVTxData tx (l/->kv-tx-data t)
                      dbi-name*    (.-dbi-name tx)
                      ^DBI dbi     (or (.get dbis dbi-name*)
                                       (raise dbi-name* " is not open" {}))
                      validate?    (.-validate-data? dbi)]
                  (vld/validate-kv-tx-data tx validate?)
                  (.add out dbi)
                  (.add out tx))))
            (doseq [t xs]
              (let [^KVTxData tx (l/->kv-tx-data t)
                    dbi-name*    (.-dbi-name tx)
                    ^DBI dbi     (or (.get dbis dbi-name*)
                                     (raise dbi-name* " is not open" {}))
                    validate?    (.-validate-data? dbi)]
                (vld/validate-kv-tx-data tx validate?)
                (.add out dbi)
                (.add out tx))))))
      (.toArray out))))

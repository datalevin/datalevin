;;
;; Copyright (c) Huahai Yang. All rights reserved.
;; The use and distribution terms for this software are covered by the
;; Eclipse Public License 2.0 (https://opensource.org/license/epl-2-0)
;; which can be found in the file LICENSE at the root of this distribution.
;; By using this software in any fashion, you are agreeing to be bound by
;; the terms of this license.
;; You must not remove this notice, or any other, from this software.
;;
(ns ^:no-doc datalevin.txlog.codec
  "Txn-log binary codec helpers."
  (:require
   [datalevin.bits :as b]
   [datalevin.constants :as c]
   [datalevin.kv.encoding]
   [datalevin.lmdb :as l]
   [datalevin.util :as u :refer [raise map+]])
  (:import
   [java.nio ByteBuffer ByteOrder BufferOverflowException]
   [java.nio.charset StandardCharsets]
   [java.util Arrays HashMap List Collection RandomAccess]
   [java.util.zip CRC32C]
   [datalevin.lmdb DatomKVTxData]
   [datalevin.utl RowRegions]
   [datalevin.kv.encoding CommitMetadata EncodedKVTxData FrozenEAV
    OwnedKVTxData]
   [org.eclipse.collections.impl.list.mutable FastList]))

(def ^:const record-header-size 14)
(def ^:const legacy-format-major 1)
(def ^:const format-major 2)
(def ^:const compressed-flag 0x01)
(def ^:private magic-bytes
  (byte-array [(byte 0x44) (byte 0x4c) (byte 0x57) (byte 0x4c)]))
(def ^:private supported-format-majors #{legacy-format-major format-major})

(def ^:const meta-slot-payload-size 64)
(def ^:const meta-slot-size (+ meta-slot-payload-size 4))
(def ^:const meta-format-major 1)
(def ^:private meta-magic-bytes
  (byte-array [(byte 0x44) (byte 0x4c) (byte 0x54) (byte 0x4d)])) ; DLTM

(def ^:const commit-marker-slot-payload-size 60)
(def ^:const commit-marker-slot-size (+ commit-marker-slot-payload-size 4))
(def ^:const commit-marker-format-major 2)
(def ^:private commit-marker-magic-bytes
  (byte-array [(byte 0x44) (byte 0x4c) (byte 0x43) (byte 0x4d)])) ; DLCM
(def ^:private commit-payload-ha-term-flag 0x01)

(def ^:const op-kv-put (byte 0x10))
(def ^:const op-kv-del (byte 0x11))
(def ^:const op-kv-put-list (byte 0x16))
(def ^:const op-kv-del-list (byte 0x17))
(def ^:const op-datom-add (byte 0x18))
(def ^:const op-datom-retract (byte 0x19))
(def ^:const op-kv-del-raw-pair (byte 0x1a))
(def ^:const op-kv-clear (byte 0x1b))

(def ^:const txlog-type-tuple-tag (byte 0x00))

(def ^:private legacy-commit-payload-format-major 1)
(def ^:private commit-payload-format-major 2)
(def ^:private commit-payload-magic-bytes
  (byte-array [(byte 0x44) (byte 0x4c) (byte 0x54) (byte 0x58)])) ; DLTX
(def ^:private commit-payload-lsn-offset 8)
(def ^:private commit-payload-tx-time-offset 16)

(def ^:private txlog-flag-keywords
  [:nooverwrite :nodupdata :current :reserve :append :appenddup :multiple
   :dupsort])

(def ^:private txlog-flag->id
  (zipmap txlog-flag-keywords
          (mapv byte (range 1 (inc (count txlog-flag-keywords))))))

(def ^:private txlog-id->flag
  (into {} (map (fn [[k v]] [(int (bit-and (int v) 0xFF)) k])) txlog-flag->id))

(def ^:private txlog-type-keywords
  [:string :bigint :bigdec :long :float :double :bytes :keyword :symbol
   :boolean :instant :uuid :instant-pre-06 :byte :short :int :id :int-int
   :ints :bitmap :term-info :doc-info :pos-info :attr :avg :raw :datom :data])

(def ^:private txlog-type->id
  (zipmap txlog-type-keywords
          (mapv byte (range 1 (inc (count txlog-type-keywords))))))

(def ^:private txlog-id->type
  (into {} (map (fn [[k v]] [(int (bit-and (int v) 0xFF)) k])) txlog-type->id))

(def ^:private tl-commit-body-buffer-initial-cap 8192)
(def ^:private tl-bits-buffer-initial-cap 4096)
(def ^:private tl-row-encode-buffer-initial-cap 4096)
(def ^:private tl-buffer-max-retained-cap (* 1024 1024))
(def ^:private tl-buffer-shrink-trigger-cap tl-buffer-max-retained-cap)
(def ^:private parallel-row-encode-min-rows 1024)
(def ^:private parallel-row-encode-target-tasks-per-core 2)
(def ^:private parallel-row-encode-min-chunk-size 64)

(def ^:private ^ThreadLocal tl-crc32c
  (ThreadLocal/withInitial
   (reify java.util.function.Supplier
     (get [_] (CRC32C.)))))

(def ^ThreadLocal tl-commit-body-buffer
  (ThreadLocal/withInitial
   (reify java.util.function.Supplier
     (get [_] (ByteBuffer/allocate tl-commit-body-buffer-initial-cap)))))

(def ^ThreadLocal tl-bits-buffer
  (ThreadLocal/withInitial
   (reify java.util.function.Supplier
     (get [_] (ByteBuffer/allocate tl-bits-buffer-initial-cap)))))

(def ^ThreadLocal tl-row-encode-buffer
  (ThreadLocal/withInitial
   (reify java.util.function.Supplier
     (get [_] (ByteBuffer/allocate tl-row-encode-buffer-initial-cap)))))

(def ^:private ^ThreadLocal tl-dbi-name-cache
  (ThreadLocal/withInitial
   (reify java.util.function.Supplier
     (get [_] (HashMap. 8)))))

(defn crc32c
  [^bytes bs]
  (let [^CRC32C crc (.get tl-crc32c)]
    (.reset crc)
    (.update crc bs 0 (alength bs))
    (unchecked-int (.getValue crc))))

(defn put-u32
  [^ByteBuffer bf ^long x]
  (.putInt bf (unchecked-int (bit-and x 0xffffffff))))

(defn big-endian-buffer!
  ^ByteBuffer [^ByteBuffer bf]
  (.order bf ByteOrder/BIG_ENDIAN))

(defn checked-record-body-len
  [body]
  (let [body-len (if (instance? ByteBuffer body)
                   (.remaining ^ByteBuffer body)
                   (alength ^bytes body))]
    (when (neg? body-len)
      (raise "Invalid record body length" {:body-len body-len}))
    body-len))

(defn record-body-checksum
  [body]
  (bit-and 0xffffffff ^int (crc32c body)))

(defn- crc-update-byte!
  [^CRC32C crc x]
  (.update crc (int (bit-and (long x) 0xff))))

(defn- crc-update-u32!
  [^CRC32C crc x]
  (let [x (long x)]
    (crc-update-byte! crc (unsigned-bit-shift-right x 24))
    (crc-update-byte! crc (unsigned-bit-shift-right x 16))
    (crc-update-byte! crc (unsigned-bit-shift-right x 8))
    (crc-update-byte! crc x)))

(defn- begin-record-checksum
  ^CRC32C [major flags body-len]
  (let [^CRC32C crc (.get tl-crc32c)]
    (.reset crc)
    (.update crc ^bytes magic-bytes 0 (alength ^bytes magic-bytes))
    (crc-update-byte! crc major)
    (crc-update-byte! crc flags)
    (crc-update-u32! crc body-len)
    crc))

(defn- update-record-checksum!
  [^CRC32C crc body body-len]
  (let [body-len (long body-len)]
    (when (pos? body-len)
      (if (instance? ByteBuffer body)
        (let [^ByteBuffer body body]
          (if (.hasArray body)
            (.update crc (.array body)
                     (+ (.arrayOffset body) (.position body)) (int body-len))
            (let [view (.duplicate body)]
              (.limit view (+ (.position view) (int body-len)))
              (.update crc view))))
        (.update crc ^bytes body 0 (int body-len))))))

(defn record-checksum
  "Checksum a v2 record over header fields that are not the checksum slot plus
  the record body. ByteBuffer input starts at its position, which is preserved."
  [major flags body-len body]
  (let [crc (begin-record-checksum major flags body-len)]
    (update-record-checksum! crc body body-len)
    (bit-and 0xffffffff (long (.getValue crc)))))

(defn current-record-checksum
  [body-len compressed? body]
  (record-checksum format-major
                   (if compressed? compressed-flag 0x00)
                   body-len
                   body))

(defn current-record-parts-checksum
  "Checksum one uncompressed record across prepared body regions without
  joining them. Buffer positions/limits are preserved for the subsequent I/O."
  [body-len parts]
  (let [crc (begin-record-checksum format-major 0 body-len)]
    (doseq [^ByteBuffer part parts]
      (update-record-checksum! crc part (.remaining part)))
    (bit-and 0xffffffff (long (.getValue crc)))))

(defn record-checksum-for-major
  [major flags body-len ^bytes body]
  (case (int major)
    1 (record-body-checksum body)
    2 (record-checksum major flags body-len body)
    (raise "Unsupported txn-log record format major"
           {:major major :supported supported-format-majors})))

(defn write-record-header!
  [^ByteBuffer header-bf body-len compressed? checksum]
  (.clear header-bf)
  (.put header-bf ^bytes magic-bytes)
  (.put header-bf (byte format-major))
  (.put header-bf (byte (if compressed? compressed-flag 0x00)))
  (put-u32 header-bf body-len)
  (put-u32 header-bf checksum)
  (.flip header-bf)
  header-bf)

(defn encode-record
  ([body] (encode-record body {}))
  ([^bytes body {:keys [compressed?]
                 :or   {compressed? false}}]
   (let [body-len  (checked-record-body-len body)
         checksum  (current-record-checksum body-len (boolean compressed?) body)
         total-len (+ record-header-size (long body-len))
         record    (byte-array (int total-len))
         header-bf (big-endian-buffer!
                    (ByteBuffer/wrap record 0 record-header-size))]
     (write-record-header! header-bf body-len (boolean compressed?) checksum)
     (when (pos? (long body-len))
       (System/arraycopy body 0 record record-header-size (int body-len)))
     record)))

(defn read-int-unsigned [^ByteBuffer bf] (bit-and 0xffffffff (.getInt bf)))

(defn decode-header-buffer
  [^ByteBuffer header offset]
  (when-not (= (.remaining header) record-header-size)
    (raise "Invalid txn-log record header size"
           {:offset offset :size (.remaining header)}))
  (let [m0 (bit-and 0xff (int (.get header)))
        m1 (bit-and 0xff (int (.get header)))
        m2 (bit-and 0xff (int (.get header)))
        m3 (bit-and 0xff (int (.get header)))
        g0 (bit-and 0xff (int (aget ^bytes magic-bytes 0)))
        g1 (bit-and 0xff (int (aget ^bytes magic-bytes 1)))
        g2 (bit-and 0xff (int (aget ^bytes magic-bytes 2)))
        g3 (bit-and 0xff (int (aget ^bytes magic-bytes 3)))]
    (when-not (and (= m0 g0)
                   (= m1 g1)
                   (= m2 g2)
                   (= m3 g3))
      (raise "Invalid txn-log record magic"
             {:offset offset :magic [m0 m1 m2 m3]}))
    (let [major    (int (.get header))
          flags    (bit-and 0xff (int (.get header)))
          body-len (read-int-unsigned header)
          checksum (read-int-unsigned header)]
      (when-not (contains? supported-format-majors major)
        (raise "Unsupported txn-log record format major"
               {:offset offset
                :major major
                :supported supported-format-majors}))
      {:major    major
       :flags    flags
       :body-len body-len
       :checksum checksum})))

(defn decode-header-bytes
  [^bytes header-bytes offset]
  (let [header (big-endian-buffer! (ByteBuffer/wrap header-bytes))]
    (decode-header-buffer header offset)))

(defn decode-record-bytes
  "for test only"
  ([^bytes data] (decode-record-bytes data 0))
  ([^bytes data ^long offset]
   (let [total (alength data)]
     (when (> (+ offset record-header-size) total)
       (raise "Not enough bytes to decode record header"
              {:offset offset :size total}))
     (let [header (Arrays/copyOfRange data (int offset)
                                      (int (+ offset record-header-size)))
           {:keys [major flags body-len checksum]}
           (decode-header-bytes header offset)
           end    (+ offset ^long record-header-size ^long body-len)]
       (when (> ^long end total)
         (raise "Not enough bytes to decode txn-log record body"
                {:offset offset :body-len body-len :size total}))
       (let [body (Arrays/copyOfRange data
                                      (int (+ offset record-header-size))
                                      (int end))]
        (let [actual-checksum (record-checksum-for-major
                               major flags body-len body)]
          (when-not (= (long checksum) (long actual-checksum))
            (raise "Txn-log record checksum mismatch"
                   {:offset offset
                    :major major
                    :expected checksum
                    :actual-checksum actual-checksum})))
         {:offset      offset
          :next-offset end
          :major       major
          :flags       flags
          :compressed? (pos? (long (bit-and (long flags) compressed-flag)))
          :body-len    body-len
          :checksum    checksum
          :body        body})))))

(defn encode-meta-slot
  [{:keys [revision
           last-committed-lsn
           last-durable-lsn
           last-applied-lsn
           segment-id
           segment-offset
           updated-ms]
    :or {revision 0
         last-committed-lsn 0
         last-durable-lsn 0
         last-applied-lsn 0
         segment-id 0
         segment-offset 0
         updated-ms 0}}]
  (let [payload (big-endian-buffer! (ByteBuffer/allocate
                                      meta-slot-payload-size))]
    (.put payload ^bytes meta-magic-bytes)
    (.put payload (byte meta-format-major))
    (.put payload (byte 0x00))
    (.putShort payload (short 0))
    (.putLong payload (long revision))
    (.putLong payload (long last-committed-lsn))
    (.putLong payload (long last-durable-lsn))
    (.putLong payload (long last-applied-lsn))
    (.putLong payload (long segment-id))
    (.putLong payload (long segment-offset))
    (.putLong payload (long updated-ms))
    (let [^bytes payload-bytes
          (.array payload)
          slot (big-endian-buffer! (ByteBuffer/allocate meta-slot-size))]
      (.put slot payload-bytes)
      (put-u32 slot (crc32c payload-bytes))
      (.array slot))))

(defn decode-meta-slot-bytes
  [^bytes slot-bytes]
  (when-not (= (alength slot-bytes) meta-slot-size)
    (raise "Invalid txn-log meta slot size"
           {:size (alength slot-bytes) :expected meta-slot-size}))
  (let [payload        (Arrays/copyOfRange slot-bytes 0 meta-slot-payload-size)
        checksum-buf   (big-endian-buffer!
                        (ByteBuffer/wrap slot-bytes meta-slot-payload-size 4))
        expected-check (long (read-int-unsigned checksum-buf))
        actual-check   (long (bit-and 0xffffffff (long (crc32c payload))))]
    (when-not (= expected-check actual-check)
      (raise "Txn-log meta slot checksum mismatch"
             {:expected expected-check :actual actual-check}))
    (let [bf    (big-endian-buffer! (ByteBuffer/wrap payload))
          magic (byte-array 4)]
      (.get bf magic)
      (when-not (Arrays/equals magic ^bytes meta-magic-bytes)
        (raise "Invalid txn-log meta slot magic" {:magic (vec magic)}))
      (let [major              (bit-and 0xff (int (.get bf)))
            _flags             (bit-and 0xff (int (.get bf)))
            _reserved          (.getShort bf)
            revision           (.getLong bf)
            last-committed-lsn (.getLong bf)
            last-durable-lsn   (.getLong bf)
            last-applied-lsn   (.getLong bf)
            segment-id         (.getLong bf)
            segment-offset     (.getLong bf)
            updated-ms         (.getLong bf)]
        (when-not (= major meta-format-major)
          (raise "Unsupported txn-log meta slot format major"
                 {:major major :expected meta-format-major}))
        {:revision revision
         :last-committed-lsn last-committed-lsn
         :last-durable-lsn last-durable-lsn
         :last-applied-lsn last-applied-lsn
         :segment-id segment-id
         :segment-offset segment-offset
         :updated-ms updated-ms
         :checksum expected-check}))))

(defn write-commit-marker-slot!
  "Encode into a reusable big-endian heap buffer. Fields are revision, applied
  LSN, segment ID, record offset, record CRC, and time. Includes reserved bytes
  in the checksum, matching the existing 64-byte marker format."
  [^ByteBuffer slot ^longs fields]
  (.clear slot)
  (.limit slot commit-marker-slot-size)
  (.put slot ^bytes commit-marker-magic-bytes)
  (.put slot (byte (if (pos? (aget fields 7)) 2 1)))
  (.put slot (byte 0))
  (.putShort slot (short 0))
  (.putLong slot (aget fields 0))
  (.putLong slot (aget fields 1))
  (.putLong slot (aget fields 2))
  (.putLong slot (aget fields 3))
  (put-u32 slot (aget fields 4))
  (.putLong slot (aget fields 5))
  (.putLong slot (aget fields 7))
  (let [^CRC32C crc (.get tl-crc32c)]
    (.reset crc)
    (.update crc (.array slot) (.arrayOffset slot)
             commit-marker-slot-payload-size)
    (put-u32 slot (.getValue crc)))
  (.flip slot))

(defn new-commit-metadata
  "Create the environment-owned scratch used by internal WAL metadata puts."
  []
  (CommitMetadata. (long-array 8)
                   (ByteBuffer/allocate commit-marker-slot-size)))

(defn prepare-commit-metadata!
  "Prepare internal metadata under the environment write lock. A nil revision
  disables the marker but still persists the payload floor. Consume before
  preparing another commit; this scratch must never escape into WAL rows."
  [^CommitMetadata metadata ^long payload-lsn revision append-info]
  (let [^longs fields (.-fields metadata)]
    (aset-long fields 6 payload-lsn)
    (aset-long fields 0 (long (or revision -1)))
    (when revision
      (aset-long fields 1 (long (:lsn append-info)))
      (aset-long fields 2 (long (:segment-id append-info)))
      (aset-long fields 3 (long (:offset append-info)))
      (aset-long fields 4 (long (or (:checksum append-info) 0)))
      (aset-long fields 7 (long (or (:end-offset append-info) 0)))
      (aset-long fields 5 (long (or (:now-ms append-info)
                                  (System/currentTimeMillis))))))
  metadata)

(defn encode-commit-marker-slot
  [{:keys [revision
           applied-lsn
           txlog-segment-id
           txlog-record-offset
           txlog-record-crc
           txlog-record-end
           updated-ms]
    :or {revision 0
         applied-lsn 0
         txlog-segment-id 0
         txlog-record-offset 0
         txlog-record-crc 0
         updated-ms 0}}]
  (let [payload (big-endian-buffer!
                 (ByteBuffer/allocate commit-marker-slot-payload-size))]
    (.put payload ^bytes commit-marker-magic-bytes)
    (.put payload (byte (if txlog-record-end 2 1)))
    (.put payload (byte 0x00))
    (.putShort payload (short 0))
    (.putLong payload (long revision))
    (.putLong payload (long applied-lsn))
    (.putLong payload (long txlog-segment-id))
    (.putLong payload (long txlog-record-offset))
    (put-u32 payload (long txlog-record-crc))
    (.putLong payload (long updated-ms))
    (.putLong payload (long (or txlog-record-end 0)))
    (let [^bytes payload-bytes (.array payload)
          slot
          (big-endian-buffer! (ByteBuffer/allocate commit-marker-slot-size))]
      (.put slot payload-bytes)
      (put-u32 slot (crc32c payload-bytes))
      (.array slot))))

(defn decode-commit-marker-slot-bytes
  [^bytes slot-bytes]
  (when-not (= (alength slot-bytes) commit-marker-slot-size)
    (raise "Invalid txn-log commit marker slot size"
           {:size (alength slot-bytes)
            :expected commit-marker-slot-size}))
  (let [payload        (Arrays/copyOfRange slot-bytes 0
                                           commit-marker-slot-payload-size)
        checksum-buf   (big-endian-buffer!
                        (ByteBuffer/wrap slot-bytes
                                         commit-marker-slot-payload-size
                                         4))
        expected-check (long (read-int-unsigned checksum-buf))
        actual-check   (long (bit-and 0xffffffff (long (crc32c payload))))]
    (when-not (= expected-check actual-check)
      (raise "Txn-log commit marker slot checksum mismatch"
             {:expected expected-check :actual actual-check}))
    (let [bf    (big-endian-buffer! (ByteBuffer/wrap payload))
          magic (byte-array 4)]
      (.get bf magic)
      (when-not (Arrays/equals magic ^bytes commit-marker-magic-bytes)
        (raise "Invalid txn-log commit marker slot magic" {:magic (vec magic)}))
      (let [major               (bit-and 0xff (int (.get bf)))
            _flags              (bit-and 0xff (int (.get bf)))
            _reserved           (.getShort bf)
            revision            (.getLong bf)
            applied-lsn         (.getLong bf)
            txlog-segment-id    (.getLong bf)
            txlog-record-offset (.getLong bf)
            txlog-record-crc    (long (read-int-unsigned bf))
            updated-ms          (.getLong bf)]
        (when-not (<= 1 major commit-marker-format-major)
          (raise "Unsupported txn-log commit marker format major"
                 {:major major :expected commit-marker-format-major}))
        (let [end (when (= major 2) (.getLong bf))]
          (when (and end
                     (< (long end) txlog-record-offset))
            (raise "Invalid WAL marker end offset" {:offset txlog-record-offset
                                                    :end end}))
          (cond-> {:revision revision
                   :applied-lsn applied-lsn
                   :txlog-segment-id txlog-segment-id
                   :txlog-record-offset txlog-record-offset
                   :txlog-record-crc txlog-record-crc
                   :updated-ms updated-ms
                   :checksum expected-check}
            end (assoc :txlog-record-end end)))))))

(defn ensure-fast-list
  ^FastList [x]
  (cond
    (instance? FastList x) x
    (instance? Collection x) (FastList. ^Collection x)
    (nil? x) (FastList.)
    :else (let [^FastList out (FastList.)]
            (doseq [v x] (.add out v))
            out)))

(defn vector-checkpoint-op?
  "Return true if canonical txn-log op targets vector checkpoint DBIs."
  [op]
  (let [dbi-name (when (and (vector? op)
                            (<= 2 (count op)))
                   (nth op 1 nil))]
    (and (string? dbi-name)
         (or (= dbi-name c/vec-index-dbi)
             (= dbi-name c/vec-meta-dbi)))))

(defn classify-record-kind
  "Derive record kind from canonical ops.
   v1 stores no explicit tx-kind in the payload."
  [ops]
  (cond
    (not (sequential? ops)) :unknown
    (empty? ops) :unknown
    (every? vector-checkpoint-op? ops) :vector-checkpoint
    :else :user))

(defn- ensure-room!
  ^ByteBuffer [^ByteBuffer bf ^ThreadLocal tl ^long needed]
  (if (>= (.remaining bf) needed)
    bf
    (let [required          (+ ^long (long (.position bf)) ^long needed)
          new-cap           (loop [cap (long (max 1 (.capacity bf)))]
                              (if (>= cap required)
                                cap
                                (recur (* 2 cap))))
          ^ByteBuffer grown (ByteBuffer/allocate (int new-cap))]
      (.flip bf)
      (.put grown bf)
      (when tl (.set tl grown))
      grown)))

(defn- next-capacity-at-least
  ^long [^long base-cap ^long needed]
  (loop [cap (long (max 1 base-cap))]
    (if (>= cap needed)
      cap
      (recur (* 2 cap)))))

(defn- maybe-shrink-threadlocal-buffer!
  [^ThreadLocal tl ^ByteBuffer bf ^long used-bytes ^long initial-cap]
  (let [cap  (long (.capacity bf))
        used (long (max 0 (long used-bytes)))]
    (when (and (>= cap (long tl-buffer-shrink-trigger-cap))
               (<= used (long tl-buffer-max-retained-cap)))
      (let [new-cap (next-capacity-at-least initial-cap (long (max 1 used)))]
        (when (< new-cap cap)
          (.set tl (ByteBuffer/allocate (int new-cap))))))))

(defn- maybe-shrink-bits-buffer!
  []
  (let [^ByteBuffer bf (.get tl-bits-buffer)]
    (maybe-shrink-threadlocal-buffer!
     tl-bits-buffer
     bf
     (.remaining bf)
     tl-bits-buffer-initial-cap)))

(defn- ensure-readable!
  [^ByteBuffer bf ^long needed context]
  (when (< (.remaining bf) needed)
    (when (> needed Integer/MAX_VALUE)
      (raise "Invalid txn-log byte length"
             (merge {:type :txlog/corrupt :length needed} context)))
    (raise "Truncated txn-log payload"
           (merge {:type :txlog/corrupt
                   :needed needed
                   :remaining (.remaining bf)}
                  context))))

(defn- bb-put-byte!
  ^ByteBuffer [^ByteBuffer bf ^ThreadLocal tl v]
  (let [^ByteBuffer bf (ensure-room! bf tl 1)]
    (.put bf (byte v))
    bf))

(defn- bb-put-u16!
  ^ByteBuffer [^ByteBuffer bf ^ThreadLocal tl ^long v]
  (when (or (neg? v) (> v 0xffff))
    (raise "Txn-log u16 field out of range"
           {:value v :type :txlog/corrupt}))
  (let [^ByteBuffer bf (ensure-room! bf tl Short/BYTES)]
    (.putShort bf (short v))
    bf))

(defn- bb-put-u32!
  ^ByteBuffer [^ByteBuffer bf ^ThreadLocal tl ^long v]
  (when (or (neg? v) (> v 0xffffffff))
    (raise "Txn-log u32 field out of range"
           {:value v :type :txlog/corrupt}))
  (let [^ByteBuffer bf (ensure-room! bf tl Integer/BYTES)]
    (.putInt bf (unchecked-int v))
    bf))

(defn- bb-put-long!
  ^ByteBuffer [^ByteBuffer bf ^ThreadLocal tl ^long v]
  (let [^ByteBuffer bf (ensure-room! bf tl Long/BYTES)]
    (.putLong bf v)
    bf))

(defn- bb-put-bytes!
  ^ByteBuffer [^ByteBuffer bf ^ThreadLocal tl ^bytes bs]
  (let [len            (alength bs)
        ^ByteBuffer bf (ensure-room! bf tl len)]
    (.put bf bs 0 len)
    bf))

(defn- bb-put-buffer!
  ^ByteBuffer [^ByteBuffer bf ^ThreadLocal tl ^ByteBuffer src]
  (let [len            (.remaining src)
        ^ByteBuffer bf (ensure-room! bf tl len)]
    (.put bf (.array src) (.position src) len)
    bf))

(defn- bb-get-u8
  ([^ByteBuffer bf] (bb-get-u8 bf nil))
  ([^ByteBuffer bf context]
   (ensure-readable! bf 1 context)
   (bit-and 0xFF (int (.get bf)))))

(defn- bb-get-u16
  ([^ByteBuffer bf] (bb-get-u16 bf nil))
  ([^ByteBuffer bf context]
   (ensure-readable! bf Short/BYTES context)
   (bit-and 0xFFFF (int (.getShort bf)))))

(defn- bb-get-u32
  ([^ByteBuffer bf] (bb-get-u32 bf nil))
  ([^ByteBuffer bf context]
   (ensure-readable! bf Integer/BYTES context)
   (bit-and 0xFFFFFFFF (.getInt bf))))

(defn- bb-get-long
  ([^ByteBuffer bf] (bb-get-long bf nil))
  ([^ByteBuffer bf context]
   (ensure-readable! bf Long/BYTES context)
   (.getLong bf)))

(defn- bb-get-bytes
  [^ByteBuffer bf ^long len context]
  ;; Lengths come from unsigned wire fields or fixed header widths.
  (ensure-readable! bf len context)
  (let [bs (byte-array (int len))]
    (.get bf bs)
    bs))

(defn- type->byte
  [t]
  (let [t (or t :data)]
    (or (txlog-type->id t)
        (raise "Unsupported txn-log value type"
               {:type :txlog/corrupt
                :value-type t}))))

(defn- byte->type
  [b]
  (or (txlog-id->type (int (bit-and (int b) 0xFF)))
      (raise "Unknown txn-log value type tag"
             {:type :txlog/corrupt
              :tag b})))

(defn- bb-write-type!
  ^ByteBuffer [^ByteBuffer bf ^ThreadLocal tl t]
  (if (vector? t)
    (let [cnt (count t)]
      (when (zero? cnt)
        (raise "Tuple type must not be empty"
               {:type :txlog/corrupt}))
      (let [bf (-> bf
                   (bb-put-byte! tl txlog-type-tuple-tag)
                   (bb-put-u16! tl cnt))]
        (reduce
         (fn [^ByteBuffer bf et]
           (when (vector? et)
             (raise "Nested tuple types are not supported in txn-log"
                    {:type :txlog/corrupt
                     :value-type t}))
           (bb-put-byte! bf tl (int (type->byte et))))
         bf
         t)))
    (bb-put-byte! bf tl (int (type->byte t)))))

(defn- bb-read-type
  [^ByteBuffer bf]
  (let [tag (bb-get-u8 bf {:field :type-tag})]
    (if (zero? ^int tag)
      (let [cnt (bb-get-u16 bf {:field :type-count})]
        (when (zero? ^int cnt)
          (raise "Tuple type must not be empty"
                 {:type :txlog/corrupt}))
        (vec (repeatedly cnt #(byte->type
                               (byte (bb-get-u8 bf {:field :type-elem}))))))
      (byte->type (byte tag)))))

(defn- normalize-flags
  [flags]
  (cond
    (nil? flags) []
    (set? flags) (->> flags (sort-by name) vec)
    (sequential? flags) (vec flags)
    :else (raise "Invalid txn-log flags"
                 {:type :txlog/corrupt
                  :flags flags})))

(defn- flag->byte
  [f]
  (or (txlog-flag->id f)
      (raise "Unsupported txn-log flag"
             {:type :txlog/corrupt
              :flag f})))

(defn- byte->flag
  [b]
  (or (txlog-id->flag (int (bit-and (int b) 0xFF)))
      (raise "Unknown txn-log flag tag"
             {:type :txlog/corrupt
              :tag b})))

(defn- bb-write-flags!
  ^ByteBuffer [^ByteBuffer bf ^ThreadLocal tl flags]
  (if (nil? flags)
    ;; Datom rows, metadata rows, and most general KV writes carry no flags.
    ;; Avoid normalizing a collection and constructing a reducing closure for
    ;; every canonical WAL row in that common case.
    (bb-put-byte! bf tl 0)
    (let [fs  (normalize-flags flags)
          cnt (count fs)]
      (when (> cnt 255)
        (raise "Too many txn-log flags"
               {:type :txlog/corrupt
                :count cnt}))
      (loop [^ByteBuffer out (bb-put-byte! bf tl cnt)
             i               0]
        (if (< i cnt)
          (recur (bb-put-byte! out tl (int (flag->byte (nth fs i))))
                 (unchecked-inc i))
          out)))))

(defn- bb-read-flags
  [^ByteBuffer bf]
  (let [cnt (bb-get-u8 bf {:field :flags-count})]
    (when (pos? ^int cnt)
      (vec (repeatedly cnt #(byte->flag
                             (byte (bb-get-u8 bf {:field :flag-tag}))))))))

(defn- encode-to-buf
  "Encode value `x` with type `t` into the thread-local ByteBuffer and return
  it flipped for reading."
  ^ByteBuffer [x t]
  (let [t (or t :data)]
    (loop [^ByteBuffer bf (.get tl-bits-buffer)]
      (let [result (try
                     (b/put-bf bf x t)
                     bf
                     (catch Exception e
                       (if (instance? BufferOverflowException e)
                         ::overflow
                         (throw e))))]
        (if (= result ::overflow)
          (let [new-bf (ByteBuffer/allocate (* 2 (.capacity bf)))]
            (.set tl-bits-buffer new-bf)
            (recur new-bf))
          ^ByteBuffer result)))))

(defn- decode-bits
  [^bytes bs t]
  (b/read-buffer (ByteBuffer/wrap bs) (or t :data)))

(defn- dbi-name->string
  ^String [dbi-name]
  (cond
    (string? dbi-name) dbi-name
    (keyword? dbi-name) (name dbi-name)
    (symbol? dbi-name) (name dbi-name)
    :else (str dbi-name)))

(defn- dbi-name-bytes
  (^bytes [dbi-name]
   (.getBytes (dbi-name->string dbi-name) StandardCharsets/UTF_8))
  (^bytes [dbi-name ^HashMap cache]
   (if cache
     (let [^String s (dbi-name->string dbi-name)]
       (if-let [^bytes cached (.get cache s)]
         cached
         (let [^bytes bs (.getBytes s StandardCharsets/UTF_8)]
           (.put cache s bs)
           bs)))
     (dbi-name-bytes dbi-name))))

(defn- bb-write-payload!
  "Write a length-prefixed field. Owned raw bytes go straight into the body;
  typed values and raw ByteBuffers retain the generic scratch encoder."
  ^ByteBuffer [^ByteBuffer bf ^ThreadLocal tl value type key?]
  (if (and (= :raw type)
           (bytes? value))
    (let [^bytes bs       value
          length          (alength bs)
          ^ByteBuffer out (if key?
                            (bb-put-u16! bf tl length)
                            (bb-put-u32! bf tl length))]
      (bb-put-bytes! out tl bs))
    (let [^ByteBuffer encoded (encode-to-buf value type)
          length              (.remaining encoded)
          ^ByteBuffer out     (if key?
                                (bb-put-u16! bf tl length)
                                (bb-put-u32! bf tl length))]
      (bb-put-buffer! out tl encoded))))

(defn- write-kv-components!
  ^ByteBuffer [^ThreadLocal tl
               ^ByteBuffer bf
               op
               dbi
               k
               v
               kt
               vt
               flags
               row
               ^HashMap dbi-cache]
  (let [^String dbi-name (dbi-name->string dbi)
        ^bytes dbi-bs    (dbi-name-bytes dbi-name dbi-cache)
        dbi-len          (alength dbi-bs)
        k-type           (or kt :data)]
    (case op
      :clear
      (-> bf
          (bb-put-byte! tl (int op-kv-clear))
          (bb-put-u16! tl dbi-len)
          (bb-put-bytes! tl dbi-bs)
          (bb-write-flags! tl flags))

      :put
      (let [v-type (or vt :data)]
        (-> bf
            (bb-put-byte! tl (int op-kv-put))
            (bb-put-u16! tl dbi-len)
            (bb-put-bytes! tl dbi-bs)
            (bb-write-type! tl k-type)
            (bb-write-payload! tl k k-type true)
            (bb-write-type! tl v-type)
            (bb-write-payload! tl v v-type false)
            (bb-write-flags! tl flags)))

      :del
      (-> bf
          (bb-put-byte! tl (int op-kv-del))
          (bb-put-u16! tl dbi-len)
          (bb-put-bytes! tl dbi-bs)
          (bb-write-type! tl k-type)
          (bb-write-payload! tl k k-type true)
          (bb-write-flags! tl flags))

      :put-list
      (-> bf
          (bb-put-byte! tl (int op-kv-put-list))
          (bb-put-u16! tl dbi-len)
          (bb-put-bytes! tl dbi-bs)
          (bb-write-type! tl k-type)
          (bb-write-payload! tl k k-type true)
          (bb-write-type! tl (or vt :data))
          (bb-write-payload! tl v :data false)
          (bb-write-flags! tl flags))

      :del-list
      (let [raw-pair? (and (= :raw kt)
                           (= :raw vt)
                           (= 1 (count v)))]
        (-> bf
            (bb-put-byte! tl (int (if raw-pair?
                                   op-kv-del-raw-pair op-kv-del-list)))
            (bb-put-u16! tl dbi-len)
            (bb-put-bytes! tl dbi-bs)
            (bb-write-type! tl k-type)
            (bb-write-payload! tl k k-type true)
            (bb-write-type! tl (or vt :data))
            (bb-write-payload! tl (if raw-pair? (first v) v)
                               (if raw-pair? :raw :data) false)
            (bb-write-flags! tl flags)))

      (raise "Unsupported txn-log KV op"
             {:type :txlog/corrupt
              :op op
              :row row}))))

(defn- bb-put-input-range!
  ^ByteBuffer [^ByteBuffer bf ^ThreadLocal tl ^ByteBuffer input offset length]
  (let [^ByteBuffer out (ensure-room! bf tl (long length))
        start           (.position out)]
    ;; Absolute access also lets parallel WAL workers read the same arena.
    (.put out start input (int offset) (int length))
    (.position out (+ start (int length)))
    out))

(defn- write-encoded-kv-row!
  ^ByteBuffer [^ThreadLocal tl ^ByteBuffer bf ^EncodedKVTxData row ^HashMap
               dbi-cache]
  (let [^datalevin.lmdb.KVTxData tx
        (.-tx row)
        ^bytes dbi-bs   (dbi-name-bytes (.-dbi-name tx) dbi-cache)
        put?            (= :put (.-op tx))
        ^ByteBuffer input
        (.-buffer row)
        ^ByteBuffer out (-> bf
                            (bb-put-byte! tl
                                          (int (if put? op-kv-put op-kv-del)))
                            (bb-put-u16! tl (alength dbi-bs))
                            (bb-put-bytes! tl dbi-bs)
                            (bb-write-type! tl (or (.-kt tx) :data))
                            (bb-put-u16! tl (.-key-length row))
                            (bb-put-input-range! tl input (.-key-offset row)
                                                 (.-key-length row)))
        ^ByteBuffer out (if put?
                          (-> out
                              (bb-write-type! tl (or (.-vt tx) :data))
                              (bb-put-u32! tl (.-value-length row))
                              (bb-put-input-range! tl input (.-value-offset row)
                                                   (.-value-length row)))
                          out)]
    (bb-write-flags! out tl (.-flags tx))))

(defn- write-kv-row!
  ([^ThreadLocal tl ^ByteBuffer bf row]
   (write-kv-row! tl bf row nil))
  ([^ThreadLocal tl ^ByteBuffer bf row ^HashMap dbi-cache]
   (cond
     (instance? OwnedKVTxData row)
     (let [^OwnedKVTxData row
           row
           op              (.-op row)
           ^bytes name     (dbi-name-bytes (.-dbi row) dbi-cache)
           ^bytes key      (.-key row)
           ^bytes value    (.-value row)
           ^ByteBuffer out (-> bf
                               (bb-put-byte!
                                 tl (int (case op :put op-kv-put :del op-kv-del
                                               :put-list op-kv-put-list
                                           :del-list op-kv-del-list)))
                               (bb-put-u16! tl (alength name))
                               (bb-put-bytes! tl name)
                               (bb-write-type! tl (.-kt row))
                               (bb-put-u16! tl (alength key))
                               (bb-put-bytes! tl key))
           out             (if (= op :del) out
                               (-> out (bb-write-type! tl (.-vt row))
                                   (bb-put-u32! tl (alength value))
                                 (bb-put-bytes! tl value)))]
       (bb-write-flags! out tl (.-flags row)))

     (instance? FrozenEAV row)
     ;; Match freeze-owned-eav-row without allocating a key or value list.
     (let [^FrozenEAV tx row
           added?        (.-added? tx)
           ^bytes name   (dbi-name-bytes c/eav dbi-cache)]
       (-> bf
           (bb-put-byte! tl (int (if added? op-kv-put op-kv-del-raw-pair)))
           (bb-put-u16! tl (alength name))
           (bb-put-bytes! tl name)
           (bb-write-type! tl (if added? :id :raw))
           (bb-put-u16! tl Long/BYTES)
           (bb-put-long! tl (.-e tx))
           (bb-write-type! tl :raw)
           (bb-write-payload! tl (.-avg tx) :raw false)
           (bb-write-flags! tl nil)))

     (instance? EncodedKVTxData row)
     (write-encoded-kv-row! tl bf row dbi-cache)

     (instance? DatomKVTxData row)
     (let [^DatomKVTxData tx row
           ^bytes avg        (.-avg tx)
           length            (alength avg)
           _                 (when (> length 65535)
                               (raise "Txn-log u16 field out of range"
                                      {:value length :type :txlog/corrupt}))
           ^ByteBuffer out   (ensure-room! bf tl (+ 11 length))]
       ;; AVG already contains the encoded attribute, value and giant pointer.
       ;; Blind-insert flags are deliberately omitted: replay is idempotent.
       (.put out (byte (if (.-added? tx) op-datom-add op-datom-retract)))
       (.putLong out (.-e tx))
       (.putShort out (unchecked-short length))
       (.put out avg)
       out)

     (instance? datalevin.lmdb.KVTxData row)
     (let [^datalevin.lmdb.KVTxData tx row]
       (write-kv-components! tl
                             bf
                             (.-op tx)
                             (.-dbi-name tx)
                             (.-k tx)
                             (.-v tx)
                             (.-kt tx)
                             (.-vt tx)
                             (.-flags tx)
                             row
                             dbi-cache))

     (vector? row)
     (write-kv-components! tl
                           bf
                           (nth row 0 nil)
                           (nth row 1 nil)
                           (nth row 2 nil)
                           (nth row 3 nil)
                           (nth row 4 nil)
                           (nth row 5 nil)
                           (nth row 6 nil)
                           row
                           dbi-cache)

     (instance? java.util.List row)
     (let [^List row* row
           n          (.size row*)]
       (write-kv-components! tl
                             bf
                             (when (< 0 n) (.get row* 0))
                             (when (< 1 n) (.get row* 1))
                             (when (< 2 n) (.get row* 2))
                             (when (< 3 n) (.get row* 3))
                             (when (< 4 n) (.get row* 4))
                             (when (< 5 n) (.get row* 5))
                             (when (< 6 n) (.get row* 6))
                             row
                             dbi-cache))

     :else
     (raise "Txn-log row must be a vector or KVTxData"
            {:type :txlog/corrupt
             :row row}))))

(defn use-parallel-row-encoding?
  [^long row-count]
  (and (>= row-count (long parallel-row-encode-min-rows))
       (> (.availableProcessors (Runtime/getRuntime)) 1)))

(defn- parallel-row-encode-chunk-size
  ^long [^long row-count]
  (let [cores
        (long (max 1 (long (.availableProcessors (Runtime/getRuntime)))))
        target-task-count (long (max
                                  1
                                  (*
                                    (long
                                      parallel-row-encode-target-tasks-per-core)
                                    cores)))
        ceil-size         (long (quot (+ row-count (dec target-task-count))
                                      target-task-count))]
    (long (max (long parallel-row-encode-min-chunk-size) ceil-size))))

(defn- encode-kv-row-chunk-bytes
  ^bytes [^List rowsv ^long start ^long end]
  (let [^ThreadLocal tl    tl-row-encode-buffer
        ^HashMap dbi-cache (.get tl-dbi-name-cache)
        end*               (int end)]
    (.clear dbi-cache)
    (loop [i (int start)
           ^ByteBuffer bf (.clear ^ByteBuffer (.get tl))]
      (if (< i end*)
        (recur (unchecked-inc-int i)
               (write-kv-row! tl bf (.get rowsv i) dbi-cache))
        (let [len (.position bf)
              out (byte-array len)]
          (.flip bf)
          (.get bf out)
          (maybe-shrink-threadlocal-buffer!
           tl bf len tl-row-encode-buffer-initial-cap)
          (maybe-shrink-bits-buffer!)
          out)))))

(defn- append-kv-row-bytes!
  ^ByteBuffer [^ByteBuffer bf ^ThreadLocal tl rows]
  (reduce (fn [^ByteBuffer acc ^bytes row-bytes]
            (bb-put-bytes! acc tl row-bytes))
          bf
          rows))

(defn- append-parallel-kv-row-bytes!
  ^ByteBuffer [^ByteBuffer bf ^ThreadLocal tl ^List rowsv ^long row-count]
  (let [chunk-size (parallel-row-encode-chunk-size row-count)]
    (append-kv-row-bytes!
     bf
     tl
     (map+ (fn [start]
             (let [start (long start)
                   end   (min row-count (+ start chunk-size))]
               (encode-kv-row-chunk-bytes rowsv start end)))
           (range 0 row-count chunk-size)))))

(defn- decode-kv-row
  [^ByteBuffer bf ^long opcode]
  (let [dbi-len (bb-get-u16 bf {:field :dbi-len})
        dbi-bs  (bb-get-bytes bf dbi-len {:field :dbi-bytes})
        dbi     (String. ^bytes dbi-bs StandardCharsets/UTF_8)
        k-type  (when-not (= opcode 0x1b) (bb-read-type bf))
        k-len   (if (= opcode 0x1b) 0 (bb-get-u16 bf {:field :key-len}))
        k-bs    (bb-get-bytes bf k-len {:field :key-bytes})
        k       (when-not (= opcode 0x1b) (decode-bits k-bs k-type))]
    (case opcode
      0x1b (let [flags (bb-read-flags bf)]
             (cond-> [:clear dbi nil nil :raw :raw]
               (seq flags) (conj flags)))
      0x10 (let [v-type (bb-read-type bf)
                 v-len  (bb-get-u32 bf {:field :val-len})
                 v-bs   (bb-get-bytes bf v-len {:field :val-bytes})
                 flags  (bb-read-flags bf)
                 v      (decode-bits v-bs v-type)]
             (cond-> [:put dbi k v k-type v-type]
               (seq flags) (conj flags)))
      0x11 (let [flags (bb-read-flags bf)]
             (cond-> [:del dbi k k-type]
               (seq flags) (conj flags)))
      0x16 (let [v-type (bb-read-type bf)
                 v-len  (bb-get-u32 bf {:field :val-len})
                 v-bs   (bb-get-bytes bf v-len {:field :val-bytes})
                 flags  (bb-read-flags bf)
                 v      (decode-bits v-bs :data)]
             (cond-> [:put-list dbi k v k-type v-type]
               (seq flags) (conj flags)))
      0x17 (let [v-type (bb-read-type bf)
                 v-len  (bb-get-u32 bf {:field :val-len})
                 v-bs   (bb-get-bytes bf v-len {:field :val-bytes})
                 flags  (bb-read-flags bf)
                 v      (decode-bits v-bs :data)]
             (cond-> [:del-list dbi k v k-type v-type]
               (seq flags) (conj flags)))
      0x1a (let [v-type (bb-read-type bf)
                 v-len  (bb-get-u32 bf {:field :val-len})
                 v-bs   (bb-get-bytes bf v-len {:field :val-bytes})
                 flags  (bb-read-flags bf)]
             (when-not (and (= :raw k-type)
                            (= :raw v-type))
               (raise "Raw pair deletion must contain raw bytes"
                      {:type :txlog/corrupt}))
             (cond-> [:del-list dbi k [v-bs] :raw :raw]
               (seq flags) (conj flags)))
      (raise "Unknown txn-log opcode"
             {:type :txlog/corrupt
              :opcode opcode}))))

(defn- inverse-eav-datom [ave eav op]
  (when (and (= 6 (count eav))
             (= c/eav (nth eav 1))
             (= op (nth eav 0))
             (= :id (nth eav 4))
             (= :raw (nth eav 5)))
    (let [avg     (nth ave 2)
          e       (nth eav 2)
          value   (nth ave 3)
          inverse (nth eav 3)
          added?  (= :put op)]
      (when (and (bytes? avg)
                 (integer? e))
        (let [other (if added?
                      (when (= value e) inverse)
                      (when (and (vector? value)
                                 (= 1 (count value))
                                 (= e (nth value 0))
                                 (vector? inverse)
                                 (= 1 (count inverse)))
                        (nth inverse 0)))]
          (when (and (bytes? other)
                     (Arrays/equals ^bytes avg ^bytes other))
            (DatomKVTxData. (long e) avg added? false)))))))

(defn compact-replay-rows
  "Reconstitute compact datoms from adjacent physical AVE/EAV replay rows.
  Only exact, flag-free inverse pairs qualify; other KV rows retain their
  order."
  ^FastList [rows]
  (let [rows (vec rows)
        n    (count rows)
        out  (FastList. n)]
    (loop [i 0]
      (when (< i n)
        (let [row   (nth rows i)
              datom (when (and (= c/ave (nth row 1 nil))
                               (= 6 (count row))
                               (= :raw (nth row 4))
                               (= :id (nth row 5))
                               (< (inc i) n))
                      (let [op (nth row 0)]
                        (when (or (= :put op) (= :del-list op))
                          (inverse-eav-datom row (nth rows (inc i)) op))))]
          (if datom
            (do (.add out datom) (recur (+ i 2)))
            (do (.add out row) (recur (inc i)))))))
    out))

(defn- encode-commit-row-payload-into
  ^ByteBuffer [^ByteBuffer bf0 lsn tx-time rows {:keys [ha-term]}]
  (let [^List rowsv     (if (instance? List rows) rows (ensure-fast-list rows))
        row-count       (long (.size rowsv))
        major
        (if (if (instance? RowRegions rowsv)
              (let [iterator (.iterator rowsv)]
                (loop []
                  (when (.hasNext iterator)
                    (if (instance? DatomKVTxData (.next iterator))
                      true (recur)))))
              (l/datom-kv-txs? rowsv))
          commit-payload-format-major
          legacy-commit-payload-format-major)
        parallel-rows?  (use-parallel-row-encoding? row-count)
        ha-term         (some-> ha-term long)
        flags           (int (if (some? ha-term)
                               commit-payload-ha-term-flag
                               0))
        ;; A borrowed body is not reusable while encoding or awaiting append.
        ^ThreadLocal tl nil
        ^HashMap dbi-cache
        (when-not parallel-rows?
          (.get tl-dbi-name-cache))
        _               (when dbi-cache (.clear dbi-cache))
        ^ByteBuffer bf1 (-> bf0
                            (bb-put-bytes! tl commit-payload-magic-bytes)
                            (bb-put-byte! tl major)
                            (bb-put-byte! tl flags)
                            (bb-put-u16! tl 0)
                            (bb-put-long! tl (long lsn))
                            (bb-put-long! tl (long tx-time))
                            (cond-> (some? ha-term)
                              (bb-put-long! tl ha-term))
                            (bb-put-u32! tl row-count))
        ^ByteBuffer bfN (cond
                          parallel-rows?
                          (append-parallel-kv-row-bytes! bf1
                                                         tl
                                                         rowsv
                                                         row-count)

                          (instance? RowRegions rowsv)
                          (let [iterator (.iterator rowsv)]
                            (loop [^ByteBuffer bf bf1]
                              (if (.hasNext iterator)
                                (recur (write-kv-row! tl bf (.next iterator)
                                                     dbi-cache))
                                bf)))

                          :else
                          (loop [i              0
                                 ^ByteBuffer bf bf1]
                            (if (< i row-count)
                              (recur (unchecked-inc-int i)
                                     (write-kv-row! tl bf (.get rowsv i)
                                                    dbi-cache))
                              bf)))]
    (.flip bfN)
    (maybe-shrink-bits-buffer!)
    bfN))

(defn release-commit-row-payload-buffer!
  "Return a borrowed payload buffer on the thread that encoded it, after its
  synchronous consumer has finished. The buffer must not be retained afterward."
  [^ByteBuffer body]
  (.set tl-commit-body-buffer body)
  (maybe-shrink-threadlocal-buffer!
   tl-commit-body-buffer body (.limit body) tl-commit-body-buffer-initial-cap)
  nil)

(defn encode-commit-row-payload-buffer
  "Encode canonical WAL rows into a borrowed buffer, ready to read. Release it
  with release-commit-row-payload-buffer! in finally. Nested encodes use another
  buffer so hooks cannot overwrite a payload awaiting its synchronous append."
  (^ByteBuffer [lsn tx-time rows]
   (encode-commit-row-payload-buffer lsn tx-time rows {}))
  (^ByteBuffer [lsn tx-time rows opts]
   (let [^ByteBuffer body (or (.get tl-commit-body-buffer)
                              (ByteBuffer/allocate
                                tl-commit-body-buffer-initial-cap))]
     (.set tl-commit-body-buffer nil)
     (try
       (encode-commit-row-payload-into (.clear body) lsn tx-time rows opts)
       (catch Throwable t
         (release-commit-row-payload-buffer! body)
         (throw t))))))

(defn encode-commit-row-payload
  "Encode canonical txn-log payload as independently owned binary bytes."
  ([lsn tx-time rows]
   (encode-commit-row-payload lsn tx-time rows {}))
  ([lsn tx-time rows opts]
   (let [^ByteBuffer body (encode-commit-row-payload-buffer lsn tx-time rows
                                                            opts)]
     (try
       (let [out (byte-array (.remaining body))]
         (.get body out)
         out)
       (finally (release-commit-row-payload-buffer! body))))))

(defn patch-commit-row-payload-buffer-header!
  "Patch a writable payload at its current position without consuming it."
  [^ByteBuffer body ^long lsn ^long tx-time]
  (let [start (.position body)]
    (.putLong body (+ start (int commit-payload-lsn-offset)) lsn)
    (.putLong body (+ start (int commit-payload-tx-time-offset)) tx-time))
  body)

(defn patch-commit-row-payload-header!
  [^bytes body ^long lsn ^long tx-time]
  (let [^ByteBuffer bf (ByteBuffer/wrap body)]
    (.position bf (int commit-payload-lsn-offset))
    (.putLong bf (long lsn))
    (.position bf (int commit-payload-tx-time-offset))
    (.putLong bf (long tx-time)))
  body)

(defn- decode-commit-row-payload-prefix
  [^ByteBuffer bf]
  (let [^bytes magic (bb-get-bytes bf 4 {:field :magic})
        major        (bb-get-u8 bf {:field :major})
        flags        (bb-get-u8 bf {:field :flags})
        _reserved    (bb-get-u16 bf {:field :reserved})
        lsn          (bb-get-long bf {:field :lsn})
        tx-time      (bb-get-long bf {:field :tx-time})
        ha-term
        (when (pos? (long (bit-and (long flags)
                                   (long commit-payload-ha-term-flag))))
          (bb-get-long bf {:field :ha-term}))
        op-count     (bb-get-u32 bf {:field :op-count})]
    (when-not (Arrays/equals magic ^bytes commit-payload-magic-bytes)
      (raise "Invalid txn-log payload magic"
             {:type :txlog/corrupt}))
    (when-not (or (= major legacy-commit-payload-format-major)
                  (= major commit-payload-format-major))
      (raise "Unsupported txn-log payload format major"
             {:type :txlog/corrupt
              :major major
              :expected commit-payload-format-major}))
    (when (> (long op-count) (long Integer/MAX_VALUE))
      (raise "Txn-log payload op count overflow"
             {:type :txlog/corrupt
              :op-count op-count}))
    {:major major
     :lsn lsn
     :ts tx-time
     :ha-term (some-> ha-term long)
     :op-count op-count}))

(defn decode-commit-row-payload-header
  "Decode only the fixed-size txn-log payload header without materializing ops."
  [^bytes body]
  (let [{:keys [lsn ts ha-term op-count]}
        (decode-commit-row-payload-prefix (ByteBuffer/wrap body))]
    (cond-> {:lsn lsn
             :ts ts
             :op-count op-count}
      (some? ha-term)
      (assoc :ha-term ha-term))))

(def ^:const max-commit-row-header-size 36)

(defn commit-row-payload-region
  "Describe the encoded row region without retaining or consuming its buffer."
  [^ByteBuffer body]
  (let [bf     (.duplicate body)
        start  (.position bf)
        header (decode-commit-row-payload-prefix bf)]
    (assoc (select-keys header [:major :op-count])
           :offset (.position bf)
           :header-size (- (.position bf) start))))

(defn encode-commit-row-header
  "Build an owned header for already encoded rows, with the commit's HA term."
  ^ByteBuffer [major row-count opts]
  (let [body (ByteBuffer/wrap (encode-commit-row-payload 0 0 [] opts))]
    (.put body 4 (byte major))
    (.putInt body (- (.limit body) 4) (int row-count))
    body))

(defrecord CommitRowGroup [bodies header-size body-size row-count major])

(def ^:private ^Class object-array-class (Class/forName "[Ljava.lang.Object;"))

(defn prepare-commit-row-group
  "Validate prepared payload headers and describe their ordered row regions.
  Retain owned inputs without allocating or copying a combined payload. Equal
  HA terms imply equal header sizes, including for mixed format-1/format-2
  rows."
  [bodies]
  (let [;; Retain indexed carriers. Normalize linked/sequential inputs once so
        ;; header validation and later gathering keep constant-time indexing.
        bodies     (if (or (.isInstance object-array-class bodies)
                           (instance? clojure.lang.Indexed bodies)
                           (and (instance? List bodies)
                                (instance? RandomAccess bodies)))
                     bodies (vec bodies))
        body-count (count bodies)]
    (when (zero? body-count)
      (throw (IllegalArgumentException. "A WAL group cannot be empty")))
    (let [^bytes first-body (nth bodies 0)
          bf                (ByteBuffer/wrap first-body)
          first-header      (decode-commit-row-payload-prefix bf)
          header-size       (.position bf)]
      (loop [index     1
             size      (long (alength first-body))
             row-count (long (:op-count first-header))
             major     (long (:major first-header))]
        (when (or (> size Integer/MAX_VALUE) (> row-count Integer/MAX_VALUE))
          (raise "Prepared WAL group exceeds the record size limit"
                 {:type :txlog/payload-overflow :outcome :not-committed}))
        (if (< index body-count)
          (let [^bytes body (nth bodies index)
                bf          (ByteBuffer/wrap body)
                header      (decode-commit-row-payload-prefix bf)]
            (when-not (= (:ha-term first-header) (:ha-term header))
              (raise "Prepared WAL group contains different HA terms"
                     {:type :txlog/mixed-terms :outcome :not-committed}))
            (recur (inc index) (+ size (- (alength body) header-size))
                   (+ row-count (long (:op-count header)))
                   (max major (long (:major header)))))
          (->CommitRowGroup bodies header-size size row-count major))))))

(defn write-commit-row-group-header!
  "Write a combined payload header at the current position, advancing it.
  Input payloads stay unchanged; the insertion owner stamps this output only."
  [^ByteBuffer out group]
  (let [start (.position out)
        size  (int (:header-size group))]
    (.put out ^bytes (nth (:bodies group) 0) 0 size)
    ;; Format 2 also accepts all ordinary format-1 KV opcodes.
    (.put out (+ start 4) (byte (:major group)))
    (.putInt out (+ start (- size 4)) (int (:row-count group))))
  out)

(defn write-commit-row-group!
  "Assemble a prepared group directly into its final write buffer. Advance the
  output position without joining or copying input rows into an intermediate."
  [^ByteBuffer out group]
  (write-commit-row-group-header! out group)
  (let [start  (int (:header-size group))
        bodies (:bodies group)]
    (dotimes [idx (count bodies)]
      (let [^bytes body (nth bodies idx)]
        (.put out body start (- (alength body) start)))))
  out)

(defn combine-commit-row-payloads
  "Materialize prepared payloads as ordinary owned bytes for callers that need
  them. The result never aliases an input, including for a single payload.
  Insertion uses the group regions directly."
  ^bytes [bodies]
  (if (= 1 (count bodies))
    (aclone ^bytes (nth bodies 0))
    (let [group (prepare-commit-row-group bodies)
          out   (byte-array (int (:body-size group)))]
      (write-commit-row-group! (ByteBuffer/wrap out) group)
      out)))

(defn decode-raw-commit-row-payload
  "Bounded private-KV replay. Accept physical raw puts, key deletes and
  duplicate deletes only, with no
  object deserialization or body evaluation. Charge the source, detached bytes,
  strings and row carriers before materializing any rows."
  [^bytes body ^long workspace-bytes]
  (let [bf       (ByteBuffer/wrap body)
        {:keys [lsn op-count]}
        (decode-commit-row-payload-prefix bf)
        required (+ (* 4 (long (alength body))) (* 512 (long op-count)))]
    (when (> required workspace-bytes)
      (raise "Decoded WAL record exceeds the recovery workspace"
             {:type :txlog/recovery-record-too-large
              :required-bytes required :workspace-bytes workspace-bytes}))
    (let [rows (loop [idx 0
                      out []]
                 (if (= idx op-count)
                   out
                   (let [opcode (int (bb-get-u8 bf))
                         _      (when-not (#{0x10 0x11 0x1a 0x1b} opcode)
                                  (raise "Unsupported private WAL operation"
                                         {:type :txlog/corrupt :opcode opcode}))
                         dbi    (String. ^bytes
                                         (bb-get-bytes bf (bb-get-u16 bf) nil)
                                         StandardCharsets/UTF_8)
                         kt     (if (= opcode 0x1b) :raw (bb-read-type bf))
                         _      (when-not (= :raw kt)
                                  (raise "Private WAL keys must be raw"
                                         {:type :txlog/corrupt :key-type kt}))
                         key    (when-not (= opcode 0x1b)
                                  (bb-get-bytes bf (bb-get-u16 bf) nil))
                         value  (when (#{0x10 0x1a} opcode)
                                  (let [vt (bb-read-type bf)]
                                    (when-not (= :raw vt)
                                      (raise "Private WAL values must be raw"
                                             {:type :txlog/corrupt
                                              :value-type vt}))
                                    (bb-get-bytes bf (bb-get-u32 bf) nil)))
                         flags  (bb-read-flags bf)
                         row    (case opcode
                                  0x1b [:clear dbi nil nil :raw :raw]
                                  0x10 [:put dbi key value :raw :raw]
                                  0x1a [:del-list dbi key [value] :raw :raw]
                                  [:del dbi key :raw])]
                     (recur (inc idx) (conj out (cond-> row (seq flags)
                                                  (conj flags)))))))]
      (when (.hasRemaining bf)
        (raise "Trailing bytes in private WAL payload" {:type :txlog/corrupt}))
      {:lsn lsn :rows rows})))

(defn decode-commit-row-payload
  "Decode raw binary txn-log payload bytes."
  [^bytes body]
  (let [bf  (ByteBuffer/wrap body)
        {:keys [major lsn ts ha-term op-count]}
        (decode-commit-row-payload-prefix bf)]
    (loop [i   (int 0)
           ops []]
      (if (< i ^long op-count)
        (let [opcode (int (bb-get-u8 bf {:field :opcode}))]
          (if (and (= major commit-payload-format-major)
                   (or (= opcode op-datom-add)
                       (= opcode op-datom-retract)))
            (let [e      (bb-get-long bf {:field :entity})
                  n      (bb-get-u16 bf {:field :avg-len})
                  avg    (bb-get-bytes bf n {:field :avg-bytes})
                  added? (= opcode op-datom-add)]
              ;; Preserve the physical-row API used by recovery, HA,
              ;; and open-tx-log, including the original AVE/EAV order.
              (recur (unchecked-inc-int i)
                     (if added?
                       (conj ops [:put c/ave avg e :raw :id]
                             [:put c/eav e avg :id :raw])
                       (conj ops [:del-list c/ave avg [e] :raw :id]
                             [:del-list c/eav e [avg] :id :raw]))))
            (recur (unchecked-inc-int i)
                   (conj ops (decode-kv-row bf opcode)))))
        (cond-> {:lsn lsn
                 :ts ts
                 :ops ops}
          (some? ha-term)
          (assoc :ha-term (long ha-term)))))))

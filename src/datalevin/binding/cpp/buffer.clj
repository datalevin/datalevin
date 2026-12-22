;;
;; Copyright (c) Huahai Yang. All rights reserved.
;; The use and distribution terms for this software are covered by the
;; Eclipse Public License 2.0 (https://opensource.org/license/epl-2-0)
;; which can be found in the file LICENSE at the root of this distribution.
;; By using this software in any fashion, you are agreeing to be bound by
;; the terms of this license.
;; You must not remove this notice, or any other, from this software.
;;
(ns ^:no-doc datalevin.binding.cpp.buffer
  "Raw value buffers, resource pooling, and DBI handles."
  (:require
   [clojure.string :as s]
   [datalevin.binding.cpp.iter :as iter]
   [datalevin.bits :as b]
   [datalevin.constants :as c]
   [datalevin.buffer :as bf]
   [datalevin.interface :refer [bf-compress set-max-val-size]]
   [datalevin.lmdb :as l :refer [IBuffer IDB]]
   [datalevin.util :refer [raise]])
  (:import
   [datalevin.dtlvnative DTLV DTLV$MDB_val DTLV$MDB_stat]
   [datalevin.cpp BufVal Cursor Dbi Stat Txn Util]
   [java.nio BufferOverflowException ByteBuffer]
   [java.util.concurrent ConcurrentHashMap]
   [org.bytedeco.javacpp LongPointer]))

(def ^:private ^:const ave-multiple-max-buffer-bytes 524288)

(defonce ^:private buffer-allocation-observer* (atom nil))

(defn set-buffer-allocation-observer-reader!
  "Register a thunk returning the current buffer-allocation observer."
  [f]
  (reset! buffer-allocation-observer* f))

(defn- buffer-allocation-observer
  []
  (when-let [f @buffer-allocation-observer*]
    (f)))

(defprotocol ICloseableResource
  (close-resource! [_]))

(defprotocol IValueScratch
  (trim-value-scratch! [_] "Release oversized input buffers after native use."))

(definterface ^:private IIdBuffer
  (^void putKeyId [^long id])
  (^void putValId [^long id]))

(definterface IEncodedInput
  (^datalevin.cpp.BufVal valueBuffer [])
  (^java.nio.ByteBuffer encodedKeyInput [])
  (^java.nio.ByteBuffer encodedValueInput []))

(definterface ^:private IDuplicateDelete
  (^void delWithHint [^datalevin.cpp.Txn txn ^long size]))

(definterface ^:private IWriteCursor
  (^datalevin.cpp.Cursor writeCursor [^datalevin.cpp.Txn txn]))

(definterface ^:private IMultipleBuffer
  (^datalevin.cpp.BufVal multipleValBuffer [^long size])
  (^datalevin.cpp.Cursor multipleWriteCursor [^datalevin.cpp.Txn txn]))

(defn new-bufval [size] (BufVal. size))

(defn close-txn-quiet!
  [^Txn txn]
  (when txn
    (try
      (.close txn)
      (catch Exception _))))

(defn close-bufval-quiet!
  [^BufVal bufval]
  (when bufval
    (try
      (.close bufval)
      (catch Throwable _))))

(defn close-mdb-val-quiet!
  [^DTLV$MDB_val value]
  (when value
    (try
      (.close (.position value 0))
      (catch Throwable _))))

(defn clean-buffer-quiet!
  [^ByteBuffer buffer]
  (when buffer
    (try
      (bf/release-buffer! buffer)
      (catch Throwable _))))

(defn close-cursor-quiet!
  [^Cursor cur]
  (when cur
    (try
      (.close cur)
      (catch Throwable _))))

(defn- flag-value
  "flag key to int value, cover all flags"
  [k]
  (case k
    :fixedmap DTLV/MDB_FIXEDMAP
    :nosubdir DTLV/MDB_NOSUBDIR
    :rdonly-env DTLV/MDB_RDONLY
    :writemap DTLV/MDB_WRITEMAP
    :nometasync DTLV/MDB_NOMETASYNC
    :nosync DTLV/MDB_NOSYNC
    :mapasync DTLV/MDB_MAPASYNC
    :notls DTLV/MDB_NOTLS
    :nolock DTLV/MDB_NOLOCK
    :nordahead DTLV/MDB_NORDAHEAD
    :nomeminit DTLV/MDB_NOMEMINIT
    :inmemory DTLV/MDB_INMEMORY

    :cp-compact DTLV/MDB_CP_COMPACT

    :reversekey DTLV/MDB_REVERSEKEY
    :dupsort DTLV/MDB_DUPSORT
    :integerkey DTLV/MDB_INTEGERKEY
    :dupfixed DTLV/MDB_DUPFIXED
    :integerdup DTLV/MDB_INTEGERDUP
    :reversedup DTLV/MDB_REVERSEDUP
    :create DTLV/MDB_CREATE
    :prefix-compression DTLV/MDB_PREFIX_COMPRESSION
    :counted DTLV/MDB_COUNTED

    :nooverwrite DTLV/MDB_NOOVERWRITE
    :nodupdata DTLV/MDB_NODUPDATA
    :current DTLV/MDB_CURRENT
    :reserve DTLV/MDB_RESERVE
    :append DTLV/MDB_APPEND
    :appenddup DTLV/MDB_APPENDDUP

    :rdonly-txn DTLV/MDB_RDONLY))

(defn kv-flags
  [flags]
  (if (seq flags)
    (reduce (fn [r f] (bit-or ^int r ^int f))
            0 (mapv flag-value flags))
    (int 0)))

(defonce env-flag-map
  {0x01 :fixedmap
   0x4000 :nosubdir
   0x10000 :nosync
   0x20000 :rdonly-env
   0x40000 :nometasync
   0x80000 :writemap
   0x100000 :mapasync
   0x200000 :notls
   0x400000 :nolock
   0x800000 :nordahead
   0x1000000 :nomeminit})

(def ^:private env-flag-mask (reduce bit-or 0 (keys env-flag-map)))
(defonce ^:private ^ConcurrentHashMap env-flag-cache (ConcurrentHashMap.))

(defn env-flag-keys
  [v]
  ;; Cache only the decoding, not the native flags. Masking unknown bits bounds
  ;; the cache to the 2^11 combinations represented by env-flag-map.
  (let [bits (bit-and (long v) (long env-flag-mask))]
    (or (.get env-flag-cache bits)
        (let [flags (reduce-kv
                      (fn [s i k]
                        (if (not= 0 (bit-and (long i) bits)) (conj s k) s))
                      #{} env-flag-map)]
          (or (.putIfAbsent env-flag-cache bits flags) flags)))))

(defn put-bufval
  [^BufVal vp k kt compressor ^ByteBuffer cbf]
  (when-some [x k]
    (let [^ByteBuffer bf (.inBuf vp)]
      (.clear bf)
      (if compressor
        (do (b/put-buffer (.clear cbf) x kt)
            (bf-compress compressor (.flip cbf) bf))
        (b/put-buffer bf x kt))
      (.flip bf)
      (.reset vp))))

(defn put-id-bufval
  [^BufVal vp ^long id compressor ^ByteBuffer cbf]
  (let [^ByteBuffer bf (.inBuf vp)]
    (.clear bf)
    (if compressor
      (do (.clear cbf)
          (.putLong cbf id)
          (bf-compress compressor (.flip cbf) bf))
      (.putLong bf id))
    (.flip bf)
    (.reset vp)))

(defn- cursor-bound
  "Encode each retained bound in scratch owned by this cursor."
  [^Cursor cur slot x t codec scratch]
  (when (some? x)
    (let [bf (.rangeBound cur (int slot) (int c/+max-key-size+))]
      (put-bufval bf x t codec scratch)
      bf)))

(defn- cursor-range
  [cur offset [range-type x y] t codec scratch]
  (l/range-table range-type
                 (cursor-bound cur offset x t codec scratch)
                 (cursor-bound cur (inc (long offset)) y t codec scratch)))

(defn key-range-info*
  [key-codec rtx range-type k1 k2 kt]
  (put-bufval (iter/rtx-start-key-buf rtx) k1 kt key-codec (l/key-bf rtx))
  (put-bufval (iter/rtx-stop-key-buf rtx) k2 kt key-codec (l/key-bf rtx))
  (l/range-table range-type (iter/rtx-start-key-buf rtx)
                 (iter/rtx-stop-key-buf rtx)))

(defn list-range-info*
  [key-codec rtx k-range-type k1 k2 kt v-range-type v1 v2 vt
   value-compressor]
  (let [^BufVal start-kp      (iter/rtx-start-key-buf rtx)
        ^BufVal stop-kp       (iter/rtx-stop-key-buf rtx)
        ^BufVal start-vp      (iter/rtx-start-val-buf rtx)
        ^BufVal stop-vp       (iter/rtx-stop-val-buf rtx)
        ^ByteBuffer k-comp-bf (l/key-bf rtx)
        ^ByteBuffer v-comp-bf (l/val-bf rtx)]
    (put-bufval start-kp k1 kt key-codec k-comp-bf)
    (put-bufval stop-kp k2 kt key-codec k-comp-bf)
    (put-bufval start-vp v1 vt value-compressor v-comp-bf)
    (put-bufval stop-vp v2 vt value-compressor v-comp-bf)
    [(l/range-table k-range-type start-kp stop-kp)
     (l/range-table v-range-type start-vp stop-vp)]))

(defn stat-map [^Stat stat]
  (let [^DTLV$MDB_stat s (.get stat)]
    {:psize (.ms_psize s)
     :depth (.ms_depth s)
     :branch-pages (.ms_branch_pages s)
     :leaf-pages (.ms_leaf_pages s)
     :overflow-pages (.ms_overflow_pages s)
     :entries (.ms_entries s)}))

(defn val-size
  [x]
  (let [^long val-size (b/measure-size x)]
    (if (< Integer/MAX_VALUE val-size)
      (raise "Value size is too large" {:size val-size})
      (let [try-size (* 2 (max 1 val-size))]
        (if (< Integer/MAX_VALUE try-size)
          val-size
          try-size)))))
(deftype DBI [lmdb
              key-codec
              value-codec
              ^Dbi db
              ^BufVal kp
              ^:volatile-mutable ^BufVal vp
              ^ByteBuffer k-comp-bf
              ^:volatile-mutable ^ByteBuffer v-comp-bf
              ^:unsynchronized-mutable ^long value-capacity-hint
              ^boolean dupsort?
              ^boolean dupfixed?
              ^boolean counted?
              ^boolean validate-data?
              ^:volatile-mutable ^BufVal multiple-vp
              ^:volatile-mutable ^DTLV$MDB_val multiple-vals]
  iter/IKeyValCodec
  (dbi-key-codec [_] key-codec)
  (dbi-value-codec [_] value-codec)

  IEncodedInput
  (valueBuffer [_] vp)
  ;; Consume before native put/delete or the next serialization on this DBI.
  ;; Compression consumes scratch position but leaves raw bytes in [0, limit).
  (encodedKeyInput [_] (if key-codec k-comp-bf (.inBuf kp)))
  (encodedValueInput [_] (if value-codec v-comp-bf (.inBuf vp)))

  IValueScratch
  (trim-value-scratch!
    [_]
    (when (> (.capacity ^ByteBuffer (.inBuf vp))
             bf/max-retained-buffer-capacity)
      (let [old-v-comp-bf v-comp-bf]
        (set! value-capacity-hint (long (.capacity ^ByteBuffer (.inBuf vp))))
        (.releaseLargeInput vp)
        (set! v-comp-bf nil)
        (clean-buffer-quiet! old-v-comp-bf))))

  IMultipleBuffer
  (multipleValBuffer
    [_ size]
    (let [size                   (long size)
          ^BufVal current        multiple-vp
          ^long current-capacity (if current
                                   (.capacity ^ByteBuffer (.inBuf current))
                                   0)]
      (when (or (neg? size)
                (> size (long ave-multiple-max-buffer-bytes)))
        (raise "Invalid AVE multiple-value buffer size" {:size size}))
      (when (< current-capacity size)
        (let [doubled-capacity    (if (pos? current-capacity)
                                    (min (long ave-multiple-max-buffer-bytes)
                                         (* 2 current-capacity))
                                    size)
              new-capacity        (long (max size doubled-capacity))
              ^BufVal replacement (new-bufval new-capacity)]
          (set! multiple-vp replacement)
          (close-bufval-quiet! current)
          (when-let [observer (buffer-allocation-observer)]
            (observer new-capacity))))
      multiple-vp))
  (multipleWriteCursor
    [_ txn]
    (when-not multiple-vals
      (set! multiple-vals (DTLV$MDB_val. 2)))
    (Cursor/create txn db kp vp multiple-vals))

  IBuffer
  (put-key
    [this x t]
    (try
      (put-bufval kp x t key-codec k-comp-bf)
      (catch BufferOverflowException _
        (raise "Key cannot be larger than 511 bytes." {:input x}))
      (catch Exception e
        (raise "Error putting r/w key buffer of "
               (.dbi-name this) ": " e {:value x :type t}))))
  (put-val
    [this x t]
    (try
      ;; A remembered size is only a cache hint, never a request to allocate.
      ;; Repeated large writes avoid both remeasuring and allocating the value.
      (when (> value-capacity-hint bf/max-retained-buffer-capacity)
        (.tryCachedCapacity vp value-capacity-hint))
      (when (and value-codec
                 (nil? v-comp-bf))
        (set! v-comp-bf
              (bf/allocate-buffer (.capacity ^ByteBuffer (.inBuf vp)))))
      (put-bufval vp x t value-codec v-comp-bf)
      (catch BufferOverflowException _
        (let [size          (val-size x)
              old-v-comp-bf v-comp-bf]
          (.ensureCapacity vp size)
          (set! v-comp-bf (when value-codec (bf/allocate-buffer size)))
          (clean-buffer-quiet! old-v-comp-bf)
          (set-max-val-size lmdb size)
          (try
            (put-bufval vp x t value-codec v-comp-bf)
            (catch Throwable e
              (trim-value-scratch! this)
              (throw e)))))
      (catch Exception e
        (trim-value-scratch! this)
        (raise "Error putting r/w value buffer of "
               (.dbi-name this) ": " e {:value x :type t}))))

  IIdBuffer
  (putKeyId
    [this id]
    (try
      (put-id-bufval kp id key-codec k-comp-bf)
      (catch BufferOverflowException _
        (raise "Key cannot be larger than 511 bytes." {:input id}))
      (catch Exception e
        (raise "Error putting r/w key buffer of "
               (.dbi-name this) ": " e {:value id :type :id}))))
  (putValId
    [this id]
    (try
      (when (and value-codec
                 (nil? v-comp-bf))
        (set! v-comp-bf
              (bf/allocate-buffer (.capacity ^ByteBuffer (.inBuf vp)))))
      (put-id-bufval vp id value-codec v-comp-bf)
      (catch BufferOverflowException _
        ;; Preserve the generic buffer-growth behavior on the exceptional path.
        (.put-val this (Long/valueOf id) :id))
      (catch Exception e
        (raise "Error putting r/w value buffer of "
               (.dbi-name this) ": " e {:value id :type :id}))))

  IDuplicateDelete
  (delWithHint
    [this txn size]
    ;; Only raw values have a known encoded size before serialization.
    (if value-codec
      (.del this txn false)
      (try (.delWithHint db txn kp vp size)
           (finally (trim-value-scratch! this)))))

  IWriteCursor
  (writeCursor [_ txn] (Cursor/create txn db kp vp))

  IDB
  (dbi [_] db)
  (dbi-name [_] (.getName db))
  (put-read-key
    [_ rtx x t]
    (let [rtx rtx]
      (try
        (put-bufval (iter/rtx-key-buf rtx) x t key-codec (l/key-bf rtx))
        (catch BufferOverflowException _
          (raise "Key cannot be larger than 511 bytes after encoding."
                 {:input x})))))
  (put
    [this txn flags]
    (try (.put db txn kp vp (kv-flags flags))
         (finally (trim-value-scratch! this))))
  (put [this txn] (.put this txn nil))
  (del
    [this txn all?]
    (try (if all? (.del db txn kp nil) (.del db txn kp vp))
         (finally (trim-value-scratch! this))))
  (del [this txn] (.del this txn true))
  (get-kv
    [_ rtx]
    (let [^BufVal kp (iter/rtx-key-buf rtx)
          ^BufVal vp (iter/rtx-val-buf rtx)
          rc         (DTLV/mdb_get (.get ^Txn (iter/rtx-txn rtx))
                                   (.get db) (.ptr kp) (.ptr vp))]
      (Util/checkRc ^int rc)
      (when-not (= rc DTLV/MDB_NOTFOUND)
        (iter/v-bf vp value-codec rtx))))
  (get-key-rank
    [_ rtx]
    (with-open [^LongPointer rp (LongPointer. 1)]
      (let [^BufVal kp (iter/rtx-key-buf rtx)
            rc         (DTLV/mdb_get_key_rank (.get ^Txn (iter/rtx-txn rtx))
                                              (.get db) (.ptr kp) nil rp)]
        (Util/checkRc ^int rc)
        (when-not (= rc DTLV/MDB_NOTFOUND)
          (.get rp)))))
  (get-key-by-rank
    [_ rtx rank]
    (let [^BufVal kp (iter/rtx-key-buf rtx)
          ^BufVal vp (iter/rtx-val-buf rtx)
          rc         (DTLV/mdb_get_rank (.get ^Txn (iter/rtx-txn rtx))
                                        (.get db) (long rank) (.ptr kp)
                                        (.ptr vp))]
      (Util/checkRc ^int rc)
      (when-not (= rc DTLV/MDB_NOTFOUND)
        [(l/k (iter/->KV kp vp key-codec value-codec rtx))
         (iter/v-bf vp value-codec rtx)])))
  (iterate-key
    [this rtx cur bounds k-type]
    (let [ctx (cursor-range cur 0 bounds k-type key-codec (l/key-bf rtx))]
      (iter/->KeyIterable lmdb this cur rtx ctx)))
  (iterate-key-sample
    [this rtx cur indices bounds k-type]
    (let [ctx (cursor-range cur 0 bounds k-type key-codec (l/key-bf rtx))]
      (iter/->KeySampleIterable this indices cur rtx ctx
                                (.iteratorKey ^Cursor cur)
                                (.iteratorVal ^Cursor cur))))
  (iterate-list
    [this rtx cur ks k-type vs v-type]
    (let [ctx [(cursor-range cur 0 ks k-type key-codec (l/key-bf rtx))
               (cursor-range cur 2 vs v-type value-codec (l/val-bf rtx))]]
      (iter/->ListIterable lmdb this cur rtx ctx)))
  (iterate-list-sample
    [this rtx cur indices bounds k-type]
    (let [ctx (cursor-range cur 0 bounds k-type key-codec (l/key-bf rtx))]
      (iter/->ListSampleIterable this indices cur rtx ctx
                                 (.iteratorKey ^Cursor cur)
                                 (.iteratorVal ^Cursor cur))))
  (iterate-list-key-range-val-full
    [this rtx cur bounds k-type]
    (let [ctx (cursor-range cur 0 bounds k-type key-codec (l/key-bf rtx))]
      (iter/->ListKeyRangeFullValIterable lmdb this cur rtx ctx)))
  (iterate-list-val-full
    [this rtx cur]
    (iter/->ListFullValIterable lmdb this cur rtx))
  (iterate-kv
    [this rtx cur k-range k-type v-type]
    (if dupsort?
      (let [range-type (first k-range)]
        (if (and (keyword? range-type)
                 (s/ends-with? (name range-type) "-back"))
          (.iterate-list this rtx cur k-range k-type [:all] v-type)
          (.iterate-list-key-range-val-full this rtx cur k-range k-type)))
      (.iterate-key this rtx cur k-range k-type)))
  (get-cursor
    [_ rtx]
    (let [^Txn txn (iter/rtx-txn rtx)]
      (.getCursor txn db (iter/rtx-key-buf rtx) (iter/rtx-val-buf rtx))))
  (cursor-count [_ cur] (.count ^Cursor cur))
  (close-cursor [_ cur] (.close ^Cursor cur))
  (return-cursor [_ cur] (.release ^Cursor cur))

  ICloseableResource
  (close-resource!
    [_]
    (close-bufval-quiet! kp)
    (close-bufval-quiet! vp)
    (close-bufval-quiet! multiple-vp)
    (close-mdb-val-quiet! multiple-vals)
    (clean-buffer-quiet! k-comp-bf)
    (clean-buffer-quiet! v-comp-bf)
    (try
      (.close db)
      (catch Throwable _))
    nil))

(defn close-dbi-quiet!
  [^DBI dbi]
  (when dbi
    (try
      (close-resource! dbi)
      (catch Throwable _))))

(defn dbi-val-compressor
  [^DBI dbi]
  (.-value-codec dbi))

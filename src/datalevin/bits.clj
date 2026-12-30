;;
;; Copyright (c) Huahai Yang. All rights reserved.
;; The use and distribution terms for this software are covered by the
;; Eclipse Public License 2.0 (https://opensource.org/license/epl-2-0)
;; which can be found in the file LICENSE at the root of this distribution.
;; By using this software in any fashion, you are agreeing to be bound by
;; the terms of this license.
;; You must not remove this notice, or any other, from this software.
;;
(ns ^:no-doc datalevin.bits
  "Handle binary encoding of data, and read/write to buffers, etc."
  (:require
   [datalevin.constants :as c]
   [datalevin.buffer :as bf]
   [datalevin.util :as u :refer [raise]]
   [datalevin.ints :as i]
   [datalevin.sparselist :as sl]
   [clojure.string :as s]
   [taoensso.nippy :as nippy]
   [taoensso.nippy.io :as nippy-io]
   [taoensso.nippy.impl :as nippy-impl]
   [taoensso.nippy.schema :as nippy-schema])
  (:import
   [java.util Arrays UUID Date Base64 Base64$Decoder Base64$Encoder]
   [java.util.regex Pattern]
   [java.math BigInteger BigDecimal]
   [java.io EOFException Writer]
   [java.nio BufferOverflowException ByteBuffer ByteOrder]
   [java.nio.charset StandardCharsets]
   [java.lang String]
   [org.roaringbitmap RoaringBitmap RoaringBitmapWriter  FastAggregation]
   [org.roaringbitmap.longlong Roaring64Bitmap]
   [datalevin.utl BitOps BufOps BufOps$Utf8Encoder]))

;; base64

(defonce base64-encoder (.withoutPadding (Base64/getEncoder)))

(defonce base64-decoder (Base64/getDecoder))

(defn encode-base64
  "encode bytes into a base64 string"
  [bs]
  (.encodeToString ^Base64$Encoder base64-encoder bs))

(defn decode-base64
  "decode a base64 string to return the bytes"
  [^String s]
  (.decode ^Base64$Decoder base64-decoder s))

;; writer/reader

(defonce std-print-bytes (get-method print-method (Class/forName "[B")))

(defmethod print-method (Class/forName "[B")
  [^bytes bs, ^Writer w]
  (if u/*datalevin-print*
    (doto w
      (.write "#datalevin/bytes ")
      (.write "\"")
      (.write ^String (encode-base64 bs))
      (.write "\""))
    (std-print-bytes bs w)))

(defn bytes-from-reader ^bytes [s] (decode-base64 s))

(defonce std-print-pattern (get-method print-method Pattern))

(defmethod print-method Pattern
  [^Pattern p, ^Writer w]
  (if u/*datalevin-print*
    (doto w
      (.write "#datalevin/regex ")
      (.write "\"")
      (.write ^String (s/escape (.toString p) {\\ "\\\\"}))
      (.write "\""))
    (std-print-pattern p w)))

(defn regex-from-reader ^Pattern [s] (Pattern/compile s))

(defonce std-print-big-integer (get-method print-method BigInteger))

(defmethod print-method BigInteger
  [^BigInteger bi, ^Writer w]
  (if u/*datalevin-print*
    (doto w
      (.write "#datalevin/bigint ")
      (.write "\"")
      (.write ^String (.toString bi))
      (.write "\""))
    (std-print-big-integer bi w)))

(defn bigint-from-reader ^BigInteger [^String s] (BigInteger. s))

;; nippy

(defn ^:no-doc serialization-allowlist
  "Effective Java serialization allowlist for storage and wire codecs."
  []
  (if (seq c/*data-serializable-classes*)
    (into nippy/*thaw-serializable-allowlist* c/*data-serializable-classes*)
    nippy/*thaw-serializable-allowlist*))

(defn- allowlist-form
  [mode [wire-active? with-wire] form]
  (let [policy    (case mode
                    :freeze `nippy/*freeze-serializable-allowlist*
                    :thaw   `nippy/*thaw-serializable-allowlist*)
        allowlist (gensym "allowlist")
        same?     `(identical? ~allowlist ~policy)]
    `(let [~allowlist (serialization-allowlist)]
       (if ~(if with-wire `(and ~wire-active? ~same?) same?)
         ~form
         ~(if with-wire
            `(~with-wire ~mode ~allowlist ~form)
            `(binding [~policy ~allowlist] ~form))))))

(defmacro with-freeze-allowlist
  "Reject Class values and freeze under the effective allowlist.
  Wire callers supply [wire-active? with-wire-bindings] to bind both together."
  ([value form] `(with-freeze-allowlist ~value nil ~form))
  ([value wire form]
   `(do
      (when (instance? Class ~value)
        (raise "Unfreezable type: java.lang.Class" {}))
      ~(allowlist-form :freeze wire form))))

(defmacro with-thaw-allowlist
  "Thaw under the effective allowlist, optionally using the wire bindings."
  ([form] (allowlist-form :thaw nil form))
  ([wire form] (allowlist-form :thaw wire form)))

(defn serialize ^bytes
  [x]
  (with-freeze-allowlist x (nippy/fast-freeze x)))

(defn- native-decoding-error?
  [e]
  (some #(= :native-value/decode (:error (ex-data %)))
        (u/cause-chain e)))

(defn- thaw-legacy
  [^bytes bs ^Exception primary]
  (try
    (nippy/thaw bs)
    (catch Exception fallback
      ;; Headerless decode errors otherwise disappear behind Nippy's generic
      ;; legacy-format error. Retain both failures without copying payloads.
      (.addSuppressed fallback primary)
      (throw fallback))))

(defn- deserialize*
  [^bytes bs]
  (try
    (nippy/fast-thaw bs)
    (catch Exception e
      ;; A native reader failure is not an old Nippy header. Retrying thaw
      ;; would hide the missing runtime binding behind a format error.
      (when (native-decoding-error? e) (throw e))
      (thaw-legacy bs e))))

(defn deserialize
  "Deserialize from bytes. "
  [^bytes bs]
  (with-thaw-allowlist (deserialize* bs)))

;; bitmap

(defn bitmap
  "Create a roaringbitmap. Expect a sorted integer collection"
  ([]
   (RoaringBitmap.))
  ([ints]
   (let [^RoaringBitmapWriter writer (-> (RoaringBitmapWriter/writer)
                                         (.initialCapacity (count ints))
                                         (.get))]
     (doseq [^int i ints] (.add writer i))
     (.get writer))))

(defn bitmap? [x] (instance? RoaringBitmap x))

(defn bitmap-del
  "Delete an int from the bitmap"
  [^RoaringBitmap bm i]
  (.remove bm ^int i)
  bm)

(defn bitmap-add
  "Add an int from the bitmap"
  [^RoaringBitmap bm i]
  (.add bm ^int i)
  bm)

(defn bitmap-and
  [a b]
  (cond
    (nil? a) b
    (nil? b) a
    :else    (.and ^RoaringBitmap a ^RoaringBitmap b)))

(defn bitmaps-and
  [bitmaps]
  (when-not (empty? bitmaps)
    (FastAggregation/and
      ^"[Lorg.roaringbitmap.RoaringBitmap;"
      (into-array RoaringBitmap bitmaps))))

(defn bitmaps-or
  [bitmaps]
  (when-not (empty? bitmaps)
    (FastAggregation/or
      ^"[Lorg.roaringbitmap.RoaringBitmap;"
      (into-array RoaringBitmap bitmaps))))

(defn bitmap-or
  [a b]
  (cond
    (nil? a) nil
    (nil? b) nil
    :else    (.or ^RoaringBitmap a ^RoaringBitmap b)))

(defn bitmap-empty? [bm] (or (nil? bm) (.isEmpty ^RoaringBitmap bm)))

(defn- get-bitmap
  [^ByteBuffer bf]
  (let [bm (RoaringBitmap.)] (.deserialize bm bf) bm))

(defn- put-bitmap [^ByteBuffer bf ^RoaringBitmap x] (.serialize x bf))

;; 64-bit bitmap

(defn bitmap64
  "Create a 64-bit roaring bitmap from a collection of longs"
  ([]
   (Roaring64Bitmap.))
  ([longs]
   (let [bm (Roaring64Bitmap.)]
     (doseq [l longs] (.addLong bm (long l)))
     bm)))

(defn bitmap64-add
  "Add a long to the 64-bit bitmap"
  [^Roaring64Bitmap bm ^long l]
  (.addLong bm l)
  bm)

(defn bitmap64-contains?
  "Check if the 64-bit bitmap contains the given long"
  [^Roaring64Bitmap bm ^long l]
  (.contains bm l))

(defn bitmap64-cardinality
  "Return the number of elements in the 64-bit bitmap"
  ^long [^Roaring64Bitmap bm]
  (.getLongCardinality bm))

(defn bitmap64-min
  "Return the minimum value in the 64-bit bitmap"
  ^long [^Roaring64Bitmap bm]
  (.first bm))

(defn bitmap64-max
  "Return the maximum value in the 64-bit bitmap"
  ^long [^Roaring64Bitmap bm]
  (.last bm))

(defn bitmap64->longs
  "Return the values in the 64-bit bitmap as a long array"
  [^Roaring64Bitmap bm]
  (.toArray bm))

;; data read/write from/to buffer

(defn- get-long
  "Get a long from a ByteBuffer"
  [^ByteBuffer bb]
  (.getLong bb))

(defn get-int
  "Get an int from a ByteBuffer"
  [^ByteBuffer bb]
  (.getInt bb))

(defn get-short
  "Get a short from a ByteBuffer"
  [^ByteBuffer bb]
  (.getShort bb))

(defn- get-byte
  "Get a byte from a ByteBuffer"
  [^ByteBuffer bb]
  (.get bb))

(defn get-bytes
  "Copy content from a ByteBuffer to a byte array, useful for
   e.g. read txn result, as buffer content is gone when txn is done"
  ([^ByteBuffer bb]
   (let [ba (byte-array (.remaining bb))]
     (.get bb ba)
     ba))
  ([^ByteBuffer bb n]
   (let [ba (byte-array n)]
     (.get bb ba 0 n)
     ba)))

(defn- get-bytes-val
  [^ByteBuffer bf ^long post-v]
  (get-bytes bf (- (.remaining bf) post-v)))

(defn freeze-to-bb!
  "Freeze a value in the caller's Nippy cache and allowlist scope.
  Nippy 3.9 reports buffer overflow as EOF. Restore the signal used for
  buffer growth while preserving EOFs thrown by custom serializers."
  [^ByteBuffer bb x]
  (try
    (nippy/freeze-to-bb! bb x)
    (catch EOFException e
      (if (some-> (.getMessage e)
                  (.startsWith "ByteBuffer overflow while freezing:"))
        (throw (doto (BufferOverflowException.) (.initCause e)))
        (throw e)))))

(defn serialize-bf
  "Serialize directly into a ByteBuffer using the same bytes as serialize.
  Preserves the caller's native-value context and isolates the value's cache."
  [^ByteBuffer bb x]
  (with-freeze-allowlist x
    (nippy/with-cache (freeze-to-bb! bb x))))

(defn- deserialize-bf*
  [^ByteBuffer bb]
  (let [pos (.position bb)]
    (try
      ;; Match fast-thaw's lightweight read cache, independently of any caller
      ;; cache. A complete payload copy is needed only for legacy headers.
      (nippy-impl/with-thaw-cache (nippy/thaw-from-bb! bb))
      (catch Exception e
        (when (native-decoding-error? e) (throw e))
        (.position bb pos)
        (thaw-legacy (get-bytes bb) e)))))

(defn deserialize-bf
  "Deserialize the remaining bytes, with legacy Nippy header fallback.
  Consumes the entire buffer before its transaction or cursor can be reused."
  [^ByteBuffer bb]
  (let [limit (.limit bb)]
    (try
      (with-thaw-allowlist (deserialize-bf* bb))
      (finally (.position bb limit)))))

(defn acquire-serialized-bf
  "Serialize into a pooled heap buffer, growing as needed, ready for reading.
  Return it with buffer/return-array-buffer after consuming it synchronously."
  ^ByteBuffer [x]
  (loop [^ByteBuffer bb (bf/get-array-buffer)]
    (if (try
          (serialize-bf bb x)
          true
          (catch BufferOverflowException e
            (when (= (.capacity bb) Integer/MAX_VALUE)
              (bf/return-array-buffer bb)
              (throw e))
            false)
          (catch Throwable e
            (bf/return-array-buffer bb)
            (throw e)))
      (.flip bb)
      ;; Discard the undersized heap buffer so subsequent pool users do not
      ;; repeatedly encounter the same overflow. No borrowed content escapes.
      (recur (ByteBuffer/allocate
               (int (min Integer/MAX_VALUE (* 2 (long (.capacity bb))))))))))

(defmacro with-serialized-bf
  "Bind a pooled serialized buffer for synchronous consumption in body.
  Neither the buffer nor a lazy reader of it may escape this scope."
  [[sym value] & body]
  `(let [~(with-meta sym (assoc (meta sym) :tag 'java.nio.ByteBuffer))
         (acquire-serialized-bf ~value)]
     (try
       ~@body
       (finally (bf/return-array-buffer ~sym)))))

(defn- get-data
  "Read data from a ByteBuffer"
  ([^ByteBuffer bb]
   (deserialize-bf bb))
  ([^ByteBuffer bb ^long post-v]
   (let [limit (.limit bb)]
     (try
       ;; Generic Datalog values are followed by index separators/giant flags.
       ;; Neither the direct decoder nor its legacy fallback may read them.
       (.limit bb (int (- limit post-v)))
       (deserialize-bf bb)
       (finally (.limit bb limit))))))

(def ^:no-doc ^:const float-sign-idx 31)
(def ^:no-doc ^:const double-sign-idx 63)
(def ^:no-doc ^:const instant-sign-idx 63)

(defn- code-instant [^long x] (bit-flip x instant-sign-idx))

(defn- get-instant
  [^ByteBuffer bf]
  (Date. ^long (code-instant (.getLong bf))))

(defn- put-instant
  [^ByteBuffer bf x]
  (.putLong bf (code-instant
                 (if (u/instant? x)
                   (inst-ms x)
                   (raise "Expect an inst? value" {:value x})))))

(defn- decode-float
  [x]
  (if (bit-test x float-sign-idx)
    (Float/intBitsToFloat (BitOps/intFlip x float-sign-idx))
    (Float/intBitsToFloat (BitOps/intNot ^int x))))

(defn- get-float
  [^ByteBuffer bb]
  (decode-float (.getInt bb)))

(defn- decode-double
  ^double [^long x]
  (if (bit-test x double-sign-idx)
    (Double/longBitsToDouble (bit-flip x double-sign-idx))
    (Double/longBitsToDouble (bit-not ^long x))))

(defn- get-double
  [^ByteBuffer bb]
  (decode-double (.getLong bb)))

(defn boolean-value
  "Datalevin's boolean value in byte"
  [b]
  (case (short b)
    2 true
    1 false
    (raise "Illegal value, expecting a Datalevin boolean value" {})))

(defn- get-boolean [^ByteBuffer bb] (boolean-value (get-byte bb)))

(defn- put-long [^ByteBuffer bb n] (.putLong bb ^long n))

(defn- encode-float
  [x]
  (assert (not (Float/isNaN x)) "Cannot index NaN")
  (let [x (if (= x -0.0) 0.0 x)]
    (if (neg? ^float x)
      (BitOps/intNot (Float/floatToIntBits x))
      (BitOps/intFlip (Float/floatToIntBits x) ^long float-sign-idx))))

(defn- put-float [^ByteBuffer bb x] (.putInt bb (encode-float (float x))))

(defn- encode-double
  ^long [^double x]
  (assert (not (Double/isNaN x)) "Cannot index NaN")
  (let [x (if (= x -0.0) 0.0 x)]
    (if (neg? x)
      (bit-not (Double/doubleToLongBits x))
      (bit-flip (Double/doubleToLongBits x) double-sign-idx))))

(defn- put-double [^ByteBuffer bb x] (.putLong bb (encode-double (double x))))

(defn put-int [^ByteBuffer bb n] (.putInt bb ^int (int n)))

(defn put-short [^ByteBuffer bb n] (.putShort bb ^short (short n)))

(defn put-bytes [^ByteBuffer bb ^bytes bs] (.put bb bs))

(defn- put-byte-buffer [^ByteBuffer bb ^ByteBuffer src]
  (.put bb (.duplicate src)))

(defn- put-byte [^ByteBuffer bb b] (.put bb ^byte (unchecked-byte b)))

(defn encode-bigint
  [^BigInteger x]
  (let [bs (.toByteArray x)
        n  (alength bs)]
    (assert (< n 128)
            "Does not support integer beyond the range of [-2^1015, 2^1015-1]")
    (let [bs1 (byte-array (inc n))]
      (aset bs1 0 (unchecked-byte (if (= (.signum x) -1)
                                    (- 127 n)
                                    (bit-flip n 7))))
      (System/arraycopy bs 0 bs1 1 n)
      bs1)))

(defn- put-bigint
  [^ByteBuffer bb ^BigInteger x]
  (put-bytes bb (encode-bigint x)))

(defn decode-bigint
  ^BigInteger [^bytes bs]
  (BigInteger. ^bytes (Arrays/copyOfRange bs 1 (alength bs))))

(defn- get-bigint
  [^ByteBuffer bb]
  (let [^byte b   (get-byte bb)
        n         (if (bit-test b 7)
                    (unchecked-byte (bit-flip b 7))
                    (unchecked-byte (- 127 b)))
        ^bytes bs (get-bytes bb n)]
    (BigInteger. bs)))

(defn- put-bigdec
  [^ByteBuffer bb ^BigDecimal x]
  (put-double bb (.doubleValue x))
  (put-bigint bb (.unscaledValue x))
  (put-byte bb c/separator)
  (put-int bb (.scale x)))

(defn- encode-bigdec
  [^BigDecimal x]
  (let [^BigInteger v (.unscaledValue x)
        bs            (.toByteArray v)
        n             (alength bs)]
    (assert (< n 128)
            "Unscaled value of big decimal cannot go beyond the range of
             [-2^1015, 2^1015-1]")
    (let [bf (ByteBuffer/allocate (+ n 14))]
      (put-bigdec bf x)
      (.array bf))))

(defn- get-bigdec
  [^ByteBuffer bb]
  (get-double bb)
  (let [^BigInteger value (get-bigint bb)
        _                 (get-byte bb)
        ^int scale        (get-int bb)]
    (BigDecimal. value scale)))

(defn- put-data [^ByteBuffer bb x] (serialize-bf bb x))

(defn- put-uuid
  [bf ^UUID val]
  (put-long bf (.getMostSignificantBits val))
  (put-long bf (.getLeastSignificantBits val)))

(defn- get-uuid [bf] (UUID. (get-long bf) (get-long bf)))

(defn- sep->slash
  [^bytes bs]
  (let [n-1 (dec (alength bs))]
    ;; An implicit array bounds exception can lose its message after JIT
    ;; warmup. Keep malformed keyword/symbol payload failures deterministic.
    (when (neg? n-1)
      (throw (ArrayIndexOutOfBoundsException.
               "Index 0 out of bounds for length 0")))
    (loop [i 0]
      (cond
        (= (aget bs i) c/separator) (aset-byte bs i c/slash)
        (< i n-1)                   (recur (inc i)))))
  bs)

(defn- get-string
  ([^ByteBuffer bf]
   (String. ^bytes (get-bytes bf) StandardCharsets/UTF_8))
  ([^ByteBuffer bf ^long post-v]
   (String. ^bytes (get-bytes-val bf post-v) StandardCharsets/UTF_8)))

(defn- get-key-sym-str
  [^ByteBuffer bf ^long post-v]
  (let [^bytes ba (sep->slash (get-bytes-val bf post-v))
        s         (String. ^bytes ba StandardCharsets/UTF_8)]
    (if (= (aget ba 0) c/slash) (subs s 1) s)))

(defn- get-keyword
  [^ByteBuffer bf ^long post-v]
  (keyword (get-key-sym-str bf post-v)))

(defn- get-symbol
  [^ByteBuffer bf ^long post-v]
  (symbol (get-key-sym-str bf post-v)))

;; bytes

(defn type-size
  "Return the storage size (bytes) of the fixed length data type (a keyword).
  Useful when calling `open-dbi`. E.g. return 9 for `:long` (i.e. 8 bytes plus
  an 1 byte header). Return nil if the given data type has no fixed size."
  [type]
  (case type
    :int     4
    :long    9
    :id      8
    :float   5
    :double  9
    :byte    1
    :boolean 2
    :instant 9
    :uuid    17
    nil))

(defn measure-size
  "measure size of x in number of bytes"
  [x]
  (cond
    (bytes? x)         (inc (alength ^bytes x))
    (instance? ByteBuffer x)
    (.remaining ^ByteBuffer x)
    (int? x)           8
    (instance? Byte x) 1
    :else              (with-serialized-bf [bb x] (.remaining bb))))

(def ^:private ^bytes min-indexed-bytes
  ;; Variable-width keys end with a separator and a giant-value flag.
  ;; The lower bound must sort before legal values beginning with 0x00 bytes.
  (byte-array c/+val-bytes-wo-hdr+))

(def ^:private ^bytes max-indexed-bytes
  ;; Use one byte past the non-giant payload limit so sysMax is encoded in the
  ;; same shape as a giant value with gmax, above every legal byte value.
  (let [ba (byte-array (inc c/+val-bytes-wo-hdr+))]
    (Arrays/fill ba (unchecked-byte 0xFF))
    ba))

(defmacro wrap-extrema
  [v vmin vmax b]
  `(if (keyword? ~v)
     (case ~v
       :db.value/sysMin ~vmin
       :db.value/sysMax ~vmax
       (raise "Expect other data types, got keyword instead: " ~v {}))
     ~b))

(defn- string-bytes
  [^String v]
  (wrap-extrema
    v min-indexed-bytes c/max-bytes (.getBytes v StandardCharsets/UTF_8)))

(defn- key-sym-bytes
  [x]
  (let [^bytes nmb (string-bytes (name x))
        nml        (alength nmb)]
    (if-let [ns (namespace x)]
      (let [^bytes nsb (string-bytes ns)
            nsl        (alength nsb)
            res        (byte-array (+ nsl nml 1))]
        (System/arraycopy nsb 0 res 0 nsl)
        (System/arraycopy c/separator-ba 0 res nsl 1)
        (System/arraycopy nmb 0 res (inc nsl) nml)
        res)
      (let [res (byte-array (inc nml))]
        (System/arraycopy c/separator-ba 0 res 0 1)
        (System/arraycopy nmb 0 res 1 nml)
        res))))

(defn- keyword-bytes
  [x]
  (case x
    :db.value/sysMin min-indexed-bytes
    :db.value/sysMax c/max-bytes
    (key-sym-bytes x)))

(defn- symbol-bytes
  [x]
  (wrap-extrema x min-indexed-bytes c/max-bytes (key-sym-bytes x)))

(defn- data-bytes
  [v]
  (case v
    :db.value/sysMin c/min-bytes
    :db.value/sysMax c/max-bytes
    (serialize v)))

(defn bigint-key
  "Use the stored representation for integer probes. Converting a fractional
  bound with biginteger would silently truncate it to a different key."
  [v]
  (if (integer? v) (biginteger v) v))

(defn- bigint-bytes
  [v]
  (wrap-extrema v c/min-bytes c/max-bytes (encode-bigint (bigint-key v))))

(defn- bigdec-bytes
  [v]
  (wrap-extrema v c/min-bytes c/max-bytes (encode-bigdec v)))

(defn- bytes-bytes
  [v]
  (wrap-extrema v min-indexed-bytes max-indexed-bytes v))

(defn- get-sparse-list
  [bf]
  (let [sl (sl/sparse-arraylist)]
    (sl/deserialize sl bf)
    sl))

(defn- get-sparse-list-off-heap
  [bf]
  (sl/deserialize-off-heap bf))

(defn- get-tuple-sizes
  [^ByteBuffer bf ^long c ^long post-v]
  (let [ss (volatile! [])]
    (.position bf (- (.limit bf) c post-v))
    (dotimes [_ c] (vswap! ss conj (bit-and 0xff (long (get-byte bf)))))
    @ss))

(defn- long-header
  [v]
  (if (keyword? v)
    (case v
      :db.value/sysMin c/type-long-neg
      :db.value/sysMax c/type-long-pos
      (raise "Expecting long, got keyword" v {}))
    (if (neg? ^long v) c/type-long-neg c/type-long-pos)))

(defn- raw-header
  [v t]
  (case t
    :keyword c/type-keyword
    :symbol  c/type-symbol
    :string  c/type-string
    :boolean c/type-boolean
    :float   c/type-float
    :double  c/type-double
    :instant c/type-instant
    :uuid    c/type-uuid
    :bytes   c/type-bytes
    :bigint  c/type-bigint
    :bigdec  c/type-bigdec
    :long    (long-header v)
    :int     c/type-int
    nil))

(def known-size-types #{:boolean :long :int :double :float :instant :uuid})

(defn- put-fixed
  [bf v hdr]
  (case (short hdr)
    -64 (put-long bf (wrap-extrema v Long/MIN_VALUE -1 v))
    -63 (put-long bf (wrap-extrema v 0 Long/MAX_VALUE v))
    ;; Use an explicit checked cast even when *unchecked-math* is enabled.
    -62 (put-int bf (BitOps/intFlip
                     (clojure.lang.RT/intCast
                       (wrap-extrema v Integer/MIN_VALUE Integer/MAX_VALUE v))
                     31))
    -11 (put-float bf (wrap-extrema v Float/NEGATIVE_INFINITY
                                    Float/POSITIVE_INFINITY v))
    -10 (put-double bf (wrap-extrema v Double/NEGATIVE_INFINITY
                                     Double/POSITIVE_INFINITY v))
    -9  (put-long bf (code-instant
                       (wrap-extrema v Long/MIN_VALUE Long/MAX_VALUE
                                     (.getTime ^Date v))))
    -8  (put-long bf (wrap-extrema v c/e0 Long/MAX_VALUE v))
    -7  (put-uuid bf (wrap-extrema v c/min-uuid c/max-uuid v))
    -3  (put-byte bf (wrap-extrema v c/false-value c/true-value
                                   (if v c/true-value c/false-value)))))

(defn- put-varied
  [bf v hdr]
  (case (short hdr)
    -2  (put-bytes bf (wrap-extrema v c/min-bytes c/tuple-max-bytes v))
    -4  (put-bytes bf (wrap-extrema v c/min-bytes c/tuple-max-bytes
                                    (key-sym-bytes v)))
    -5  (put-bytes bf (case v
                        :db.value/sysMin c/min-bytes
                        :db.value/sysMax c/tuple-max-bytes
                        (key-sym-bytes v)))
    -6  (put-bytes bf (wrap-extrema
                        v c/min-bytes c/tuple-max-bytes
                        (.getBytes ^String v StandardCharsets/UTF_8)))
    -14 (put-bytes bf (wrap-extrema v c/min-bytes c/tuple-max-bytes
                                    (encode-bigdec v)))
    -15 (put-bytes bf (wrap-extrema v c/min-bytes c/tuple-max-bytes
                                    (encode-bigint v)))))

(defn put-homo-tuple
  "x-type is a single raw value type"
  [^ByteBuffer bf x x-type]
  (when (empty? x)
    (raise "Cannot store an empty homogeneous tuple"
             {:error      :data/validation
              :value      x
              :tuple-type x-type}))
  (let [c   (count x)
        f   (nth x 0)
        hdr (raw-header f x-type)]
    (put-byte bf hdr)
    (put-byte bf (unchecked-byte c))
    (if (known-size-types x-type)
      (dotimes [i c] (put-fixed bf (nth x i) hdr))
      (let [sizes (loop [ss []
                         i  0
                         cp (.position bf)]
                    (if (< i c)
                      (let [v (nth x i)]
                        (put-varied bf v hdr)
                        (let [np   (.position bf)
                              size (- np cp)]
                          (when (< c/+tuple-max+ (- size 2))
                            (raise "The maximal tuple element size is
                              255 bytes" {:too-large v}))
                          ;; The final component also needs a separator so a
                          ;; prefix sorts before a longer value; otherwise the
                          ;; tuple trailer (0xFF) participates in comparison.
                          (put-byte bf c/separator)
                          (recur (conj ss size) (inc i) (inc np))))
                      ss))]
        (put-byte bf c/truncator)
        (doseq [s sizes] (put-byte bf (unchecked-byte s)))))))

(defn put-hete-tuple
  "x-type is a vector of raw value types"
  [^ByteBuffer bf x x-type]
  (let [c (count x-type)]
    (put-byte bf (unchecked-byte c))
    (let [sizes (loop [ss []
                       i  0
                       cp (.position bf)]
                  (if (< i c)
                    (let [v     (nth x i)
                          t     (nth x-type i)
                          nil?  (nil? v)
                          hdr   (if nil? c/type-nil (raw-header v t))
                          known (or nil? (known-size-types t))]
                      (put-byte bf hdr)
                      (when-not nil?
                        (if known (put-fixed bf v hdr) (put-varied bf v hdr)))
                      ;; Keep variable component framing independent of its
                      ;; position in the tuple for component-wise byte order.
                      (when-not known
                        (put-byte bf c/separator))
                      (let [np   (.position bf)
                            size (- np cp)]
                        (when (< c/+tuple-max+ (- size 2))
                          (raise "The maximal tuple element size is
                              255 bytes" {:too-large v}))
                        (recur (conj ss size) (inc i) np)))
                    ss))]
      (put-byte bf c/truncator)
      (doseq [s sizes] (put-byte bf (unchecked-byte s))))))

(defn ^:no-doc header->type-or-nil
  "Return the logical scalar type for a signed header byte, or nil."
  [^long header]
  (case header
    (-64 -63 -8) :long
    -62          :int
    -15          :bigint
    -14          :bigdec
    -11          :float
    -10          :double
    -9           :instant
    -7           :uuid
    -6           :string
    -5           :keyword
    -4           :symbol
    -3           :boolean
    -2           :bytes
    nil))

(defn header->type
  "Return the logical type of a serialized value header. Throws when the
   header does not name a recognized scalar type."
  [header]
  (let [header (short header)]
    (or (header->type-or-nil header)
        (throw (IllegalArgumentException.
                 (str "No matching clause: " header))))))

(declare get-value*)

(defn- get-homo-tuple
  ([bf] (get-homo-tuple bf 0))
  ([^ByteBuffer bf ^long outer-post-v]
   (let [hdr   (get-byte bf)
         c     (bit-and 0xff (long (get-byte bf)))
         tuple (volatile! [])]
     (if (known-size-types (header->type hdr))
       (dotimes [_ c] (vswap! tuple conj (get-value* bf hdr)))
       (let [op      (.position bf)
             post-vs (->> (get-tuple-sizes bf c outer-post-v)
                          reverse
                          (reduce
                            (fn [vs s]
                              (conj vs (+ ^long s (inc ^long (first vs)))))
                            '(0))
                          rest
                          (map #(+ ^long % c 2 outer-post-v))
                          vec)
             np      (.position bf)]
         (.position bf op)
         (dotimes [i c]
           (vswap! tuple conj (get-value* bf (nth post-vs i) hdr))
           (get-byte bf))
         (.position bf np)))
     @tuple)))

(defn- get-hete-tuple
  ([bf] (get-hete-tuple bf 0))
  ([^ByteBuffer bf ^long outer-post-v]
   (let [c       (bit-and 0xff (long (get-byte bf)))
         tuple   (volatile! [])
         op      (.position bf)
         post-vs (->> (get-tuple-sizes bf c outer-post-v)
                      reverse
                      (reduce
                        (fn [vs s] (conj vs (+ ^long s ^long (first vs))))
                        '(0))
                      rest
                      (map #(+ ^long % c 1 outer-post-v))
                      vec)
         np      (.position bf)]
     (.position bf op)
     (dotimes [i c]
       (let [hdr    (get-byte bf)
             nil?   (= hdr c/type-nil)
             known  (or nil? (known-size-types (header->type hdr)))
             post-v (if known
                      (nth post-vs i)
                      (inc ^long (nth post-vs i)))]
         (vswap! tuple conj (if nil? nil (get-value* bf post-v hdr)))
         (when-not known (get-byte bf))))
     (.position bf np)
     @tuple)))

(defn- dl-type->raw
  [t]
  (get {:db.type/string  :string
        :db.type/bigdec  :bigdec
        :db.type/bigint  :bigint
        :db.type/boolean :boolean
        :db.type/bytes   :bytes
        :db.type/double  :double
        :db.type/float   :float
        :db.type/long    :long
        :db.type/ref     :long
        :db.type/instant :instant
        :db.type/uuid    :uuid
        :db.type/keyword :keyword
        :db.type/symbol  :symbol} t t))

(defn- tuple-ref-slot?
  [x]
  (or (nil? x)
      (integer? x)
      (identical? x :db.value/sysMin)
      (identical? x :db.value/sysMax)))

(defn- check-tuple-value
  "Reject a tuple that the schema's element types cannot encode. Typed
  encoding would otherwise drop extra elements or fail on a lookup ref."
  [v t]
  (when-not (sequential? v)
    (raise "Tuple value must be a vector, got: " v {:value v :types t}))
  (when (and (< 1 (count t))
             (not= (count t) (count v)))
    (raise "Tuple value " v " has " (count v) " elements, expected "
           (count t) {:value v :types t}))
  (dorun
    (map (fn [tt x]
           (when (and (identical? tt :db.type/ref)
                      (not (tuple-ref-slot? x)))
             (raise "Tuple ref slots take entity ids, got: " x " in " v
                    ". Lookup refs and idents are not resolved inside "
                    "tuple values; resolve the entity id with entid first"
                    {:value v :types t})))
         (if (= 1 (count t)) (repeat (nth t 0)) t)
         v)))

(defn- tuple-bytes
  [v t]
  (wrap-extrema
    v c/min-bytes c/max-bytes
    (let [_ (check-tuple-value v t)
          t (into [] (map dl-type->raw) t)]
      (loop [^ByteBuffer tuple-bf (bf/get-array-buffer)]
        (let [encoded (try
                        (if (= 1 (count t))
                          (put-homo-tuple tuple-bf v (nth t 0))
                          (put-hete-tuple tuple-bf v t))
                        (Arrays/copyOfRange (.array tuple-bf) 0
                                            (.position tuple-bf))
                        (catch BufferOverflowException e
                          (when (= (.capacity tuple-bf) Integer/MAX_VALUE)
                            (throw e))
                          nil)
                        (finally (bf/return-array-buffer tuple-bf)))]
          (if encoded encoded
              (recur (bf/get-array-buffer
                       (min (- Integer/MAX_VALUE Integer/BYTES)
                            (* 2 (long (.capacity tuple-bf))))))))))))

(defn value-bytes
  "Encode a variable-width datalog value according to :db/valueType, or return
  nil for fixed-width values. Untyped payloads return owned Nippy bytes; typed
  bytes and range sentinels can retain their input arrays. These complete bytes
  can be shared by index-prefix and giant construction."
  [v t]
  (case t
    (:db.type/boolean :db.type/long :db.type/double :db.type/float
                      :db.type/ref :db.type/instant :db.type/uuid) nil

    :db.type/keyword (keyword-bytes v)
    :db.type/symbol  (symbol-bytes v)
    :db.type/string  (string-bytes v)
    :db.type/bigint  (bigint-bytes v)
    :db.type/bigdec  (bigdec-bytes v)
    :db.type/bytes   (bytes-bytes v)
    (if (vector? t)
      (tuple-bytes v t)
      (data-bytes v))))

(defn- val-header
  [v t]
  (case t
    :db.type/keyword c/type-keyword
    :db.type/symbol  c/type-symbol
    :db.type/string  c/type-string
    :db.type/boolean c/type-boolean
    :db.type/float   c/type-float
    :db.type/double  c/type-double
    :db.type/ref     c/type-ref
    :db.type/instant c/type-instant
    :db.type/uuid    c/type-uuid
    :db.type/bytes   c/type-bytes
    :db.type/bigint  c/type-bigint
    :db.type/bigdec  c/type-bigdec
    :db.type/long    (long-header v)
    (when (vector? t)
      (if (= 1 (count t)) c/type-homo-tuple c/type-hete-tuple))))

(deftype CustomReference [^bytes reference])

(defn- get-custom-reference [^ByteBuffer bf post-v]
  (let [ref (byte-array (inc (- (.remaining bf) (long post-v))))]
    (aset ^bytes ref 0 (byte c/type-custom))
    (.get bf ref 1 (dec (alength ref)))
    (CustomReference. ref)))

(defn- get-value*
  ([bf hdr] (get-value* bf 0 hdr))
  ([^ByteBuffer bf post-v hdr]
   (case (short hdr)
     -64 (get-long bf)
     -63 (get-long bf)
     -62 (BitOps/intFlip (get-int bf) 31)
     -16 (get-custom-reference bf post-v)
     -15 (get-bigint bf)
     -14 (get-bigdec bf)
     -13 (get-homo-tuple bf post-v)
     -12 (get-hete-tuple bf post-v)
     -11 (get-float bf)
     -10 (get-double bf)
     -9  (get-instant bf)
     -8  (get-long bf)
     -7  (get-uuid bf)
     -6  (get-string bf post-v)
     -5  (get-keyword bf post-v)
     -4  (get-symbol bf post-v)
     -3  (get-boolean bf)
     -2  (get-bytes-val bf post-v)
     (do (.reset bf)
         (get-data bf post-v)))))

(defn- get-value
  [^ByteBuffer bf post-v]
  (.mark bf)
  (get-value* bf post-v (get-byte bf)))

(defn- put-attr
  "NB. not going to do range query on attr names"
  [bf x]
  (let [^bytes a (-> x str (subs 1) string-bytes)
        al       (alength a)]
    (assert (<= al c/+max-key-size+)
            "Attribute cannot be longer than 511 bytes")
    (put-bytes bf a)))

(defn- get-attr
  [bf]
  (let [^bytes bs (get-bytes bf)]
    (keyword (String. bs StandardCharsets/UTF_8))))

(deftype Indexable [e ^long a v ^long f ^bytes b ^long g])

(defn pr-indexable [^Indexable i]
  [(.-e i) (.-a i) (.-v i) (when-not (zero? (.-f i)) (.-f i))
   (u/hexify (.-b i)) (.-g i)])

(defmethod print-method Indexable
  [^Indexable i, ^Writer w]
  (.write w "#datalevin/Indexable ")
  (.write w (pr-str (pr-indexable i))))

(defn- giant-payload?
  [^bytes vb]
  (and vb
       (> (alength vb) c/+val-bytes-wo-hdr+)))

(defn indexable
  "Turn datom parts into a form that is suitable for putting in indices,
  where aid is the integer id of an attribute, vt is its :db/valueType
  max-gt is current max giant id. For built-in types, the six-argument form
  consumes complete value-bytes already encoded by the caller; Indexable
  retains only the prefix."
  ([eid aid val vt max-gt]
   (if (map? vt)
     ((:custom/indexable vt) eid aid val max-gt)
     (indexable eid aid val vt max-gt (value-bytes val vt))))
  ([eid aid val vt max-gt vb]
   (let [hdr (long (or (val-header val vt) c/type-nil))]
     (if (giant-payload? vb)
       (Indexable. eid aid val hdr
                   (Arrays/copyOf ^bytes vb c/+val-bytes-trunc+) max-gt)
       (Indexable. eid aid val hdr vb c/normal)))))

(defn giant? [^Indexable i] (not= (.-g i) c/normal))

(defn- put-avg
  [bf ^Indexable x]
  (put-int bf (.-a x))
  (when-not (zero? (.-f x)) (put-byte bf (.-f x)))
  (if-let [bs (.-b x)]
    (put-bytes bf bs)
    (put-fixed bf (.-v x) (.-f x)))
  (if (giant? x)
    (do (put-byte bf c/truncator)
        (put-long bf (.-g x))
        (put-byte bf c/true-value))
    (do (put-byte bf c/separator)
        (put-byte bf c/false-value))))

(defn indexable-bytes
  "Encode an indexable as the shared AVG portion of the EAV and AVE indices."
  (^bytes [^Indexable x]
   (let [^ByteBuffer bf (bf/get-array-buffer)]
     (try
       (indexable-bytes x bf)
       (finally
         (bf/return-array-buffer bf)))))
  (^bytes [^Indexable x ^ByteBuffer bf]
   (put-avg (.clear bf) x)
   (Arrays/copyOfRange (.array bf) 0 (.position bf))))

(deftype EncodedGiant [^bytes bytes])

(defn- data-avg
  [aid value]
  (let [write  (fn [bb dout_]
                 (nippy-io/write-typed+meta value bb dout_)
                 true)
        finish (fn [^ByteBuffer bb]
                 (let [n (.position bb)]
                   (if (<= n c/+val-bytes-wo-hdr+)
                     (BufOps/avgBytes (int aid) bb c/separator c/false-value)
                     (EncodedGiant.
                       (Arrays/copyOfRange (.array bb) (.arrayOffset bb)
                                           (+ (.arrayOffset bb) n))))))]
    ;; Use fast-freeze's writer, cache scope and growing buffer. Its finalizer
    ;; runs only after encoding settles, so custom writers are never replayed
    ;; merely to switch from inline framing to giant construction.
    (with-freeze-allowlist value
      (nippy/with-cache (nippy-io/with-bb 512 write finish)))))

(defn- utf8-encoder
  ^BufOps$Utf8Encoder [^objects context]
  (or (aget context 0)
      (let [encoder (BufOps$Utf8Encoder.)]
        (aset context 0 encoder)
        encoder)))

(defn- start-avg [^ByteBuffer buffer aid header]
  (put-int (.clear buffer) aid)
  (put-byte buffer header))

(defn- finish-avg
  ^bytes [^ByteBuffer buffer]
  (put-byte buffer c/separator)
  (put-byte buffer c/false-value)
  (Arrays/copyOfRange (.array buffer) 0 (.position buffer)))

(defn- string-avg
  [aid ^String value ^ByteBuffer buffer context]
  (or (when (identical? ByteOrder/BIG_ENDIAN (.order buffer))
        (BufOps/stringAvg (int aid) c/type-string value c/separator
                          c/false-value (some? context)))
      (when (and context
                 (<= (.length value) c/+val-bytes-wo-hdr+))
        (start-avg buffer aid c/type-string)
        (when (.putEncoded (utf8-encoder context) buffer value
                           c/+val-bytes-wo-hdr+)
          (finish-avg buffer)))))

(defn- name-avg
  [aid value vt ^ByteBuffer buffer context]
  (let [n  (namespace value)
        nm (name value)]
    (when (<= (+ (count n) (count nm) 1) c/+val-bytes-wo-hdr+)
      (start-avg buffer aid (val-header value vt))
      (let [encoder (utf8-encoder context)
            start   (.position buffer)]
        (when (or (nil? n)
                  (.put encoder buffer n (dec c/+val-bytes-wo-hdr+)))
          (put-byte buffer c/separator)
          (when (.put encoder buffer nm
                      (int (- c/+val-bytes-wo-hdr+
                              (- (.position buffer) start))))
            (finish-avg buffer)))))))

(defn ^:no-doc encode-avg
  "Return owned inline AVG bytes, an EncodedGiant holding complete variable
  payload bytes, or nil for ordinary Indexable encoding. Pooled buffers never
  escape. A rejected typed encoding may modify the supplied heap buffer."
  ([aid value vt buffer] (encode-avg aid value vt buffer nil))
  ([aid value vt ^ByteBuffer buffer utf8-context]
   (when-not (and (keyword? value)
                  (case value
                    (:db.value/sysMin :db.value/sysMax) true
                    false))
     (case vt
       :db.type/string
       (when (and utf8-context
                  (string? value))
         (string-avg aid value buffer utf8-context))
       :db.type/keyword
       (when (and utf8-context
                  (keyword? value))
         (name-avg aid value vt buffer utf8-context))
       :db.type/symbol
       (when (and utf8-context
                  (symbol? value))
         (name-avg aid value vt buffer utf8-context))
       (nil :data)
       (when (identical? ByteOrder/BIG_ENDIAN (.order buffer))
         (data-avg aid value))
       nil))))

(defn- fixed-avg
  [aid value vt ^ByteBuffer buffer]
  (let [header (val-header value vt)]
    (start-avg buffer aid header)
    (put-fixed buffer value header)
    (finish-avg buffer)))

(defn ^:no-doc encode-storage-avg
  "Write common typed storage values directly into an owned AVG row.
  Preserve the ordinary inline, giant and Indexable fallback protocol."
  [aid value vt ^ByteBuffer buffer utf8-context]
  (cond
    (identical? vt :db.type/string)
    (when (string? value) (string-avg aid value buffer utf8-context))

    (or (identical? vt :db.type/long) (identical? vt :db.type/ref))
    (if (and (instance? Long value)
             (identical? ByteOrder/BIG_ENDIAN (.order buffer)))
      (BufOps/longAvg (int aid) (if (identical? vt :db.type/ref)
                                  c/type-ref (long-header value))
                      (long value) c/separator c/false-value)
      (fixed-avg aid value vt buffer))

    (identical? vt :db.type/double)
    (if (and (instance? Double value)
             (identical? ByteOrder/BIG_ENDIAN (.order buffer)))
      (BufOps/longAvg (int aid) c/type-double (encode-double value)
                      c/separator c/false-value)
      (fixed-avg aid value vt buffer))

    (or (identical? vt :db.type/instant) (identical? vt :db.type/uuid)
        (identical? vt :db.type/boolean) (identical? vt :db.type/float))
    (fixed-avg aid value vt buffer)

    :else (encode-avg aid value vt buffer utf8-context)))

(defn ^:no-doc encode-storage-value
  "Encode a built-in value as inline AVG bytes or an EncodedGiant with the
  complete payload. Only the writer can assign or resolve a giant ID."
  [aid value vt ^ByteBuffer buffer utf8-context]
  (or (encode-storage-avg aid value vt buffer utf8-context)
      (let [vb (value-bytes value vt)]
        (if (giant-payload? vb)
          (EncodedGiant. vb)
          (indexable-bytes (indexable nil aid value vt c/normal vb) buffer)))))

(defn- put-utf8-prefix
  [^ByteBuffer buffer ^String value]
  (let [^bytes bytes (.getBytes
                       ;; One extra UTF-16 unit lets a surrogate pair cross the
                       ;; character cutoff without changing the emitted prefix.
                       (.substring value 0 (min (.length value)
                                                (inc (.remaining buffer))))
                       StandardCharsets/UTF_8)]
    (.put buffer bytes 0 (min (alength bytes) (.remaining buffer)))))

(defn- text-retraction-key
  [aid value vt ^ByteBuffer buffer]
  (let [string? (identical? vt :db.type/string)
        ns      (when-not string? (namespace value))
        text    (if string? value (name value))
        chars   (+ (count text) (if string? 0 (inc (count ns))))]
    ;; Up to three UTF-8 bytes per UTF-16 unit. Leave short values to
    ;; encode-avg.
    (when (> chars (quot c/+val-bytes-wo-hdr+ 3))
      (.clear buffer)
      (.limit buffer (inc c/+val-bytes-wo-hdr+))
      (when-not string?
        (when ns (put-utf8-prefix buffer ns))
        (when (.hasRemaining buffer) (.put buffer (byte c/separator))))
      (when (.hasRemaining buffer) (put-utf8-prefix buffer text))
      (let [size   (.position buffer)
            giant? (> size c/+val-bytes-wo-hdr+)]
        (Indexable. nil aid value (val-header value vt)
                    (Arrays/copyOfRange (.array buffer) 0
                                        (int (if giant? c/+val-bytes-trunc+
                                               size)))
                    (if giant? c/g0 c/normal))))))

(defn- data-retraction-prefix
  [aid value ^ByteBuffer buffer]
  (let [raw? (bytes? value)
        size (long
               (cond raw? (alength ^bytes value)
                     (and (string? value)
                          (nil? nippy/*shared-dict*)
                          (> (count value) (quot c/+val-bytes-wo-hdr+ 3)))
                     (BufOps/utf8Length value)
                     :else 0))]
    ;; Giant strings/byte arrays use Nippy's medium or large count framing.
    ;; Write that same frame and copy just enough payload to fill the key.
    (when (and (<= size Integer/MAX_VALUE)
               (> (+ size 3) c/+val-bytes-wo-hdr+))
      (.clear buffer)
      (.limit buffer c/+val-bytes-trunc+)
      (if (nippy-impl/md-count? size)
        (do #_{:clj-kondo/ignore [:unresolved-var]}
            (nippy-io/write-id buffer (if raw? nippy-schema/id-byte-array-md
                                        nippy-schema/id-str-md))
            (nippy-io/write-md-count buffer size))
        (do (nippy-io/write-id buffer (if raw? nippy-schema/id-byte-array-lg
                                        nippy-schema/id-str-lg))
            (nippy-io/write-lg-count buffer size)))
      (if raw?
        (.put buffer ^bytes value 0 (.remaining buffer))
        (put-utf8-prefix buffer value))
      (Indexable. nil aid value c/type-nil
                  (Arrays/copyOfRange (.array buffer) 0 c/+val-bytes-trunc+)
                  c/g0))))

(def ^:private floats-class (class (float-array 0)))

(defn- float-array-retraction-prefix
  [aid value ^ByteBuffer buffer]
  (when (and (nippy-impl/target-release>= 370)
             (instance? floats-class value)
             (> (+ 5 (* Float/BYTES (alength ^floats value)))
                c/+val-bytes-wo-hdr+))
    (.clear buffer)
    #_{:clj-kondo/ignore [:unresolved-var]}
    (nippy-io/write-id buffer nippy-schema/id-float-array-lg)
    (nippy-io/write-lg-count buffer (alength ^floats value))
    ;; Include the leading bytes of the last float even if the cut bisects it.
    (let [start (.position buffer)
          width (int (quot (- c/+val-bytes-trunc+ start) Float/BYTES))]
      (.put (.asFloatBuffer buffer) ^floats value 0 width)
      (.position buffer (+ start (* width Float/BYTES)))
      (.putFloat buffer (aget ^floats value width))
      (Indexable. nil aid value c/type-nil
                  (Arrays/copyOfRange (.array buffer) 0 c/+val-bytes-trunc+)
                  c/g0))))

(defn ^:no-doc retraction-indexable
  "Build an index key without encoding a full built-in large text or array
  payload.
  Return nil for values that should use the ordinary writer encoding."
  [aid value vt ^ByteBuffer buffer]
  (case vt
    :db.type/string (when (string? value)
                      (text-retraction-key aid value vt buffer))
    :db.type/symbol (when (symbol? value)
                      (text-retraction-key aid value vt buffer))
    :db.type/keyword (when (and (keyword? value)
                                (not (#{:db.value/sysMin :db.value/sysMax}
                                       value)))
                       (text-retraction-key aid value vt buffer))
    (when (identical? ByteOrder/BIG_ENDIAN (.order buffer))
      (cond
        (identical? vt :db.type/vec) (float-array-retraction-prefix
                                       aid value buffer)
        (or (nil? vt) (identical? vt :data))
        (or (data-retraction-prefix aid value buffer)
            (float-array-retraction-prefix aid value buffer))))))

(deftype Retrieved [e a v g])

(defn pr-retrieved [^Retrieved r]
  [(.-e r) (.-a r) (.-v r) (.-g r)])

(defmethod print-method Retrieved
  [^Retrieved r, ^Writer w]
  (.write w "#datalevin/Retrieved ")
  (.write w (pr-str (pr-retrieved r))))

(defn- get-avg
  [^ByteBuffer bf]
  (let [limit (.limit bf)
        a     (get-int bf)]
    (.position bf (- limit 1))
    (if (= c/true-value (get-byte bf))
      (do (.position bf (- limit 9))
          (Retrieved. nil a nil (get-long bf)))
      (do (.position bf 4)
          (Retrieved. nil a (get-value bf 2) c/normal)))))

(defn avg->r
  [^ByteBuffer bf]
  (if (= c/type-custom (.get bf 4))
    (do (.position bf 0) (get-avg bf))
    (let [limit (.limit bf)]
      (.position bf (- limit 1))
      (if (= c/true-value (get-byte bf))
        (do (.position bf (- limit 9))
            (Retrieved. nil nil nil (get-long bf)))
        (do (.position bf 4)
            (Retrieved. nil nil (get-value bf 2) c/normal))))))

(defn avg->aid
  "Read the attribute ID from an encoded AVG buffer without decoding its value."
  ^long [^ByteBuffer bf]
  (.getInt bf 0))

(defn avg->giant-id
  ^long [^ByteBuffer bf]
  (let [limit (.limit bf)]
    (if (= c/true-value (.get bf (dec limit)))
      (.getLong bf (- limit 9))
      c/normal)))

(defn avg->inline-value
  "Decode the value of a non-giant AVG buffer."
  [^ByteBuffer bf]
  (.position bf 4)
  (get-value bf 2))

(defn inline-long?
  "Recognize a fixed-width AVG containing an integer or a reference."
  [^ByteBuffer bf]
  (and (== 15 (.limit bf))
       (let [tag (.get bf 4)]
         (or (== tag (long c/type-ref))
             (== tag (long c/type-long-neg))
             (== tag (long c/type-long-pos))))
       (== (long c/separator) (.get bf 13))
       (== (long c/false-value) (.get bf 14))))

(defn inline-double?
  "Recognize an AVG with four aid bytes, a tag, a double and a trailer."
  [^ByteBuffer bf]
  (and (== 15 (.limit bf))
       (== (long c/type-double) (long (.get bf 4)))
       (== (long c/separator) (long (.get bf 13)))
       (== (long c/false-value) (long (.get bf 14)))))

(defn avg->double
  "Read an inline-double? value without boxing or moving the buffer."
  ^double [^ByteBuffer bf]
  (decode-double (.getLong bf 5)))

(defn- indexable->retrieved
  [^Indexable i]
  (Retrieved. (.-e i) (.-a i) (.-v i) (.-g i)))

(defn expected-return
  "Given what's put in, return the expected output from storage"
  [x x-type]
  (case x-type
    (:eav :ave) (indexable->retrieved x)
    x))

(defn put-buffer
  ([bf x]
   (put-buffer bf x :data))
  ([^ByteBuffer bf x x-type]
   (case x-type
     ;; user facing
     :string         (do (put-byte bf (raw-header x :string))
                         (put-bytes
                           bf (.getBytes ^String x StandardCharsets/UTF_8)))
     :bigint         (do (put-byte bf (raw-header x :bigint))
                         (put-bigint bf x))
     :bigdec         (do (put-byte bf (raw-header x :bigdec))
                         (put-bigdec bf x))
     :long           (do (put-byte bf (raw-header x :long))
                         (put-long bf x))
     :float          (do (put-byte bf (raw-header x :float))
                         (put-float bf x))
     :double         (do (put-byte bf (raw-header x :double))
                         (put-double bf x))
     :bytes          (do (put-byte bf (raw-header x :bytes))
                         (put-bytes bf x))
     :keyword        (do (put-byte bf (raw-header x :keyword))
                         (put-bytes bf (key-sym-bytes x)))
     :symbol         (do (put-byte bf (raw-header x :symbol))
                         (put-bytes bf (key-sym-bytes x)))
     :boolean        (do (put-byte bf (raw-header x :boolean))
                         (put-byte bf (if x c/true-value c/false-value)))
     :instant        (do (put-byte bf (raw-header x :instant))
                         (put-instant bf x))
     :uuid           (do (put-byte bf (raw-header x :uuid))
                         (put-uuid bf x))
     ;; internal use
     :instant-pre-06 (do (put-byte bf (raw-header x :instant))
                         (.putLong bf (.getTime ^Date x)))
     :byte           (put-byte bf x)
     :short          (put-short bf x)
     :int            (put-int bf x)
     :id             (put-long bf x)
     :int-int        (let [[i1 i2] x]
                       (put-int bf i1)
                       (put-int bf i2))
     :ints           (i/put-ints bf x)
     :bitmap         (put-bitmap bf x)
     :term-info      (let [[i1 i2 i3] x]
                       (put-int bf i1)
                       (.putFloat bf (float i2))
                       (sl/serialize i3 bf))
     :doc-info       (let [[i1 i2 i3] x]
                       (put-int bf i1)
                       (put-short bf i2)
                       (i/put-ints bf i3))
     :pos-info       (let [[i1 i2] x]
                       (i/put-sorted-ints bf i1)
                       (i/put-sorted-ints bf i2))
     :attr           (put-attr bf x)
     :avg            (put-avg bf x)
     :raw            (cond
                       (bytes? x)
                       (put-bytes bf x)

                       (instance? ByteBuffer x)
                       (put-byte-buffer bf x)

                       :else
                       (raise "Raw value must be bytes or ByteBuffer, got "
                                (type x)
                                {:input x}))
     (if (vector? x-type)
       (if (= 1 (count x-type))
         (do (put-byte bf c/type-homo-tuple)
             (put-homo-tuple bf x (nth x-type 0)))
         (do (put-byte bf c/type-hete-tuple)
             (put-hete-tuple bf x x-type)))
       (do
         (when (qualified-keyword? x-type)
           (raise "Custom storage types require a declared DBI"
                    {:error :custom-type/undeclared :type x-type}))
         (put-data bf x))))))

(defn put-bf
  "clear the buffer, put in the data, and prepare it for reading"
  [^ByteBuffer bf data type]
  (when-some [x data]
    (.clear bf)
    (put-buffer bf x type )
    (.flip bf)))

(defn read-buffer
  ([bf]
   (read-buffer bf :data))
  ([^ByteBuffer bf v-type]
   (case v-type
     ;; user facing
     :string         (do (get-byte bf) (get-string bf))
     :bigint         (do (get-byte bf) (get-bigint bf))
     :bigdec         (do (get-byte bf) (get-bigdec bf))
     :long           (do (get-byte bf) (get-long bf))
     :float          (do (get-byte bf) (get-float bf))
     :double         (do (get-byte bf) (get-double bf))
     :bytes          (do (get-byte bf) (get-bytes bf))
     :keyword        (do (get-byte bf) (get-keyword bf 0))
     :symbol         (do (get-byte bf) (get-symbol bf 0))
     :boolean        (do (get-byte bf) (get-boolean bf))
     :instant        (do (get-byte bf) (get-instant bf))
     :uuid           (do (get-byte bf) (get-uuid bf))
     ;; internal use
     :instant-pre-06 (do (get-byte bf) (Date. (.getLong bf)))
     :id             (get-long bf)
     :short          (get-short bf)
     :int            (get-int bf)
     :attr           (get-attr bf)
     :avg            (get-avg bf)
     :byte           (get-byte bf)
     :raw            (get-bytes bf)
     ;; range query are NOT supported on these
     :int-int        [(get-int bf) (get-int bf)]
     :ints           (i/get-ints bf)
     :bitmap         (get-bitmap bf)
     :term-info      [(get-int bf) (.getFloat bf) (get-sparse-list bf)]
     :query-term-info [(get-int bf) (.getFloat bf)
                       (get-sparse-list-off-heap bf)]
     :doc-info       [(get-int bf) (get-short bf) (i/get-ints bf)]
     :pos-info       [(i/get-sorted-ints bf) (i/get-sorted-ints bf)]
     (if (vector? v-type)
       (do (get-byte bf)
           (if (= 1 (count v-type))
             (get-homo-tuple bf)
             (get-hete-tuple bf)))
       (do
         (when (qualified-keyword? v-type)
           (raise "Custom storage types require a declared DBI"
                    {:error :custom-type/undeclared :type v-type}))
         (get-data bf))))))

(defn buffer-reader
  "Select a value decoder once for a prepared KV read."
  [v-type]
  (case v-type
    (:data nil) get-data
    :string (fn [bf] (get-byte bf) (get-string bf))
    :bytes (fn [bf] (get-byte bf) (get-bytes bf))
    :raw get-bytes
    :long (fn [bf] (get-byte bf) (get-long bf))
    :id get-long
    (fn [bf] (read-buffer bf v-type))))

;; data validation

(defn- valid-data*
  [x t]
  (if (or (c/datalog-value-types t) (c/kv-value-types t))
    (case t
      (:db.type/string :string)   (string? x)
      (:db.type/bigint :bigint)   (<= c/min-bigint x c/max-bigint)
      (:db.type/bigdec :bigdec)   (<= c/min-bigdec x c/max-bigdec)
      (:db.type/long :db.type/ref
                     :long :id)   (int? x)
      (:db.type/float :float)     (<= (- Float/MAX_VALUE) x Float/MAX_VALUE)
      (:db.type/double :double)   (<= (- Double/MAX_VALUE) x Double/MAX_VALUE)
      (:db.type/bytes :bytes)     (bytes? x)
      (:db.type/keyword :keyword) (keyword? x)
      (:db.type/symbol :symbol)   (symbol? x)
      (:db.type/boolean :boolean) (boolean? x)
      (:db.type/instant :instant) (u/instant? x)
      (:db.type/uuid :uuid)       (uuid? x)
      :db.type/tuple              (vector? x)
      true)
    (if (identical? t :data) true false)))

(defn- valid-tuple-component?
  [x t]
  (if (identical? t :int)
    (and (int? x)
         (<= Integer/MIN_VALUE x Integer/MAX_VALUE))
    (valid-data* x t)))

(defn valid-data?
  "validate data type"
  [x t]
  (if (vector? t)
    (and (vector? x)
         (not (some #(= % :data) t))
         (let [ct (count t)]
           (if (= 1 ct)
             (and (seq x)
                  (let [t' (first t)] (every? #(valid-tuple-component? % t')
                                              x)))
             (and (= ct (count x))
                  (every? true?
                          (map #(or (nil? %1) (valid-tuple-component? %1 %2)) x
                               t))))))
    (valid-data* x t)))

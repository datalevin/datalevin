;;
;; Copyright (c) Huahai Yang. All rights reserved.
;; The use and distribution terms for this software are covered by the
;; Eclipse Public License 2.0 (https://opensource.org/license/epl-2-0)
;; which can be found in the file LICENSE at the root of this distribution.
;; By using this software in any fashion, you are agreeing to be bound by
;; the terms of this license.
;; You must not remove this notice, or any other, from this software.
;;
(ns ^:no-doc datalevin.binding.cpp.list-seek
  "Native list cursor probes using transaction-owned seek buffers."
  (:require
   [datalevin.binding.cpp.buffer :as buffer]
   [datalevin.binding.cpp.iter :as iter]
   [datalevin.bits :as b]
   [datalevin.constants :as c]
   [datalevin.interface :refer [key-compressor val-compressor]]
   [datalevin.lmdb :as l]
   [datalevin.util :as u])
  (:import
   [datalevin.cpp BufVal Cursor EavProjection Util]
   [datalevin.dtlvnative DTLV]
   [java.lang AutoCloseable]
   [java.nio ByteBuffer]
   [java.util Arrays Collection List]))

(deftype ^:private ProjectedValues
    [^EavProjection projection ^int width ^:unsynchronized-mutable ^int index]
  l/IListRandKeyValIterator
  (seek-key [_ eid _]
    (set! index (int 0))
    (.seek projection (long eid)))
  (has-next-val [_]
    (set! index (unchecked-inc-int index))
    (< index width))
  (next-val [_] (.value projection index))
  AutoCloseable
  (close [_] (.close projection)))

(defn projected-values
  "Borrow the selected duplicates in aid order until the next entity seek."
  [^Cursor cur ^ints aids]
  (ProjectedValues. (EavProjection. cur aids true) (alength aids) 0))

(definterface ^:private IEavSeek
  (^boolean seekAid [^long aid]))

(defn- move
  [^Cursor cur ^BufVal key ^BufVal value ^long op]
  (let [rc (DTLV/mdb_cursor_get (.ptr cur) (.ptr key) (.ptr value) (int op))]
    (Util/checkRc rc)
    (not (== rc DTLV/MDB_NOTFOUND))))

(defn eav-iterator
  "Seek the entity and first requested attribute together. Keep the encoded
  key on the cursor because nested reads can reuse transaction scratch.
  Ordered duplicates are uncompressed, but the entity key may use a codec."
  [dbi rtx ^Cursor cur ^long first-aid]
  (let [codec   (iter/dbi-key-codec dbi)
        scratch (when codec (l/key-bf rtx))
        key     (.rangeBound cur 0 c/+max-key-size+)
        value   (.rangeBound cur 2 c/+max-key-size+)
        prefix  (.limit (.clear (.inBuf value)) Integer/BYTES)]
    (reify
      IEavSeek
      (seekAid [_ aid]
        ;; A cursor move can replace both descriptors with borrowed pointers.
        (.reset key)
        (.putInt prefix 0 (int aid))
        (.reset value)
        (move cur key value DTLV/MDB_GET_BOTH_RANGE))

      l/IListRandKeyValIterator
      (seek-key [this eid _]
        (buffer/put-id-bufval key (long eid) codec scratch)
        (.seekAid this first-aid))
      (has-next-val [_] (move cur key value DTLV/MDB_NEXT_DUP))
      (next-val [_] (.outBuf value))

      AutoCloseable
      (close [_]))))

(defn skip-to-aid
  "The previous advance found an unwanted field. A full iterator already
  holds the duplicates. Otherwise walk one more nearby value before seeking
  across the gap, even when one attribute accounts for the entire gap."
  [iter ^long current ^long target]
  (if (instance? IEavSeek iter)
    (if (<= (- target current) 2)
      (and (l/has-next-val iter)
           (or (>= (.getInt ^ByteBuffer (l/next-val iter) 0) target)
               (.seekAid ^IEavSeek iter target)))
      (.seekAid ^IEavSeek iter target))
    (loop []
      (and (l/has-next-val iter)
           (or (>= (.getInt ^ByteBuffer (l/next-val iter) 0) target)
               (recur))))))

(defn filter-id-int-prefix!
  [lmdb ^datalevin.lmdb.ICompress rtx ^BufVal start-kp ^BufVal start-vp
   k-comp-bf
   cur in id-idx prefix out]
  (let [^Cursor cur      cur
        ^List in         in
        ^Collection out  out
        id-idx           (int id-idx)
        prefix           (long prefix)
        nt               (.size in)
        key-compressor   (key-compressor lmdb)
        value-compressor (val-compressor lmdb)
        ^BufVal cur-val  (.val cur)]
    (buffer/put-bufval start-vp prefix :int value-compressor
                       (when value-compressor (.val-bf rtx)))
    (loop [i           (long 0)
           last-id     (long 0)
           last-found? false
           have-last?  false]
      (when (< i nt)
        (let [^objects tuple (.get in (int i))
              id             (long (aget tuple id-idx))
              found?
              (if (and have-last?
                       (== id last-id))
                last-found?
                (do
                  (buffer/put-id-bufval start-kp id key-compressor k-comp-bf)
                  (boolean
                    (and (.get cur ^BufVal start-kp ^BufVal start-vp
                               DTLV/MDB_GET_BOTH_RANGE)
                         (== prefix (.getInt (.outBuf cur-val) 0))))))]
          (when found?
            (.add out tuple))
          (recur (u/long-inc i) (long id) found? true))))
    out))

(defn avg-id?
  [lmdb ^BufVal start-kp ^BufVal start-vp k-comp-bf v-comp-bf
   cur aid value value-type id giant-lmdb giant-match?]
  (let [^Cursor cur cur
        key         (b/indexable nil (long aid) value value-type c/g0)]
    (if (b/giant? key)
      (giant-match? giant-lmdb key id)
      (do
        (buffer/put-bufval start-kp key :avg (key-compressor lmdb) k-comp-bf)
        (buffer/put-id-bufval start-vp (long id) nil v-comp-bf)
        (boolean
          (.get cur ^BufVal start-kp ^BufVal start-vp DTLV/MDB_GET_BOTH))))))

(defmacro ^:private filter-avg-ids!
  "Inline the ID source and hit action. Only tuple IDs need a previous ID
  in the loop. A nil previous key marks the first probe."
  [lmdb start-kp start-vp k-comp-bf v-comp-bf cur in value-idx aid value-type
   out giant-lmdb giant-match? {:keys [bound-id entity-idx]}]
  (let [tuple   (with-meta (gensym "tuple") {:tag 'objects})
        id      (or bound-id (gensym "id"))
        last-id (gensym "last-id")
        result  (if entity-idx
                  tuple
                  `(let [size#   (alength ~tuple)
                         joined# (Arrays/copyOf ~tuple (int (inc size#)))]
                     (aset joined# size# (Long/valueOf ~id))
                     joined#))]
    `(let [n#     (.size ~in)
           codec# (key-compressor ~lmdb)]
       (loop [i#          (long 0)
              last-value# nil
              last-key#   nil
              last-found# false
              ~@(when entity-idx [last-id `(long 0)])]
         (when (< i# n#)
           (let [~tuple (.get ~in (int i#))
                 ~@(when entity-idx [id `(long (aget ~tuple ~entity-idx))])
                 value# (aget ~tuple ~value-idx)
                 same-value?#
                 (and (some? last-key#)
                      (or (identical? value# last-value#)
                          (= value# last-value#)))
                 same-id?# ~(if entity-idx `(== ~id ~last-id) true)
                 key# (if same-value?#
                        last-key#
                        (b/indexable nil ~aid value# ~value-type c/g0))
                 found?#
                 (cond
                   (and same-value?#
                        same-id?#) last-found#
                   (b/giant? key#) (~giant-match? ~giant-lmdb key# ~id)
                   :else
                   (do
                     (when-not same-value?#
                       (buffer/put-bufval ~start-kp key# :avg codec#
                                          ~k-comp-bf))
                     ;; A giant lookup can reuse the ID buffer even if the
                     ;; next inline probe has the same ID.
                     (when (or (nil? last-key#)
                               (not same-id?#)
                               (b/giant? last-key#))
                       (buffer/put-id-bufval ~start-vp ~id nil ~v-comp-bf))
                     (.get ~cur ~start-kp ~start-vp DTLV/MDB_GET_BOTH)))]
             (when found?# (.add ~out ~result))
             (recur (u/long-inc i#) value# key# found?#
                    ~@(when entity-idx [id]))))))))

(defn filter-avg-bound-id!
  [lmdb ^BufVal start-kp ^BufVal start-vp k-comp-bf v-comp-bf
   ^Cursor cur ^List in value-idx aid value-type bound-id ^Collection out
   giant-lmdb giant-match?]
  (let [value-idx (int value-idx)
        aid       (long aid)
        bound-id  (long bound-id)]
    (filter-avg-ids!
      lmdb start-kp start-vp k-comp-bf v-comp-bf cur in value-idx aid value-type
      out giant-lmdb giant-match? {:bound-id bound-id})
    out))

(defn filter-avg-tuple-id!
  [lmdb ^BufVal start-kp ^BufVal start-vp k-comp-bf v-comp-bf
   ^Cursor cur ^List in value-idx entity-idx aid value-type ^Collection out
   giant-lmdb giant-match?]
  (let [value-idx  (int value-idx)
        entity-idx (int entity-idx)
        aid        (long aid)]
    (filter-avg-ids!
      lmdb start-kp start-vp k-comp-bf v-comp-bf cur in value-idx aid value-type
      out giant-lmdb giant-match? {:entity-idx entity-idx})
    out))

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
   [datalevin.bits :as b]
   [datalevin.constants :as c]
   [datalevin.interface :refer [key-compressor val-compressor]]
   [datalevin.lmdb]
   [datalevin.util :as u])
  (:import
   [datalevin.cpp BufVal Cursor]
   [datalevin.dtlvnative DTLV]
   [java.util Arrays Collection List]))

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

(defn filter-avg-bound-id!
  [lmdb ^BufVal start-kp ^BufVal start-vp k-comp-bf v-comp-bf
   cur in value-idx aid value-type bound-id out giant-lmdb giant-match?]
  (let [^Cursor cur      cur
        ^List in         in
        ^Collection out  out
        value-idx        (int value-idx)
        aid              (long aid)
        bound-id         (long bound-id)
        nt               (.size in)
        key-compressor   (key-compressor lmdb)
        value-compressor nil]
    (buffer/put-id-bufval start-vp bound-id value-compressor v-comp-bf)
    (loop [i           (long 0)
           last-value  nil
           last-key    nil
           last-found? false
           have-last?  false]
      (when (< i nt)
        (let [^objects tuple (.get in (int i))
              value          (aget tuple value-idx)
              same-value?    (and have-last?
                                  (or (identical? value last-value)
                                      (= value last-value)))
              key            (if same-value? last-key
                                 (b/indexable nil aid value value-type c/g0))
              found?
              (cond
                same-value?    last-found?
                (b/giant? key) (giant-match? giant-lmdb key bound-id)
                :else
                (do
                  ;; A nested giant scan may reuse seek buffers.
                  (when (and last-key
                             (b/giant? last-key))
                    (buffer/put-id-bufval
                      start-vp bound-id value-compressor v-comp-bf))
                  (buffer/put-bufval
                    start-kp key
                    :avg key-compressor k-comp-bf)
                  (boolean
                    (.get cur
                          ^BufVal start-kp
                          ^BufVal start-vp
                          DTLV/MDB_GET_BOTH))))]
          (when found?
            (let [tuple-size      (alength tuple)
                  ^objects joined (Arrays/copyOf
                                    tuple (int (inc tuple-size)))]
              (aset joined tuple-size (Long/valueOf bound-id))
              (.add out joined)))
          (recur (u/long-inc i) value key found? true))))
    out))

(defn filter-avg-tuple-id!
  [lmdb ^BufVal start-kp ^BufVal start-vp k-comp-bf v-comp-bf
   cur in value-idx entity-idx aid value-type out giant-lmdb giant-match?]
  (let [^Cursor cur      cur
        ^List in         in
        ^Collection out  out
        value-idx        (int value-idx)
        entity-idx       (int entity-idx)
        aid              (long aid)
        nt               (.size in)
        key-compressor   (key-compressor lmdb)
        value-compressor nil]
    (loop [i           (long 0)
           last-value  nil
           last-key    nil
           last-id     (long 0)
           last-found? false
           have-last?  false]
      (when (< i nt)
        (let [^objects tuple (.get in (int i))
              value          (aget tuple value-idx)
              id             (long (aget tuple entity-idx))
              same-value?    (and have-last?
                                  (or (identical? value last-value)
                                      (= value last-value)))
              same-id?       (and have-last?
                                  (== id last-id))
              same-probe?    (and same-value?
                                  same-id?)
              key            (if same-value? last-key
                                 (b/indexable nil aid value value-type c/g0))
              giant?         (b/giant? key)]
          (when (and (not giant?)
                     (not same-value?))
            (buffer/put-bufval start-kp key :avg key-compressor k-comp-bf))
          (when (and (not giant?)
                     (or (not same-id?)
                         (and last-key
                              (b/giant? last-key))))
            (buffer/put-id-bufval start-vp id value-compressor v-comp-bf))
          (let [found? (cond
                         same-probe? last-found?
                         giant?      (giant-match? giant-lmdb key id)
                         :else
                         (boolean
                           (.get cur
                                 ^BufVal start-kp
                                 ^BufVal start-vp
                                 DTLV/MDB_GET_BOTH)))]
            (when found?
              (.add out tuple))
            (recur (u/long-inc i) value key id found? true)))))
    out))

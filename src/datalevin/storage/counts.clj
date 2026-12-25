;;
;; Copyright (c) Huahai Yang. All rights reserved.
;; The use and distribution terms for this software are covered by the
;; Eclipse Public License 2.0 (https://opensource.org/license/epl-2-0)
;; which can be found in the file LICENSE at the root of this distribution.
;; By using this software in any fashion, you are agreeing to be bound by
;; the terms of this license.
;; You must not remove this notice, or any other, from this software.
;;
(ns ^:no-doc datalevin.storage.counts
  "Native batch counts and cursor-based fanout sampling."
  (:require
   [datalevin.binding.cpp :as cpp]
   [datalevin.bits :as b]
   [datalevin.buffer :as bf]
   [datalevin.constants :as c]
   [datalevin.custom-kv :as custom-kv]
   [datalevin.interface :as i :refer [schema]]
   [datalevin.kv :as kv]
   [datalevin.lmdb :as lmdb]
   [datalevin.scan :as scan]
   [datalevin.storage.access :refer [store-lmdb]])
  (:import
   [java.util List]
   [java.nio ByteBuffer]
   [datalevin.cpp Cursor]))

(defn batch-count-size?
  "Amortize batch setup while bounding temporary native memory."
  [n]
  (<= 256 n 4096))

(defn- packed-counts? [raw dbi-name n]
  (and (batch-count-size? n)
       (instance? datalevin.binding.cpp.CppLMDB raw)
       (not (lmdb/writing? raw))
       (nil? (i/key-compressor raw))
       (not (custom-kv/custom-dbi? raw dbi-name))))

(defn- ave-cursor? [raw]
  (and (instance? datalevin.binding.cpp.CppLMDB raw)
       (not (custom-kv/custom-dbi? raw c/ave))))

(defn long-key-access?
  "Check AVE capabilities without opening a cursor or reading a posting.
  The caller validates the sampled keys and the attribute type."
  [store access n]
  (let [raw (kv/raw-lmdb (store-lmdb store))]
    (case access
      :batch (packed-counts? raw c/ave n)
      :cursor (ave-cursor? raw))))

(defn- packed-list-counts
  "Count a bounded batch of uncompressed, fixed-width keys. The cursor
  and key buffer remain live until the native batch is destroyed."
  ^longs [lmdb dbi-name n width fill!]
  (let [raw (kv/raw-lmdb lmdb)]
    (when (packed-counts? raw dbi-name n)
      (let [buf (bf/allocate-buffer (* (long n) (long width)))]
        (try
          (when (fill! buf)
            #_{:clj-kondo/ignore [:unused-binding]} ; scan manages dbi and rtx
            (scan/scan raw dbi-name
              (.countBatch ^Cursor cur (.flip buf) width)
              (throw e)))
          (finally (bf/release-buffer! buf)))))))

(defn entity-widths
  "Return EAV duplicate counts in sample order, including repeated IDs."
  ^longs [lmdb ^List entities]
  (let [n (.size entities)]
    (or (packed-list-counts
          lmdb c/eav n Long/BYTES
          (fn [^ByteBuffer buf]
            (dotimes [i n] (.putLong buf (long (.get entities i))))
            true))
        (long-array (map #(i/list-count lmdb c/eav % :id) entities)))))

(defn long-key-batch-counts
  "Return AVE degrees in input order, or nil when scalar lookups are needed."
  ^longs [store attr ^List rows index]
  (let [props ((schema store) attr)
        vt    (:db/valueType props)
        aid   (:db/aid props)
        n     (.size rows)]
    (when (and aid
               (or (identical? vt :db.type/ref)
                   (identical? vt :db.type/long)))
      ;; AVG has an int aid, type byte, long, separator and giant flag.
      (packed-list-counts
        (store-lmdb store) c/ave n 15
        (fn [^ByteBuffer buf]
          (loop [i 0]
            (if (< i n)
              (let [v (aget ^objects (.get rows i) index)]
                (when (instance? Long v)
                  (b/put-buffer buf (b/indexable c/e0 aid v vt c/g0) :avg)
                  (recur (inc i))))
              true)))))))

(defn long-key-fanout-summary-into
  "Read a sample's posting-list degrees using one AVE cursor. Consecutive
  occurrences of the same key share a lookup and each contribute a row.
  Optionally fill one degree per position. Returns nil for keys that
  need the ordinary per-row lookup."
  [store attr ^List rows index ^longs output]
  (let [props ((schema store) attr)
        vt    (:db/valueType props)
        aid   (:db/aid props)
        raw   (kv/raw-lmdb (store-lmdb store))
        n     (.size rows)]
    (when (and aid
               (or (identical? vt :db.type/ref)
                   (identical? vt :db.type/long))
               (ave-cursor? raw))
      #_{:clj-kondo/ignore [:unused-binding]} ; scan manages the DBI internally
      (scan/scan raw c/ave
        (loop [i           0
               last-key    0
               last-degree 0
               probes      0
               hits        0
               sum         0.0]
          (if (< i n)
            (let [v (aget ^objects (.get rows i) index)]
              (when (instance? Long v)
                (let [k      (long v)
                      reuse? (and (pos? i)
                                  (= k last-key))
                      degree (if reuse?
                               last-degree
                               (long (cpp/list-count-at
                                       rtx cur (b/indexable c/e0 aid k vt c/g0)
                                       :avg)))]
                  (when output (aset output i degree))
                  (recur (inc i) k degree (if reuse? probes (inc probes))
                         (if (pos? degree) (inc hits) hits)
                         (+ sum degree)))))
            {:n n :sum sum :hits hits :probes probes}))
        (throw e)))))

(defn long-key-fanout-summary
  "Read the sample total without retaining individual degrees."
  [store attr rows index]
  (long-key-fanout-summary-into store attr rows index nil))

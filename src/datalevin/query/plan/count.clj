;;
;; Copyright (c) Huahai Yang. All rights reserved.
;; The use and distribution terms for this software are covered by the
;; Eclipse Public License 2.0 (https://opensource.org/license/epl-2-0)
;; which can be found in the file LICENSE at the root of this distribution.
;; By using this software in any fashion, you are agreeing to be bound by
;; the terms of this license.
;; You must not remove this notice, or any other, from this software.
;;
(ns ^:no-doc datalevin.query.plan.count
  "Count independent branches without expanding their Cartesian product."
  (:require
   [datalevin.constants :as c]
   [datalevin.db :as db]
   [datalevin.join :as j]
   [datalevin.query.optimizer.count :as optimizer]
   [datalevin.query.plan.pipeline :as pipeline]
   [datalevin.query.plan.terminal :as terminal]
   [datalevin.timeout :as timeout])
  (:import
   [datalevin.utl QueryKey$KeyAccumulator QueryKey$KeyMap]
   [java.util BitSet List]
   [org.eclipse.collections.impl.list.mutable FastList]
   [org.eclipse.collections.impl.map.mutable.primitive LongLongHashMap]))

(defn- tuple-key
  [^long index]
  (fn [^objects row] (aget row index)))

(defn- key-counts
  ^QueryKey$KeyMap [^List rows key-fn]
  (let [counts (QueryKey$KeyMap.)
        n (if rows (.size rows) 0)]
    (dotimes [i n]
      (when (zero? (bit-and i 4095)) (timeout/assert-time-left))
      (let [key (key-fn (.get rows i))
            n   (long (or (.get counts key) 0))]
        (.put counts key (inc n))))
    counts))

(defn- dense-counts
  ^LongLongHashMap [^List rows]
  (let [counts (LongLongHashMap.)
        n (if rows (.size rows) 0)]
    (dotimes [i n]
      (when (zero? (bit-and i 4095)) (timeout/assert-time-left))
      (.addToValue counts (long (aget ^objects (.get rows i) 1)) 1))
    counts))

(defn- prepare-branch
  [database {:keys [access attr attrs-v index key input-attrs target-steps]
             :as branch} execute-steps]
  (case access
    :dense
    (let [postings (db/-init-tuples-list
                     database attr [[[:closed c/v0] [:closed c/vmax]]] nil true)
          rows (when postings (db/-eav-scan-v-list database postings 0 attrs-v))]
      (assoc branch :key-fn (tuple-key index) :counts (dense-counts rows)))

    :hash
    (let [{:keys [attrs tuples]} (execute-steps nil database target-steps)]
      (assoc branch :key-fn (j/getter-fn input-attrs key)
             :counts (key-counts tuples (j/getter-fn attrs key))))

    (assoc branch :key-fn (tuple-key index))))

(defn- posting-frequencies
  ^QueryKey$KeyMap [database {:keys [attr attrs-v key-fn]} ^List rows ^BitSet live]
  (let [seen (QueryKey$KeyAccumulator.)
        keys (FastList.)]
    (loop [i (.nextSetBit live 0)]
      (when (<= 0 i)
        (let [key (key-fn (.get rows i))]
          (when (.add seen key) (.add keys (object-array [key]))))
        (recur (.nextSetBit live (inc i)))))
    (let [postings (db/-val-eq-scan-e-list database keys 0 attr)
          rows (when postings (db/-eav-scan-v-list database postings 1 attrs-v))]
      (key-counts rows (tuple-key 0)))))

(defn- dense-keys?
  [^List rows ^BitSet live key-fn]
  ;; AVE encodes longs and refs even if the left column has another type.
  ;; For such keys let the original indexed lookup resolve the encoding.
  (loop [i (.nextSetBit live 0)]
    (or (neg? i)
        (and (int? (key-fn (.get rows i)))
             (recur (.nextSetBit live (inc i)))))))

(defn- branch-multiplicities
  ^longs [database {:keys [access key-fn counts] :as branch} ^List rows ^BitSet live]
  (timeout/assert-time-left)
  (let [dense? (= :dense access)
        ^LongLongHashMap dense-counts (when (and dense? (dense-keys? rows live key-fn))
                                        counts)
        ^QueryKey$KeyMap indexed-counts (when-not dense-counts
                                         (if (= :hash access)
                                           counts
                                           (posting-frequencies database branch rows live)))
        matches (long-array (.size rows))]
    (loop [i (.nextSetBit live 0)]
      (when (<= 0 i)
        (let [key (key-fn (.get rows i))
              n (if dense-counts
                  (.get dense-counts (long key))
                  (long (or (.get indexed-counts key) 0)))]
          (if (pos? n)
            (aset matches i n)
            (.clear live i)))
        (recur (.nextSetBit live (inc i)))))
    matches))

(defn- count-batch
  ^long [database branches ^long total ^List rows]
  (let [live (doto (BitSet.) (.set 0 (.size rows)))
        matches (object-array (count branches))]
    (dotimes [i (alength matches)]
      (when-not (.isEmpty live)
        (aset matches i (branch-multiplicities database (nth branches i) rows live))))
    (loop [i (.nextSetBit live 0) total total]
      (if (neg? i)
        total
        (let [product (areduce matches j product 1
                               (Math/multiplyExact (long product)
                                                   (aget ^longs (aget matches j) i)))]
          (recur (.nextSetBit live (inc i)) (Math/addExact total (long product))))))))

(defn execute
  [database {:keys [prefix branches]} execute-steps step-execute-pipe]
  (let [branches (sort-by #(if (= :hash (:access %)) 0 1) branches)
        prepared (volatile! nil)]
    (pipeline/reduce-step-batches
      database prefix c/query-pipe-batch-size
      (fn [total rows]
        (let [branches (or @prepared
                           (vreset! prepared
                                    (mapv #(prepare-branch
                                             database (optimizer/refine-access % rows)
                                             execute-steps)
                                          branches)))]
          (if (and (= 1 (count branches)) (= :indexed (:access (peek branches))))
            (terminal/count-posting-batch database (peek branches) total rows)
            (count-batch database branches total rows))))
      0 step-execute-pipe)))

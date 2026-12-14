;;
;; Copyright (c) Huahai Yang, Nikita Prokopov. All rights reserved.
;; The use and distribution terms for this software are covered by the
;; Eclipse Public License 2.0 (https://opensource.org/license/epl-2-0)
;; which can be found in the file LICENSE at the root of this distribution.
;; By using this software in any fashion, you are agreeing to be bound by
;; the terms of this license.
;; You must not remove this notice, or any other, from this software.
;;
(ns ^:no-doc datalevin.query.group
  "Query result grouping and shared contribution key checks."
  (:require
   [datalevin.built-ins :as built-ins]
   [datalevin.relation :as r]
   [datalevin.timeout :as timeout])
  (:import
   [datalevin.utl QueryKey$KeyMap]
   [java.util List Map]
   [org.roaringbitmap RoaringBitmap]
   [org.eclipse.collections.impl.list.mutable FastList]))

(defn- checked-map
  "Keep checks between individual operations, including over chunked inputs."
  [f check! coll]
  (lazy-seq
    (when-let [items (seq coll)]
      (check!)
      (cons (f (first items)) (checked-map f check! (rest items))))))

(deftype ^:private ProjectedAggregateColumn [tuples ^long idx]
  clojure.lang.IReduceInit
  (reduce [_ rf init]
    (reduce
      (fn [acc tuple] (rf acc (nth tuple idx)))
      init tuples))
  clojure.lang.Counted
  (count [_] (count tuples)))

(defn compute-aggregate
  "Compute an aggregate over tuples at the given tuple index."
  [[f args check!] tuples tuple-idx]
  (let [project #(nth % tuple-idx)]
    (if (and (nil? check!)
             (empty? args)
             (or (identical? f (built-ins/aggregates 'sum))
                 (identical? f (built-ins/aggregates 'avg))
                 (identical? f (built-ins/aggregates 'count))))
      ;; Keep the exact built-in arithmetic (including decimal/rational avg),
      ;; while reducing and counting a projection without a lazy value sequence.
      ;; Custom/wrapped functions keep their collection contract below.
      (f (ProjectedAggregateColumn. tuples tuple-idx))
      (let [vals (if check! (checked-map project check! tuples)
                     (map project tuples))]
        (apply f (conj args vals))))))

(defn- group-tuples
  [resultset ^ints group-idxs]
  (let [n (alength group-idxs)]
    (cond
      (zero? n)
      (when (seq resultset)
        (list resultset))

      (= 1 n)
      (let [^Map groups (QueryKey$KeyMap.)
            idx         (aget group-idxs 0)]
        (doseq [tuple resultset]
          (let [key (nth tuple idx)]
            (if-let [^FastList bucket (.get groups key)]
              (.add bucket tuple)
              (.put groups key (doto (FastList.) (.add tuple))))))
        (.values groups))

      :else
      (let [^Map groups      (QueryKey$KeyMap.)
            ^objects scratch (object-array n)
            lookup           (r/array-lookup)]
        (doseq [tuple resultset]
          (dotimes [i n]
            (aset scratch i (nth tuple (aget group-idxs i))))
          (if-let [^FastList bucket
                   (.get groups (r/reset-array-lookup! lookup scratch))]
            (.add bucket tuple)
            (.put groups (r/wrap-array (aclone scratch))
                  (doto (FastList.) (.add tuple)))))
        (.values groups)))))

(defn reduce-groups
  "Apply reduce-group to each nonempty group of distinct contributions."
  [tuples indices check! reduce-group]
  (let [rows   (if check! (checked-map identity check! tuples) tuples)
        groups (group-tuples rows indices)]
    (if check! (checked-map reduce-group check! groups)
        (map reduce-group groups))))

(defn distinct-witness?
  "Prove a column is an integer key on a nonempty input."
  [^List tuples ^long column deadline]
  (let [first-value (aget ^objects (.get tuples 0) column)]
    (when (int? first-value)
      ;; Keep the proof within one bitmap, including for large entity IDs.
      (let [high-bits (bit-shift-right (long first-value) 32)
            seen      (RoaringBitmap.)
            n         (.size tuples)]
        (loop [i 0]
          (if (< i n)
            (let [value (aget ^objects (.get tuples i) column)]
              (when (zero? (bit-and i 4095))
                (timeout/assert-time-left deadline))
              (when (and (int? value)
                         (= high-bits (bit-shift-right (long value) 32))
                         (.checkedAdd seen (unchecked-int (long value))))
                (recur (unchecked-inc-int i))))
            true))))))

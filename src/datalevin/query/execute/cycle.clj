;;
;; Copyright (c) Huahai Yang. All rights reserved.
;; The use and distribution terms for this software are covered by the
;; Eclipse Public License 2.0 (https://opensource.org/license/epl-2.0)
;; which can be found in the file LICENSE at the root of this distribution.
;; By using this software in any fashion, you are agreeing to be bound by
;; the terms of this license.
;; You must not remove this notice, or any other, from this software.
;;
(ns ^:no-doc datalevin.query.execute.cycle
  "Join two paths on their endpoints, retaining only one start at a time."
  (:require
   [datalevin.query.parallel :as parallel])
  (:import
   [org.eclipse.collections.api.block.procedure.primitive LongLongProcedure]
   [org.eclipse.collections.api.set.primitive LongSet]
   [org.eclipse.collections.impl.list.mutable.primitive LongArrayList]
   [org.eclipse.collections.impl.map.mutable.primitive LongLongHashMap
    LongObjectHashMap]
   [org.eclipse.collections.impl.set.mutable.primitive LongHashSet]))

(defn overlap
  "Probe the larger set once per neighbor of the smaller endpoint."
  ^long [^LongSet a ^LongSet b ^long middle emit]
  (let [swap?          (> (.size a) (.size b))
        iter           (.longIterator (if swap? b a))
        ^LongSet other (if swap? a b)]
    (loop [i 0
           n 0]
      (if (.hasNext iter)
        (let [c   (.next iter)
              hit (.contains other c)]
          (when (== 1023 (bit-and i 1023)) (parallel/check!))
          (when (and hit
                     emit)
            (emit middle c))
          (recur (inc i) (if hit (inc n) n)))
        n))))

(defn- paths
  "Visit each distinct (middle, end) from one starting vertex."
  [^LongHashSet middle ^LongObjectHashMap next-hop ^LongLongProcedure visit]
  (let [it (.longIterator middle)]
    (loop [i 0]
      (when (.hasNext it)
        (when (== 255 (bit-and i 255)) (parallel/check!))
        (let [b (.next it)]
          (when-let [^LongHashSet ends (.get next-hop b)]
            (let [cs (.longIterator ends)]
              (loop [j 0]
                (when (.hasNext cs)
                  (when (== 4095 (bit-and j 4095)) (parallel/check!))
                  (.value visit b (.next cs))
                  (recur (inc j)))))))
        (recur (inc i))))))

(defn- filtered [a accept? ^LongLongProcedure visit]
  (if accept?
    (reify LongLongProcedure
      (value [_ b c]
        (when (accept? a b c) (.value visit b c))))
    visit))

(defn- close-paths
  "For each a-d-e path, intersect e's neighbors with the grouped ends c
  of a-b-c. No three-hop intermediate is materialized."
  [ds de ^LongObjectHashMap ec ^LongSet ends visit]
  (when-not (.isEmpty ends)
    (paths ds de
           (reify LongLongProcedure
             (value [_ d e]
               (when-let [cs (.get ec e)]
                 (overlap cs ends e (fn [x c] (visit d x c)))))))))

(defn- count-pairs
  "Join a path with itself. Growing an endpoint group from k-1 to k
  adds 2k-1 ordered pairs. One middle vertex gives unique endpoints."
  ^long [^LongHashSet bs ^LongObjectHashMap bc]
  (if (== 1 (.size bs))
    (if-let [^LongHashSet ends (.get bc (.next (.longIterator bs)))]
      (.size ends)
      0)
    (let [counts (LongLongHashMap.)
          total  (long-array 1)]
      (paths bs bc
             (reify LongLongProcedure
               (value [_ _ c]
                 (let [k (.addToValue counts c 1)]
                   (aset-long total 0 (+ (aget total 0) (dec (* 2 k))))))))
      (aget total 0))))

(defn- count-matches
  "Every right path contributes the number of left paths to its endpoint."
  [a bs bc ds de ec accept?]
  (let [counts (LongLongHashMap.)
        total  (long-array 1)]
    (paths bs bc
           (filtered a accept?
                     (reify LongLongProcedure
                       (value [_ _ c] (.addToValue counts c 1)))))
    (if ec
      (close-paths ds de ec (.keySet counts)
                   (fn [_ _ c]
                     (aset-long total 0 (+ (aget total 0) (.get counts c)))))
      (paths ds de
             (reify LongLongProcedure
               (value [_ _ c]
                 (aset-long total 0 (+ (aget total 0) (.get counts c)))))))
    (aget total 0)))

(defn- emit-matches [a bs bc ds de ec accept? emit]
  (let [groups (LongObjectHashMap.)
        save
        (reify LongLongProcedure
          (value [_ b c]
            (let [^LongArrayList bucket
                  (or (.get groups c)
                      (let [xs (LongArrayList. 1)]
                        (.put groups c xs)
                        xs))]
              (.add bucket b))))]
    (paths bs bc (filtered a accept? save))
    (if ec
      (close-paths ds de ec (.keySet groups)
                   (fn [d e c]
                     (let [^LongArrayList bucket (.get groups c)]
                       (dotimes [i (.size bucket)]
                         (when (== 4095 (bit-and i 4095)) (parallel/check!))
                         (emit a (.get bucket i) c d e)))))
      (paths ds de
             (reify LongLongProcedure
               (value [_ d c]
                 (when-let [^LongArrayList bucket (.get groups c)]
                   (dotimes [i (.size bucket)]
                     (when (== 4095 (bit-and i 4095)) (parallel/check!))
                     (emit a (.get bucket i) c d)))))))))

(defn- reachable
  "Collapse all two-hop witnesses for one start to distinct endpoints."
  ^LongHashSet [middle next-hop]
  (let [ends (LongHashSet.)]
    (paths middle next-hop
           (reify LongLongProcedure
             (value [_ _ c] (.add ends c))))
    ends))

(defn- projected-visitor [a ^LongHashSet ends same? pair? emit ^longs total]
  (reify LongLongProcedure
    (value [_ b c]
      (when (cond
              same? (or (not pair?) (.add ends c))
              pair? (.remove ends c)
              :else (.contains ends c))
        (if emit
          (emit a b c)
          (aset-long total 0 (inc (aget total 0))))))))

(defn project
  "A matching endpoint witnesses every projected path to it. Remove
  that endpoint after its first match when the middle is hidden too."
  [[^LongObjectHashMap ab bc ^LongObjectHashMap ad dc] projection emit]
  (let [same?  (and (identical? ab ad)
                    (identical? bc dc))
        pair?  (= :endpoints projection)
        starts (.longIterator (.keySet ab))
        total  (long-array 1)]
    (while (.hasNext starts)
      (parallel/check!)
      (let [a (.next starts)]
        (when-let [ds (.get ad a)]
          (let [^LongHashSet ends
                (if same? (when pair? (LongHashSet.)) (reachable ds dc))]
            (when (or same? (not (.isEmpty ends)))
              (paths (.get ab a) bc
                     (projected-visitor a ends same? pair? emit total)))))))
    (aget total 0)))

(defn execute
  "Match a-b-c with a-d-c or a-d-e-c. Count or emit full assignments."
  [[^LongObjectHashMap ab bc ^LongObjectHashMap ad de ec]
   ^LongHashSet domain accept? emit]
  (let [starts (.longIterator (.keySet ab))
        pairs? (and (nil? emit)
                    (nil? accept?)
                    (nil? ec)
                    (identical? ab ad)
                    (identical? bc de))]
    (loop [n 0]
      (if (.hasNext starts)
        (let [a (.next starts)]
          (parallel/check!)
          (cond
            (and domain
                 (not (.contains domain a)))
            (recur n)

            pairs?
            (recur (+ n (count-pairs (.get ab a) bc)))

            :else
            (if-let [ds (.get ad a)]
              (let [bs (.get ab a)]
                (if emit
                  (do (emit-matches a bs bc ds de ec accept? emit)
                      (recur n))
                  (let [m (count-matches a bs bc ds de ec accept?)]
                    (recur (+ n (long m))))))
              (recur n))))
        n))))

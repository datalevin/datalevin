;;
;; Copyright (c) Huahai Yang. All rights reserved.
;; The use and distribution terms for this software are covered by the
;; Eclipse Public License 2.0 (https://opensource.org/license/epl-2.0)
;; which can be found in the file LICENSE at the root of this distribution.
;; By using this software in any fashion, you are agreeing to be bound by
;; the terms of this license.
;; You must not remove this notice, or any other, from this software.
;;
(ns ^:no-doc datalevin.query.execute.four-cycle
  "Join two paths on their endpoints, retaining only one start at a time."
  (:require
   [datalevin.query.parallel :as parallel])
  (:import
   [org.eclipse.collections.api.block.procedure.primitive LongLongProcedure]
   [org.eclipse.collections.impl.list.mutable.primitive LongArrayList]
   [org.eclipse.collections.impl.map.mutable.primitive LongLongHashMap
    LongObjectHashMap]
   [org.eclipse.collections.impl.set.mutable.primitive LongHashSet]))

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

(defn- count-matches
  "Every right path contributes the number of left paths to its endpoint."
  [a bs bc ds dc accept?]
  (let [counts (LongLongHashMap.)
        total  (long-array 1)]
    (paths bs bc
           (filtered a accept?
                     (reify LongLongProcedure
                       (value [_ _ c] (.addToValue counts c 1)))))
    (paths ds dc
           (reify LongLongProcedure
             (value [_ _ c]
               (aset-long total 0 (+ (aget total 0) (.get counts c))))))
    (aget total 0)))

(defn- emit-matches [a bs bc ds dc accept? emit]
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
    (paths ds dc
           (reify LongLongProcedure
             (value [_ d c]
               (when-let [^LongArrayList bucket (.get groups c)]
                 (dotimes [i (.size bucket)]
                   (when (== 4095 (bit-and i 4095)) (parallel/check!))
                   (emit a (.get bucket i) c d))))))))

(defn execute
  "Match a-b-c with a-d-c. Count directly or send each assignment to emit."
  [[^LongObjectHashMap ab bc ^LongObjectHashMap ad dc]
   ^LongHashSet domain accept? emit]
  (let [starts (.longIterator (.keySet ab))]
    (loop [n 0]
      (if (.hasNext starts)
        (let [a (.next starts)]
          (parallel/check!)
          (if-let [ds (when (or (nil? domain) (.contains domain a))
                        (.get ad a))]
            (let [bs (.get ab a)]
              (if emit
                (do (emit-matches a bs bc ds dc accept? emit) (recur n))
                (recur (+ n (long (count-matches a bs bc ds dc accept?))))))
            (recur n)))
        n))))

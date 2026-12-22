;;
;; Copyright (c) Huahai Yang. All rights reserved.
;; The use and distribution terms for this software are covered by the
;; Eclipse Public License 2.0 (https://opensource.org/license/epl-2.0)
;; which can be found in the file LICENSE at the root of this distribution.
;; By using this software in any fashion, you are agreeing to be bound by
;; the terms of this license.
;; You must not remove this notice, or any other, from this software.
;;
(ns ^:no-doc datalevin.query.execute.shared-neighbor
  "Count witnesses for a self-join of a supplied edge relation."
  (:require
   [datalevin.query.optimizer.shared-neighbor :as neighbor]
   [datalevin.query.parallel :as parallel])
  (:import
   [org.eclipse.collections.api.tuple.primitive LongLongPair]
   [org.eclipse.collections.impl.list.mutable.primitive LongArrayList]
   [org.eclipse.collections.impl.map.mutable.primitive LongIntHashMap
    LongLongHashMap LongObjectHashMap]
   [org.eclipse.collections.impl.set.mutable.primitive IntHashSet LongHashSet]))

(def ^:dynamic *enabled?* true)

(defn- pair-key ^long [^long a ^long b]
  (bit-or (bit-shift-left a 32) b))

(defn- candidates
  [{:keys [width node-col id-col edge-col partition-col rows]}]
  (let [positions (LongIntHashMap.)
        ids       (LongArrayList.)
        seen      (LongHashSet.)
        partition (when partition-col (get (first rows) partition-col))]
    (loop [remaining (seq rows) n 0]
      (when (zero? (bit-and n 4095)) (parallel/check!))
      (if-let [row (first remaining)]
        (when (and (vector? row)
                   (= width (count row))
                   (or (nil? partition-col)
                       (and (int? partition)
                            (int? (row partition-col))
                            (= partition (row partition-col))))
                   (int? (row node-col))
                   (int? (row id-col))
                   (int? (row edge-col)))
          (let [node (long (row node-col))
                id   (long (row id-col))
                i    (.getIfAbsent positions node -1)]
            (when (if (neg? i)
                    (when (.add seen id)
                      (.put positions node (.size ids))
                      (.add ids id)
                      true)
                    (== id (.get ids i)))
              (recur (next remaining) (inc n)))))
        (when-not (seq remaining)
          {:positions positions :ids ids})))))

(defn- adjacency
  [{:keys [node-col edge-col rows]} ^LongIntHashMap positions]
  (let [by-neighbor (LongObjectHashMap.)
        direct      (LongHashSet.)]
    (loop [remaining (seq rows) n 0]
      (when-let [row (first remaining)]
        (when (zero? (bit-and n 4095)) (parallel/check!))
        (let [person (.get positions (long (row node-col)))
              friend (long (row edge-col))
              other  (.getIfAbsent positions friend -1)
              ^IntHashSet neighbors
              (or (.get by-neighbor friend)
                  (let [neighbors (IntHashSet.)]
                    (.put by-neighbor friend neighbors)
                    neighbors))]
          (.add neighbors person)
          (when-not (neg? other) (.add direct (pair-key person other))))
        (recur (next remaining) (inc n))))
    {:by-neighbor by-neighbor :direct direct}))

(defn- pairs ^long [^long n] (quot (* n (dec n)) 2))

(defn- pair-counts ^LongLongHashMap [^LongObjectHashMap by-neighbor]
  (let [counts (LongLongHashMap.)]
    (doseq [^IntHashSet neighbors (.values by-neighbor)]
      (let [members (.toArray neighbors)
            n       (alength members)]
        (dotimes [i n]
          (parallel/check!)
          (let [a (long (aget members i))]
            (loop [j (inc i)]
              (when (< j n)
                (when (zero? (bit-and j 4095)) (parallel/check!))
                (let [b (long (aget members j))]
                  (.addToValue counts (pair-key (min a b) (max a b)) 1)
                  (recur (inc j)))))))))
    counts))

(defn- directed-rows
  [^LongLongHashMap counts ^LongArrayList ids ^LongHashSet direct]
  (mapcat
    (fn [^LongLongPair pair]
      (parallel/check!)
      (let [key (.getOne pair)
            n   (.getTwo pair)
            a   (unsigned-bit-shift-right key 32)
            b   (bit-and key 0xffffffff)
            ida (.get ids (int a))
            idb (.get ids (int b))]
        (cond-> []
          (not (.contains direct (pair-key b a))) (conj [ida idb n])
          (not (.contains direct key)) (conj [idb ida n]))))
    (.keyValuesView counts)))

(defn execute [context {:keys [rows summary] :as choice}]
  (let [edge-count (count rows)]
    (when (neighbor/admit-build?)
      (when-let [{:keys [positions ^LongArrayList ids]} (candidates choice)]
        (let [{:keys [^LongObjectHashMap by-neighbor direct]}
              (adjacency choice positions)
              wedges
              (long (reduce (fn [^long total ^IntHashSet group]
                              (parallel/check!)
                              (+ total (pairs (.size group))))
                            0 (.values by-neighbor)))
              pair-cap (min wedges (pairs (.size ids)))]
          (when (neighbor/count-pairs? edge-count wedges pair-cap)
            (let [counts (pair-counts by-neighbor)]
              (assoc context :rels [] :late-clauses []
                     :fused-aggregation
                     {:input-tuples (* 2 wedges)
                      :rows (directed-rows counts ids direct)}
                     :fused-aggregation-plan
                     (assoc summary :people (.size ids) :wedges wedges
                            :pair-count (.size counts))))))))))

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
   [clojure.set :as set]
   [datalevin.constants :as c]
   [datalevin.query.parallel :as parallel]
   [datalevin.query.shape :as shape])
  (:import
   [datalevin.parser FindRel]
   [org.eclipse.collections.api.tuple.primitive LongLongPair]
   [org.eclipse.collections.impl.list.mutable.primitive LongArrayList]
   [org.eclipse.collections.impl.map.mutable.primitive LongIntHashMap
    LongLongHashMap LongObjectHashMap]
   [org.eclipse.collections.impl.set.mutable.primitive IntHashSet LongHashSet]))

(def ^:dynamic *enabled?* true)

(defn- position [terms term]
  (let [index (.indexOf ^java.util.List terms term)]
    (when-not (neg? index) index)))

(defn- edge-shape
  [source [left-id right-id [_ neighbor]] [patterns predicate anti]]
  (let [[a b]       (mapv #(subvec % 1) patterns)
        [left right] (if (some #{left-id} a) [a b] [b a])
        unequal     (set (rest (first predicate)))
        left-node   (some unequal left)
        right-node  (some unequal right)
        node-col    (position left left-node)
        id-col      (position left left-id)
        edge-col    (position left neighbor)
        width       (count left)]
    (when (and (<= 2 width 4)
               (= width (count right))
               (= width (count (set left)) (count (set right)))
               (every? shape/binding-var? (concat left right))
               node-col
               id-col
               edge-col
               (not= node-col edge-col)
               (not= id-col edge-col)
               (= right-node (right node-col))
               (= right-id (right id-col))
               (= neighbor (right edge-col))
               (= 2 (count unequal))
               (not (contains? (set left) right-node))
               (= unequal #{left-node right-node}))
      (let [columns          (set [node-col id-col edge-col])
            extra            (remove columns (range width))
            shared           (into #{neighbor} (map left) extra)
            [_ vars pattern] anti]
        (when (and (<= (count extra) 1)
                   (= shared (set/intersection (set left) (set right)))
                   (every? #(= (left %) (right %)) extra)
                   (vector? vars)
                   (= 2 (count vars))
                   (= unequal (set vars))
                   (= pattern (into [source]
                                    (assoc (vec (repeat width '_))
                                           node-col right-node
                                           edge-col left-node))))
          {:width width :node-col node-col :id-col id-col :edge-col edge-col
           :output-vars [left-id right-id neighbor]
           :partition-col (first extra)})))))

(defn- query-shape
  [{:keys [qfind qorig-find qorig-where qwith qin]} source]
  (let [[left right aggregate] qorig-find]
    (when (and (instance? FindRel qfind)
               (= 1 (count qin))
               (empty? qwith)
               (= 3 (count qorig-find))
               (= 4 (count qorig-where))
               (shape/binding-var? left)
               (shape/binding-var? right)
               (not= left right)
               (sequential? aggregate)
               (= 2 (count aggregate))
               (= 'count (first aggregate))
               (shape/binding-var? (second aggregate)))
      (let [patterns (filterv #(and (vector? %)
                                     (= source (first %)))
                              qorig-where)
            unequal  (some #(when (and (shape/predicate-clause? %)
                                       (= 3 (count (first %)))
                                       (= 'not= (ffirst %))) %)
                           qorig-where)
            anti     (some #(when (and (shape/list-clause? %)
                                       (= 3 (count %))
                                       (= 'not-join (first %))) %)
                           qorig-where)]
        (when (and (= 2 (count patterns))
                   unequal
                   anti)
          (edge-shape source qorig-find [patterns unequal anti]))))))

(defn plan [{:keys [parsed-q sources rels plan rules]}]
  (when (and *enabled?*
             (= 1 (count sources))
             (empty? plan)
             (empty? rules)
             (empty? rels))
    (let [[source rows] (first sources)]
      (when (and (shape/source? source)
                 (coll? rows)
                 (counted? rows)
                 (<= 256 (count rows)))
        (when-let [layout (query-shape parsed-q source)]
          (assoc layout :rows rows
                 :summary {:operator :shared-neighbor-count
                           :edge-count (count rows)}))))))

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

(defn- memory-fit? [^long entries]
  ;; Limit the primitive maps to a fraction of the heap. The conventional
  ;; path remains available for relations that need spillable collections.
  (<= (* 48.0 entries) (/ (.maxMemory (Runtime/getRuntime)) 8.0)))

(defn- profitable? [^long edges ^long wedges]
  ;; One counter update per unordered witness replaces two materialized
  ;; join tuples and their projected cells. Index construction is linear.
  (let [cell       (double c/magic-cost-hash-join-output-cell)
        row        (double c/magic-cost-hash-join-output-tuple)
        reduced    (+ (* 4.0 cell edges) (* 2.0 cell wedges))
        material   (* 2.0 wedges (+ row (* 3.0 cell)))]
    (< reduced material)))

(defn execute [context {:keys [rows summary] :as choice}]
  (let [edge-count (count rows)]
    (when (memory-fit? edge-count)
      (when-let [{:keys [positions ^LongArrayList ids]} (candidates choice)]
        (let [{:keys [^LongObjectHashMap by-neighbor direct]}
              (adjacency choice positions)
              wedges
              (long (reduce (fn [^long total ^IntHashSet group]
                              (parallel/check!)
                              (+ total (pairs (.size group))))
                            0 (.values by-neighbor)))
              pair-cap (min wedges (pairs (.size ids)))]
          (when (and (profitable? edge-count wedges)
                     (memory-fit? (+ edge-count pair-cap)))
            (let [counts (pair-counts by-neighbor)]
              (assoc context :rels [] :late-clauses []
                     :fused-aggregation
                     {:input-tuples (* 2 wedges)
                      :rows (directed-rows counts ids direct)}
                     :fused-aggregation-plan
                     (assoc summary :people (.size ids) :wedges wedges
                            :pair-count (.size counts))))))))))

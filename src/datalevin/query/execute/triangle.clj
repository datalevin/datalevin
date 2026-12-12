;;
;; Copyright (c) Huahai Yang. All rights reserved.
;; The use and distribution terms for this software are covered by the
;; Eclipse Public License 2.0 (https://opensource.org/license/epl-2.0)
;; which can be found in the file LICENSE at the root of this distribution.
;; By using this software in any fashion, you are agreeing to be bound by
;; the terms of this license.
;; You must not remove this notice, or any other, from this software.
;;
(ns ^:no-doc datalevin.query.execute.triangle
  "Count triples over one materialized binary relation."
  (:require
   [datalevin.parser :as dp]
   [datalevin.query.parallel :as parallel]
   [datalevin.query.shape :as shape])
  (:import
   [datalevin.parser Variable]
   [org.eclipse.collections.impl.list.mutable FastList]
   [org.eclipse.collections.impl.map.mutable.primitive LongObjectHashMap]
   [org.eclipse.collections.impl.set.mutable.primitive LongHashSet]))

(def ^:dynamic *enabled?* true)

(defn- layout
  "Require all three unordered pairs and the complete aggregate identity.
  The directions give either a cycle or a transitive triangle."
  [{:keys [qfind qwith]} clauses source]
  (let [elements (dp/find-elements qfind)
        agg      (first elements)
        arg      (first (:args agg))]
    (when (and (= 1 (count elements))
               (dp/aggregate? agg)
               (= 'count (get-in agg [:fn :symbol]))
               (= 1 (count (:args agg)))
               (instance? Variable arg)
               (every? #(and (vector? %)
                             (= source (shape/clause-source % '$)))
                       clauses))
      (let [vars  (into #{(:symbol arg)} (map :symbol) qwith)
            edges (mapv shape/pattern-form clauses)]
        (when (and (= 3 (count vars))
                   (every? shape/binding-var? vars)
                   (every? #(and (= 2 (count %))
                                 (not= (first %) (second %))
                                 (every? vars %))
                           edges)
                   (= 3 (count (set (map set edges)))))
          (if (= 3 (count (set (map first edges)))) :cycle :transitive))))))

(defn plan
  "Consider only a complete self-join with no residual clauses or bindings."
  [{:keys [parsed-q sources late-clauses plan rels rules access-plans]}]
  (when (and *enabled?*
             (= 2 (count (:qwith parsed-q)))
             (= 3 (count late-clauses))
             (= 3 (count (:qorig-where parsed-q)))
             (empty? plan)
             (empty? rels)
             (empty? rules)
             (empty? access-plans)
             (vector? (first late-clauses)))
    (let [source (shape/clause-source (first late-clauses) '$)
          rows   (sources source)]
      (when (and (or (and (coll? rows)
                          (counted? rows))
                     (instance? FastList rows))
                 (<= 256 (count rows)))
        (when-let [kind (layout parsed-q late-clauses source)]
          ;; Budget for a map and a small set per distinct source. A cycle
          ;; also needs the incoming edges. Keep large joins on the spill path.
          (let [bytes (* (long (count rows)) (if (= kind :cycle) 384 192))]
            (when (<= bytes (quot (.maxMemory (Runtime/getRuntime)) 8))
              {:source  source
               :summary {:operator :triangle-count
                         :orientation kind
                         :input-rows (count rows)}})))))))

(def ^:private objects-class (class (object-array 0)))

(defn- add-edge!
  [^LongObjectHashMap graph ^long from ^long to]
  (let [^LongHashSet neighbors
        (or (.get graph from)
            (let [s (LongHashSet. 2)]
              (.put graph from s)
              s))]
    (.add neighbors to)))

(defn- index-edges!
  "Return the number of distinct edges or nil to retry the ordinary plan.
  Accept simple pair vectors and object arrays in collection sources."
  [rows forward reverse-edges]
  (loop [xs    (seq rows)
         n     0
         edges 0]
    (when (zero? (bit-and n 4095)) (parallel/check!))
    (if xs
      (let [row (first xs)]
        (when (and (or (vector? row) (instance? objects-class row))
                   (= 2 (count row)))
          (let [a (nth row 0)
                b (nth row 1)]
            (when (and (int? a)
                       (int? b))
              (let [new? (add-edge! forward a b)]
                (when (and new? reverse-edges)
                  (add-edge! reverse-edges b a))
                (recur (next xs) (inc n) (if new? (inc edges) edges)))))))
      edges)))

(defn- overlap
  "Probe the larger set once per neighbor of the smaller endpoint."
  ^long [^LongHashSet a ^LongHashSet b]
  (let [swap?              (> (.size a) (.size b))
        iter               (.longIterator (if swap? b a))
        ^LongHashSet other (if swap? a b)]
    (loop [i 0
           n 0]
      (if (.hasNext iter)
        (do
          (when (== 1023 (bit-and i 1023)) (parallel/check!))
          (recur (inc i) (if (.contains other (.next iter)) (inc n) n)))
        n))))

(defn- count-from
  ^long [^LongObjectHashMap forward ^LongHashSet outgoing candidates]
  (let [bs (.longIterator outgoing)]
    (loop [i 0
           n 0]
      (if (.hasNext bs)
        (let [cs (.get forward (.next bs))]
          (when (== 255 (bit-and i 255)) (parallel/check!))
          (recur (inc i) (if cs (+ n (overlap cs candidates)) n)))
        n))))

(defn- triangle-count
  "For each (a,b), count c in out(b) intersected with out(a) or in(a).
  Each assignment counts once, including assignments with repeated IDs."
  ^long [^LongObjectHashMap forward ^LongObjectHashMap closing]
  (let [nodes (.longIterator (.keySet forward))]
    (loop [n 0]
      (if (.hasNext nodes)
        (let [a (.next nodes)]
          (parallel/check!)
          (if-let [candidates (.get closing a)]
            (recur (+ n (count-from forward (.get forward a) candidates)))
            (recur n)))
        n))))

(defn execute [context {:keys [source summary]}]
  (let [forward (LongObjectHashMap.)
        inverse (when (= :cycle (:orientation summary)) (LongObjectHashMap.))
        rows    (get-in context [:sources source])]
    (when-let [edges (index-edges! rows forward inverse)]
      (let [n (triangle-count forward (or inverse forward))]
        (parallel/check!)
        (assoc context :rels [] :late-clauses []
               :fused-aggregation {:input-tuples n :rows (if (pos? n) [[n]] [])}
               :fused-aggregation-plan
               (assoc summary :edge-count edges :triangles n))))))

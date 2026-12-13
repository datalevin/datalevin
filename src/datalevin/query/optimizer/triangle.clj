;;
;; Copyright (c) Huahai Yang. All rights reserved.
;; The use and distribution terms for this software are covered by the
;; Eclipse Public License 2.0 (https://opensource.org/license/epl-2.0)
;; which can be found in the file LICENSE at the root of this distribution.
;; By using this software in any fashion, you are agreeing to be bound by
;; the terms of this license.
;; You must not remove this notice, or any other, from this software.
;;
(ns ^:no-doc datalevin.query.optimizer.triangle
  "Plan vertex filters, overlapping triangles and four-cycle joins."
  (:require
   [datalevin.db :as db]
   [datalevin.query.parallel :as parallel]
   [datalevin.query.shape :as shape])
  (:import
   [org.eclipse.collections.impl.map.mutable.primitive LongObjectHashMap]
   [org.eclipse.collections.impl.set.mutable.primitive LongHashSet]))

(defn overlap
  "Two triangles with exactly one shared edge have five different
  undirected pairs and degree sequence 3,3,2,2. Keep the direction and
  relation of every edge when checking whether we can reuse the first."
  [edges]
  (when (and (= 5 (count edges))
             (every? some? edges))
    (let [pairs  (mapv #(subvec % 0 2) edges)
          degree (frequencies (mapcat identity pairs))]
      (when (and (= [2 2 3 3] (sort (vals degree)))
                 (= 5 (count (set (map set pairs))))
                 (every? #(not= (first %) (second %)) pairs)
                 (every? shape/binding-var? (keys degree)))
        (let [shared (filterv #(= 3 (degree %)) (keys degree))
              [x y]  (remove (set shared) (keys degree))
              side   (fn [v]
                       (filterv (fn [[a b]] (or (= a v) (= b v))) edges))
              spine  (first (filter #(= (set shared) (set (take 2 %))) edges))
              left   (side x)
              right  (side y)]
          {:shared shared
           :left   (into [spine] left)
           :right  (into [spine] right)
           :rename (when (= (set right)
                            (set (map #(replace {x y} %) left)))
                     {x y})})))))

(defn- selector
  "Only consume a standalone constant or an unprojected numeric leaf.
  Duplicated proofs of a vertex collapse under the full assignment basis."
  [database clauses vars]
  (let [[pattern pred] clauses
        [e attr v]     (shape/pattern-form pattern)]
    (when (and (<= (count clauses) 2)
               (= '$ (shape/clause-source pattern '$))
               (shape/entity-var-eav-pattern? (shape/pattern-form pattern))
               (vars e))
      (let [props (get (db/-schema database) attr)]
        (when (and props
                   (not (:db/noindex props))
                   (if pred
                     (and (shape/binding-var? v)
                          (not (vars v))
                          (= :db.type/long (:db/valueType props))
                          (shape/scalar-comparison-predicate? pred)
                          (= #{v} (shape/collect-vars pred))
                          (every? #(or (= v %) (int? %)) (rest (first pred))))
                     (and (some? v)
                          (not (coll? v))
                          (not (symbol? v))
                          (not= :db.type/ref (:db/valueType props)))))
          [e attr])))))

(defn- domain-fits? [database attr choice]
  (let [size (long (db/-count database [nil attr nil]))]
    (and (<= size (first (:input-rows (:summary choice))))
         (<= (* 128 size) (quot (.maxMemory (Runtime/getRuntime)) 8)))))

(defn domain
  "Use a vertex domain where it can skip whole adjacency lists. On a
  single-relation cycle the outer vertex of a hash traversal is arbitrary."
  [database {:keys [attrs access summary residual columns symbols] :as choice}
   output]
  (let [vars (set symbols)]
    (when (and output
               (= vars (set (:symbols output))))
      (when-let [[vertex attr] (selector database residual vars)]
        (let [cols    (zipmap symbols columns)
              pos     (cols vertex)
              rotate? (and (= :hash access)
                           (= :cycle (:orientation summary))
                           (apply = attrs))]
          (when (and (or rotate?
                         (and (= :hash access)
                              (= 0 pos))
                         (and (= :postings access)
                              (= 1 pos)))
                     (domain-fits? database attr choice))
            (let [order (:symbols output)]
              (-> choice
                  (dissoc :residual)
                  (assoc :selector residual :symbols order
                         :columns (mapv #(mod (- (cols %) (if rotate? pos 0)) 3)
                                        order))
                  (update :summary dissoc :residual-clauses)
                  (update :summary assoc :domain-variable vertex
                          :operator (:operator output)
                          :domain-clauses (vec residual))))))))))

(defn four-cycle
  "Split a simple four-cycle into two paths from a to c. Each step records
  its relation and whether to traverse that relation in reverse."
  [symbols edges]
  (when (and (= 4 (count edges))
             (every? some? edges))
    (let [pairs  (mapv #(subvec % 0 2) edges)
          vars   (set symbols)
          degree (frequencies (mapcat identity pairs))]
      (when (and (= 4 (count vars) (count (set (map set pairs))))
                 (every? shape/binding-var? vars)
                 (= degree (zipmap vars (repeat 2)))
                 (every? #(not= (first %) (second %)) pairs))
        (let [steps (into {} (mapcat (fn [[x y label]]
                                       [[[x y] [label false]]
                                        [[y x] [label true]]])
                                     edges))]
          (for [a symbols
                :let [[x y] (filter #(steps [a %]) symbols)
                      c     (first (disj vars a x y))]
                [b d] [[x y] [y x]]]
            {:columns (mapv {a 0 b 1 c 2 d 3} symbols)
             :paths   (mapv steps [[a b] [b c] [a d] [d c]])}))))))

(defn- alternate-columns
  "An alternating self-join can swap the indexes if the other split
  also satisfies all filters on the first path."
  [layouts [[label reverse? :as step] next-step ad dc]]
  (when (and (= step ad)
             (= next-step dc [label (not reverse?)]))
    (some (fn [{:keys [paths columns]}]
            (when (= next-step (first paths)) columns))
          layouts)))

(defn- choose-paths
  "Prefer the smallest driving relation, then fewer adjacency indexes.
  Budget for distinct directions and one vertex's two-hop groups."
  [layouts sizes]
  (let [rank (fn [{:keys [paths]}]
               [(sizes (ffirst paths)) (count (distinct paths))])
        best (first (sort-by rank layouts))
        rows (mapv (comp sizes first) (:paths best))
        n    (long (apply min rows))
        cost (reduce + (map (comp sizes first) (distinct (:paths best))))]
    (when (and (<= 256 n)
               (<= (apply max rows) (* 8 n))
               (<= (* 256 cost) (quot (.maxMemory (Runtime/getRuntime)) 8)))
      (assoc best
             :alternate-columns (alternate-columns layouts (:paths best))
             :summary {:cycle-length 4 :access :hash :input-rows rows}))))

(defn cycle-choice
  "Bind every comparison on the first path, or start both paths at a
  vertex restricted by an independent indexed attribute."
  [layouts sizes symbols checks database]
  (cond
    (empty? checks)
    (choose-paths layouts sizes)

    (every? shape/scalar-comparison-predicate? checks)
    (let [vars   (shape/collect-vars checks)
          ready? (fn [{:keys [columns]}]
                   (let [cols (zipmap symbols columns)]
                     (every? #(contains? #{0 1 2} (cols %)) vars)))]
      (when (every? #(seq (shape/collect-vars %)) checks)
        (when-let [options (seq (filter ready? layouts))]
          (some-> (choose-paths options sizes)
                  (assoc-in [:summary :path-filters] checks)))))

    database
    (when-let [[vertex attr] (selector database checks (set symbols))]
      (let [i      (.indexOf ^java.util.List symbols vertex)
            starts (filter #(zero? (nth (:columns %) i)) layouts)
            choice (choose-paths starts sizes)]
        (when (and choice
                   (domain-fits? database attr choice))
          (-> choice
              (assoc :selector checks)
              (update :summary assoc :domain-variable vertex
                      :domain-clauses checks)))))))

(defn- two-hop-count
  "In an alternating self-join, a middle vertex with degree k connects
  k squared ordered pairs, including pairs with equal endpoints."
  ^long [^LongObjectHashMap graph]
  (let [it (.iterator (.values graph))]
    (loop [i 0
           n 0]
      (if (.hasNext it)
        (let [k (long (.size ^LongHashSet (.next it)))]
          (when (zero? (bit-and i 1023)) (parallel/check!))
          (recur (inc i) (+ n (* k k))))
        n))))

(defn orient-cycle
  "After indexing an alternating self-join, either split uses the same
  two indexes. Rotate the columns with the paths if the other split wins."
  [{:keys [alternate-columns columns summary]} [ab bc :as graphs]]
  (if alternate-columns
    (let [current (two-hop-count bc)
          other   (two-hop-count ab)
          report  (assoc summary :path-counts [current other]
                         :rotated? (< other current))]
      (if (< other current)
        [[bc ab bc ab] alternate-columns report]
        [graphs columns report]))
    [graphs columns summary]))

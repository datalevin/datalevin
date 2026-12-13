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
  "Recognize shared triangle edges and independent vertex restrictions."
  (:require
   [datalevin.db :as db]
   [datalevin.query.shape :as shape]))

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
  Duplicated proofs of a vertex collapse under the full triangle basis."
  [database clauses vars]
  (let [[pattern pred] clauses
        [e attr v]     (shape/pattern-form pattern)]
    (when (and (<= (count clauses) 2)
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
                     (and (not (symbol? v))
                          (not= :db.type/ref (:db/valueType props)))))
          [e attr])))))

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
                           (apply = attrs))
              size    (long (db/-count database [nil attr nil]))]
          (when (and (or rotate?
                         (and (= :hash access)
                              (= 0 pos))
                         (and (= :postings access)
                              (= 1 pos)))
                     (<= size (first (:input-rows summary)))
                     (<= (* 128 size)
                         (quot (.maxMemory (Runtime/getRuntime)) 8)))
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
          (mapv (fn [a]
                  (let [[b d] (filter #(steps [a %]) symbols)
                        c     (first (disj vars a b d))]
                    {:columns (mapv {a 0 b 1 c 2 d 3} symbols)
                     :paths   (mapv steps [[a b] [b c] [a d] [d c]])}))
                symbols))))))

(defn choose-paths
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
      (assoc best :summary {:cycle-length 4 :access :hash :input-rows rows}))))

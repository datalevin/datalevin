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
  "Plan vertex filters, overlapping triangles and short cycle joins."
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

(defn cycle-layouts
  "A simple graph on four or five vertices of degree two is one cycle.
  Walk two edges in both directions from each possible start vertex.
  In a five-cycle the remaining edge connects the two endpoints."
  [symbols edges]
  (let [n (count symbols)]
    (when (and (#{4 5} n)
               (= n (count edges))
               (every? some? edges))
      (let [pairs  (mapv #(subvec % 0 2) edges)
            vars   (set symbols)
            degree (frequencies (mapcat identity pairs))]
        (when (and (= n (count vars) (count (set (map set pairs))))
                   (every? shape/binding-var? vars)
                   (= degree (zipmap vars (repeat 2)))
                   (every? #(not= (first %) (second %)) pairs))
          (let [steps (into {} (mapcat (fn [[x y label]]
                                         [[[x y] [label false]]
                                          [[y x] [label true]]])
                                       edges))
                adj   (fn [a] (filter #(steps [a %]) symbols))]
            (for [a symbols
                  :let [[x y] (adj a)]
                  [b d] [[x y] [y x]]
                  :let [c (first (remove #{a} (adj b)))
                        e (first (remove #{a} (adj d)))]]
              {:columns (mapv (zipmap (take n [a b c d e]) (range n)) symbols)
               :paths   (mapv steps (cond-> [[a b] [b c] [a d] [d e]]
                                      (= n 5) (conj [e c])))})))))))

(defn- reverse-step [[label backwards?]]
  [label (not backwards?)])

(defn projected-layouts
  "A projected four-cycle can keep the opposite endpoints or one
  complete two-hop path. The second path is only an existence check."
  [symbols edges]
  (when (and (= 4 (count edges))
             (every? some? edges)
             (= (count symbols) (count (set symbols))))
    (let [vars (vec (distinct (mapcat #(subvec % 0 2) edges)))
          live (if (= 2 (count symbols)) #{0 2} #{0 1 2})]
      (seq
        (for [{:keys [columns] :as layout} (cycle-layouts vars edges)
              :let [cols (mapv (zipmap vars columns) symbols)]
              :when (= live (set cols))]
          (assoc layout :columns cols))))))

(defn- alternate-split
  "Swap endpoints and middle vertices. Only consider legal layouts."
  [layouts [ab bc ad dc extra]]
  (when-not extra
    (cond
      (and (= ab ad)
           (= bc dc)
           (not= ab bc))
      (let [ba (reverse-step ab)
            cb (reverse-step bc)]
        (some (fn [{:keys [paths] :as layout}]
                (when (or (= paths [ba ab bc cb])
                          (= paths [bc cb ba ab]))
                  layout))
              layouts))

      (= 4 (count (set (map first [ab bc ad dc]))))
      (let [starts #{(reverse-step ab) (reverse-step ad) bc dc}]
        (first (filter #(starts (first (:paths %))) layouts))))))

(defn- fits? [sizes paths]
  (let [cost (reduce + (map (comp sizes first) (distinct paths)))]
    (<= (* 256 cost) (quot (.maxMemory (Runtime/getRuntime)) 8))))

(defn- choose-paths
  "Prefer the smallest driving relation, then fewer adjacency indexes.
  Include any extra directions needed for a second split in the budget."
  [layouts sizes]
  (let [rank  (fn [{:keys [paths]}]
                [(sizes (ffirst paths)) (count (distinct paths))])
        best  (first (sort-by rank layouts))
        paths (:paths best)
        rows  (mapv (comp sizes first) paths)
        n     (long (apply min rows))]
    (when (and (<= 256 n)
               (<= (apply max rows) (* 8 n))
               (fits? sizes paths))
      (let [other (alternate-split layouts paths)]
        (cond-> (assoc best :summary {:cycle-length (count paths)
                                      :access :hash :input-rows rows})
          (and other
               (fits? sizes (into paths (:paths other))))
          (assoc :alternate other))))))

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

(defn- path-count
  "Sum second-hop degrees once per incoming edge, without expanding paths."
  ^long [^LongObjectHashMap ab ^LongObjectHashMap bc ^LongObjectHashMap ad]
  (let [it (.longIterator (.keySet ab))]
    (loop [n 0]
      (if (.hasNext it)
        (let [a (.next it)]
          (parallel/check!)
          (if (or (identical? ab ad) (.containsKey ad a))
            (let [bs (.longIterator ^LongHashSet (.get ab a))
                  m  (loop [sum n
                            i   0]
                       (if (.hasNext bs)
                         (let [^LongHashSet cs (.get bc (.next bs))]
                           (when (== 1023 (bit-and i 1023)) (parallel/check!))
                           (recur (if cs (+ sum (.size cs)) sum) (inc i)))
                         sum))]
              (recur (long m)))
            (recur n)))
        n))))

(defn- exceeds-degree? [^LongObjectHashMap graph ^long limit]
  (let [it (.iterator (.values graph))]
    (loop [i 0]
      (when (.hasNext it)
        (when (zero? (bit-and i 1023)) (parallel/check!))
        (or (> (.size ^LongHashSet (.next it)) limit)
            (recur (inc i)))))))

(defn- price-repeated
  "Only invert a second relation when expansion can pay for the extra
  indexes. A repeated count visits the original path once and can use
  the size of the second list directly for a functional first step."
  [[ab bc] indexes {:keys [input-rows operator path-filters]} invert]
  (let [cb     (reverse-step bc)
        x      (indexes ab)
        y      (indexes bc)
        once?  (and (= operator :cycle-count)
                    (nil? path-filters))
        copies (if once? 1 2)
        n      (long (first input-rows))
        m      (long (second input-rows))
        budget (* 8 (+ n m))]
    (if (= ab cb)
      [(two-hop-count y) (two-hop-count x) indexes]
      (when (and (or (not once?) (< (.size ^LongObjectHashMap x) n))
                 (< (.size ^LongObjectHashMap y) m)
                 (exceeds-degree? y (quot budget (* copies n))))
        (let [current (* copies (path-count x y x))]
          (when (> current budget)
            (let [back  (invert y)
                  other (+ (two-hop-count x) (two-hop-count back))]
              [current other
               (if (< other current)
                 (assoc indexes cb back (reverse-step ab) (invert x))
                 indexes)])))))))

(defn- split-work
  "Both paths start at a key shared by the two driving indexes."
  ^long [[ab bc ad dc]]
  (+ (path-count ab bc ad) (path-count ad dc ab)))

(defn- price-independent
  "Compare independent edges only when large second hops can repay
  inverting two indexes. Account for skipped starts on both splits."
  [paths alternate indexes rows invert]
  (let [[n m k l] rows
        budget    (* 8 (reduce + rows))
        limit     (quot budget (+ n k))
        [_ bc _ dc :as graphs] (mapv indexes paths)]
    (when (or (and (< (.size ^LongObjectHashMap bc) m)
                   (exceeds-degree? bc limit))
              (and (< (.size ^LongObjectHashMap dc) l)
                   (exceeds-degree? dc limit)))
      (let [current (split-work graphs)]
        (when (> current budget)
          (let [add-step (fn [idx step]
                           (if (idx step)
                             idx
                             (let [graph (idx (reverse-step step))]
                               (assoc idx step (invert graph)))))
                expanded (reduce add-step indexes alternate)
                other    (split-work (mapv expanded alternate))]
            [current other expanded]))))))

(defn orient-cycle
  "Choose the cheaper legal split. Report per-side counts for self-joins."
  [{:keys [paths alternate columns summary]} indexes invert]
  (if-let [[current other graphs]
           (when alternate
             (if (= (first paths) (nth paths 2))
               (price-repeated paths indexes summary invert)
               (price-independent paths (:paths alternate) indexes
                                  (:input-rows summary) invert)))]
    (let [rotate? (< (long other) (long current))
          choice  (when rotate? alternate)
          key     (if (= (first paths) (reverse-step (second paths)))
                    :path-counts :split-costs)]
      [(mapv graphs (:paths choice paths))
       (:columns choice columns)
       (assoc summary :rotated? rotate? key [current other])])
    [(mapv indexes paths) columns summary]))

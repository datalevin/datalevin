;;
;; Copyright (c) Huahai Yang. All rights reserved.
;; The use and distribution terms for this software are covered by the
;; Eclipse Public License 2.0 (https://opensource.org/license/epl-2.0)
;; which can be found in the file LICENSE at the root of this distribution.
;; By using this software in any fashion, you are agreeing to be bound by
;; the terms of this license.
;; You must not remove this notice, or any other, from this software.
;;
(ns ^:no-doc datalevin.query.optimizer.cyclic
  "Generate root candidates for triangles, cyclic cores with residual
  clauses and generic intersections over relations or native indexes."
  (:require
   [datalevin.parser :as dp]
   [datalevin.query.execute.triangle-index :as index]
   [datalevin.query.optimizer.generic-join :as generic]
   [datalevin.query.optimizer.triangle :as planner]
   [datalevin.query.shape :as shape])
  (:import
   [datalevin.parser FindRel Variable]
   [org.eclipse.collections.impl.list.mutable FastList]))

(defn- indexed-triangle [database attrs cycle? columns]
  (index/reference-plan
    database attrs
    (fn [props sizes]
      ;; Rotate a directed cycle to start with the smallest relation.
      ;; At equal sizes prefer a single-valued driver to avoid repeat seeks.
      (let [rank   (fn [i]
                     (let [attr (attrs i)]
                       [(sizes attr)
                        (= :db.cardinality/many (:db/cardinality (props attr)))
                        attr]))
            offset (if cycle? (long (first (sort-by rank (range 3)))) 0)
            attrs  (mapv #(attrs (mod (+ (long %) offset) 3)) (range 3))]
        (when-let [access (planner/choose-access props sizes attrs cycle?
                                                 index/*access*)]
          {:attrs   attrs
           :columns (mapv #(mod (- (long %) offset) 3) columns)
           :access  access
           :summary {:attributes attrs :access access
                     :input-rows (mapv sizes attrs)}})))))

(defn- output
  "Read the distinct projection or count basis, optionally fixing its width."
  [{:keys [qfind qwith]} width]
  (let [elements (dp/find-elements qfind)
        agg      (first elements)
        arg      (first (:args agg))]
    (cond
      (and (= 1 (count elements))
           (or (nil? width) (= width (inc (count qwith))))
           (dp/aggregate? agg)
           (= 'count (get-in agg [:fn :symbol]))
           (= 1 (count (:args agg)))
           (instance? Variable arg))
      {:operator :triangle-count
       :symbols  (into [(:symbol arg)] (map :symbol) qwith)}

      (and (instance? FindRel qfind)
           (empty? qwith)
           (or (nil? width) (= width (count elements)))
           (every? #(instance? Variable %) elements))
      {:operator :triangle-join :symbols (mapv :symbol elements)})))

(defn- layout
  "Normalize to a->b, b->c and either c->a or a->c. Keep the relation
  used by each edge, independently of clause and projection order."
  [symbols edges]
  (let [vars  (set symbols)
        pairs (mapv #(subvec % 0 2) edges)]
    (when (and (= 3 (count vars))
               (every? shape/binding-var? vars)
               (every? #(and (not= (first %) (second %))
                             (every? vars %))
                       pairs)
               (= 3 (count (set (map set pairs)))))
      (let [starts (set (map first pairs))
            cycle? (= 3 (count starts))
            a      (if cycle?
                     (ffirst pairs)
                     (first (remove (set (map second pairs)) starts)))
            b      (some (fn [[x y]]
                           (when (and (= a x)
                                      (starts y))
                             y))
                         pairs)
            c      (first (disj vars a b))
            labels (zipmap pairs (map peek edges))]
        {:orientation (if cycle? :cycle :transitive)
         :columns     (mapv {a 0 b 1 c 2} symbols)
         :relations   (mapv labels [[a b] [b c] (if cycle? [c a] [a c])])}))))

(defn- relation-sizes [sources relations]
  (let [labels (distinct relations)
        rows   (map sources labels)]
    (when (every? #(or (and (coll? %)
                            (counted? %))
                       (instance? FastList %))
                  rows)
      (zipmap labels (map count rows)))))

(defn- large-inputs? [sizes]
  (<= planner/min-driver-rows (long (apply min (vals sizes)))))

(defn- relation-plan
  [sources relations cycle? columns]
  (when-let [sizes (relation-sizes sources relations)]
    (when (and (large-inputs? sizes)
               (planner/hash-fits? sizes relations cycle?))
      {:relations relations
       :columns   columns
       :summary   {:input-rows (reduce + (vals sizes))}})))

(defn- db-edge [clause]
  (let [[e attr v :as form] (shape/pattern-form clause)]
    (when (and (= '$ (shape/clause-source clause '$))
               (= 3 (count form))
               (keyword? attr))
      [e v attr])))

(defn- relation-edge [clause]
  (let [form (shape/pattern-form clause)]
    (when (= 2 (count form))
      (conj form (shape/clause-source clause '$)))))

(defn- choose
  [sources db? {:keys [operator symbols]} edges]
  (when (every? some? edges)
    (when-let [{:keys [orientation columns relations]} (layout symbols edges)]
      (let [cycle? (= :cycle orientation)
            choice (if db?
                     (indexed-triangle (sources '$) relations cycle? columns)
                     (relation-plan sources relations cycle? columns))]
        (when choice
          (-> choice
              (assoc :symbols symbols)
              (update :summary assoc :operator operator
                      :orientation orientation)))))))

(defn- peel
  "Remove leaf edges until three remain. Replaying the removals backwards
  gives a connected binary join order if the remainder is a triangle."
  [patterns]
  (loop [edges patterns
         tail  ()]
    (when (<= 3 (count edges))
      (if (= 3 (count edges))
        [edges tail]
        (let [degree (frequencies (mapcat shape/collect-vars edges))
              leaf   (some (fn [edge]
                             (let [vars (shape/collect-vars edge)]
                               (when (and (= 2 (count vars))
                                          (some #(= 1 (degree %)) vars)
                                          (some #(< 1 (long (degree %))) vars))
                                 edge)))
                           edges)]
          (when leaf
            (recur (filterv #(not= % leaf) edges) (cons leaf tail))))))))

(defn- residual-order
  "Apply each comparison and constant check as soon as its inputs exist."
  [vars tail checks]
  (loop [bound   vars
         pending checks
         edges   tail
         result  []]
    (let [ready? #(every? bound (shape/collect-vars %))
          ready  (filter ready? pending)
          later  (remove ready? pending)
          result (into result ready)]
      (if-let [edge (first edges)]
        (recur (into bound (shape/collect-vars edge)) later
               (next edges) (conj result edge))
        (when (empty? later) result)))))

(defn- check-clause?
  [db? clause]
  (or (and (shape/scalar-comparison-predicate? clause)
           (seq (shape/collect-vars clause)))
      (and db?
           (= '$ (shape/clause-source clause '$))
           (shape/entity-var-eav-pattern? (shape/pattern-form clause))
           (some? (peek clause))
           (not (coll? (peek clause)))
           (not (symbol? (peek clause))))))

(defn- subgraph
  "Restrict the extra clauses to a forest rooted on a triangle, constants
  on bound entities, and simple comparisons. Each clause is consumed once."
  [sources db? where]
  (let [edge     (if db? db-edge relation-edge)
        pattern? #(when-let [[a b] (edge %)]
                    (and (shape/binding-var? a)
                         (shape/binding-var? b)
                         (not= a b)))
        patterns (filterv pattern? where)
        checks   (remove pattern? where)]
    (when (and (<= 3 (count patterns))
               (every? #(check-clause? db? %) checks))
      (when-let [[core tail] (peel patterns)]
        (let [vars (shape/collect-vars core)
              out  {:operator :triangle-join :symbols (vec vars)}]
          (when-let [more (seq (residual-order vars tail checks))]
            (when-let [choice (choose sources db? out (mapv edge core))]
              (-> choice
                  (assoc :residual more)
                  (assoc-in [:summary :residual-clauses] (vec more))))))))))

(defn- fragment
  [{:keys [parsed-q sources] :as context} db? where]
  (when-let [choice (subgraph sources db? where)]
    (or (when (and db?
                   (::push-domains? context))
          (planner/domain (sources '$) choice (output parsed-q 3)))
        choice)))

(defn- fits-driver?
  "Compare a positive driver size with eight times the binary estimate."
  [size rows]
  (< (quot (dec (long rows)) 8) (long size)))

(defn- candidate
  [{:keys [parsed-q sources plan] :as context} db? where]
  (when (every? vector? where)
    (if (= 3 (count where))
      (when-let [out (output parsed-q 3)]
        (choose sources db? out (mapv (if db? db-edge relation-edge) where)))
      (if db?
        ;; Skip even the schema reads if the smallest admissible driver
        ;; would exceed eight times the estimated first binary stage.
        (when-let [size (get-in plan ['$ 0 0 :size])]
          (when (fits-driver? size planner/min-driver-rows)
            (when-let [choice (fragment context true where)]
              (when (fits-driver? size (first (:input-rows (:summary choice))))
                choice))))
        (fragment context false where)))))

(defn- generic-inputs
  [{:keys [sources]} db? labels pattern]
  (if db?
    (when (not= :postings index/*access*)
      (index/reference-plan
        (sources '$) labels
        (fn [props sizes]
          (when (large-inputs? sizes)
            (generic/indexed-choice pattern props sizes)))))
    (when-let [sizes (relation-sizes sources labels)]
      (when (large-inputs? sizes)
        (generic/choice pattern sizes)))))

(defn- constrained-plan
  [context db? {:keys [symbols incidence sizes pair? checks] :as choice}]
  (let [database (get-in context [:sources '$])
        live     (set symbols)]
    (cond
      (empty? checks) choice
      pair? nil

      (and (every? shape/scalar-comparison-predicate? checks)
           (every? #(seq (shape/collect-vars %)) checks)
           (every? live (shape/collect-vars checks)))
      (assoc-in choice [:summary :path-filters] checks)

      (and db?
           (::push-domains? context)
           (= live (set (keys incidence))))
      (when-let [[v attr] (planner/selector database checks live)]
        (when (planner/domain-fits? database attr (apply min (vals sizes)))
          (-> choice
              (assoc :selector checks :seed v)
              (update :summary assoc :domain-variable v
                      :domain-clauses checks)))))))

(defn- generic-plan
  [{:keys [parsed-q] :as context} db? where]
  (when (and (not= :off generic/*strategy*)
             (every? vector? where))
    (when-let [{:keys [symbols operator]} (output parsed-q nil)]
      ;; A leaf can only participate as an independent vertex selector.
      ;; Keep its clause intact for the same checks as constant selectors.
      (let [links  (mapv (if db? db-edge relation-edge) where)
            degree (frequencies (mapcat #(take 2 %) links))
            core?  (fn [[a b]]
                     (and (shape/binding-var? a)
                          (shape/binding-var? b)
                          (< 1 (long (degree a)))
                          (< 1 (long (degree b)))))
            edges  (filterv core? links)
            kind   (if (= :triangle-join operator)
                     :generic-join :generic-count)]
        (when (or (<= 4 (count edges))
                  (= :force generic/*strategy*))
          (when-let [pattern (generic/pattern symbols edges)]
            (let [labels  (distinct (map peek edges))
                  checks  (keep-indexed #(when-not (core? %2) (nth where %1))
                                        links)
                  pattern (-> pattern
                              (assoc :checks (vec checks))
                              (assoc-in [:summary :operator] kind))]
              (when-let [choice (generic-inputs context db? labels pattern)]
                (constrained-plan context db? choice)))))))))

(defn- eligible?
  [{:keys [rels rules access-plans aggregate-enrichment post-top-k-enrichment]}]
  (and (empty? rels)
       (empty? rules)
       (empty? access-plans)
       (not aggregate-enrichment)
       (not post-top-k-enrichment)))

(defn indexed-plan
  "Check reference graphs before enumerating binary join orders."
  [{:keys [parsed-q sources plan] :as context}]
  (let [where (:qorig-where parsed-q)]
    (when (and (or (<= 4 (count where))
                   (= :force generic/*strategy*))
               (= 1 (count sources))
               (= 1 (count (:qin parsed-q)))
               (or (empty? plan)
                   (:datalevin.query-optimizer/selective-preplanned? context))
               (eligible? context))
      (when-let [choice (generic-plan context true where)]
        (assoc choice :early? true)))))

(defn plan
  "Try generic intersection or a triangle with a residual join tree."
  [{:keys [parsed-q sources late-clauses plan] :as context}]
  (let [where (:qorig-where parsed-q)]
    (when (and (<= 3 (count where))
               (eligible? context))
      (cond
        (and (empty? plan)
             (= (count where) (count late-clauses)))
        (or (generic-plan context false late-clauses)
            (when (<= (count where) 6)
              (candidate context false late-clauses)))

        (and (<= (count where) 6)
             (= 1 (count sources))
             (= 1 (count (:qin parsed-q)))
             (or (> (count where) 3)
                 (empty? late-clauses)))
        (candidate context true where)))))

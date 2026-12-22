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
  "Intersect triangle edges and join paths in cyclic queries."
  (:require
   [datalevin.parser :as dp]
   [datalevin.query.execute.result :as result]
   [datalevin.query.execute.triangle-index :as index]
   [datalevin.query.optimizer.generic-join :as generic]
   [datalevin.query.optimizer.triangle :as planner]
   [datalevin.query.parallel :as parallel]
   [datalevin.query.resolve :as resolve]
   [datalevin.query.shape :as shape]
   [datalevin.relation :as r]
   [datalevin.spill :as sp]
   [datalevin.util :as u])
  (:import
   [clojure.lang IPersistentCollection]
   [datalevin.parser FindRel Variable]
   [datalevin.utl GenericJoin GenericJoin$Probe]
   [java.util List]
   [java.util.function Consumer Predicate]
   [org.eclipse.collections.impl.list.mutable FastList]
   [org.eclipse.collections.impl.map.mutable.primitive LongObjectHashMap]
   [org.eclipse.collections.impl.set.mutable.primitive LongHashSet]))

(def ^:dynamic *enabled?* true)

(def ^:dynamic *push-domains?* true)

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
                     (index/plan (sources '$) relations cycle? columns)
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
  [{:keys [parsed-q sources]} db? where]
  (when-let [choice (subgraph sources db? where)]
    (or (when (and db?
                   *push-domains?*)
          (planner/domain (sources '$) choice (output parsed-q 3)))
        choice)))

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
          (let [budget (* 8 (long size))]
            (when (<= planner/min-driver-rows budget)
              (when-let [choice (fragment context true where)]
                (when (<= (long (first (:input-rows (:summary choice))))
                          budget)
                  choice)))))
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
           *push-domains?*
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
  (and *enabled?*
       (empty? rels)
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
              (let [new? (if forward
                           (add-edge! forward a b)
                           (add-edge! reverse-edges b a))]
                (when (and new?
                           forward
                           reverse-edges)
                  (add-edge! reverse-edges b a))
                (recur (next xs) (inc n) (if new? (inc edges) edges)))))))
      edges)))

(defn- collector
  [^IPersistentCollection rows [i j k]]
  (fn [a b c]
    (let [values [a b c]]
      (.cons rows (object-array [(values i) (values j) (values k)])))))

(defn- build-graphs
  "Scan each relation once, building only the requested directions."
  [context {:keys [lmdb aids sizes]} steps]
  ;; Limit initial allocation when many edges may share one key.
  (let [graphs (into {} (for [[label :as step] (distinct steps)
                              :let [n (min 16384 (long (get sizes label 0)))]]
                          [step (LongObjectHashMap. (int n))]))]
    (loop [remaining (distinct (map first steps))
           edges     0]
      (if-let [label (first remaining)]
        (let [graph   (graphs [label false])
              inverse (graphs [label true])
              n       (if lmdb
                        (index/visit-edges
                          lmdb (aids label)
                          (fn [a b]
                            (when graph (add-edge! graph a b))
                            (when inverse (add-edge! inverse b a))))
                        (index-edges! (get-in context [:sources label])
                                      graph inverse))]
          (when n
            (recur (next remaining) (+ edges (long n)))))
        [edges graphs]))))

(defn- hash-join
  [context {:keys [attrs relations domain] :as plan} cycle? emit]
  (let [[ab bc ac] (or attrs relations)
        steps      [[ab false] [bc false] [ac cycle?]]]
    (when-let [[edges graphs] (build-graphs context plan steps)]
      (let [[driver forward closing] (mapv graphs steps)
            levels [[(GenericJoin$Probe. -1 driver)
                     (GenericJoin$Probe. -1 closing)]
                    [(GenericJoin$Probe. 0 driver)]
                    [(GenericJoin$Probe. 1 forward)
                     (GenericJoin$Probe. 0 closing)]]
            sink   (when emit
                     (reify Consumer
                       (accept [_ row]
                         (let [^longs xs row]
                           (emit (aget xs 0) (aget xs 1) (aget xs 2))))))]
        [edges (GenericJoin/execute levels 3 sink domain -1 nil
                                    parallel/check!)]))))

(defn- finish
  "Publish the complete tuple set or the count of distinct assignments."
  [context report symbols rows n]
  (let [done (assoc context :rels [] :late-clauses [])]
    (if rows
      ;; Both traversals emit exactly one tuple per visible assignment.
      (assoc done :result-set (result/indexed-unique-result-set rows)
             :terminal-collected-symbols symbols
             :triangle-join-plan report)
      (assoc done :fused-aggregation-plan report
             :fused-aggregation
             {:input-tuples n :rows (if (pos? (long n)) [[n]] [])}))))

(defn- comparisons [context rel checks]
  (let [compile-pred (fn [[[f & args]]]
                       (resolve/-call-fn context rel f args))]
    (apply every-pred (map compile-pred checks))))

(def ^:dynamic *compile-paths?* true)

(def ^:private compile-path
  (delay (requiring-resolve 'datalevin.query.compare-jvm/path-predicate)))

(defn- path-test [context order checks]
  (when (seq checks)
    (let [cols  (zipmap order (range))
          vars  (shape/collect-vars checks)
          depth (long (apply max (map cols vars)))
          pred  (when (and *compile-paths?*
                           (not (u/graal?))
                           (nil? (:prepare-call context))
                           (or (resolve/server-safe-resolver?)
                               (not-any? resolve/resolve-sym vars)))
                  (@compile-path cols checks))]
      [depth
       (or pred
           (let [accept (comparisons context (r/relation! cols []) checks)
                 row    (object-array (inc depth))]
             (reify Predicate
               (test [_ values]
                 (dotimes [i (alength row)]
                   (aset row i (Long/valueOf (aget ^longs values i))))
                 (boolean (accept row))))))])))

(defn- execute-generic
  [context {:keys [directions symbols summary domain pair?] :as choice}]
  (when-let [[edges indexes] (build-graphs context choice directions)]
    (let [{:keys [levels columns order paths]}
          (generic/prepare choice indexes)
          rows  (when (= :generic-join (:operator summary))
                  (sp/new-spillable-vector))
          [depth pred] (path-test context order (:path-filters summary))
          n     (if paths
                  (GenericJoin/joinPaths (first paths) (second paths)
                                         (boolean pair?) rows parallel/check!)
                  (GenericJoin/execute
                    levels (count symbols)
                    (when rows (GenericJoin/project columns rows))
                    domain (or depth -1) pred parallel/check!))
          info  (cond-> (assoc summary :edge-count edges :variable-order order
                               :assignments n
                               :adjacency-count (count indexes))
                  paths (assoc :path-lengths (mapv count paths)))]
      (finish context info symbols rows n))))

(defn- subgraph-collector
  "Compile comparisons with the ordinary resolver. Only matching triples
  need storage. The scratch tuple is private to this traversal."
  [context rel checks]
  (let [append (sp/spill-vector-appender (:tuples rel))]
    (if (seq checks)
      (let [accept? (comparisons context rel checks)
            row     (object-array 3)]
        (fn [a b c]
          (aset row 0 a)
          (aset row 1 b)
          (aset row 2 c)
          (when (accept? row) (append (aclone row)))))
      (fn [a b c] (append (object-array [a b c]))))))

(defn- execute-subgraph
  "Pass distinct triangle bindings to the ordinary binary join and filter
  operators. Run the entire fragment on the same reader."
  [context {:keys [symbols columns residual summary]} visit]
  (let [[checks more] (split-with shape/scalar-comparison-predicate? residual)
        rows          (sp/new-spillable-vector)
        rel           (r/relation! (zipmap symbols columns) rows)
        emit          (subgraph-collector context rel checks)]
    (when-let [[edges n] (visit emit)]
      (let [report (assoc summary :edge-count edges :triangles n
                          :retained-tuples (count rows))
            start  (assoc context :rels [rel] :late-clauses []
                          :triangle-join-plan report)]
        (reduce resolve/resolve-clause start more)))))

(defn- execute-terminal
  [context {:keys [summary symbols columns]} visit]
  (let [out  (when (= :triangle-join (:operator summary))
               (sp/new-spillable-vector))
        emit (when out (collector out columns))]
    (when-let [[edges n] (visit emit)]
      (let [report (assoc summary :edge-count edges :triangles n)]
        (finish context report symbols out n)))))

(defn- visitor [context {:keys [summary access] :as choice}]
  (let [cycle? (= :cycle (:orientation summary))]
    (if (= access :postings)
      #(index/execute choice cycle? %)
      #(hash-join context choice cycle? %))))

(defn- vertex-domain
  "Resolve an independent selector once, on the same reader."
  [context {:keys [selector summary]}]
  (let [selected (reduce resolve/resolve-clause context selector)
        rel      (first (:rels selected))
        ^List xs (:tuples rel)
        ids      (LongHashSet.)]
    (when (seq xs)
      (let [col (int (get (:attrs rel) (:domain-variable summary)))]
        (dotimes [i (.size xs)]
          (when (zero? (bit-and i 1023)) (parallel/check!))
          (.add ids (long (aget ^objects (.get xs i) col))))))
    ids))

(defn- execute-at [context {:keys [residual selector] :as plan}]
  (let [choice (if selector
                 (let [ids (vertex-domain context plan)]
                   (-> plan
                       (assoc :domain ids)
                       (assoc-in [:summary :domain-size]
                                 (.size ^LongHashSet ids))))
                 plan)]
    (cond
      (:incidence choice) (execute-generic context choice)
      residual (execute-subgraph context choice (visitor context choice))
      :else (execute-terminal context choice (visitor context choice)))))

(defn execute [context {:keys [lmdb] :as choice}]
  (parallel/check!)
  (let [run    #(execute-at context choice)
        result (if lmdb (index/on-snapshot choice run) (run))]
    (parallel/check!)
    result))

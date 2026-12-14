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
   [datalevin.join :as join]
   [datalevin.parser :as dp]
   [datalevin.query.execute.cycle :as cycle]
   [datalevin.query.execute.triangle-index :as index]
   [datalevin.query.optimizer.triangle :as planner]
   [datalevin.query.parallel :as parallel]
   [datalevin.query.resolve :as resolve]
   [datalevin.query.shape :as shape]
   [datalevin.relation :as r]
   [datalevin.spill :as sp])
  (:import
   [clojure.lang IPersistentCollection]
   [datalevin.parser FindRel Variable]
   [java.util Collection List]
   [org.eclipse.collections.impl.list.mutable FastList]
   [org.eclipse.collections.impl.map.mutable.primitive LongObjectHashMap]
   [org.eclipse.collections.impl.set.mutable.primitive LongHashSet]))

(def ^:dynamic *enabled?* true)

(def ^:dynamic *push-domains?* true)

(defn- output
  "Require the complete assignment as projection or aggregate identity."
  [{:keys [qfind qwith]} width]
  (let [elements (dp/find-elements qfind)
        agg      (first elements)
        arg      (first (:args agg))]
    (cond
      (and (= 1 (count elements))
           (= width (inc (count qwith)))
           (dp/aggregate? agg)
           (= 'count (get-in agg [:fn :symbol]))
           (= 1 (count (:args agg)))
           (instance? Variable arg))
      {:operator :triangle-count
       :symbols  (into [(:symbol arg)] (map :symbol) qwith)}

      (and (instance? FindRel qfind)
           (empty? qwith)
           (= width (count elements))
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

(defn- relation-plan
  [sources relations cycle? columns]
  (when-let [sizes (relation-sizes sources relations)]
    (when (and (<= index/min-driver-rows (apply min (vals sizes)))
               (index/hash-fits? sizes relations cycle?))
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
                                          (some #(< 1 (degree %)) vars))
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

(defn- restrict-shared
  "A condition on the shared variables needs to hold on just one side."
  [sources db? shared choice checks]
  (when (and choice
             (every? (set shared) (shape/collect-vars checks)))
    (cond
      (empty? checks) choice

      (every? shape/scalar-comparison-predicate? checks)
      (-> choice
          (assoc :shared-checks checks)
          (assoc-in [:summary :shared-filters] checks))

      (and db?
           *push-domains?*)
      (planner/domain (sources '$) (assoc choice :residual checks)
                      {:operator :triangle-join :symbols (:symbols choice)}))))

(defn- overlapping-plan
  [parsed-q sources db? where]
  (when (<= 5 (count where) 6)
    (when-let [out (output parsed-q 4)]
      (let [edge     (if db? db-edge relation-edge)
            checks   (filterv #(check-clause? db? %) where)
            patterns (remove (set checks) where)]
        (when-let [{:keys [shared left right rename]}
                   (planner/overlap (mapv edge patterns))]
          (let [vars (shape/collect-vars patterns)
                side (fn [edges]
                       (choose sources db?
                               {:symbols  (vec (shape/collect-vars edges))
                                :operator :triangle-join}
                               edges))]
            (when (= vars (set (:symbols out)))
              (when-let [a (restrict-shared sources db? shared
                                            (side left) checks)]
                (when-let [b (if rename
                               (update a :symbols #(replace rename %))
                               (side right))]
                  (when (= (:revision a) (:revision b))
                    (-> a
                        (assoc :other b :projection (:symbols out)
                               :reuse? (some? rename))
                        (update :summary assoc :operator (:operator out)
                                :shared-edge shared :reuse? (some? rename)
                                :other (:summary b)))))))))))))

(defn- cycle-shape [parsed-q edge where]
  (if-let [{:keys [symbols] :as out} (or (output parsed-q 4)
                                        (output parsed-q 5))]
    (let [vars  (set symbols)
          link? (fn [clause]
                  (when-let [[a b] (edge clause)]
                    (and (vars a)
                         (vars b))))
          edges (mapv edge (filter link? where))]
      (when-let [layouts (planner/cycle-layouts symbols edges)]
        (assoc out :layouts layouts :labels (mapv peek edges)
               :checks (filterv (complement link?) where))))
    (when (= 4 (count where))
      (when-let [{:keys [symbols] :as out} (or (output parsed-q 2)
                                              (output parsed-q 3))]
        (let [edges (mapv edge where)]
          (when-let [layouts (planner/projected-layouts symbols edges)]
            (assoc out :layouts layouts :labels (mapv peek edges)
                   :projection
                   (if (= 2 (count symbols)) :endpoints :path))))))))

(defn- cycle-plan
  [parsed-q sources db? where]
  (when-let [{:keys [operator symbols layouts labels checks projection]}
             (cycle-shape parsed-q (if db? db-edge relation-edge) where)]
    (let [choose #(planner/cycle-choice layouts %1 symbols checks %2)
          choice
          (if db?
            (index/reference-plan
              (sources '$) labels
              (fn [props sizes]
                (when (and (not= index/*access* :postings)
                           (some #(= :db.cardinality/many
                                     (:db/cardinality %))
                                 (vals props)))
                  (choose sizes (when *push-domains?* (sources '$))))))
            (when-let [sizes (relation-sizes sources labels)]
              (choose sizes nil)))]
      (when choice
        (-> choice
            (assoc :symbols symbols)
            (assoc-in [:summary :operator]
                      (if (= operator :triangle-join)
                        :cycle-join :cycle-count))
            (cond-> projection
              (assoc-in [:summary :projection] projection)))))))

(defn- fragment
  [{:keys [parsed-q sources]} db? where]
  (or (when-let [choice (subgraph sources db? where)]
        (or (when (and db?
                       *push-domains?*)
              (planner/domain (sources '$) choice (output parsed-q 3)))
            choice))
      (overlapping-plan parsed-q sources db? where)
      (cycle-plan parsed-q sources db? where)))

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
          (let [budget (* 8 size)]
            (when (<= index/min-driver-rows budget)
              (when-let [choice (fragment context true where)]
                (let [sizes (fn [side] (first (:input-rows side)))
                      info  (:summary choice)]
                  (when (and (<= (sizes info) budget)
                             (or (nil? (:other info))
                                 (<= (sizes (:other info)) budget)))
                    choice))))))
        (fragment context false where)))))

(defn plan
  "Choose a triangle, a filtered subgraph, an overlap or a longer cycle."
  [{:keys [parsed-q sources late-clauses plan rels rules access-plans
           aggregate-enrichment post-top-k-enrichment] :as context}]
  (let [where (:qorig-where parsed-q)]
    (when (and *enabled?*
               (<= 3 (count where) 6)
               (empty? rels)
               (empty? rules)
               (empty? access-plans)
               (not aggregate-enrichment)
               (not post-top-k-enrichment))
      (cond
        (and (empty? plan)
             (= (count where) (count late-clauses)))
        (candidate context false late-clauses)

        (and (= 1 (count sources))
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

(defn- visit-from
  ^long [^LongObjectHashMap forward ^LongHashSet outgoing candidates emit]
  (let [bs (.longIterator outgoing)]
    (loop [i 0
           n 0]
      (if (.hasNext bs)
        (let [b  (.next bs)
              cs (.get forward b)]
          (when (== 255 (bit-and i 255)) (parallel/check!))
          (recur (inc i) (if cs (+ n (cycle/overlap cs candidates b emit)) n)))
        n))))

(defn- visit-triangles
  "For each (a,b), count c in out(b) intersected with out(a) or in(a).
  Each assignment counts once, including assignments with repeated IDs."
  [^LongObjectHashMap driver ^LongObjectHashMap forward
   ^LongObjectHashMap closing ^LongHashSet domain emit]
  (let [nodes (.longIterator (.keySet driver))]
    (loop [n 0]
      (if (.hasNext nodes)
        (let [a (.next nodes)]
          (parallel/check!)
          (if-let [candidates (when (or (nil? domain) (.contains domain a))
                                (.get closing a))]
            (let [accept (when emit (fn [b c] (emit a b c)))]
              (recur (+ n (visit-from forward (.get driver a)
                                      candidates accept))))
            (recur n)))
        n))))

(defn- collector
  [^IPersistentCollection rows [i j k]]
  (fn [a b c]
    (let [values [a b c]]
      (.cons rows [(values i) (values j) (values k)]))))

(defn- build-graphs
  "Scan each relation once, building only the requested directions."
  [context {:keys [lmdb aids]} steps]
  (let [graphs (into {} (map #(vector % (LongObjectHashMap.)))
                     (distinct steps))]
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
      (let [[driver forward closing] (mapv graphs steps)]
        [edges (visit-triangles driver forward closing domain emit)]))))

(defn- finish
  "Publish the complete tuple set or the count of distinct assignments."
  [context report symbols rows n]
  (let [done (assoc context :rels [] :late-clauses [])]
    (if rows
      (assoc done :result-set rows :terminal-collected-symbols symbols
             :triangle-join-plan report)
      (assoc done :fused-aggregation-plan report
             :fused-aggregation
             {:input-tuples n :rows (if (pos? n) [[n]] [])}))))

(defn- comparisons [context rel checks]
  (let [compile-pred (fn [[[f & args]]]
                       (resolve/-call-fn context rel f args))]
    (apply every-pred (map compile-pred checks))))

(defn- path-test [context symbols columns checks]
  (when (seq checks)
    (let [rel     (r/relation! (zipmap symbols columns) [])
          accept? (comparisons context rel checks)
          row     (object-array 3)]
      (fn [a b c]
        (aset row 0 a)
        (aset row 1 b)
        (aset row 2 c)
        (accept? row)))))

(defn- invert-graph
  "Build the reverse direction from a completed graph on the same snapshot."
  [^LongObjectHashMap graph]
  (let [out (LongObjectHashMap.)
        it  (.longIterator (.keySet graph))]
    (while (.hasNext it)
      (parallel/check!)
      (let [a  (.next it)
            bs (.longIterator ^LongHashSet (.get graph a))]
        (loop [i 0]
          (when (.hasNext bs)
            (when (== 1023 (bit-and i 1023)) (parallel/check!))
            (add-edge! out (.next bs) a)
            (recur (inc i))))))
    out))

(defn- cycle-collector [^IPersistentCollection rows [i j k l m :as cols]]
  (case (count cols)
    2 (if (= i 0)
        (fn [a _ c] (.cons rows [a c]))
        (fn [a _ c] (.cons rows [c a])))
    3 (collector rows cols)
    4 (fn [a b c d]
        (let [v [a b c d]]
          (.cons rows [(v i) (v j) (v k) (v l)])))
    5 (fn [a b c d e]
        (let [v [a b c d e]]
          (.cons rows [(v i) (v j) (v k) (v l) (v m)])))))

(defn- execute-cycle
  [context {:keys [paths symbols domain] :as plan}]
  (when-let [[edges indexes] (build-graphs context plan paths)]
    (let [[graphs columns summary]
          (planner/orient-cycle plan indexes invert-graph)
          checks  (:path-filters summary)
          accept? (path-test context symbols columns checks)
          rows    (when (= :cycle-join (:operator summary))
                    (sp/new-spillable-set))
          emit    (when rows (cycle-collector rows columns))
          total   (if-let [projection (:projection summary)]
                    (cycle/project graphs projection emit)
                    (cycle/execute graphs domain accept? emit))
          n       (if rows (count rows) total)
          report  (assoc summary :edge-count edges :assignments n)]
      (finish context report symbols rows n))))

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
               (sp/new-spillable-set))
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

(defn- joined-rows
  "The hash join appends the single right-only column to the left tuple.
  Project directly into the spillable result without storing the expansion."
  [a b projection]
  (let [attrs (:attrs a)
        ids   (int-array (map #(get attrs % 3) projection))
        rows  (sp/new-spillable-set)
        sink  (reify Collection
                 (add [_ tuple]
                   (when (zero? (bit-and (count rows) 4095)) (parallel/check!))
                   (let [^objects t tuple]
                     (.cons ^IPersistentCollection rows
                            [(aget t (aget ids 0)) (aget t (aget ids 1))
                             (aget t (aget ids 2)) (aget t (aget ids 3))]))
                   true))]
    (join/hash-join-into a b sink)
    rows))

(defn- joined-triangles
  "Each side has unique triples, so a matching pair identifies one distinct
  assignment of the four variables. Count joined rows without expanding them."
  [context {:keys [summary other symbols columns projection]} left right]
  (let [a      (r/relation! (zipmap symbols columns) left)
        b      (r/relation! (zipmap (:symbols other) (:columns other)) right)
        report (assoc summary :side-rows [(count left) (count right)])
        rows   (when (= :triangle-join (:operator summary))
                 (joined-rows a b projection))
        n      (if rows
                 (count rows)
                 (join/hash-join-row-count a b parallel/check!))]
    (finish context (assoc report :assignments n) projection rows n)))

(defn- triangle-rows [context {:keys [symbols columns shared-checks]} visit]
  (let [rows (sp/new-spillable-vector)
        rel  (r/relation! (zipmap symbols columns) rows)]
    (when (visit (subgraph-collector context rel shared-checks))
      rows)))

(defn- execute-at [context {:keys [residual other selector reuse?] :as plan}]
  (let [choice (if selector
                 (let [ids (vertex-domain context plan)]
                   (-> plan
                       (assoc :domain ids)
                       (assoc-in [:summary :domain-size]
                                 (.size ^LongHashSet ids))))
                 plan)
        visit  (when-not (:paths choice) (visitor context choice))]
    (cond
      (:paths choice) (execute-cycle context choice)

      other
      (when-let [left (triangle-rows context choice visit)]
        (when-let [right (if reuse?
                           left
                           (triangle-rows context other
                                          (visitor context other)))]
          (joined-triangles context choice left right)))

      residual (execute-subgraph context choice visit)
      :else    (execute-terminal context choice visit))))

(defn execute [context {:keys [lmdb] :as choice}]
  (parallel/check!)
  (let [run    #(execute-at context choice)
        result (if lmdb (index/on-snapshot choice run) (run))]
    (parallel/check!)
    result))

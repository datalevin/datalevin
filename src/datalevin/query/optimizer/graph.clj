;;
;; Copyright (c) Huahai Yang. All rights reserved.
;; The use and distribution terms for this software are covered by the
;; Eclipse Public License 2.0 (https://opensource.org/license/epl-2-0)
;; which can be found in the file LICENSE at the root of this distribution.
;; By using this software in any fashion, you are agreeing to be bound by
;; the terms of this license.
;; You must not remove this notice, or any other, from this software.
;;
(ns ^:no-doc datalevin.query.optimizer.graph
  "Query graph building helpers."
  (:require
   [clojure.set :as set]
   [datalevin.db :as db]
   [datalevin.index :as idx]
   [datalevin.storage.scan :as scans]
   [datalevin.parser :as dp]
   [datalevin.query.optimizer.range :as qor]
   [datalevin.query.shape :as shape]
   [datalevin.query-util :as qu]
   [datalevin.util :as u :refer [raise]])
  (:import
   [datalevin.parser And Constant Function Not Or Pattern Predicate
    RuleExpr Variable]))

(defn- dep
  [deps k]
  (or (get deps k)
      (raise "Missing query optimizer dependency " k {:dependency k})))

(defn- resolve-pattern-lookup-refs
  [deps source pattern]
  ((dep deps :resolve-pattern-lookup-refs) source pattern))

(defn- make-call
  [deps f]
  ((dep deps :make-call) f))

(defn- resolve-pred
  [deps f context]
  ((dep deps :resolve-pred) f context))

(defn- map->Clause
  [deps m]
  ((dep deps :map->Clause) m))

(defn- map->Node
  [deps m]
  ((dep deps :map->Node) m))

(defn- mk-link
  [deps type tgt var attrs attr]
  ((dep deps :link) type tgt var attrs attr))

(defn- mk-or-join-link
  [deps type tgt clause bound-var free-vars tgt-attr source]
  ((dep deps :or-join-link)
   type tgt clause bound-var free-vars tgt-attr source))

(defn- not-join-clause?
  [clause]
  (and (shape/list-clause? clause)
       (= 'not-join (shape/clause-head clause))))

(defn- residual-pattern?
  [sources clause]
  (when (instance? Pattern clause)
    (let [source (get sources (dp/source-symbol (:source clause)))
          attr   (second (:pattern clause))]
      (and source
           (db/-searchable? source)
           (instance? Constant attr)
           (let [props (get (db/-schema source) (:value attr))
                 value (nth (:pattern clause) 2 nil)]
             (or (:db/noindex props)
                 (and (instance? Constant value)
                      (scans/content-scan?
                        (idx/value-type props) (:value value)))))))))

(defn- contains-residual-pattern?
  [sources clause]
  (some #(residual-pattern? sources %)
        (dp/collect #(instance? Pattern %) clause)))

(defn- not-join-body-clause?
  [clause]
  (cond
    (instance? Pattern clause) true
    (instance? Predicate clause) (shape/scalar-comparison-predicate?
                                   (dp/source clause))
    (instance? Not clause) (every? not-join-body-clause? (:clauses clause))
    :else false))

(defn- not-join-optimizable?
  "Conservative check for planner-handled not-join."
  [sources parsed-clause orig-clause]
  (when (and (instance? Not parsed-clause)
             (not-join-clause? orig-clause))
    (let [vars            (into []
                                (comp (map :symbol)
                                      (filter shape/binding-var?))
                                (:vars parsed-clause))
          clauses         (:clauses parsed-clause)
          src             (shape/clause-source orig-clause '$)
          supported-body? (every? not-join-body-clause? clauses)
          clause-sources  (into #{} (map #(dp/source-symbol (:source %)))
                                (dp/collect #(instance? Pattern %) clauses))
          body-vars       (shape/collect-vars clauses)
          all-vars-used?  (set/subset? (set vars) body-vars)
          searchable-src? (when-let [db (get sources src)]
                            (db/-searchable? db))]
      (when (and (not (contains-residual-pattern? sources parsed-clause))
                 searchable-src?
                 (seq vars)
                 supported-body?
                 (= 1 (count clause-sources))
                 (= src (first clause-sources))
                 all-vars-used?)
        orig-clause))))

(defn- optimizable?
  [sources resolved clause]
  (when (and (instance? Pattern clause)
             (not (residual-pattern? sources clause)))
    (let [{:keys [pattern]} clause]
      (when (and (instance? Constant (second pattern))
                 (not-any? resolved (map :symbol pattern)))
        (if-let [s (get-in clause [:source :symbol])]
          (when-let [src (get sources s)] (db/-searchable? src))
          (when-let [src (get sources '$)] (db/-searchable? src)))))))

(defn- parsed-rule-expr?
  [clause]
  (instance? RuleExpr clause))

(defn- rule-clause?
  [rules clause]
  (or (parsed-rule-expr? clause)
      (when (shape/list-clause? clause)
        (let [head (shape/clause-head clause)]
          (and (symbol? head)
               (not (shape/free-var? head))
               (not (qu/rule-head head))
               (contains? rules head))))))

(defn- get-rule-args
  [clause]
  (if (parsed-rule-expr? clause)
    (mapv #(when (instance? Variable %) (:symbol %)) (:args clause))
    (shape/clause-args clause)))

(defn- or-join-clause?
  [clause]
  (or (instance? Or clause)
      (and (shape/list-clause? clause)
           (= 'or-join (first clause)))))

(defn- get-or-join-vars
  [clause]
  (cond
    (instance? Or clause)
    (let [rule-vars (:rule-vars clause)]
      (when rule-vars
        (into []
              (comp (map :symbol) (filter shape/free-var?))
              (concat (:required rule-vars) (:free rule-vars)))))

    (or-join-clause? clause)
    (let [[_ vars & _] clause]
      (if (vector? (first vars))
        (into (vec (first vars)) (rest vars))
        (vec vars)))))

(defn- get-or-join-branches
  [clause]
  (cond
    (instance? Or clause)
    (:clauses clause)

    (or-join-clause? clause)
    (nnext clause)))

(defn- infer-branch-source
  [branch]
  (cond
    (instance? Pattern branch)
    (dp/source-symbol (:source branch))

    (instance? And branch)
    (when-let [first-clause (first (:clauses branch))]
      (infer-branch-source first-clause))

    (vector? branch)
    (shape/clause-source branch '$)

    (and (sequential? branch)
         (= 'and (first branch)))
    (when-let [first-clause (second branch)]
      (infer-branch-source first-clause))

    :else nil))

(defn- single-source-or-join?
  [sources clause]
  (let [branches       (get-or-join-branches clause)
        branch-sources (keep infer-branch-source branches)]
    (and (seq branch-sources)
         (= (count branch-sources) (count branches))
         (apply = branch-sources)
         (contains? sources (first branch-sources)))))

(defn- or-join-branch-valid?
  "A link seeds only the entity. Each branch must produce the lookup key
  without reading it first from the outer relation."
  [bound-var free-var branch]
  (loop [bound   #{bound-var}
         clauses (if (instance? And branch) (:clauses branch) [branch])]
    (if-let [clause (first clauses)]
      (cond
        (instance? Pattern clause)
        (recur (into bound (keep :symbol) (:pattern clause)) (next clauses))

        (or (instance? Predicate clause) (instance? Function clause))
        (when (every? #(bound (:symbol %))
                      (dp/collect-vars-distinct
                        (cons (:fn clause) (:args clause))))
          (recur (into bound (map :symbol)
                       (dp/collect-vars-distinct (:binding clause)))
                 (next clauses)))

        :else false)
      (contains? bound free-var))))

(defn- or-join-optimizable?
  [sources resolved clause pattern-entity-vars rule-derived-vars]
  (when (and (or-join-clause? clause)
             (not (contains-residual-pattern? sources clause)))
    (let [vars          (get-or-join-vars clause)
          will-be-bound (set/union resolved pattern-entity-vars)
          bound-vars    (filterv will-be-bound vars)
          free-vars     (filterv (complement will-be-bound) vars)]
      (when (and (= 1 (count bound-vars))
                 (= 1 (count free-vars))
                 (every? #(= (first bound-vars) (:symbol %))
                         (:required (:rule-vars clause)))
                 (not (contains? (or rule-derived-vars #{})
                                 (first bound-vars)))
                 (contains? pattern-entity-vars (first bound-vars))
                 (single-source-or-join? sources clause)
                 (every? #(or-join-branch-valid? (first bound-vars)
                                                (first free-vars) %)
                         (get-or-join-branches clause)))
        clause))))

(defn- find-rule-derived-vars
  [clauses rules input-bound-vars optimizable-or-joins]
  (let [patterns             (filter #(instance? Pattern %) clauses)
        constrained-entities
        (into #{}
              (comp
                (filter
                  (fn [p]
                    (let [pat (:pattern p)]
                      (and (>= (count pat) 3)
                           (let [v (nth pat 2)]
                             (or (instance? Constant v)
                                 (and (instance? Variable v)
                                      (input-bound-vars (:symbol v)))))))))
                (map #(get-in % [:pattern 0 :symbol]))
                (filter shape/binding-var?))
              patterns)
        ref-connected
        (reduce
          (fn [m p]
            (let [pat   (:pattern p)
                  e-var (get-in pat [0 :symbol])
                  v-var (when (<= 3 (count pat))
                          (let [v (nth pat 2)]
                            (when (instance? Variable v) (:symbol v))))]
              (if (and (shape/binding-var? e-var)
                       (shape/binding-var? v-var))
                (-> m
                    (update e-var (fnil conj #{}) v-var)
                    (update v-var (fnil conj #{}) e-var))
                m)))
          {} patterns)
        reachable
        (loop [frontier constrained-entities
               visited  #{}]
          (if (empty? frontier)
            visited
            (let [next-frontier (into #{}
                                      (comp
                                        (mapcat ref-connected)
                                        (remove visited))
                                      frontier)]
              (recur next-frontier (into visited frontier)))))
        all-pattern-vars
        (into #{}
              (comp
                (mapcat
                  (fn [p]
                    (let [pat   (:pattern p)
                          e-var (get-in pat [0 :symbol])
                          v-var (when (>= (count pat) 3)
                                  (let [v (nth pat 2)]
                                    (when (instance? Variable v)
                                      (:symbol v))))]
                      (cond-> []
                        (shape/binding-var? e-var) (conj e-var)
                        (shape/binding-var? v-var) (conj v-var)))))
                (filter shape/binding-var?))
              patterns)
        all-entity-vars      (into #{}
                                   (comp
                                     (map #(get-in % [:pattern 0 :symbol]))
                                     (filter shape/binding-var?))
                                   patterns)
        unreachable-entities (set/difference all-entity-vars reachable)
        unreachable-vars     (set/difference all-pattern-vars reachable)
        directly-rule-derived
        (reduce
          (fn [derived clause]
            (if (or (parsed-rule-expr? clause) (rule-clause? rules clause))
              (let [args                (get-rule-args clause)
                    rule-vars           (filterv shape/binding-var? args)
                    has-reachable?      (some reachable rule-vars)
                    unreachable-in-rule (filter unreachable-entities rule-vars)]
                (if (and has-reachable?
                         (seq unreachable-in-rule))
                  (into derived unreachable-in-rule)
                  derived))
              derived))
          #{} clauses)
        optimizable-set      (set optimizable-or-joins)
        or-join-derived
        (reduce
          (fn [derived clause]
            (if (or-join-clause? clause)
              (if (optimizable-set clause)
                derived
                (let [or-vars           (get-or-join-vars clause)
                      has-reachable?    (some reachable or-vars)
                      unreachable-in-or (filter unreachable-vars or-vars)]
                  (if (and has-reachable?
                           (seq unreachable-in-or))
                    (into derived unreachable-in-or)
                    derived)))
              derived))
          directly-rule-derived clauses)
        indirectly-derived
        (loop [frontier or-join-derived
               derived  or-join-derived]
          (if (empty? frontier)
            derived
            (let [newly-derived (into #{}
                                      (comp
                                        (mapcat ref-connected)
                                        (filter unreachable-entities)
                                        (remove derived))
                                      frontier)]
              (recur newly-derived (into derived newly-derived)))))
        rule-only-indirectly
        (loop [frontier directly-rule-derived
               derived  directly-rule-derived]
          (if (empty? frontier)
            derived
            (let [newly-derived (into #{}
                                      (comp
                                        (mapcat ref-connected)
                                        (filter unreachable-entities)
                                        (remove derived))
                                      frontier)]
              (recur newly-derived (into derived newly-derived)))))]
    {:rule-derived (when (seq rule-only-indirectly) rule-only-indirectly)
     :all-derived  (when (seq indirectly-derived) indirectly-derived)}))

(defn- depends-on-rule-output?
  [clause rule-derived-vars]
  (when (and rule-derived-vars
             (instance? Pattern clause))
    (let [e-var (get-in clause [:pattern 0 :symbol])]
      (and (shape/binding-var? e-var)
           (contains? rule-derived-vars e-var)))))

(defn- scan-alias
  "Choose a stable column name for plan reuse without shadowing query vars."
  [context i]
  (let [taken (shape/collect-vars (:parsed-q context))]
    (first (remove taken (map #(symbol (str "?__scan" i "_" %)) (range))))))

(defn- distinct-scan-bindings
  "A scan appends each attribute value to a separate column. Make the
  equality explicit when a variable occurs twice on the same entity."
  [{:keys [opt-clauses] :as context}]
  (loop [i       0
         seen    #{}
         context context]
    (if (= i (count opt-clauses))
      context
      (let [pattern (nth opt-clauses i)
            src     (shape/clause-source pattern '$)
            offset  (if (= src (first pattern)) 1 0)
            e       (nth pattern offset)
            v       (nth pattern (+ offset 2) nil)]
        (if (and (shape/binding-var? v)
                 (not= e '_))
          (let [key [src e v]]
            (if (or (= e v) (seen key))
              (let [alias (scan-alias context i)]
                (recur (inc i) seen
                       (-> context
                           (assoc-in [:opt-clauses i (+ offset 2)] alias)
                           (update :late-clauses conj [(list '= v alias)]))))
              (recur (inc i) (conj seen key) context)))
          (recur (inc i) seen context))))))

(defn- split-clauses
  [{:keys [sources parsed-q rels rules] :as context}]
  (let [resolved        (reduce (fn [rs {:keys [attrs]}]
                                  (set/union rs (set (keys attrs))))
                                #{} rels)
        input-bound     (reduce (fn [s {:keys [attrs]}]
                                  (into s (keys attrs)))
                                #{} rels)
        qwhere          (vec (:qwhere parsed-q))
        clauses         (:qorig-where parsed-q)
        pattern-entity-vars
        (into #{}
              (comp
               (filter #(instance? Pattern %))
               (map #(get-in % [:pattern 0 :symbol]))
               (filter shape/binding-var?))
              qwhere)
        opt-or-joins
        (filterv #(or-join-optimizable? sources resolved % pattern-entity-vars
                                        nil)
                 qwhere)
        not-join-idxs
        (set
         (keep-indexed
          (fn [i clause]
            (let [orig (nth clauses i)]
              (when (not-join-optimizable? sources clause orig) i)))
          qwhere))
        rule-derived
        (:all-derived
         (find-rule-derived-vars qwhere rules input-bound opt-or-joins))
        opt-or-join-set (set opt-or-joins)
        ptn-idxs
        (set (u/idxs-of
               (fn [clause]
                 (and (optimizable? sources resolved clause)
                      (not (depends-on-rule-output? clause rule-derived))))
               qwhere))
        or-join-idxs
        (set (u/idxs-of (fn [clause] (opt-or-join-set clause)) qwhere))]
    (assoc context
           :opt-clauses (u/keep-idxs ptn-idxs clauses)
           :optimizable-or-joins (u/keep-idxs or-join-idxs clauses)
           :optimizable-not-joins (u/keep-idxs not-join-idxs clauses)
           :late-clauses (u/remove-idxs (set/union ptn-idxs not-join-idxs)
                                        clauses))))

(defn- make-node
  [deps [e patterns]]
  [e (reduce (fn [m pattern]
               (let [attr   (second pattern)
                     clause (map->Clause deps {:attr attr})]
                 (if-some [v (qu/get-v pattern)]
                   (if (shape/free-var? v)
                     (update m :free u/conjv (assoc clause :var v))
                     (update m :bound u/conjv (assoc clause :val v)))
                   (update m :free u/conjv clause))))
             (map->Node deps {}) patterns)])

(defn- link-refs
  [deps graph]
  (let [es (set (keys graph))]
    (reduce-kv
     (fn [g e {:keys [free]}]
       (reduce
        (fn [g {:keys [attr var]}]
          (if (es var)
            (-> g
                (update-in [e :links] u/conjv
                           (mk-link deps :ref var nil nil attr))
                (update-in [var :links] u/conjv
                           (mk-link deps :_ref e nil nil attr)))
            g))
        g free))
     graph graph)))

(defn- link-eqs
  [deps graph]
  (reduce-kv
   (fn [g v lst]
     (if (< 1 (count lst))
       (reduce
        (fn [g [[e1 k1] [e2 k2]]]
          (let [attrs {e1 k1 e2 k2}]
            (-> g
                (update-in [e1 :links] u/conjv
                           (mk-link deps :val-eq e2 v attrs nil))
                (update-in [e2 :links] u/conjv
                           (mk-link deps :val-eq e1 v attrs nil)))))
        g (u/combinations lst 2))
       g))
   graph (reduce-kv (fn [m e {:keys [free]}]
                      (reduce (fn [m {:keys [attr var]}]
                                (if var (update m var u/conjv [e attr]) m))
                              m free))
                    {} graph)))

(defn- make-nodes
  [deps [src patterns]]
  [src (let [patterns' (mapv qu/replace-blanks patterns)
             graph     (into {} (map #(make-node deps %))
                             (group-by first patterns'))]
         (if (< 1 (count graph))
           (->> graph
                (link-refs deps)
                (link-eqs deps))
           graph))])

(defn- extract-or-join-info
  [will-be-bound clause]
  (let [vars       (get-or-join-vars clause)
        bound-vars (filterv will-be-bound vars)
        free-vars  (filterv (complement will-be-bound) vars)]
    {:bound-var (first bound-vars)
     :free-vars free-vars
     :clause    clause}))

(defn- find-nodes-using-vars
  [graph vars]
  (let [var-set (set vars)]
    (into []
          (comp
           (filter (fn [[_e node]]
                     (some (fn [{:keys [var]}]
                             (contains? var-set var))
                           (:free node))))
           (map first))
          graph)))

(defn connected-pairs
  "Get all connected pairs in a component.
   All links (including or-join) use :tgt pointing to entity nodes."
  [nodes component]
  (let [pairs (volatile! #{})]
    (doseq [e    component
            link (get-in nodes [e :links])]
      (vswap! pairs conj [e (:tgt link)]))
    @pairs))

(defn- undirected-neighbors
  "Neighbors along links in either direction. Or-join links point one way,
  so a component found from a link's target must still reach its source."
  [graph]
  (reduce-kv
    (fn [m v {:keys [links]}]
      (reduce (fn [m {:keys [tgt]}]
                (-> m
                    (update v (fnil conj #{}) tgt)
                    (update tgt (fnil conj #{}) v)))
              m links))
    {} graph))

(defn- dfs
  [neighbors start]
  (loop [stack   [start]
         visited #{}]
    (if (empty? stack)
      visited
      (let [v     (peek stack)
            stack (pop stack)]
        (if (visited v)
          (recur stack visited)
          (recur (into stack (neighbors v)) (conj visited v)))))))

(defn connected-components
  "Components of the graph with links taken as undirected, so the result
  does not depend on which vertex the search starts from."
  [graph]
  (let [neighbors (undirected-neighbors graph)]
    (loop [vertices   (keys graph)
           components []]
      (if (empty? vertices)
        components
        (let [component (dfs neighbors (first vertices))]
          (recur (remove component vertices)
                 (conj components component)))))))

(defn- linkable-target?
  "A directed join must enter a different component, and its target must
  reach that whole component. Two incoming links can leave no legal plan."
  [graph bound-var target]
  (let [component (dfs (undirected-neighbors graph) target)]
    (and (not (component bound-var))
         (= component (dfs #(map :tgt (:links (graph %))) target)))))

(defn- link-or-join
  [deps graph will-be-bound clause source]
  (let [{:keys [bound-var free-vars]}
        (extract-or-join-info will-be-bound clause)
        targets (find-nodes-using-vars graph free-vars)]
    ;; The search only follows links to new nodes. A link within a
    ;; component could be skipped, or replace a required ordinary join.
    (when (and (contains? graph bound-var)
               (= 1 (count free-vars))
               (seq targets)
               ;; All targets share the same key and have val-eq links.
               (linkable-target? graph bound-var (first targets)))
      (reduce
        (fn [g target]
          (let [attr (some #(when (= (:var %) (first free-vars)) (:attr %))
                           (:free (graph target)))]
            (update-in g [bound-var :links] u/conjv
                       (mk-or-join-link deps :or-join target clause
                                        bound-var free-vars attr source))))
        graph targets))))

(defn- resolve-lookup-refs
  [deps sources [src patterns]]
  [src (mapv #(resolve-pattern-lookup-refs deps (sources src) %) patterns)])

(defn- remove-src
  [[src patterns]]
  [src (mapv #(if (= (first %) src) (vec (rest %)) %) patterns)])

(defn- get-or-join-source
  [clause]
  (or (infer-branch-source (first (get-or-join-branches clause))) '$))

(defn- init-graph
  [deps context]
  (let [opt-clauses          (:opt-clauses context)
        optimizable-or-joins (:optimizable-or-joins context)
        sources              (:sources context)
        rels                 (:rels context)
        input-bound          (reduce (fn [s {:keys [attrs]}]
                                       (into s (keys attrs)))
                                     #{} rels)
        pattern-entity-vars  (into #{}
                                   (comp
                                     (filter vector?)
                                     (map first)
                                     (filter shape/binding-var?))
                                   opt-clauses)
        will-be-bound        (into input-bound pattern-entity-vars)
        base-graphs          (into {}
                                   (comp
                                     (map remove-src)
                                     (map #(resolve-lookup-refs deps sources %))
                                     (map #(make-nodes deps %)))
                                   (group-by #(shape/clause-source % '$)
                                             opt-clauses))
        [graph linked]
        (reduce
          (fn [[graph linked :as state] clause]
            (let [src (get-or-join-source clause)]
              (if-let [nodes (link-or-join deps (get graph src) will-be-bound
                                           clause src)]
                [(assoc graph src nodes) (conj linked clause)]
                state)))
          [base-graphs #{}]
          optimizable-or-joins)]
    (-> context
        (assoc :graph graph)
        (cond-> (seq linked)
          (update :late-clauses #(into [] (remove linked) %)))
        (assoc :optimizable-or-joins []))))

(defn prepare-patterns
  "Prepare the links of a plain default-source conjunction. Leave entity
  resolution and any schema-dependent decisions to the current reader."
  [deps {:keys [qorig-where] :as parsed}]
  (if (every? (fn [[_ _ v :as form]]
                (and (shape/entity-var-eav-pattern? form)
                     (or (shape/free-var? v) (string? v) (int? v))))
              qorig-where)
    (let [base (distinct-scan-bindings
                 {:parsed-q parsed :opt-clauses qorig-where :late-clauses []})
          node (make-nodes deps ['$ (:opt-clauses base)])]
      (vary-meta parsed assoc ::template
                 (assoc base :graph {(first node) (second node)}
                        :optimizable-or-joins [] :optimizable-not-joins [])))
    parsed))

(defn- prepared-graph [{:keys [parsed-q sources rels] :as context}]
  (when-let [base (::template (meta parsed-q))]
    (when (and (= parsed-q (:parsed-q base))
               (every? (partial optimizable? sources
                                (into #{} (mapcat (comp keys :attrs)) rels))
                       (:qwhere parsed-q)))
      (merge context (dissoc base :parsed-q)))))

(defn- build-graph*
  [deps context]
  (let [helpers {:make-call    (fn [f] (make-call deps f))
                 :prepare-call (:prepare-call deps)
                 :resolve-pred (fn [f ctx] (resolve-pred deps f ctx))
                 :attr-value-type
                 (fn [source attr]
                   (when-let [source-db (get (:sources context) source)]
                     (when (db/-searchable? source-db)
                       (some-> (db/-schema source-db)
                               (get attr)
                               idx/value-type))))}]
    (-> context
        split-clauses
        distinct-scan-bindings
        ((fn [ctx] (init-graph deps ctx)))
        ((fn [ctx] (qor/pushdown-predicates ctx helpers))))))

(defn build-graph [deps context]
  (or (prepared-graph context) (build-graph* deps context)))

;;
;; Copyright (c) Huahai Yang. All rights reserved.
;; The use and distribution terms for this software are covered by the
;; Eclipse Public License 2.0 (https://opensource.org/license/epl-2-0)
;; which can be found in the file LICENSE at the root of this distribution.
;; By using this software in any fashion, you are agreeing to be bound by
;; the terms of this license.
;; You must not remove this notice, or any other, from this software.
;;
(ns ^:no-doc datalevin.rules
  "Rule parsing, stratification, recursive evaluation, and optimization
  dispatch."
  (:require
   [clojure.edn :as edn]
   [clojure.set :as set]
   [clojure.walk :as walk]
   [datalevin.constants :as c]
   [datalevin.db :as db]
   [datalevin.join :as j]
   [datalevin.parser :as dp]
   [datalevin.query.shape :as shape]
   [datalevin.query-util :as qu]
   [datalevin.relation :as r]
   [datalevin.rules.aggregate :as aggregate]
   [datalevin.rules.clause
    :as clause
    :refer [bound-arg-indices clause-bound-vars clause-required-vars
            context-bound-vars ensure-src ensure-src-where external-rule-heads
            recursive-branch? rename-rule rule-call? stable-head-idxs]]
   [datalevin.rules.eav :refer [eval-linear-eav-branch-with-dedup]]
   [datalevin.rules.fixed-point :as fixed-point]
   [datalevin.rules.fusion :as fusion]
   [datalevin.rules.eav-specialize
    :refer [add-bound-transitive-tuple!
            bound-transitive-full-scan-min-observations
            bound-transitive-full-scan-min-pending
            bound-transitive-full-scan-work-ratio build-long-eav-adjacency
            eval-bound-linear-eav eval-bound-synchronized-eav
            eval-full-linear-eav eval-full-synchronized-eav
            eval-full-transitive-eav linear-eav-rule-path
            singleton-bound-argument singleton-bound-binary-result
            synchronized-eav-rule-plan transitive-eav-rule-plan
            transitive-output-saturated?
            ;; Resolved here by tests in the sibling test project.
            #_{:clj-kondo/ignore [:unused-referred-var]}
            dense-synchronized-domain?]]
   [datalevin.rules.magic
    :refer [binding-pattern bound-indices magic-name magic-rules-size
            magic-seed-rel plan-magic-rewrite]]
   [datalevin.rules.order
    :refer [plan-recursive-body reorder-clauses
            ;; Resolved here by tests in the sibling test project.
            #_{:clj-kondo/ignore [:unused-referred-var]}
            cached-rule-rel-size
            #_{:clj-kondo/ignore [:unused-referred-var]}
            estimate-clause-size]]
   [datalevin.rules.relation
    :refer [empty-rel-for-rule extract-delta-bound-values map-rule-result
            project-rule-result project-rule-result-distinct rename-rel-attrs
            unique-seeds]]
   [datalevin.rules.round :as round]
   [datalevin.rules.scalar :as scalar]
   [datalevin.timeout :as timeout]
   [datalevin.util :as u :refer [raise cond+]])
  (:import
   [datalevin.datom Datom]
   [datalevin.db DB]
   [org.eclipse.collections.impl.list.mutable FastList]
   [org.eclipse.collections.impl.list.mutable.primitive LongArrayList]
   [org.eclipse.collections.impl.map.mutable.primitive LongObjectHashMap]
   [org.eclipse.collections.impl.set.mutable.primitive LongHashSet]
   [java.util List HashSet]))

(declare solve-stratified solve-stratified* recursive? expand-clauses)

(defn- normalize-required-branch
  [[head & body :as branch]]
  (let [[name required & free] head]
    (if (sequential? required)
      (into [(with-meta (apply list name (concat required free))
               (assoc (meta head) ::clause/required-count (count required)))]
            body)
      branch)))

(defn- required-annotation?
  [found? branch]
  (or found? (some? (:required (:vars branch)))))

(defn- align-branch
  "Use the first branch's column names without capturing body locals."
  [columns branch]
  (let [args (rest (first branch))]
    (if (= columns args)
      branch
      (let [locals (remove (set args) columns)
            rename (into (zipmap args columns)
                         (map (fn [v] [v (gensym (name v))]))
                         locals)]
        (walk/postwalk-replace rename branch)))))

(defn- normalize-rule
  [rules parsed-rule]
  (let [name     (:symbol (:name parsed-rule))
        required (reduce required-annotation? false (:branches parsed-rule))
        rules    (cond-> rules
                   required (vary-meta assoc ::clause/required-heads? true))]
    (if (dp/aggregate-rule? parsed-rule)
      (update rules name aggregate/normalize (:branches parsed-rule))
      (let [rules    (if required
                       (update rules name #(mapv normalize-required-branch %))
                       rules)
            branches (rules name)
            columns  (rest (ffirst branches))]
        (if (every? #(= columns (rest (first %))) (next branches))
          rules
          (assoc rules name (mapv #(align-branch columns %) branches)))))))

(declare schedule-rounds)

(defn parse-rules
  [rules]
  (let [rules   (if (string? rules) (edn/read-string rules) rules)
        parsed  (dp/parse-rules rules)
        program (reduce normalize-rule (group-by ffirst rules) parsed)]
    (if (some dp/aggregate-rule? parsed)
      (schedule-rounds program (dp/rule-dependencies parsed))
      program)))

(defprotocol INode
  (lowlink [this])
  (index [this])
  (on-stack [this])
  (set-lowlink [this l])
  (set-index [this i])
  (set-on-stack [this s]))

(deftype Node [value
               ^:unsynchronized-mutable index
               ^:unsynchronized-mutable lowlink
               ^:unsynchronized-mutable on-stack]
  INode
  (lowlink [_] lowlink)
  (index [_] index)
  (on-stack [_] on-stack)
  (set-lowlink [_ l] (set! lowlink l))
  (set-index [_ i] (set! index i))
  (set-on-stack [_ s] (set! on-stack s)))

(defn- init-nodes
  [graph]
  (let [vs      (keys graph)
        v->node (zipmap vs (map #(Node. % nil nil false) vs))]
    (reduce-kv (fn [m v node] (assoc m node (map v->node (graph v))))
               {} v->node)))

(defn tarjans-scc
  "returns SCCs in reverse topological order"
  [graph]
  (let [nodes (init-nodes graph)
        cur   (volatile! 0)
        stack (volatile! '())
        sccs  (volatile! '())
        connect
        (fn connect [^Node node]
          (set-index node @cur)
          (set-lowlink node @cur)
          (vswap! cur u/long-inc)
          (vswap! stack conj node)
          (set-on-stack node true)
          (doseq [^Node tgt (nodes node)]
            (if (nil? (index tgt))
              (do (connect tgt)
                  (set-lowlink node (min ^long (lowlink node)
                                         ^long (lowlink tgt))))
              (when (on-stack tgt)
                (set-lowlink node (min ^long (lowlink node)
                                       ^long (index tgt))))))
          (when (= (lowlink node) (index node))
            (let [w   (volatile! nil)
                  scc (volatile! #{})]
              (while (not= @w node)
                (let [^Node n (peek @stack)]
                  (vswap! stack pop)
                  (set-on-stack n false)
                  (vswap! scc conj (.-value n))
                  (vreset! w n)))
              (vswap! sccs conj @scc))))]
    (doseq [node (keys nodes)]
      (when (nil? (index node)) (connect node)))
    @sccs))

(defn dependency-graph
  [rules]
  (let [graph
        (reduce-kv
          (fn [g head branches]
            (reduce
              (fn [g branch]
                (let [[_ & clauses] branch]
                  (reduce
                    (fn [g clause]
                      (if (sequential? clause)
                        (let [sym (first clause)]
                          (if (rules sym)
                            (update g head (fnil conj #{}) sym)
                            g))
                        g))
                    g clauses)))
              (update g head #(or % #{})) ;; Ensure node exists
              branches))
          {} rules)]
    (with-meta graph {:sccs (delay (tarjans-scc graph))})))

(defn dependency-sccs
  [deps]
  (if-let [sccs (:sccs (meta deps))]
    (if (delay? sccs) @sccs sccs)
    (tarjans-scc deps)))

;; SNE

(defn- solve-rule-call-relation
  [context clause resolve-fn]
  (let [src  (shape/clause-source clause)
        head (shape/clause-head clause)
        args (shape/clause-args clause)]
    (if src
      (binding [qu/*implicit-source* (get (:sources context) src)]
        (solve-stratified context head args resolve-fn))
      (solve-stratified context head args resolve-fn))))

(defn- attach-singleton-head-seeds
  "Reattach head bindings that a bound lookup proved and elided from its body
   relation. Only a singleton seed is safe to reattach without a correlation
   key; multi-valued seeds must remain represented in the resolved body."
  [rel context head-vars]
  (reduce
    (fn [rel head-var]
      (if (contains? (:attrs rel) head-var)
        rel
        (if-let [seed
                 (some
                   (fn [candidate]
                     (let [^List tuples (:tuples candidate)]
                       (when (and (contains? (:attrs candidate) head-var)
                                  tuples
                                  (= 1 (.size tuples)))
                         (r/project-distinct candidate [head-var]))))
                   (:rels context))]
          (j/hash-join rel seed)
          rel)))
    rel head-vars))

(defn- eval-rule-branch
  "Evaluate a rule branch as a set-valued head relation. When the last body
   clause is itself a rule call, stream its join with the already evaluated
   prefix into the distinct head projection."
  [context clauses head-vars resolve-fn]
  (let [clauses  (vec clauses)
        terminal (peek clauses)]
    (if (and terminal
             (rule-call? context terminal))
      (let [prefix-context (reduce resolve-fn context (pop clauses))
            prefix-rels    (:rels prefix-context)]
        (if (some r/rel-empty prefix-rels)
          (r/relation! (zipmap head-vars (range)) (FastList.))
          (let [terminal-rel (solve-rule-call-relation prefix-context terminal
                                                       resolve-fn)]
            (if (seq prefix-rels)
              (j/hash-join-project-distinct
                (attach-singleton-head-seeds
                  (reduce j/hash-join prefix-rels) context head-vars)
                terminal-rel head-vars)
              (project-rule-result-distinct
                (attach-singleton-head-seeds terminal-rel context head-vars)
                head-vars)))))
      (let [prefix-context   (reduce resolve-fn context (pop clauses))
            body-res-context (resolve-fn
                               (assoc
                                 prefix-context
                                 :datalevin.rules/distinct-projection-vars
                                 head-vars)
                               terminal)
            body-rel         (-> (reduce j/hash-join (:rels body-res-context))
                                 (attach-singleton-head-seeds
                                   context head-vars))]
        (project-rule-result-distinct body-rel head-vars)))))

(defn- eval-rule-body
  [context rule-name rule-branches resolve-fn]
  (let [context (assoc context :current-rule rule-name)]
    (reduce
      (fn [rel branch]
        (let [[[_ & args] & clauses] branch
              ordered-clauses        (reorder-clauses clauses context)
              delta-bounds           (extract-delta-bound-values
                                       context ordered-clauses)
              branch-context         (cond-> context
                                       delta-bounds
                                       (assoc :delta-bound-values delta-bounds))
              projected-rel
              (fusion/evaluate branch-context ordered-clauses args
                               resolve-fn eval-rule-branch nil)]
          (r/sum-rel-dedupe rel projected-rel)))
      (empty-rel-for-rule rule-name (:rules context))
      rule-branches)))

(defn- plan-recursive-branches
  [context branches-by-rule]
  (reduce-kv
    (fn [plans rule-name branches]
      (let [context (assoc context :current-rule rule-name)]
        (assoc plans rule-name
               (mapv (fn [branch]
                       [branch (plan-recursive-body (rest branch) context)])
                     branches))))
    {} branches-by-rule))

(defn- eval-rule-body-with-dedup
  [context rule-name rule-branches resolve-fn ^HashSet seen-set]
  (let [context (assoc context
                       :current-rule rule-name
                       :single-recursive-branch? (= 1 (count rule-branches)))]
    (reduce
      (fn [rel [branch order-body]]
        (if-let [fast-rel (when seen-set
                            (eval-linear-eav-branch-with-dedup
                              context branch seen-set))]
          (r/sum-rel rel fast-rel)
          (let [ordered-clauses  (order-body context)
                delta-bounds     (extract-delta-bound-values
                                   context ordered-clauses)
                branch-context   (cond-> context
                                   delta-bounds
                                   (assoc :delta-bound-values delta-bounds))
                args             (rest (first branch))
                body-res-context (reduce resolve-fn branch-context
                                         ordered-clauses)
                body-rel         (reduce j/hash-join
                                     (:rels body-res-context))
                projected-rel    (project-rule-result body-rel args)]
            (if seen-set
              (r/sum-rel rel (r/difference-with-seen! projected-rel seen-set))
              (r/with-unique-key projected-rel [(:round-key context)])))))
      (empty-rel-for-rule rule-name (:rules context))
      rule-branches)))

(defn- flatten-and
  [clauses]
  (mapcat (fn [clause]
            (if (and (seq? clause) (= 'and (first clause)))
              (flatten-and (rest clause))
              [clause]))
          clauses))

(defn- branch-requires?
  "True when `var` must come from outside the branch: no order of the
   branch's clauses binds it before a clause that needs it. Decided on the
   clause set by fixpoint, never on the written clause order."
  [branch var context]
  (let [clauses (flatten-and (rest branch))]
    (loop [bound     #{}
           remaining clauses]
      (let [ready (filter #(and (set/subset?
                                  (disj (set (clause-required-vars % context))
                                        var)
                                  bound)
                                (not (some #{var}
                                           (clause-required-vars % context))))
                          remaining)]
        (if (seq ready)
          (let [bound' (into bound
                             (mapcat #(clause-bound-vars % context))
                             ready)]
            (if (bound' var)
              false
              (recur bound' (remove (set ready) remaining))))
          (boolean (some #(some #{var} (clause-required-vars % context))
                         remaining)))))))

(defn- required-seeds
  [branches head-vars context]
  (into #{}
        (keep-indexed
          (fn [idx var]
            (when (some #(branch-requires? % var context) branches)
              idx)))
        head-vars))

(def ^:dynamic *temporal-elimination* false)

(def ^:dynamic *auto-optimize-temporal* true)

(def ^:dynamic *keep-temporal-intermediates* false)

(def ^:dynamic *magic-rewrite?* true)

(def ^:dynamic *bound-transitive-eav?* true)

(def ^:dynamic *bound-transitive-full-scan?* true)

(def ^:dynamic *bound-transitive-saturation?* true)

(def ^:dynamic *full-transitive-eav?* true)

(def ^:dynamic *bound-linear-eav?* true)

(def ^:dynamic *full-linear-eav?* true)

(def ^:dynamic *bound-synchronized-eav?* true)

(def ^:dynamic *full-synchronized-eav?* true)

(def ^:dynamic *compile-recursive-loops?*
  "Compile eligible scalar recurrences to a JVM loop."
  true)

;; magic set rewrite

(defn- bound-linear-eav-plan
  [context rule-name args]
  (when (and *bound-linear-eav?*
             (= 2 (count args))
             (nil? (get-in context [:rule-rels rule-name])))
    (let [pattern    (binding-pattern args (context-bound-vars context))
          bound-idxs (vec (bound-indices pattern))]
      (when (= 1 (count bound-idxs))
        (let [bound-idx (long (first bound-idxs))]
          (when-let [links (linear-eav-rule-path context rule-name)]
            (let [database (get-in context [:sources '$])]
              (when (and database
                         (db/-searchable? database)
                         (every?
                           #(identical? :db.type/ref
                                        (get-in (db/-schema database)
                                                [(:attr %) :db/valueType]))
                           links))
                (when-let [bound
                           (singleton-bound-argument
                             context (nth args bound-idx))]
                  (when-let [traversal-value
                             (db/entid database (:value bound))]
                    (assoc
                      {:db database
                       :head-vars
                       (vec (rest (ffirst
                                    (get-in context [:rules rule-name]))))
                       :links links}
                      :bound-idx bound-idx
                      :bound-value (:value bound)
                      :pending-tx? (db/pending-tx-cache? database)
                      :traversal-value traversal-value)))))))))))

(defn- transitive-ref-plan
  [context rule-name]
  (when-let [{:keys [attr] :as plan}
             (transitive-eav-rule-plan context rule-name)]
    (let [database (get-in context [:sources '$])]
      (when (and database
                 (db/-searchable? database)
                 (identical? :db.type/ref
                             (get-in (db/-schema database)
                                     [attr :db/valueType])))
        (assoc plan :db database)))))

(defn- bound-transitive-eav-plan
  [context rule-name args]
  (when (and *bound-transitive-eav?*
             (= 2 (count args))
             (nil? (get-in context [:rule-rels rule-name])))
    (let [pattern    (binding-pattern args (context-bound-vars context))
          bound-idxs (vec (bound-indices pattern))]
      (when (= 1 (count bound-idxs))
        (let [bound-idx (long (first bound-idxs))]
          (when-let [{database :db :as plan}
                     (transitive-ref-plan context rule-name)]
            (when-let [bound (singleton-bound-argument
                               context (nth args bound-idx))]
              (when-let [traversal-value (db/entid database (:value bound))]
                (assoc plan
                       :bound-idx bound-idx
                       :bound-value (:value bound)
                       :pending-tx? (db/pending-tx-cache? database)
                       :traversal-value traversal-value)))))))))

(defn- dense-transitive-frontier?
  [^long pending ^long observations ^long observed-edges ^long scan-count]
  (and *bound-transitive-full-scan?*
       (>= observations bound-transitive-full-scan-min-observations)
       (>= pending bound-transitive-full-scan-min-pending)
       (pos? observed-edges)
       (pos? scan-count)
       (>= (* (double pending)
              (/ (double observed-edges) (double observations)))
           (* bound-transitive-full-scan-work-ratio
              (double scan-count)))))

(defn- eval-bound-transitive-eav
  [{:keys [^DB db attr ^long entity-pos
           ^long bound-idx traversal-value pending-tx?]}
   args]
  (let [bound-side     (if (= bound-idx entity-pos) :e :v)
        traversal-node (long traversal-value)
        queue          (LongArrayList.)
        seen           (LongHashSet.)
        cycle?         (boolean-array 1)
        full-scan?     (and *bound-transitive-full-scan?*
                            (db/local-ref-attr-adjacency? db))
        output-domain-size
        (when (and *bound-transitive-saturation?*
                   (not pending-tx?)
                   (= bound-side :e))
          ;; In the forward EAV direction every possible answer is a distinct
          ;; value of this attribute. Once all such values have been reached,
          ;; expanding the remaining queue cannot add an answer.
          (long (db/-cardinality db attr)))
        tuples         (FastList.)]
    (.add seen traversal-node)
    (.add queue traversal-node)
    (if pending-tx?
      ;; Transaction overlays are small and must use transaction-aware datom
      ;; probes, so they deliberately stay on the indexed path.
      (loop [cursor 0]
        (when (< cursor (.size queue))
          (let [node    (.get queue (int cursor))
                pattern (if (= bound-side :e)
                          [node attr nil]
                          [nil attr node])
                datoms  ^List (db/-search db pattern)]
            (when datoms
              (dotimes [i (.size datoms)]
                (let [datom    ^Datom (.get datoms i)
                      neighbor (long (if (= bound-side :e)
                                       (.-v datom)
                                       (.-e datom)))]
                  (if (== neighbor traversal-node)
                    (when-not (aget cycle? 0)
                      (aset cycle? 0 true)
                      (add-bound-transitive-tuple! tuples neighbor))
                    (when (.add seen neighbor)
                      (.add queue neighbor)
                      (add-bound-transitive-tuple! tuples neighbor))))))
            (recur (inc cursor)))))
      (let [switch-cursor
            ;; Indexed probes are optimal while the reachable subgraph is
            ;; small. Once the observed fanout and the already-known pending
            ;; frontier predict work comparable to a full attribute scan,
            ;; return the first unexpanded queue position.
            (loop [cursor         0
                   observed-edges 0
                   scan-count     -1]
              (if (or (>= cursor (.size queue))
                      (transitive-output-saturated?
                        tuples output-domain-size))
                -1
                (let [node      (.get queue (int cursor))
                      pattern   (if (= bound-side :e)
                                  [node attr nil]
                                  [nil attr node])
                      neighbors ^List (db/-search-tuples db pattern)
                      n         (long (if neighbors (.size neighbors) 0))]
                  (when neighbors
                    (dotimes [i n]
                      (let [neighbor
                            (long (aget ^objects (.get neighbors i) 0))]
                        (if (== neighbor traversal-node)
                          (when-not (aget cycle? 0)
                            (aset cycle? 0 true)
                            (add-bound-transitive-tuple! tuples neighbor))
                          (when (.add seen neighbor)
                            (.add queue neighbor)
                            (add-bound-transitive-tuple! tuples neighbor))))))
                  (let [next-cursor  (inc cursor)
                        observations next-cursor
                        observed     (+ observed-edges n)
                        pending
                        (- (.size queue) next-cursor)
                        eligible?
                        (and
                          full-scan?
                          (>=
                            observations
                            bound-transitive-full-scan-min-observations)
                          (>=
                            pending
                            bound-transitive-full-scan-min-pending))
                        scan-count'
                        (if (and eligible?
                                 (neg? scan-count))
                          (long (db/-count db [nil attr nil]))
                          scan-count)]
                    (cond
                      (transitive-output-saturated?
                        tuples output-domain-size)
                      -1

                      (and eligible?
                           (dense-transitive-frontier?
                             pending observations observed scan-count'))
                      next-cursor

                      :else
                      (recur next-cursor observed scan-count'))))))]
        (when-not (neg? (long switch-cursor))
          (let [adjacency ^LongObjectHashMap
                (build-long-eav-adjacency db attr bound-side)]
            (loop [cursor (long switch-cursor)]
              (when (and (< cursor (.size queue))
                         (not (transitive-output-saturated?
                                tuples output-domain-size)))
                (let [node   (.get queue (int cursor))
                      values ^LongArrayList (.get adjacency node)]
                  (when values
                    (dotimes [i (.size values)]
                      (let [neighbor (.get values i)]
                        (if (== neighbor traversal-node)
                          (when-not (aget cycle? 0)
                            (aset cycle? 0 true)
                            (add-bound-transitive-tuple! tuples neighbor))
                          (when (.add seen neighbor)
                            (.add queue neighbor)
                            (add-bound-transitive-tuple! tuples neighbor))))))
                  (recur (inc cursor)))))))))
    (singleton-bound-binary-result tuples args bound-idx)))

(defn- full-synchronized-eav-plan
  [context rule-name args]
  (when (and *full-synchronized-eav?*
             (= 2 (count args))
             (nil? (get-in context [:rule-rels rule-name]))
             (every? #{:f}
                     (binding-pattern args (context-bound-vars context))))
    (when-let [{:keys [base links] :as plan}
               (synchronized-eav-rule-plan context rule-name)]
      (let [database (get-in context [:sources '$])
            attrs    (into [(:attr base)] (map :attr) links)]
        (when (and database
                   (db/-searchable? database)
                   (every?
                     #(identical? :db.type/ref
                                  (get-in (db/-schema database)
                                          [% :db/valueType]))
                     attrs))
          (assoc plan :db database))))))

(defn- full-transitive-eav-plan
  [context rule-name args]
  (when (and *full-transitive-eav?*
             (= 2 (count args))
             (nil? (get-in context [:rule-rels rule-name]))
             (every? #{:f}
                     (binding-pattern args (context-bound-vars context))))
    (transitive-ref-plan context rule-name)))

(defn- full-linear-eav-plan
  [context rule-name args]
  (when (and *full-linear-eav?*
             (= 2 (count args))
             (nil? (get-in context [:rule-rels rule-name]))
             (every? #{:f}
                     (binding-pattern args (context-bound-vars context))))
    (when-let [links (linear-eav-rule-path context rule-name)]
      (let [database (get-in context [:sources '$])]
        (when (and (< 1 (count links))
                   database
                   (db/-searchable? database)
                   (db/local-ref-attr-adjacency? database)
                   (not (db/pending-tx-cache? database))
                   (every?
                     #(identical? :db.type/ref
                                  (get-in (db/-schema database)
                                          [(:attr %) :db/valueType]))
                     links))
          {:db        database
           :head-vars (vec (rest (ffirst
                                   (get-in context [:rules rule-name]))))
           :links     links})))))

(defn- bound-synchronized-eav-plan
  [context rule-name args]
  (when (and *bound-synchronized-eav?*
             (= 2 (count args))
             (nil? (get-in context [:rule-rels rule-name])))
    (let [pattern    (binding-pattern args (context-bound-vars context))
          bound-idxs (vec (bound-indices pattern))]
      (when (= 1 (count bound-idxs))
        (let [bound-idx (long (first bound-idxs))]
          (when-let [{:keys [base links] :as plan}
                     (synchronized-eav-rule-plan context rule-name)]
            (let [database (get-in context [:sources '$])
                  attrs    (into [(:attr base)] (map :attr) links)]
              (when (and database
                         (db/-searchable? database)
                         (every?
                           #(identical? :db.type/ref
                                        (get-in (db/-schema database)
                                                [% :db/valueType]))
                           attrs))
                (when-let [bound (singleton-bound-argument
                                   context (nth args bound-idx))]
                  (when-let [traversal-value
                             (db/entid database (:value bound))]
                    (assoc plan
                           :db database
                           :bound-idx bound-idx
                           :bound-value (:value bound)
                           :traversal-value traversal-value)))))))))))

(defn- advances
  "All direct unit advances in a branch, independent of clause order."
  [clauses]
  (into #{}
        (keep
          (fn [clause]
            (when (and (vector? clause)
                       (= 2 (count clause))
                       (seq? (first clause)))
              (let [[[f a b :as call] out] clause
                    in (cond
                         (and (= 'inc f)
                              (= 2 (count call))) a
                         (and (= '+ f)
                              (= 3 (count call)))
                         (cond (= 1 b) a (= 1 a) b))]
                (when (and (shape/free-var? in)
                           (shape/free-var? out))
                  [in out])))))
        clauses))

(defn- round-calls
  "Keep the identity of each call. A predicate pair can have both same-round
  and advancing dependencies, even within one branch."
  [stratum rules]
  (for [target stratum
        [branch [_ & body]] (map-indexed vector (rules target))
        :let [steps (advances body)
              slots (round/head-inputs (rules target) branch)]
        [index clause] (map-indexed vector body)
        :when (sequential? clause)
        :let [source (shape/clause-head clause)]
        :when (stratum source)]
    {:source source :target target :branch branch :clause index
     :edges
     (for [[i x] (map-indexed vector (shape/clause-args clause))
           [j y] (map-indexed vector slots)
           :when (and (shape/free-var? x)
                      (shape/free-var? y))
           offset (cond-> []
                    (= x y) (conj 0)
                    (steps [x y]) (conj 1))]
       [[source i] [target j] offset])}))

(defn- call-offset
  [slots {:keys [edges] :as call}]
  (let [matches (filter (fn [[a b]]
                          (and (slots a)
                               (slots b)))
                        edges)]
    (when (= 1 (count matches))
      (assoc (dissoc call :edges) :offset (last (first matches))))))

(defn- round-candidate
  [stratum calls slots]
  (when (and (= (count stratum) (count slots))
             (= stratum (into #{} (map first) slots)))
    (let [resolved (mapv #(call-offset slots %) calls)]
      (when (every? some? resolved)
        (let [same-round
              (reduce (fn [deps {:keys [source target offset]}]
                        (if (zero? (long offset))
                          (update deps target conj source)
                          deps))
                      (zipmap stratum (repeat #{})) resolved)
              components (tarjans-scc same-round)]
          (when (and (not-any? (fn [[k vs]] (vs k)) same-round)
                     (every? #(= 1 (count %)) components))
            {:positions (into {} slots)
             :order     (mapv first (reverse components))
             :same      same-round
             :calls     resolved}))))))

(defn- nested-call?
  [scc clause]
  (and (seq? clause)
       (#{'and 'or 'or-join 'not 'not-join} (shape/clause-head clause))
       (some #(and (sequential? %)
                   (scc (shape/clause-head %)))
             (tree-seq sequential? seq clause))))

(defn round-plan
  "Infer one round slot per predicate and an offset per recursive call.
  Return nil for ambiguous coordinates, hidden calls or same-round cycles.
  This proves dependencies only. Seeds and bounds need separate checks."
  [stratum rules]
  (let [scc  (set stratum)
        body (mapcat rest (mapcat rules scc))]
    (when (and (seq (advances body))
               (not-any? #(nested-call? scc %) body))
      (let [calls (round-calls scc rules)
            graph (reduce (fn [g [a b]]
                            (-> g
                                (update a (fnil conj #{}) b)
                                (update b (fnil identity #{}))))
                          {} (mapcat :edges calls))
            plans (keep #(round-candidate scc calls %) (tarjans-scc graph))]
        (when (= 1 (count plans)) (first plans))))))

(defn- selected-round
  "A single predicate seeded at zero and advancing on every call has one
  round per delta. A singleton read can retain just the requested round."
  [context args stratum rules]
  (when (and (= 1 (count stratum))
             (or *auto-optimize-temporal* *temporal-elimination*)
             (not *keep-temporal-intermediates*)
             (not (:magic-seeds context)))
    (when-let [{:keys [positions calls]} (round-plan stratum rules)]
      (let [name     (first stratum)
            idx      (positions name)
            branches (rules name)
            updates  (into #{} (map :branch) calls)
            seeds    (keep-indexed #(when-not (updates %1) %2) branches)
            arg      (nth args idx)]
        (when (and (seq seeds)
                   (every? (fn [[head & body]]
                             (some #{[(list 'ground 0) (nth (rest head) idx)]}
                                   body))
                           seeds))
          (let [value (:value (singleton-bound-argument context arg))]
            (when (integer? value)
              [idx value])))))))

(defn- retain-round
  [totals deltas name [idx wanted]]
  ;; The next iteration still consumes the full delta. Keep a selected
  ;; round even if later rounds exist. The caller filters the seed as usual.
  (let [rel (deltas name)]
    (if (and rel
             (= wanted (aget ^objects (first (:tuples rel)) (int idx))))
      deltas
      totals)))

(defn recursive-stratum?
  [stratum deps rule-name]
  (or (< 1 (count stratum))
      ((deps rule-name) rule-name)))

(defn- schedule-rounds
  [rules deps]
  (reduce
    (fn [program scc]
      (if (and (recursive-stratum? scc deps (first scc))
               (some #(clause/aggregate-plan (rules %)) scc))
        (let [plan (round/schedule rules scc (round-plan scc rules))]
          (reduce #(update %1 %2 vary-meta assoc ::clause/rounds plan)
                  program scc))
        program))
    rules (tarjans-scc deps)))

(defn- context-stratum
  "Return the rules, dependency graph, containing SCC (stratum), and whether
   the stratum is recursive for `rule-name` in `context`."
  [context rule-name]
  (let [rules   (:rules context)
        deps    (or (:rules-deps context) (dependency-graph rules))
        sccs    (dependency-sccs deps)
        stratum (some #(when (% rule-name) %) sccs)]
    {:rules      rules
     :deps       deps
     :stratum    stratum
     :recursive? (when stratum
                   (recursive-stratum? stratum deps rule-name))}))

(defn- rename-stratum-rules
  [rules stratum]
  (reduce
    (fn [m rname]
      (assoc m rname (rename-rule (rules rname))))
    {} stratum))

(defn- precompute-stratum-rels
  [context precompute-context deps full-renamed-rules external-heads
   resolve-clause-fn]
  (reduce
    (fn [m rname]
      (let [branches (full-renamed-rules rname)]
        (cond
          (nil? branches)                        m
          (contains? (:rule-rels context) rname) m
          (recursive? deps rname)                m
          ;; A required input can exist only in a predicate/function. Such a
          ;; relation has no unseeded interpretation to precompute globally.
          (and (::clause/required-heads? (meta full-renamed-rules))
               (pos? (clause/required-count branches))) m
          :else
          (let [head-vars (rest (ffirst branches))]
            (assoc m rname
                   (if (clause/aggregate-plan branches)
                     (aggregate/evaluate precompute-context branches head-vars
                                         eval-rule-branch resolve-clause-fn)
                     (solve-stratified* precompute-context
                                        rname
                                        head-vars
                                        resolve-clause-fn)))))))
    {} external-heads))

(defn- build-stratum-seeds
  [context args entry-renamed-branches entry-renamed-head stratum-set
   stratum-recursive?]
  (let [required-indices     (required-seeds entry-renamed-branches
                                             entry-renamed-head context)
        bound-indices        (bound-arg-indices args context)
        ;; When recursion preserves certain head vars unchanged, we can
        ;; safely seed on those bound args (lightweight magic-set style)
        stable-indices       (stable-head-idxs entry-renamed-branches
                                               stratum-set)
        magic-indices        (set/intersection bound-indices stable-indices)
        constant-indices     (into #{}
                                   (keep-indexed
                                     (fn [idx arg]
                                       (when (not (shape/free-var? arg))
                                         idx)))
                                   args)
        stable-const-indices (set/intersection stable-indices
                                               constant-indices)
        ;; Seeding recursive strata with constant arguments can drop
        ;; necessary intermediate bindings (e.g. recursive calls that
        ;; introduce new head values), so only seed on required vars
        ;; when recursion is involved. Constants are also safe if the
        ;; corresponding head var is stable through recursion.
        seed-indices         (sort
                               (if stratum-recursive?
                                 (set/union required-indices magic-indices
                                            stable-const-indices)
                                 (set/union required-indices constant-indices
                                            bound-indices)))
        ;; warm start: only when a single outer relation already covers
        ;; all head vars
        warm-start
        (when (and stratum-recursive?
                   (every? shape/free-var? args))
          (when-let [rel (some #(when (every? (set entry-renamed-head)
                                              (keys (:attrs %)))
                                  %)
                               (:rels context))]
            (project-rule-result rel entry-renamed-head)))
        seed-rels
        (reduce
          (fn [rels idx]
            (let [hv  (nth entry-renamed-head idx)
                  arg (nth args idx)]
              (if (shape/free-var? arg)
                ;; Bind to Outer Context Var
                ;; Filter and extract index in single pass to avoid
                ;; repeated (:attrs rel) lookups
                (let [outer-with-idx (into []
                                           (keep (fn [rel]
                                                   (when-let [idx ((:attrs rel)
                                                                   arg)]
                                                     [rel idx])))
                                           (:rels context))]
                  (if (seq outer-with-idx)
                    (into
                      rels
                      (map (fn [[rel idx]]
                             ;; View: Rename attr
                             (r/relation! {hv 0}
                                          (unique-seeds rel idx))))
                      outer-with-idx)
                    rels))
                ;; Bind to Constant
                (conj rels
                      (r/relation! {hv 0}
                                   (doto (FastList.)
                                     (.add (object-array [arg]))))))))
          [] seed-indices)]
    {:seed-rels  seed-rels
     :warm-start warm-start}))

(defn- partition-stratum-branches
  [renamed-rules-map stratum stratum-set full-renamed-rules]
  (let [base-branches-map
        (reduce
          (fn [m rname]
            (let [branches (renamed-rules-map rname)
                  base     (filterv
                             #(not (recursive-branch? % stratum-set))
                             branches)]
              (if (seq base) (assoc m rname base) m)))
          {} stratum)
        rec-branches-map
        (reduce
          (fn [m rname]
            (let [branches (renamed-rules-map rname)
                  rec      (filterv
                             #(recursive-branch? % stratum-set)
                             branches)]
              (if (seq rec) (assoc m rname rec) m)))
          {} stratum)
        ;; Track recursive dependencies so we can skip work when no
        ;; relevant deltas arrived in an iteration.
        stratum-deps
        (reduce
          (fn [m rname]
            (assoc m rname (reduce
                             (fn [acc branch]
                               (reduce
                                 (fn [acc clause]
                                   (if (sequential? clause)
                                     (let [head (shape/clause-head clause)]
                                       (if (stratum-set head)
                                         (conj acc head)
                                         acc))
                                     acc))
                                 acc (rest branch)))
                             #{} (renamed-rules-map rname))))
          {} stratum)
        empty-stratum-rels
        (zipmap stratum
                (mapv #(empty-rel-for-rule % full-renamed-rules)
                      stratum))]
    {:base-branches-map  base-branches-map
     :rec-branches-map   rec-branches-map
     :stratum-deps       stratum-deps
     :empty-stratum-rels empty-stratum-rels}))

(defn- eval-stratum-base-cases
  [_context rule-name stratum base-branches-map clean-context
   full-renamed-rules seed-rels base-rule-rels warm-start magic-seeds
   stratum-set resolve-clause-fn]
  (let [start-totals
        (reduce
          (fn [acc rname]
            (let [branches (base-branches-map rname)]
              (assoc acc rname (if branches
                                 (eval-rule-body
                                   (assoc clean-context
                                          :rules full-renamed-rules
                                          :rels seed-rels
                                          :rule-totals base-rule-rels)
                                   rname branches resolve-clause-fn)
                                 (empty-rel-for-rule
                                   rname full-renamed-rules)))))
          {} stratum)
        start-totals (if warm-start
                       (update start-totals rule-name
                               #(r/sum-rel warm-start %))
                       start-totals)]
    (if magic-seeds
      (reduce
        (fn [acc [rname seed-rel]]
          (if (and seed-rel
                   (stratum-set rname))
            (let [head-vars (rest (ffirst (full-renamed-rules rname)))
                  seed-rel  (rename-rel-attrs seed-rel head-vars)]
              (update acc rname r/sum-rel seed-rel))
            acc))
        start-totals magic-seeds)
      start-totals)))

(defn- accumulate-history
  "Copy the seed on the first merge. Subsequent totals are private to this
  loop. No iteration reads them as a delta, so append in linear total time."
  [initial totals deltas]
  (reduce-kv
    (fn [acc name delta]
      (let [total (acc name)]
        (if (or (identical? total (initial name))
                (not= (:attrs total) (:attrs delta)))
          (assoc acc name (r/sum-rel total delta))
          (let [^List rows (:tuples total)]
            (.addAll rows ^List (:tuples delta))
            acc))))
    totals deltas))

(defn- preserves-entity?
  "A scalar binding, filter or single-valued lookup on the carried entity
   can produce at most one row per input entity."
  [schema entity clause]
  (cond
    (shape/predicate-clause? clause) true
    (shape/function-clause? clause)
    (and (= 2 (count clause))
         (shape/binding-var? (second clause))
         (not= entity (second clause)))
    (shape/eav-pattern? clause)
    (let [[e attr] clause
          spec     (schema attr)]
      (and (= entity e)
           spec
           (not= :db.cardinality/many (:db/cardinality spec))))
    :else false))

(defn- unique-round-key
  "Selected rounds are disjoint. Prove uniqueness within each round by
   induction from a single seed branch and a single linear update."
  [rules name]
  (let [branches (rules name)
        source   qu/*implicit-source*]
    (when (and (= 2 (count branches))
               (instance? DB source)
               (not (db/pending-tx-cache? source)))
      (let [body   (mapcat rest branches)
            calls  (filter #(= name (shape/clause-head %)) body)
            schema (db/-schema source)]
        (when (= 1 (count calls))
          (let [call (first calls)
                args (shape/clause-args call)]
            (some (fn [[entity input]]
                    (when (and (shape/binding-var? entity)
                               (= entity input)
                               (every? #(or (identical? % call)
                                            (preserves-entity? schema entity %))
                                       body))
                      entity))
                  (map vector (rest (ffirst branches)) args))))))))

(defn- run-stratum-fixpoint
  [start-totals stratum-recursive? stratum clean-context full-renamed-rules
   seed-rels base-rule-rels empty-stratum-rels rec-branches-map stratum-deps
   round-selection magic-threshold resolve-clause-fn]
  (if-not stratum-recursive?
    start-totals
    ;; Maintain seen-sets for deduplication across iterations.
    ;; This is critical for cyclic graphs where the same tuple can be
    ;; reached through paths of different lengths.
    (let [round-key (when (and round-selection
                               (empty? seed-rels))
                      (unique-round-key full-renamed-rules (first stratum)))
          seen-sets
          (when-not round-key
            (reduce
              (fn [m rname]
                (let [init-rel  (start-totals rname)
                      init-size (if-let [^List ts (:tuples init-rel)]
                                  (.size ts)
                                  0)
                      capacity  (max 16 (* 4 ^long init-size))
                      seen      (HashSet. (int capacity))]
                  (r/add-to-seen! init-rel seen)
                  (assoc m rname seen)))
              {} stratum))
          ;; Only precomputed relations supply stable rule totals. The
          ;; recursive inputs below are replaced by each iteration's deltas.
          context (assoc clean-context
                         :round-key round-key
                         :rules full-renamed-rules
                         :rels seed-rels
                         :rule-totals base-rule-rels)
          prepare (fn [_ deltas]
                    (assoc context :rule-rels
                           (merge base-rule-rels empty-stratum-rels deltas)))
          plans   (plan-recursive-branches (prepare nil start-totals)
                                           rec-branches-map)]
      (fixed-point/run! start-totals (vec stratum)
        {:dependencies stratum-deps
         :check! (when timeout/*deadline* timeout/assert-time-left)
         :parallel? (> (count stratum) 1)
         :prepare! prepare
         :evaluate! (fn [iter-context rname]
                      (when-let [branches (plans rname)]
                        (eval-rule-body-with-dedup iter-context rname branches
                                                   resolve-clause-fn
                                                   (get seen-sets rname))))
         :merge! (if round-selection
                   #(retain-round %1 %2 (first stratum) round-selection)
                   #(accumulate-history start-totals %1 %2))
         ;; Check for magic explosion before publishing the next iteration.
         :growth! (when magic-threshold
                    (fn [new-totals]
                      (let [cur-size (magic-rules-size new-totals)]
                        (when (> cur-size ^long magic-threshold)
                          (raise "Magic explosion"
                                 {:type         ::magic-explosion
                                  :current-size cur-size
                                  :threshold    magic-threshold})))))}))))

(defn- solve-stratified*
  [context rule-name args resolve-clause-fn]
  (let [{:keys [rules deps] :as info}
        (context-stratum context rule-name)
        cached-rel (get-in context [:rule-rels rule-name])
        head-vars  (rest (ffirst (rules rule-name)))]
    (if cached-rel
      (map-rule-result cached-rel head-vars args)
      (let [stratum            (:stratum info)
            stratum-recursive? (:recursive? info)]
        (if-not stratum
          (raise "Rule not found in strata" {:rule rule-name})
          (let [stratum-set        (set stratum)
                ;; 1. Rename rules in stratum to avoid collision & freshen vars
                renamed-rules-map  (rename-stratum-rules rules stratum)
                full-renamed-rules (merge rules renamed-rules-map)
                rules-context      (assoc context :rules full-renamed-rules)
                stratum-branches   (mapcat identity (vals renamed-rules-map))
                external-heads     (external-rule-heads stratum-branches
                                                        rules-context
                                                        stratum-set)
                ;; Check if any args are bound (either constants or vars with
                ;; values). If so, skip precomputation - filtering will be more
                ;; efficient.
                has-bound-args?    (some (fn [arg]
                                           (or (not (shape/free-var? arg))
                                               (some #(contains? (:attrs %) arg)
                                                     (:rels context))))
                                         args)
                precompute?        (and stratum-recursive?
                                        (get context :precompute-rule-rels?
                                             true)
                                        (seq external-heads)
                                        (not has-bound-args?))
                precompute-context
                (when precompute?
                  (-> context
                      (assoc :rules full-renamed-rules
                             :rules-deps deps
                             :rels []
                             :precompute-rule-rels? false)
                      (dissoc :magic-seeds)))
                precomputed-rels
                (when precompute?
                  (precompute-stratum-rels context precompute-context deps
                                           full-renamed-rules external-heads
                                           resolve-clause-fn))
                base-rule-rels     (merge (:rule-rels context) precomputed-rels)

                ;; 2. Determine Required Seeds
                entry-renamed-branches
                (renamed-rules-map rule-name)
                entry-renamed-head (rest (ffirst entry-renamed-branches))

                {:keys [seed-rels warm-start]}
                (build-stratum-seeds context args entry-renamed-branches
                                     entry-renamed-head stratum-set
                                     stratum-recursive?)
                round-selection
                (when (and stratum-recursive?
                           has-bound-args?
                           (not warm-start))
                  (selected-round context args stratum renamed-rules-map))

                ;; 3. Build Seed Relations (only for required vars or constants)
                clean-context
                (assoc (select-keys context
                                    [:sources :rule-rels :rules-deps
                                     :magic-seeds])
                       :rules-deps deps
                       :rule-rels base-rule-rels
                       :linear-eav-cache (atom {})
                       :linear-eav-keyed-seen-cache (atom {}))

                ;; Split branches into base (non-recursive) and recursive
                {:keys [base-branches-map rec-branches-map stratum-deps
                        empty-stratum-rels]}
                (partition-stratum-branches renamed-rules-map stratum
                                            stratum-set full-renamed-rules)

                ;; 4. Evaluate Base Cases
                magic-seeds        (:magic-seeds context)
                start-totals       (eval-stratum-base-cases
                                     context rule-name stratum base-branches-map
                                     clean-context full-renamed-rules seed-rels
                                     base-rule-rels warm-start magic-seeds
                                     stratum-set resolve-clause-fn)

                ;; Track initial magic seed size for explosion detection
                init-magic-size    (if magic-seeds
                                     (reduce-kv
                                       (fn [^long acc _ rel]
                                         (let [^List ts (:tuples rel)]
                                           (if ts (+ acc (.size ts)) acc)))
                                       0 magic-seeds)
                                     0)

                magic-threshold    (when (pos? ^long init-magic-size)
                                     (* ^long init-magic-size
                                        ^long c/magic-explosion-factor))

                final-totals
                (run-stratum-fixpoint
                  start-totals stratum-recursive? stratum
                  clean-context full-renamed-rules seed-rels
                  base-rule-rels empty-stratum-rels
                  rec-branches-map stratum-deps round-selection
                  magic-threshold resolve-clause-fn)]
            (map-rule-result (final-totals rule-name)
                             entry-renamed-head args)))))))

(def ^:private no-specialized-rule-result (Object.))

(defn- specialized-rule-result
  [context rule-name args]
  (if-let [plan (bound-transitive-eav-plan context rule-name args)]
    (eval-bound-transitive-eav plan args)
    (if-let [plan (bound-synchronized-eav-plan context rule-name args)]
      (eval-bound-synchronized-eav plan args)
      (if-let [plan (bound-linear-eav-plan context rule-name args)]
        (eval-bound-linear-eav plan args)
        (if-let [plan (full-linear-eav-plan context rule-name args)]
          (or (eval-full-linear-eav plan args)
              no-specialized-rule-result)
          (if-let [plan (full-transitive-eav-plan context rule-name args)]
            (or (eval-full-transitive-eav plan args)
                no-specialized-rule-result)
            (if-let [plan (full-synchronized-eav-plan context rule-name args)]
              (or (eval-full-synchronized-eav plan args)
                  no-specialized-rule-result)
              no-specialized-rule-result)))))))

(defn- lookup-argument
  "Inspect literals and single-row bindings without scanning a domain."
  [context arg]
  (let [value (if (shape/free-var? arg)
                (some (fn [{:keys [attrs tuples]}]
                        (when-some [idx (get attrs arg)]
                          (when (= 1 (count tuples))
                            (aget ^objects (first tuples) (int idx)))))
                      (:rels context))
                arg)]
    (when (or (shape/lookup-ref? value) (keyword? value))
      value)))

(defn- resolve-transitive-args
  "Use the same entity IDs for recursive seeds and final result filtering
   as for edges read from the index. Other rules can carry literal vectors."
  [context rule-name args]
  (let [refs (mapv #(lookup-argument context %) args)]
    (if-let [{database :db} (when (some some? refs)
                              (transitive-ref-plan context rule-name))]
      (mapv (fn [arg ref] (or (when ref (db/entid database ref)) arg))
            args refs)
      args)))

(defn solve-stratified
  [context rule-name args resolve-clause-fn]
  (when (::clause/required-heads? (meta (:rules context)))
    (let [n (clause/required-count (get (:rules context) rule-name))]
      (when (pos? n)
        (let [bound   (context-bound-vars context)
              missing (into #{} (filter #(or (= '_ %)
                                             (and (shape/free-var? %)
                                                  (not (bound %)))))
                            (take n args))]
          (when (seq missing)
            (raise "Insufficient bindings: " missing " must be bound in "
                   (cons rule-name args)
                   {:error :query/where :form (cons rule-name args)
                    :vars missing}))))))
  (let [branches (get (:rules context) rule-name)
        cached   (get (:rule-rels context) rule-name)
        plan     (clause/aggregate-plan branches)
        specialized
        (cond
          (and plan
               (not= (count args) (count (:ops plan))))
          (raise "Arity mismatch for aggregate rule " rule-name
                 {:error :query/where :args args})

          cached
          (map-rule-result cached (rest (ffirst branches)) args)

          (::clause/rounds (meta branches))
          (round/evaluate context rule-name args eval-rule-body
                          eval-rule-branch resolve-clause-fn
                          (and *auto-optimize-temporal*
                               (not *keep-temporal-intermediates*)))

          plan
          (aggregate/evaluate context branches args eval-rule-branch
                              resolve-clause-fn)

          :else
          (or (when *compile-recursive-loops?*
                (scalar/evaluate context branches args))
              (specialized-rule-result context rule-name args)))]
    (if-not (identical? specialized no-specialized-rule-result)
      specialized
        (let [{:keys [rules stratum recursive?]}
              (context-stratum context rule-name)
              args          (if (and recursive?
                                     (= 2 (count args)))
                              (resolve-transitive-args context rule-name args)
                              args)
              bound-vars    (context-bound-vars context)
              base-pattern  (binding-pattern args bound-vars)
              base-bound?   (some #{:b} base-pattern)
              stratum-set   (when stratum (set stratum))
              branches      (when stratum (rules rule-name))
              head-vars     (when branches (rest (ffirst branches)))
              required-idxs (if (and recursive?
                                     branches)
                              (required-seeds branches head-vars context)
                              #{})
              stable-idxs   (if (and recursive?
                                     branches)
                              (stable-head-idxs branches stratum-set)
                              #{})
              bound-idxs    (set (bound-indices base-pattern))
              magic-idxs    (set/intersection bound-idxs stable-idxs)
              seedable-idxs (set/union required-idxs magic-idxs)
            ;; Avoid over-adornment for recursive rules when extra bound args
            ;; would explode magic seeds; only keep seedable bound indices.
              magic-pattern (if (and recursive?
                                     base-bound?
                                     (seq stable-idxs))
                              (mapv (fn [idx p]
                                      (if (and (= p :b)
                                               (contains? seedable-idxs idx))
                                        :b
                                        :f))
                                    (range (count base-pattern))
                                    base-pattern)
                              base-pattern)
              rewrite
              (when (and *magic-rewrite?*
                         recursive?
                         (some #{:b} magic-pattern))
                (plan-magic-rewrite rules rule-name magic-pattern
                                    stratum-set required-idxs))]
        (if rewrite
          (let [{:keys [rules magic-heads goal]} rewrite
                magic-goal    (magic-name goal)
                b-idxs        (vec (bound-indices magic-pattern))
                bound-args    (mapv #(nth args %) b-idxs)
                head-vars     (get magic-heads magic-goal)
                seed-rel      (magic-seed-rel context head-vars bound-args)
                magic-context (-> context
                                  (assoc :rules rules
                                         :rules-deps (dependency-graph rules)
                                         :magic-seeds {magic-goal seed-rel}))]
            (try
              (binding [*magic-rewrite?* false]
                (solve-stratified* magic-context goal args resolve-clause-fn))
              (catch clojure.lang.ExceptionInfo e
                (if (= ::magic-explosion (:type (ex-data e)))
                  ;; Magic caused explosion, retry without magic
                  (binding [*magic-rewrite?* false]
                    (solve-stratified* context rule-name args
                                       resolve-clause-fn))
                  ;; Re-throw other exceptions
                  (throw e)))))
          (binding [*magic-rewrite?* false]
            (solve-stratified* context rule-name args
                               resolve-clause-fn)))))))

;; rewrite

(defn- recursive?
  [deps rule-name]
  (let [sccs    (dependency-sccs deps)
        scc-map (into {} (mapcat (fn [scc] (map #(vector % scc) scc))) sccs)]
    (recursive-stratum? (scc-map rule-name) deps rule-name)))

(defn- rule-needs-set-boundary?
  "A nested rule needs its predicate boundary when evaluating a branch can
   project away bindings, or when branches can derive the same head tuple.
   Inlining through that boundary preserves answers but retains every proof,
   which can multiply dramatically in a downstream join."
  [rules head]
  (let [branches (get rules head)]
    (or (< 1 (count branches))
        (some
          (fn [[head-clause & body-clauses]]
            (let [head-vars (into #{} (filter shape/free-var?)
                                  (shape/clause-args head-clause))
                  body-vars (into
                              #{}
                              (mapcat #(u/walk-collect % shape/free-var?))
                              body-clauses)]
              (not (set/subset? body-vars head-vars))))
          branches))))

(defn- required-heads-rule?
  [rules head]
  (and (::clause/required-heads? (meta rules))
       (pos? (clause/required-count (get rules head)))))

(defn- nested-inlinable-rule?
  "True when a call to `head` from inside another rule expands entirely
   into base clauses: the rule is non-recursive, has one branch that
   projects nothing away, keeps no input contract, and every rule it calls
   is likewise inlinable. Such a call is not a derived relation."
  [context rules deps head]
  (and (not (recursive? deps head))
       (not (clause/aggregate-plan (rules head)))
       (not (required-heads-rule? rules head))
       (not (rule-needs-set-boundary? rules head))
       (every?
         (fn [branch]
           (every?
             (fn [clause]
               (or (not (rule-call? context clause))
                   (nested-inlinable-rule? context rules deps
                                           (shape/clause-head clause))))
             (rest branch)))
         (get rules head))))

(defn- rule-depends-on-derived-relation?
  "True when a branch of `head` calls a rule that keeps its own set boundary
   after expansion. Calls that expand entirely into base clauses do not
   count."
  [context rules deps head]
  (boolean
    (some
      (fn [branch]
        (some #(and (rule-call? context %)
                    (not (nested-inlinable-rule?
                           context rules deps (shape/clause-head %))))
              (rest branch)))
      (get rules head))))

(defn- expand-rule
  [context rules deps src head args]
  (let [branches (rules head)
        expanded
        (mapv
          (fn [branch]
            (let [[head-clause & body-clauses]
                  branch

                  head-vars    (rest head-clause)
                  mapping      (zipmap head-vars args)
                  body-vars    (into
                                 #{}
                                 (mapcat #(u/walk-collect % shape/free-var?))
                                 body-clauses)
                  head-var-set (set head-vars)
                  ;; Each `_` argument gets one fresh variable per branch
                  ;; so all uses of its head variable still join.
                  full-map     (reduce
                                 (fn [mapping v]
                                   (if (or (= '_ (get mapping v))
                                           (not (contains? head-var-set v)))
                                     (assoc mapping v (gensym (name v)))
                                     mapping))
                                 mapping body-vars)
                  new-body     (mapv #(ensure-src-where src %)
                                     (walk/postwalk-replace
                                       full-map body-clauses))]
              (expand-clauses context rules deps new-body true)))
          branches)]
    (if (= 1 (count expanded))
      (first expanded)
      (let [join-vars (filterv shape/free-var? args)]
        [(apply list 'or-join join-vars
                (mapv (fn [ex]
                        (if (and (seq ex)
                                 (nil? (next ex)))
                          (first ex)
                          (cons 'and ex)))
                      expanded))]))))

(defn expand-nonrecursive-rule-call-for-planning
  "Expand one non-recursive rule call for cardinality planning. The expansion
   deliberately crosses the outer rule's set boundary and must therefore
   never be executed as a replacement for the rule relation. Nested rule
   boundaries remain intact."
  [{:keys [rules rules-deps] :as context} clause]
  (when (and (seq rules)
             (rule-call? context clause))
    (let [deps (or rules-deps (dependency-graph rules))
          src  (shape/clause-source clause)
          head (shape/clause-head clause)
          args (shape/clause-args clause)]
      (when-not (or (recursive? deps head)
                    (clause/aggregate-plan (rules head)))
        (expand-rule context rules deps src head args)))))

(defn- expand-clauses
  "Expand non-recursive rules, preserving set-valued boundaries below the
   outermost expansion when a rule can have multiple proofs per head tuple."
  [context rules deps clauses nested-rule?]
  (into
    []
    (mapcat
      (fn [clause]
        (cond+
          :let [src  (shape/clause-source clause)
                head (shape/clause-head clause)
                args (shape/clause-args clause)]

          ;; Non-recursive rule call
          (and (rule-call? context clause)
               (not (recursive? deps head))
               (not (clause/aggregate-plan (rules head)))
               ;; Keep the input contract until the call is evaluated. Its
               ;; body may produce a required variable, which cannot satisfy
               ;; the caller's obligation to supply that argument.
               (not (required-heads-rule? rules head))
               (not (and (rule-needs-set-boundary? rules head)
                         (or nested-rule?
                             (rule-depends-on-derived-relation?
                               context rules deps head)))))
          (expand-rule context rules deps src head args)

          ;; (or ...)
          (and (sequential? head)
               (= 'or (first head)))
          (let [[_ & branches] head]
            [(ensure-src
               src
               (cons
                 'or
                 (mapv
                   (fn [branch]
                     (let [expanded
                           (expand-clauses context rules deps [branch]
                                           nested-rule?)]
                       (if (and (seq expanded)
                                (nil? (next expanded)))
                         (first expanded)
                         (cons 'and expanded))))
                   branches)))])

          ;; (and ...)
          (and (sequential? head)
               (= 'and (first head)))
          (let [[_ & sub-clauses] head]
            [(ensure-src
               src
               (cons 'and
                     (expand-clauses context rules deps sub-clauses
                                     nested-rule?)))])

          ;; (not ...): its head is the symbol, as for not-join.
          (= 'not head)
          [(ensure-src
             src
             (cons 'not
                   (expand-clauses context rules deps args nested-rule?)))]

          ;; not-join
          (= 'not-join head)
          (let [[vars & sub-clauses] args]
            [(ensure-src
               src
               (apply list 'not-join (filterv shape/free-var? vars)
                      (expand-clauses context rules deps sub-clauses
                                      nested-rule?)))])

          ;; (not-join ...)
          (and (sequential? head)
               (= 'not-join (first head)))
          (let [[_ vars & sub-clauses] head]
            [(ensure-src
               src
               (apply list 'not-join (filterv shape/free-var? vars)
                      (expand-clauses context rules deps sub-clauses
                                      nested-rule?)))])

          ;; (or-join ...)
          (and (sequential? head)
               (= 'or-join (first head)))
          (let [[_ vars & branches] head]
            [(ensure-src
               src
               (apply
                 list 'or-join vars
                 (mapv
                   (fn [branch]
                     (let [expanded
                           (expand-clauses context rules deps [branch]
                                           nested-rule?)]
                       (if (and (seq expanded)
                                (nil? (next expanded)))
                         (first expanded)
                         (cons 'and expanded))))
                   branches)))])

          :else [clause])))
    clauses))

(defn- positive-clause?
  "A data pattern, a predicate binding nothing, or a rule call."
  [context clause]
  (or (rule-call? context clause)
      (and (vector? clause)
           (let [x (first clause)
                 c (if (and (symbol? x) (.startsWith (name x) "$"))
                     (rest clause)
                     clause)]
             (or (not (sequential? (first c)))
                 (nil? (next c)))))))

(defn- function-clause?
  "A call binding one scalar variable."
  [clause]
  (and (vector? clause)
       (= 2 (count clause))
       (seq? (first clause))
       (shape/free-var? (second clause))))

(defn- inlinable-clause?
  "A positive clause, a negation of positive clauses, or a function binding
  one variable. A negation binds nothing, so it filters the same rows inside
  or outside a rule boundary; see fresh-outputs? for functions."
  [context clause]
  (let [head (shape/clause-head clause)
        args (shape/clause-args clause)]
    (case head
      not      (every? #(positive-clause? context %) args)
      not-join (every? #(positive-clause? context %) (rest args))
      (or (positive-clause? context clause)
          (function-clause? clause)))))

(defn- fresh-outputs?
  "Whether each function a rule body brings into the expanded `where` binds
  a variable nothing else binds: no other function and no other vector,
  such as a pattern or a join variable list. Its value then reaches the
  rest only as an argument, as through a rule boundary, which never meets
  a bound output. The query's own functions stay as written."
  [where out]
  (let [clauses   #(filter vector? (tree-seq sequential? seq %))
        own       (frequencies (filter function-clause? (clauses where)))
        all       (clauses out)
        ;; Those in out beyond the query's own count came from bodies.
        outputs   (mapcat (fn [[clause n]]
                            (repeat (- (long n) (long (own clause 0)))
                                    (second clause)))
                          (frequencies (filter function-clause? all)))
        bound     (set outputs)]
    (and (= (count outputs) (count bound))
         (not-any? (fn [clause]
                     (and (not (and (function-clause? clause)
                                    (bound (second clause))))
                          (some bound clause)))
                   all))))

(defn- plain-lists
  "Expansion builds seqs with cons; query values must be lists."
  [form]
  (walk/postwalk #(if (and (seq? %) (not (list? %))) (apply list %) %) form))

(defn- distribute-union
  "Rewrite `A (or-join v b1 b2) C` as `(or-join V (and A b1 C) (and A b2 C))`
  when the other clauses are positive and no branch's own variable occurs in
  them. V holds every variable of those clauses and v, so the union of the
  branches equals the original conjunction, and each branch plans like a
  query with that body alone. Return nil when it does not apply."
  [context where]
  (let [union? #(and (seq? %) (= 'or-join (first %)))
        [union & more] (filter union? where)
        others (remove union? where)]
    (when (and union
               (nil? more)
               (every? #(and (vector? %) (positive-clause? context %))
                       others))
      (let [[_ vars & branches] union
            free  #(set (u/walk-collect % shape/free-var?))
            used  (into #{} (mapcat free) others)
            outer (into (set vars) used)
            [before after] (split-with (complement union?) where)]
        (when (every? #(empty? (set/intersection
                                 used (set/difference (free %) (set vars))))
                      branches)
          [(apply list 'or-join (vec (sort outer))
                  (map (fn [branch]
                         (apply list 'and
                                (concat before
                                        (if (and (seq? branch)
                                                 (= 'and (first branch)))
                                          (rest branch)
                                          [branch])
                                        (rest after))))
                       branches))])))))

(defn- distribute-negations
  "Rewrite `(not (or-join v b1 b2))` as `(not b1) (not b2)`: no row
  matches the union when none matches a branch. Expansion gives each
  branch its own variables beyond v, so each negation keeps its own."
  [where]
  (into []
        (mapcat
          (fn [clause]
            (let [[op union & more] (when (seq? clause) clause)]
              (if (and (= 'not op)
                       (nil? more)
                       (seq? union)
                       (= 'or-join (first union)))
                (map (fn [branch]
                       (apply list 'not
                              (if (and (seq? branch)
                                       (= 'and (first branch)))
                                (rest branch)
                                [branch])))
                     (drop 2 union))
                [clause]))))
        where))

(defn inline-calls
  "Expand rule calls in raw `where` clauses as `rewrite` does before native
   planning, and return the result only when it calls no rule, else nil.
   Rule bodies may hold data patterns, predicates, negations of these, and
   calls of such rules. A rule with several bodies inlines only as the
   whole `where`: one `or-join` with the other clauses in every branch. No
   function or union in a body can bind a value a rule boundary would treat
   differently. A negated call distributes over the bodies, one negation
   each. Calls must pass variables or `_`: a constant would replace a
   variable the body binds."
  [rules where]
  (let [parsed  (parse-rules rules)
        context {:rules parsed}
        calls   #(filter (fn [x] (rule-call? context x))
                         (tree-seq sequential? seq %))
        heads   (loop [heads #{} pending (map shape/clause-head (calls where))]
                  (if-let [[head & more] (seq pending)]
                    (if (contains? heads head)
                      (recur heads more)
                      (recur (conj heads head)
                             (into more (map shape/clause-head)
                                   (mapcat #(calls (rest %))
                                           (parsed head)))))
                    heads))
        bodies  (mapcat #(map rest (parsed %)) heads)]
    (when (and (every? #(every? (partial inlinable-clause? context) %) bodies)
               (every? #(every? (fn [arg]
                                  (or (shape/free-var? arg) (= '_ arg)))
                                (shape/clause-args %))
                       (concat (calls where) (mapcat calls bodies))))
      (let [out (distribute-negations
                  (expand-clauses context parsed (dependency-graph parsed)
                                  where false))
            union? #(and (seq? %) (= 'or-join (first %)))]
        ;; A rule with several bodies inlines only when its union distributes:
        ;; an or-join left among other clauses can plan worse than the call.
        (when (and (empty? (calls out))
                   (fresh-outputs? where out))
          (some-> (if (and (some #(next (parsed %)) heads)
                           (some union? (tree-seq sequential? seq out)))
                    (distribute-union context out)
                    out)
                  plain-lists))))))

(defn rewrite
  "optimization that pulls out non-recursive rules"
  [{:keys [rules rules-deps] :as context}]
  (if (empty? rules)
    context
    (let [deps      (or rules-deps (dependency-graph rules))
          old-where (get-in context [:parsed-q :qorig-where])
          new-where (expand-clauses
                      context rules deps old-where false)]
      (-> context
          ;; Expansion changes clauses, not rule definitions. Reuse their
          ;; graph together with its already computed stratification state.
          (assoc :rules-deps deps)
          (assoc-in [:parsed-q :qorig-where] new-where)
          (assoc-in [:parsed-q :qwhere] (dp/parse-where new-where))))))

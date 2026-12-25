;;
;; Copyright (c) Huahai Yang. All rights reserved.
;; The use and distribution terms for this software are covered by the
;; Eclipse Public License 2.0 (https://opensource.org/license/epl-2-0)
;; which can be found in the file LICENSE at the root of this distribution.
;; By using this software in any fashion, you are agreeing to be bound by
;; the terms of this license.
;; You must not remove this notice, or any other, from this software.
;;
(ns ^:no-doc datalevin.query.execute.late
  "Late-clause ordering, branch estimates, and indexed producer selection."
  (:refer-clojure :exclude [update assoc])
  (:require
   [datalevin.constants :as c]
   [datalevin.datom :as dd]
   [datalevin.db :as db]
   [datalevin.index :as idx]
   [datalevin.inline :refer [update assoc]]
   [datalevin.join :as j]
   [datalevin.parser :as dp]
   [datalevin.query.optimizer.allowance :as allowance]
   [datalevin.query.optimizer.evidence :as evidence]
   [datalevin.query.optimizer.lookup :as lookup]
   [datalevin.query.optimizer.memo :as memo]
   [datalevin.query.optimizer.or-branches :as branches]
   [datalevin.query.optimizer.requirements :as req]
   [datalevin.query.optimizer.schedule :as schedule]
   [datalevin.query.shape :as shape]
   [datalevin.query.optimizer.range :as qor]
   [datalevin.query.parallel :as parallel]
   [datalevin.query.plan :as qplan]
   [datalevin.query.resolve :as qresolve]
   [datalevin.relation :as r]
   [datalevin.util :as u :refer [saturating-add]])
  (:import
   [datalevin.db DB]
   [java.util List]))

(defn- late-rule-call?
  [rules clause]
  (let [clause (shape/strip-clause-source clause)
        head   (when (sequential? clause) (first clause))]
    (and (symbol? head)
         (contains? rules head))))

(defn- bound-rule-arg-count
  ^long [bound clause]
  (count
    (filter
      (fn [arg]
        (if (shape/binding-var? arg)
          (contains? bound arg)
          (not (shape/placeholder? arg))))
      (shape/clause-args clause))))

(defn- connect-vars
  "A binding joins its input relation with any relation holding its output."
  [groups vars]
  (if (seq vars)
    (let [touches? #(some vars %)]
      (conj (filterv (complement touches?) groups)
            (reduce into vars (filter touches? groups))))
    groups))

(defn- product-call?
  "Calls multiply their argument relations before evaluation. An already
  bound output serves as an equijoin key after the call."
  [groups clause]
  (let [form (shape/pattern-form clause)]
    (and (shape/call-clause? form)
         (let [args (shape/collect-fn-arg-vars (next (first form)))]
           (some? (next (filter #(some args %) groups)))))))

(defn- best-ready-late-clause
  "Prefer local filters, bindings and constrained lookups. Within a rule class,
  prefer more bound arguments. Source order breaks any remaining tie."
  [bound rules todo ready groups]
  ;; A computed key may take several local bindings to join two groups.
  ;; Defer products at candidate generation so replay cannot choose one
  ;; before the key. Readiness already excludes calls behind source guards.
  ;; If every choice needs a product, keep the first ready clause in
  ;; source order so a later filter cannot hide an earlier call's error.
  (let [eligible
        (if (and (next groups)
                 (next ready))
          (or (seq (remove #(product-call? groups (:clause (nth todo %)))
                           ready))
              [(first ready)])
          ready)
        choices
        (mapv (fn [idx]
                (let [{:keys [clause provides]} (nth todo idx)
                      form                      (shape/pattern-form clause)
                      rule?                     (late-rule-call? rules clause)
                      n     (if rule? (bound-rule-arg-count bound clause) 0)
                      rank  (cond
                              (every? bound provides)
                              (if (shape/predicate-clause? form) 0 1)
                              rule? (if (pos? n) 3 5)
                              (and (seq rules)
                                   (shape/variable-eav-pattern? form)
                                   (not-any? bound provides)) 4
                              :else 2)]
                  {:idx idx :clause clause :rank rank :bound n}))
              eligible)
        ;; Reserve enough room between classes for any rule arity.
        stride (inc (long (reduce max 0 (map :bound choices))))
        price  (fn [{:keys [rank bound]}]
                 {:cost (- (* stride (long rank)) (long bound)) :size 1})]
    (or (:idx (schedule/next-clause :resolve-clause (mapv :clause todo)
                                    choices price))
        (first eligible))))

(defn sort-late-clauses
  ([initial-bound rules clauses]
   (sort-late-clauses initial-bound rules clauses {}))
  ([initial-bound rules clauses sources]
   (sort-late-clauses initial-bound rules clauses sources []))
  ([initial-bound rules clauses sources groups]
   (loop [bound initial-bound
          groups groups
          todo  (req/clause-entries initial-bound
                                    {:rules rules :sources sources} clauses)
          acc   []]
     (if (empty? todo)
       (mapv :clause acc)
       (if-let [ready (seq (req/ready-clause-indices bound todo))]
         (let [idx (best-ready-late-clause bound rules todo ready groups)
               {:keys [provides requires] :as entry} (nth todo idx)]
           (recur (into bound provides)
                  (connect-vars groups (into (or provides #{}) requires))
                  (u/vec-remove todo idx)
                  (conj acc entry)))
         (mapv :clause (into acc todo)))))))

(defn- planned-step-vars
  [step]
  (shape/collect-vars (:cols step)))

(defn- planned-relations [{:keys [plan rels]}]
  (concat (map #(set (keys (:attrs %))) rels)
          (for [[_src components] plan
                plans components
                :let [step (some-> plans last :steps last)]
                :when step]
            (planned-step-vars step))))

(defn planned-bound-vars [context]
  (reduce into #{} (planned-relations context)))

(defn sort-planned-late-clauses
  [{:keys [late-clauses rules] :as context}]
  (if (seq late-clauses)
    (let [groups   (reduce connect-vars [] (planned-relations context))
          bound    (reduce into #{} groups)
          clauses  (sort-late-clauses
                     bound rules late-clauses (:sources context) groups)
          prefixes (:range-proven-prefixes context)]
      (assoc context :late-clauses
             (if (seq prefixes)
               (qor/defer-prefix-projections clauses prefixes bound)
               clauses)))
    context))

(defn- context-bound-values
  [context sym]
  (when-let [{:keys [attrs tuples]}
             (some #(when (contains? (:attrs %) sym) %) (:rels context))]
    (let [idx (long (attrs sym))]
      (into #{}
            (map (fn [^objects tuple] (aget tuple idx)))
            tuples))))

(defn- constant-ground-binding?
  [clause]
  (when (and (vector? clause)
             (= 2 (count clause)))
    (let [[call binding] clause]
      (and (sequential? call)
           (u/sym-name-eqs (first call) "ground")
           (empty? (shape/collect-vars call))
           (shape/binding-var? binding)))))

(defn- branch-indexed-producer
  [branch default-source]
  (let [clauses (shape/branch-clauses branch)
        producers
        (keep-indexed
          (fn [idx clause]
            (when-let [producer (shape/variable-eav-pattern-parts
                                  clause default-source)]
              (assoc producer :idx idx)))
          clauses)]
    (when (= 1 (count producers))
      (let [{:keys [idx] :as producer} (first producers)]
        (when (every? constant-ground-binding?
                      (u/remove-idxs #{idx} clauses))
          (dissoc producer :idx))))))

(defn- indexed-or-union
  [context clause entity]
  (when (shape/or-join-form? clause)
    (let [body   (shape/strip-clause-source clause)
          source (shape/clause-source clause '$)]
      (when (and (vector? (second body))
                 (not (vector? (first (second body))))
                 (<= 2 (count (nnext body))))
        (let [vars      (set (second body))
              bound     (qresolve/bound-vars context)
              producers (mapv #(branch-indexed-producer % source)
                              (nnext body))]
          (when (and (every? some? producers)
                     (contains? vars entity)
                     (every? #(= entity (:entity %)) producers)
                     (every? #(contains? vars (:value %)) producers)
                     (apply = (map (juxt :source :attr) producers))
                     (every? #(= 1 (count (context-bound-values
                                           context (:value %))))
                             producers)
                     (every? #(= 1 (count (context-bound-values context %)))
                             (filter bound vars)))
            {:clause    clause
             :entity    entity
             :source    (:source (first producers))
             :attr      (:attr (first producers))
             :producers producers}))))))

(defn- count-pattern
  ^long [source [e attr value :as pattern]]
  (parallel/check!)
  (if (instance? DB source)
    (evidence/scan-size
      (evidence/planner-population source e {:attr attr :val value}))
    (long (db/-count source pattern))))

(defn- admit-counts? [source attr purpose ^long positions]
  (and (evidence/admit-sample? source purpose {:attribute attr
                                               :positions positions})
       (allowance/admit! :positions purpose positions)))

(defn- indexed-fanout
  ^long [source attr values]
  (reduce
    (fn [^long total value]
      (let [pattern (qresolve/resolve-pattern-lookup-refs
                      source [nil attr value])]
        (saturating-add total (count-pattern source pattern))))
    0
    values))

(def ^:const ^:private ^long late-or-join-branch-probe-limit 100000)

(def ^:const ^:private ^long late-or-join-exact-count-limit 8)

(defn- late-bound-term
  [context term]
  (cond
    (shape/binding-var? term)
    (when-let [{:keys [attrs tuples]}
               (some #(when (contains? (:attrs %) term) %)
                     (:rels context))]
      (let [n (.size ^List tuples)]
        (if (<= n late-or-join-exact-count-limit)
          (let [values (into #{}
                             (map (fn [^objects tuple]
                                    (aget tuple (long (attrs term)))))
                             tuples)]
            {:probes (count values) :values values})
          ;; A large relation's row count is a cheap conservative proxy for
          ;; distinct bound values. Avoid materializing a set merely to choose
          ;; the next branch pattern; the lookup itself will deduplicate it.
          {:probes n})))

    (or (nil? term) (= '_ term) (shape/placeholder? term)) nil

    :else {:probes 1 :values #{term}}))

(defn- late-indexed-side-fanout
  [source attr side {:keys [probes values]}]
  (let [probes (long probes)]
    (when (and (<= probes late-or-join-branch-probe-limit)
               (admit-counts? source attr :branch-pattern
                              (if values probes 1)))
      (try
        (if (some? values)
          {:fanout
           (reduce
             (fn [^long total value]
               (let [pattern  (if (identical? side :entity)
                                [value attr nil]
                                [nil attr value])
                     resolved (qresolve/resolve-pattern-lookup-refs
                                source pattern)]
                 (saturating-add total (count-pattern source resolved))))
             0 values)
           :confidence :counted}
          (let [scan-count (count-pattern source [nil attr nil])
                estimated  (long
                             (Math/ceil
                               (* (double probes)
                                  (double c/magic-link-ratio))))]
            {:fanout     (min scan-count estimated)
             :confidence :heuristic}))
        ;; Planning must not surface lookup-ref or storage errors from a clause
        ;; that normal source-order execution may never reach.
        (catch InterruptedException e (throw e))
        (catch Exception e
          (when (or (= :query/timeout (:type (ex-data e)))
                    (instance? java.util.concurrent.CancellationException e))
            (throw e))
          (parallel/check!)
          nil)))))

(defn- cached-late-side-estimate
  [cache source-sym source attr side {:keys [probes values]}]
  (let [key [source-sym attr side probes values]
        m   @cache]
    (if (contains? m key)
      (get m key)
      (let [{:keys [fanout confidence]}
            (late-indexed-side-fanout
              source attr side {:probes probes :values values})
            result (when (some? fanout)
                     {:side       side
                      :probes     probes
                      :fanout     (long fanout)
                      :confidence confidence
                      :cost       (lookup/probe-cost probes (long fanout))})]
        (vswap! cache assoc key result)
        result))))

(defn- cheaper-estimate
  [best candidate]
  (if (< (double (or (:rank-cost candidate) (:cost candidate)))
         (double (or (:rank-cost best) (:cost best))))
    candidate
    best))

(defn- comparable-estimates
  [estimates]
  (let [all-counted? (every? #(identical? :counted (:confidence %))
                             estimates)]
    (mapv
      (fn [{:keys [probes cost] :as estimate}]
        (assoc estimate :rank-cost
               (if all-counted?
                 cost
                 (let [fanout (long
                                (Math/ceil
                                  (* (double probes)
                                     (double c/magic-link-ratio))))]
                   (lookup/probe-cost probes fanout)))))
      estimates)))

(defn- late-branch-pattern-estimate
  [context cache idx clause]
  (when-let [{:keys [source entity attr value]}
             (shape/eav-pattern-parts clause '$)]
    (let [source-db (get (:sources context) source)]
      (when (and source-db
                 (db/-searchable? source-db)
                 (not (and (shape/binding-var? entity)
                           (= entity value))))
        (let [entity-term (late-bound-term context entity)
              value-term  (late-bound-term context value)
              estimates
              (cond-> []
                (some? entity-term)
                (conj (cached-late-side-estimate
                        cache source source-db attr :entity entity-term))

                (some? value-term)
                (conj (cached-late-side-estimate
                        cache source source-db attr :value value-term)))
              estimates   (->> estimates (filterv some?) comparable-estimates)]
          (when (seq estimates)
            (assoc (reduce cheaper-estimate estimates)
                   :idx idx :clause clause)))))))

(defn- ready-pattern-run
  [pending ready first-ready]
  (let [ready (set ready)]
    (loop [idx    (long first-ready)
           result []]
      (if (and (< idx (long (count pending)))
               (contains? ready idx)
               (shape/eav-pattern-parts (nth pending idx) '$))
        (recur (u/long-inc idx) (conj result idx))
        result))))

(defn- explain-late-or-join-choice
  [or-clause pending first-ready selected estimates]
  (when qplan/*explain*
    (vswap! qplan/*explain* update :late-or-join-branch-decisions
            (fnil conj [])
            {:or-join        or-clause
             :from-index     first-ready
             :selected-index (:idx selected)
             :physical-ir    (:physical-ir selected)
             :from-clause    (nth pending first-ready)
             :selected-clause (:clause selected)
             :alternatives
             (mapv #(select-keys % [:idx :clause :side :probes :fanout
                                    :confidence :cost :rank-cost])
                   estimates)})))

(defn late-or-join-branch-selector
  [or-clause]
  (let [cache (volatile! {})]
    (fn [context pending ready]
      (let [first-ready (first ready)
            run         (ready-pattern-run pending ready first-ready)
            estimates   (->> run
                             (keep #(late-branch-pattern-estimate
                                      context cache % (nth pending %)))
                             vec
                             comparable-estimates)]
        (if (and (seq estimates)
                 (= first-ready (:idx (first estimates))))
          (if-let [selected (schedule/next-clause
                              :branch-pattern pending estimates
                              #(hash-map :cost (:rank-cost %)
                                         :size (:fanout %)))]
            (do
              (when (not= first-ready (:idx selected))
                (explain-late-or-join-choice or-clause pending first-ready
                                             selected estimates))
              (:idx selected))
            first-ready)
          first-ready)))))

(defn- isolated-union-switch-cost
  ^double [context clause ^long fanout ^double producer-cost]
  (let [vars           (shape/or-join-vars clause)
        bound          (qresolve/bound-vars context)
        new-width      (count (remove bound vars))
        projection-cost
        (* (double fanout)
           (+ (double c/magic-cost-hash-join-output-tuple)
              (* (double new-width)
                 (double c/magic-cost-hash-join-output-cell))))
        follow-up-cost (lookup/probe-cost fanout fanout)]
    (+ producer-cost projection-cost follow-up-cost)))

(def ^:private no-range-bound (Object.))

(defn- scalar-range-bound
  [context term]
  (cond
    (shape/binding-var? term)
    (let [values (context-bound-values context term)]
      (if (= 1 (count values)) (first values) no-range-bound))

    (and (some? term)
         (not (coll? term))
         (empty? (shape/collect-vars term)))
    term

    :else
    no-range-bound))

(defn- range-boundary
  [context value clause]
  (when (and (vector? clause)
             (= 1 (count clause)))
    (let [pred (first clause)]
      (when (and (sequential? pred)
                 (= 3 (count pred)))
        (let [[f left right] pred
              value-left?    (= value left)
              value-right?   (= value right)]
          (when (not= value-left? value-right?)
            (let [bound (scalar-range-bound
                          context (if value-left? right left))]
              (when-not (identical? bound no-range-bound)
                (cond
                  (u/sym-name-eqs f "<")
                  {:side     (if value-left? :upper :lower)
                   :endpoint [:open bound]}

                  (u/sym-name-eqs f "<=")
                  {:side     (if value-left? :upper :lower)
                   :endpoint [:closed bound]}

                  (u/sym-name-eqs f ">")
                  {:side     (if value-left? :lower :upper)
                   :endpoint [:open bound]}

                  (u/sym-name-eqs f ">=")
                  {:side     (if value-left? :lower :upper)
                   :endpoint [:closed bound]})))))))))

(defn- query-result-var?
  [context sym]
  (let [{:keys [qfind qwith qhaving]} (:parsed-q context)]
    (or (some #{sym} (when qfind (dp/find-vars qfind)))
        (some #(= sym (:symbol %))
              (concat qwith (dp/collect-vars-distinct qhaving))))))

(defn- match-range-comparisons
  [context pending idx source-db {:keys [value] :as producer} vt]
  ;; Only the two comparisons may consume the value. Stop at the third
  ;; other use before resolving any bound terms.
  (let [uses (into [] (comp (keep-indexed
                              (fn [i candidate]
                                (when (and (not= i idx)
                                           (contains? (shape/collect-vars
                                                        candidate) value))
                                  i)))
                            (take 3)) pending)]
    (when (= 2 (count uses))
      (let [[i j] uses
            left  (nth pending i)
            right (nth pending j)]
        (when-let [a (range-boundary context value left)]
          (when-let [b (range-boundary context value right)]
            (when (not= (:side a) (:side b))
              (let [[lower upper] (if (= :lower (:side a)) [a b] [b a])
                    clause        (nth pending idx)
                    bounds        [(:endpoint lower) (:endpoint upper)]]
                (when (every? #(qor/exact-inequality-bound? vt (second %))
                              bounds)
                  (assoc producer
                         :kind :indexed-range
                         :source-db source-db
                         :pattern-clause clause
                         :predicate-clauses [left right]
                         :selected-idxs [idx i j]
                         :selected-clauses [clause left right]
                         :range bounds))))))))))

(defn- indexed-range-candidate
  [context pending current-entity idx clause]
  (when-let [{:keys [source entity attr value] :as producer}
             (shape/variable-eav-pattern-parts clause '$)]
    (when (= entity current-entity)
      (let [source-db (get (:sources context) source)]
        (when (and source-db
                   (db/-searchable? source-db))
          (let [field (get (db/-schema source-db) attr)]
            (when (and field
                       (not (:db/noindex field))
                       (not (identical? :db.cardinality/many
                                        (:db/cardinality field)))
                       (qor/exact-inequality-range? (idx/value-type field))
                       (not (contains? (qresolve/bound-vars context) value))
                       (not (query-result-var? context value)))
              (match-range-comparisons context pending idx source-db
                                       producer (idx/value-type field)))))))))

(defn- indexed-range-fanout
  [source attr [[lower-kind lower] [upper-kind upper]]]
  (let [^long comparison (dd/compare-with-type lower upper)]
    (if (or (pos? comparison)
            (and (zero? comparison)
                 (or (identical? lower-kind :open)
                     (identical? upper-kind :open))))
      0
      (let [inclusive (long (db/-index-range-size source attr lower upper))
            lower-n   (if (identical? lower-kind :open)
                        (indexed-fanout source attr [lower])
                        0)
            upper-n   (if (identical? upper-kind :open)
                        (indexed-fanout source attr [upper])
                        0)]
        (max 0 (- inclusive lower-n upper-n))))))

(defn- isolated-range-switch-cost
  ^double [^long fanout ^double producer-cost]
  (let [materialization-cost
        (* (double fanout)
           (+ (double c/magic-cost-hash-join-output-tuple)
              (double c/magic-cost-hash-join-output-cell)))
        follow-up-cost (lookup/probe-cost fanout fanout)]
    (+ producer-cost materialization-cost follow-up-cost)))

(defn- bound-pattern-producer
  [context clause]
  (when-let [{:keys [source entity value] :as producer}
             (shape/variable-eav-pattern-parts clause '$)]
    (let [bound  (qresolve/bound-vars context)
          source (get (:sources context) source)]
      (when (and source
                 (db/-searchable? source)
                 (not (get-in (db/-schema source)
                              [(:attr producer) :db/noindex]))
                 (not (contains? bound entity))
                 (contains? bound value))
        (assoc producer :source-db source)))))

(defn- union-producer-estimate
  [context {:keys [source attr producers] :as union}]
  (when-let [source-db (get (:sources context) source)]
    (when (and (db/-searchable? source-db)
               (not (get-in (db/-schema source-db) [attr :db/noindex]))
               (admit-counts? source-db attr :indexed-union (count producers)))
      (let [{:keys [probes output]}
            (reduce
              (fn [{:keys [^long probes ^long output]} producer]
                (let [values (context-bound-values context (:value producer))]
                  {:probes (saturating-add probes (long (count values)))
                   :output (saturating-add
                             output (indexed-fanout source-db attr values))}))
              {:probes 0 :output 0}
              producers)]
        (assoc union :probe-count probes :fanout output)))))

(defn- indexed-union-alternatives
  [context pending entity legal?]
  (keep-indexed
    (fn [idx candidate]
      (when (pos? (long idx))
        (when-let [union (when (and (shape/or-join-form? candidate)
                                    (legal? [idx]))
                           (indexed-or-union context candidate entity))]
          (when-let [estimate (union-producer-estimate context union)]
            (assoc estimate
                   :kind             :indexed-union
                   :selected-idxs    [idx]
                   :selected-clauses [candidate])))))
    pending))

(defn- indexed-range-alternatives
  [context pending entity legal?]
  (keep-indexed
    (fn [idx candidate]
      (when (pos? (long idx))
        (when-let [{:keys [source-db attr range] :as producer}
                   (indexed-range-candidate
                     context pending entity idx candidate)]
          (when (and (legal? (:selected-idxs producer))
                     (admit-counts? source-db attr :indexed-range
                                    (inc (count (filter #(= :open (first %))
                                                        range)))))
            (assoc producer :fanout
                   (indexed-range-fanout source-db attr range))))))
    pending))

(defn- producer-price [context {:keys [kind clause probe-count fanout]}]
  (let [n      (long fanout)
        cost   (if (= kind :indexed-range)
                 (* (double n) (double c/magic-cost-init-scan-e))
                 (lookup/probe-cost probe-count n))
        total  (case kind
                 :bound-pattern cost
                 :indexed-union
                 (isolated-union-switch-cost context clause n (double cost))
                 :indexed-range (isolated-range-switch-cost n (double cost)))]
    {:size n :cost total :cost-breakdown {:producer cost}}))

(defn- late-producer-decision
  "Report the incumbent and its cheapest valid rival. Execution reads
  the bound kernel directly, independently of the explanation."
  [{:keys [selected alternatives]}]
  (let [[pattern & rivals] alternatives
        rival   (memo/winner rivals)
        base    (get-in pattern [:plan :producer])
        other   (get-in rival [:plan :producer])
        program (get-in selected [:plan :physical-ir])
        common  {:strategy
                 (case (:kind selected)
                   :indexed-union :indexed-union-first
                   :indexed-range :indexed-range-first
                   :bound-pattern :bound-pattern-first)
                 :physical-ir    program
                 :entity         (:entity base)
                 :bound-pattern  (:clause base)
                 :pattern-probes (:probe-count base)
                 :pattern-fanout (:size pattern)
                 :pattern-cost   (:cost pattern)}]
    (case (:kind rival)
      :indexed-union
      (assoc common
             :indexed-union     (:clause other)
             :union-probes      (:probe-count other)
             :union-fanout      (:size rival)
             :union-cost        (get-in rival [:cost-breakdown :producer])
             :union-switch-cost (:cost rival))

      :indexed-range
      (assoc common
             :range-pattern     (:pattern-clause other)
             :range-predicates  (:predicate-clauses other)
             :indexed-range     (:range other)
             :range-fanout      (:size rival)
             :range-cost        (get-in rival [:cost-breakdown :producer])
             :range-switch-cost (:cost rival))
      common)))

(defn- bind-producer [context bound memo plan]
  (let [{:keys [source producers] :as producer} (:producer plan)
        labels (when (= :indexed-union (:kernel plan))
                 (branches/labeled-postings
                   (get (:sources context) source) producer bound
                   (mapv #(first (context-bound-values context (:value %)))
                         producers)))
        choice (assoc plan :decision (late-producer-decision memo))]
    (if labels
      (-> choice
          (assoc-in [:producer :labels] labels)
          (assoc-in [:decision :disjoint-labels?] true))
      choice)))

(defn cheaper-late-producer
  ([context pending]
   (cheaper-late-producer context pending #{:indexed-union :indexed-range}))
  ([context pending kinds]
   (let [clause (first pending)]
     (when-let [{:keys [entity attr source-db value]}
                (bound-pattern-producer context clause)]
       (let [bound   (qresolve/bound-vars context)
             entries (delay (req/clause-entries bound context pending))
             legal?  #(req/legal-prefix? bound @entries %)
             alternatives
             (concat
               (when (contains? kinds :indexed-union)
                 (indexed-union-alternatives context pending entity legal?))
               (when (contains? kinds :indexed-range)
                 (indexed-range-alternatives context pending entity legal?)))]
         ;; Count the incumbent only if a compatible producer is waiting.
         (when (seq alternatives)
           (when-let [values (context-bound-values context value)]
             (when (admit-counts? source-db attr :bound-pattern (count values))
               (let [base    {:kind :bound-pattern :entity entity :clause clause
                              :selected-idxs [0] :selected-clauses [clause]
                              :probe-count (count values)
                              :fanout (indexed-fanout source-db attr values)}
                     choices (cons base (reverse alternatives))
                     memo    (schedule/choose entity pending choices
                                              #(producer-price context %))]
                 (when-let [plan (get-in memo [:selected :plan])]
                   (bind-producer context bound memo plan)))))))))))

(defn- resolve-isolated-union
  [context clause]
  (let [vars       (shape/or-join-vars clause)
        bound      (qresolve/bound-vars context)
        bound-vars (filterv bound vars)
        new-vars   (filterv (complement bound) vars)
        seed-rels
        (keep
          (fn [rel]
            (let [rel-vars (filterv #(contains? (:attrs rel) %) bound-vars)]
              (when (seq rel-vars)
                (r/project-distinct rel rel-vars))))
          (:rels context))
        seed-rel   (if (< 1 (count seed-rels))
                     (reduce j/hash-join seed-rels)
                     (first seed-rels))
        resolved   (qresolve/resolve-clause
                     (assoc context :rels [seed-rel]) clause)
        union-rel  (if (< 1 (count (:rels resolved)))
                     (reduce j/hash-join (:rels resolved))
                     (first (:rels resolved)))
        projected  (r/project-distinct union-rel new-vars)]
    ;; The bound seed variables have already constrained the union. Keeping
    ;; them on the new relation would eagerly cross-product the union with an
    ;; unrelated outer relation that happens to carry the same singleton.
    (update context :rels conj projected)))

(defn isolated-union-context
  [context {:keys [labels clause source entity attr]}]
  (if-let [{:keys [outputs branches]} labels]
    (let [database (get (:sources context) source)
          attrs    (zipmap outputs (range))
          branch   (fn [[key values]]
                     (let [rows (db/-search-tuples database [nil attr key])
                           tags (r/single-tuples (object-array values))]
                       (r/prod-rel (r/relation! {entity 0} rows)
                                   (r/relation! attrs tags))))]
      (update context :rels conj (transduce (map branch) r/sum-rel branches)))
    (resolve-isolated-union context clause)))

(defn isolated-range-context
  [context {:keys [entity attr range source-db]}]
  (let [tuples (db/-init-tuples-list source-db attr [range] nil false)]
    (update context :rels conj (r/relation! {entity 0} tuples))))

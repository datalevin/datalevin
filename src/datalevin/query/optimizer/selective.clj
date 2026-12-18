;;
;; Copyright (c) Huahai Yang. All rights reserved.
;; The use and distribution terms for this software are covered by the
;; Eclipse Public License 2.0 (https://opensource.org/license/epl-2-0)
;; which can be found in the file LICENSE at the root of this distribution.
;; By using this software in any fashion, you are agreeing to be bound by
;; the terms of this license.
;; You must not remove this notice, or any other, from this software.
;;
(ns ^:no-doc datalevin.query.optimizer.selective
  "Cost-based selection of value lookups and rule anchors to materialize
  before join planning."
  (:require
   [clojure.set :as set]
   [datalevin.db :as db]
   [datalevin.interface
    :refer [av-size]]
   [datalevin.parser :as dp]
   [datalevin.query.shape :as shape]
   [datalevin.query-util :as qu]
   [datalevin.query.optimizer.domains :as domains]
   [datalevin.query.optimizer.bound-patterns
    :refer [materialize-bound-patterns-with-cost
            project-bound-patterns-with-cost project-seed-propagation-with-cost
            remove-materialized-clause]]
   [datalevin.query.optimizer.estimates
    :refer [estimated-plan-size materialize-pattern-with-cost
            materialized-output-cost relation-size reset-cost-planning
            selective-anchor-cost selective-rule-anchor-max-inline-size
            selective-rule-anchor-max-output-size
            selective-rule-anchor-max-rule-size
            selective-rule-anchor-min-plan-size]]
   [datalevin.query.optimizer.memo :as memo]
   [datalevin.query.optimizer.plan-build
    :refer [build-plan plan-not-joins]]
   [datalevin.query.optimizer.plan-cost
    :refer [estimated-late-cost estimated-plan-cost final-plan-cost
            late-expansion-operation? late-operation]]
   [datalevin.query.optimizer.rewrite
    :refer [build-graph pattern-var-symbol
            rel-bound-var?]]
   [datalevin.query.optimizer.schedule :as schedule]
   [datalevin.query.plan :as qplan]
   [datalevin.query.plan.root-ir :as ir]
   [datalevin.query.resolve :as qresolve]
   [datalevin.rules :as rules]
   [datalevin.util :as u])
  (:import
   [datalevin.db DB]
   [datalevin.parser Constant FindRel Variable Pattern RuleExpr]))

(def ^:private ^:const ^double selective-anchor-dominance-margin
  2.0)

(def ^:private ^:const ^double selective-rule-anchor-dominance-margin
  4.0)

(defn- count-variable-refs [counts form]
  (cond
    (instance? Variable form)
    (let [sym (:symbol form)]
      (assoc! counts sym (inc (long (get counts sym 0)))))
    (coll? form) (reduce count-variable-refs counts form)
    :else counts))

(defn- selective-value-candidates
  [context]
  (let [{:keys [parsed-q sources]}
        context
        refs (delay (persistent! (count-variable-refs (transient {})
                                                      (:qwhere parsed-q))))]
    (into []
          (keep-indexed
            (fn [clause-idx [parsed-clause orig-clause]]
              (when (and (instance? Pattern parsed-clause)
                         (vector? orig-clause)
                         (= 3 (count (:pattern parsed-clause))))
                (let [parsed-pattern (:pattern parsed-clause)
                      e-sym          (pattern-var-symbol
                                       (first parsed-pattern))
                      attr           (second parsed-pattern)
                      value          (nth parsed-pattern 2)]
                  (when (and e-sym
                             (instance? Constant attr)
                             (keyword? (:value attr))
                             (instance? Constant value)
                             (not (rel-bound-var? context e-sym))
                             (< 1 (long (get @refs e-sym 0))))
                    (let [source-sym (dp/source-symbol
                                       (:source parsed-clause))]
                      (when-let [source (get sources source-sym)]
                        (when (and (db/-searchable? source)
                                   (not (get-in (db/-schema source)
                                                [(:value attr) :db/noindex])))
                          (let [pattern (qresolve/resolve-pattern-lookup-refs
                                          source
                                          (shape/pattern-form orig-clause))]
                            {:key         [source-sym pattern]
                             :clause-idx  clause-idx
                             :clause      orig-clause
                             :source-sym  source-sym
                             :source      source
                             :pattern     pattern
                             :entity-sym  e-sym})))))))))
          (map vector (:qwhere parsed-q)
               (:qorig-where parsed-q)))))

(defn- plan-binds-var?
  [plan sym]
  (when-let [cols (some-> plan :steps last :cols)]
    (some? (qplan/find-index sym cols))))

(defn- plan-entry-cost
  ^double [plan]
  (final-plan-cost [plan]))

(defn- delayed-anchor-cost
  ^double [planned source-sym entity-sym]
  (reduce
    (fn [^double best trace]
      (if-let [idx' (first (keep-indexed
                             (fn [idx plan]
                               (when (plan-binds-var? plan entity-sym) idx))
                             trace))]
        (let [idx     (long idx')
              current (double (plan-entry-cost (nth trace idx)))
              prior   (double (if (zero? idx)
                                0.0
                                (plan-entry-cost
                                  (nth trace (dec (long idx))))))]
          (max best (max 0.0 (- current prior))))
        best))
    0.0
    (get-in planned [:plan source-sym])))

(defn- planned-context-for-cost
  [context]
  (let [context (build-graph context)]
    ;; The first graph construction ends the normal building phase. Candidate
    ;; materialization and any residual replanning belong to planning time.
    (when (and qplan/*explain*
               (not (contains? @qplan/*explain* :building-time)))
      (let [parsing-time (long (or (:parsing-time @qplan/*explain*) 0))]
        (vswap! qplan/*explain* assoc :building-time
                (- (System/nanoTime)
                   (+ (long qplan/*start-time*) parsing-time)))))
    (-> context build-plan plan-not-joins)))

(defn- estimated-context-work
  ^double [planned]
  (if (= #{} (:result-set planned))
    0.0
    (let [plan-size (estimated-plan-size planned)
          late      (estimated-late-cost
                      planned plan-size (:access-plans planned))]
      (+ (double (estimated-plan-cost planned))
         (double (:cost late))))))

(defn- standalone-entity-scan
  "Return the source and entity whose native scan already applies all filters
  and projections."
  [{:keys [parsed-q plan rels late-clauses]}]
  (when (and (= 1 (count plan))
             (empty? rels)
             (empty? late-clauses)
             (nil? (:qreturn-map parsed-q))
             (nil? (:qwith parsed-q))
             (instance? FindRel (:qfind parsed-q)))
    (let [[source components] (first plan)
          trace               (first components)]
      (when (and (= 1 (count components))
                 (= 1 (count trace)))
        (let [[init & merges] (:steps (first trace))]
          (when (and (= :init (some-> init qplan/-type))
                     (every? #(and (= :merge (qplan/-type %)) (= 0 (:index %)))
                             merges)
                     (every? #(instance? Variable %)
                             (dp/find-elements (:qfind parsed-q))))
            [source (first (:vars init))]))))))

(defn- costed-selective-value-candidates
  [planned ^double base-cost candidates]
  (into []
        (comp
          (map
            (fn [{:keys [source-sym entity-sym source pattern] :as candidate}]
              (let [fanout
                    (long (av-size (.-store ^DB source) (second pattern)
                                   (nth pattern 2)))
                    delayed-cost (delayed-anchor-cost planned source-sym
                                                      entity-sym)
                    anchor-cost  (selective-anchor-cost fanout)]
                (assoc candidate
                       :fanout fanout
                       :delayed-cost delayed-cost
                       :anchor-cost anchor-cost
                       :remaining-cost (max 0.0
                                            (- base-cost delayed-cost))
                       :saving (- delayed-cost anchor-cost)))))
          ;; This is the cheap decision boundary. Only a value lookup cheaper
          ;; than a delayed step which dominates the rest of the plan is
          ;; allowed to perform speculative materialization. The margin keeps
          ;; ordinary graph plans from paying execution work merely to reject
          ;; a close alternative.
          (filter
            (fn [candidate]
              (and (pos? (double (:saving candidate)))
                   (< (* selective-anchor-dominance-margin
                         (double (:remaining-cost candidate)))
                      (double (:delayed-cost candidate)))))))
        candidates))

(defn- try-selective-value-candidate
  [context {:keys [^long clause-idx source pattern entity-sym fanout
                   anchor-cost]
            :as   candidate}
   ^double budget]
  (if (<= budget (double anchor-cost))
    (assoc candidate
           :context context
           :eligible? false
           :guardrail {:pattern          pattern
                       :projected-rows   fanout
                       :projected-cost   anchor-cost
                       :accumulated-cost 0.0
                       :budget           budget}
           :materialization-cost 0.0
           :materialization-stages [])
    (let [preflight
          (project-seed-propagation-with-cost
            (remove-materialized-clause context clause-idx)
            entity-sym fanout (max 0.0 (- budget (double anchor-cost))))]
      (if-not (:eligible? preflight)
        (assoc candidate
               :context context
               :eligible? false
               :guardrail (:guardrail preflight)
               :materialization-cost 0.0
               :materialization-stages [])
        (let [seed
              (materialize-pattern-with-cost context source pattern 1)
              seed-context (remove-materialized-clause
                             (:context seed) clause-idx)
              budget       (max 0.0 (- budget (double (:cost seed))))
              preflight    (project-bound-patterns-with-cost
                             seed-context budget)]
          (if-not (:eligible? preflight)
            (assoc candidate
                   :context context
                   :eligible? false
                   :guardrail (:guardrail preflight)
                   :materialization-cost (double (:cost seed))
                   :materialization-stages [(:stage seed)])
            (let [propagated (materialize-bound-patterns-with-cost
                               seed-context budget)]
              (assoc candidate
                     :context              (:context propagated)
                     :eligible?            (:eligible? propagated)
                     :guardrail            (:guardrail propagated)
                     :materialization-cost (+ (double (:cost seed))
                                              (double (:cost propagated)))
                     :materialization-stages
                     (into [(:stage seed)] (:stages propagated))))))))))

(defn- record-selective-value-decision!
  [decision]
  (when qplan/*explain*
    (vswap! qplan/*explain* update :pre-materialization-decisions
            (fnil conj []) decision)))

(defn- splice-rule-expansion
  [context ^long clause-idx expansion]
  (let [parsed-q (get context :parsed-q)
        clauses  (:qorig-where parsed-q)
        before   (subvec clauses 0 clause-idx)
        after    (subvec clauses (unchecked-inc clause-idx))
        clauses  (into before (concat expansion after))]
    (-> context
        (assoc :parsed-q
               (assoc parsed-q
                      :qorig-where clauses
                      :qwhere (dp/parse-where clauses)))
        (reset-cost-planning))))

(defn- isolate-rule-expansion
  [context {:keys [rule-vars expansion]}]
  (let [parsed-q (:parsed-q context)
        parsed-q (assoc parsed-q
                        :qfind (dp/parse-find rule-vars)
                        :qorig-find rule-vars
                        :qwith nil
                        :qreturn-map nil
                        :qwhere (dp/parse-where expansion)
                        :qorig-where expansion
                        :qhaving nil
                        :qorder nil
                        :qlimit nil
                        :qoffset nil)]
    (-> context
        (assoc :parsed-q parsed-q :rels [])
        (reset-cost-planning))))

(defn- variable-rule-args
  [^RuleExpr clause]
  (let [args (:args clause)
        vars (mapv #(when (instance? Variable %) (:symbol ^Variable %)) args)]
    (when (and (every? some? vars)
               (<= 2 (count (set vars))))
      vars)))

(defn- selective-rule-anchor-candidates
  [{:keys [parsed-q rels late-clauses] :as context}]
  (let [clauses    (:qorig-where parsed-q)
        late       (set late-clauses)
        bound-vars (into #{} (mapcat (comp keys :attrs)) rels)]
    (into
      []
      (keep-indexed
        (fn [clause-idx [parsed-clause orig-clause]]
          (when (and (instance? RuleExpr parsed-clause)
                     (or (nil? late-clauses)
                         (contains? late orig-clause)))
            (when-let [rule-vars (variable-rule-args parsed-clause)]
              (let [rule-var-set (set rule-vars)
                    outside-vars
                    (into #{}
                          (mapcat shape/collect-vars)
                          (u/remove-idxs #{clause-idx} clauses))]
                (when (and (not-any? bound-vars rule-vars)
                           (<= 2 (count (set/intersection
                                         rule-var-set outside-vars))))
                  (when-let [expansion
                             (rules/expand-nonrecursive-rule-call-for-planning
                               context orig-clause)]
                    {:clause-idx clause-idx
                     :clause     orig-clause
                     :rule       (get-in parsed-clause [:name :symbol])
                     :rule-vars  rule-vars
                     :expansion  expansion}))))))
      (map vector (:qwhere parsed-q) clauses)))))

(defn- cost-selective-rule-anchor
  [planned ^long baseline-size ^double baseline-cost candidate]
  (let [inline-planned
        (-> planned
            (splice-rule-expansion
              (:clause-idx candidate) (:expansion candidate))
            (planned-context-for-cost))
        inline-size (long (estimated-plan-size inline-planned))
        expands?    (fn [plan]
                      (some (comp late-expansion-operation? late-operation)
                            (:late-clauses plan)))]
    (when (and (<= 1 inline-size selective-rule-anchor-max-inline-size)
               (< (* selective-rule-anchor-dominance-margin
                     (double inline-size))
                  (double baseline-size))
               (not (expands? inline-planned)))
      (let [inline-cost (double (estimated-context-work inline-planned))]
        (when (< (* selective-rule-anchor-dominance-margin inline-cost)
                 baseline-cost)
          (let [rule-planned   (planned-context-for-cost
                                 (isolate-rule-expansion planned candidate))
                rule-plan-size (long (estimated-plan-size rule-planned))]
            (when (and (<= 1 rule-plan-size selective-rule-anchor-max-rule-size)
                       (not (expands? rule-planned)))
              (let [rule-plan-cost (double (estimated-context-work
                                             rule-planned))]
                (assoc candidate
                       :inline-size inline-size :inline-cost inline-cost
                       :rule-plan-size rule-plan-size :rule-plan-cost
                       rule-plan-cost
                       :saving
                       (- baseline-cost (+ inline-cost rule-plan-cost)))))))))))

(defn- relation-covering-vars
  [rels vars]
  (some
    (fn [rel]
      (when (every? #(contains? (:attrs rel) %) vars) rel))
    rels))

(defn- residual-candidates
  "A propagated seed must still expose all its keys in one relation.
  Bounded domains add a predicate and retain all original clauses."
  [_ {:keys [baseline trial kind variables]}]
  (let [props {:quality :exact :complete? true :bindings variables}
        base  (memo/->Candidate :conventional props baseline)]
    (cond-> [base]
      trial
      (conj (memo/->Candidate
              kind
              (if (or (empty? variables)
                      (= #{} (:result-set trial))
                      (relation-covering-vars (:rels trial) variables))
                props
                nil)
              trial)))))

(defn- residual-price
  [{:keys [kind payload]} _ {:keys [baseline-cost materialization-cost]}]
  (let [base?    (= kind :conventional)
        residual (if base? baseline-cost (estimated-context-work payload))
        seed     (if base? 0.0 materialization-cost)]
    {:cost (+ (double seed) (double residual))
     :cost-breakdown {:materialize seed :residual residual}
     :size (if (= #{} (:result-set payload))
             0 (estimated-plan-size payload))
     :plan {:context payload}}))

(def ^:private residual-family
  {:generate residual-candidates :price residual-price
   :lower (comp ir/ordinary :context)
   :bind (fn [plan {:keys [kernel components]}]
           (case kernel
             :empty plan
             :conventional (assoc-in plan [:context :components] components)
             nil))
   :lower-conventional? true})

(defn- choose-residual
  [baseline baseline-cost kind variables trial materialization-cost]
  (let [demand   {:required-vars variables :quality :exact :complete? true}
        evidence {:kind kind :variables variables :baseline baseline
                  :baseline-cost baseline-cost :trial trial
                  :materialization-cost materialization-cost}
        memo     (memo/optimize :residual demand evidence residual-family)
        selected (:selected memo)
        rival    (second (:alternatives memo))]
    {:selected? (= kind (:kind selected))
     :context (get-in selected [:plan :context])
     :physical-ir (get-in selected [:plan :physical-ir])
     :candidate-cost (:cost rival)
     :residual-cost (get-in rival [:cost-breakdown :residual])}))

(defn- try-selective-rule-anchor
  [{:keys [sources] :as planned} candidate ^double baseline-cost]
  (let [{:keys [^long clause-idx clause rule-vars]
         rule-plan-cost-value :rule-plan-cost}
        candidate
        rule-plan-cost (double rule-plan-cost-value)
        resolved
        (binding [qu/*implicit-source* (get sources '$)]
          (qresolve/resolve-clause planned clause))
        seed           (remove-materialized-clause resolved clause-idx)
        rule-rel       (relation-covering-vars (:rels seed) rule-vars)
        rule-rows      (when rule-rel (relation-size rule-rel))]
    (cond
      (nil? rule-rows)
      (assoc candidate
             :context planned
             :eligible? false
             :guardrail {:reason :missing-rule-relation})

      (> (long rule-rows) selective-rule-anchor-max-output-size)
      (assoc candidate
             :context planned
             :rule-rows rule-rows
             :eligible? false
             :guardrail {:reason :rule-output-too-large
                         :limit selective-rule-anchor-max-output-size
                         :actual rule-rows})

      (zero? (long rule-rows))
      (assoc candidate
             :context (-> seed
                          (reset-cost-planning)
                          (assoc :result-set #{}))
             :rule-rows 0
             :materialization-cost rule-plan-cost
             :materialization-stages []
             :eligible? true)

      :else
      (let [output-cost
            (materialized-output-cost
              (long rule-rows) (count (:attrs rule-rel)))
            rule-cost        (+ rule-plan-cost output-cost)
            budget           (max 0.0 (- baseline-cost rule-cost))
            propagated       (materialize-bound-patterns-with-cost seed budget)
            propagation-cost (double (:cost propagated))
            residual         (when (:eligible? propagated)
                               (-> (:context propagated)
                                   (reset-cost-planning)
                                   (planned-context-for-cost)))]
        (assoc candidate
               :context residual
               :rule-rows rule-rows
               :materialization-cost (+ rule-cost propagation-cost)
               :materialization-stages (:stages propagated)
               :eligible? (some? residual)
               :guardrail (:guardrail propagated))))))

(defn- next-trial [kind context candidates]
  ;; A trial is an evidence request. Its projected saving ranks the
  ;; requests. Only a complete trial can enter the residual comparison.
  (let [pending (get-in context [:parsed-q :qorig-where])
        choices (map #(assoc % :idx (:clause-idx %)) (reverse candidates))
        price   (fn [{:keys [saving]}]
                  {:cost (- (double saving)) :size 1})]
    (when-let [trial (schedule/next-clause kind pending choices price)]
      (assoc trial :clause-idx (:idx trial)))))

(defn materialize-selective-rule-anchors
  "Materialize an exact non-recursive rule relation before planning when the
   late rule would otherwise permit a much larger physical intermediate. A
   forced inline expansion is used only to cost the alternative; execution
   retains the rule's set-valued boundary."
  [context]
  (let [raw-candidates (selective-rule-anchor-candidates context)]
    (if (empty? raw-candidates)
      context
      (let [planned       (if (some? (:late-clauses context))
                            context
                            (planned-context-for-cost context))
            baseline-size (long (estimated-plan-size planned))
            baseline-cost (double (estimated-context-work planned))]
        (if (< baseline-size selective-rule-anchor-min-plan-size)
          (assoc planned :datalevin.query-optimizer/selective-preplanned? true)
          (let [candidates
                (into []
                      (keep #(cost-selective-rule-anchor
                               planned baseline-size baseline-cost %))
                      (selective-rule-anchor-candidates planned))]
            (if-let [candidate (next-trial :rule-trial planned candidates)]
              (let [trial     (try-selective-rule-anchor
                                planned candidate baseline-cost)
                    choice    (choose-residual
                                planned baseline-cost :rule-anchor
                                (set (:rule-vars candidate))
                                (when (:eligible? trial) (:context trial))
                                (:materialization-cost trial))
                    selected? (:selected? choice)
                    decision
                    {:strategy               (if selected?
                                               :pre-materialized-rule-anchor
                                               :planner-late-rule)
                     :rule                   (:rule candidate)
                     :clause                 (:clause candidate)
                     :baseline-size          baseline-size
                     :baseline-cost          baseline-cost
                     :inline-size            (:inline-size candidate)
                     :inline-cost            (:inline-cost candidate)
                     :rule-plan-size         (:rule-plan-size candidate)
                     :rule-plan-cost         (:rule-plan-cost candidate)
                     :rule-rows              (:rule-rows trial)
                     :materialization-cost   (:materialization-cost trial)
                     :materialization-stages (:materialization-stages trial)
                     :residual-cost          (:residual-cost choice)
                     :candidate-cost         (:candidate-cost choice)
                     :trial-ir               (:physical-ir candidate)
                     :physical-ir            (:physical-ir choice)
                     :guardrail              (:guardrail trial)}]
                (record-selective-value-decision! decision)
                (assoc (:context choice)
                       :datalevin.query-optimizer/selective-preplanned?
                       true))
              (assoc planned
                     :datalevin.query-optimizer/selective-preplanned?
                     true))))))))

(defn- select-value-trial [context planned candidates ^double base-cost]
  (loop [candidates candidates]
    (when-let [candidate (next-trial :value-trial context candidates)]
      (let [trial         (try-selective-value-candidate
                            context candidate
                            (min (double base-cost)
                                 (double (:delayed-cost candidate))))
            trial-planned (when (:eligible? trial)
                            (planned-context-for-cost (:context trial)))
            choice        (choose-residual
                            planned base-cost :value-anchor
                            #{(:entity-sym candidate)} trial-planned
                            (:materialization-cost trial))
            selected?     (:selected? choice)
            decision      {:strategy
                           (if selected?
                             :pre-materialized-value-lookup
                             :planner-value-lookup)
                           :pattern        (:pattern candidate)
                           :entity         (:entity-sym candidate)
                           :fanout         (:fanout candidate)
                           :lookup-cost    (:anchor-cost candidate)
                           :delayed-cost   (:delayed-cost candidate)
                           :materialization-cost
                           (:materialization-cost trial)
                           :materialization-stages
                           (:materialization-stages trial)
                           :residual-cost  (:residual-cost choice)
                           :guardrail      (:guardrail trial)
                           :baseline-cost  base-cost
                           :trial-ir       (:physical-ir candidate)
                           :physical-ir    (:physical-ir choice)
                           :candidate-cost (:candidate-cost choice)}]
        (record-selective-value-decision! decision)
        (if selected?
          [(:context trial) (:context choice)]
          (recur (remove #(= (:key candidate) (:key %)) candidates)))))))

(defn- materialize-selective-value-lookups*
  "Cost non-unique constant AVE lookups as possible pre-planning entity
   relations. A candidate first has to beat the normal plan step that would
   introduce its entity. The fully propagated relation and residual plan must
   then beat the unchanged plan before the rewrite is accepted."
  [context]
  (loop [context    context
         preplanned nil]
    (if-let [raw (seq (selective-value-candidates context))]
      (let [planned         (or preplanned (planned-context-for-cost context))
            [source entity] (standalone-entity-scan planned)
            candidates      (if entity
                              (remove #(and (= source (:source-sym %))
                                            (= entity (:entity-sym %))) raw)
                              raw)
            selected        (when (seq candidates)
                              (let [base-cost (estimated-context-work planned)]
                                (select-value-trial context planned
                                  (costed-selective-value-candidates
                                    planned base-cost candidates) base-cost)))]
        (if selected
          (recur (first selected) (second selected))
          (assoc planned :datalevin.query-optimizer/selective-preplanned?
                 true)))
      (cond-> (or preplanned context)
        preplanned (assoc :datalevin.query-optimizer/selective-preplanned?
                          true)))))

(defn- propagate-bounded-domain
  [planned]
  (if-let [candidate (first (domains/candidates planned))]
    (let [domain        (domains/materialize candidate)
          baseline-cost (estimated-context-work planned)
          trial         (when (and domain
                                   (domains/profitable? domain))
                          (-> planned
                              (domains/restrict-context domain)
                              reset-cost-planning
                              planned-context-for-cost))
          choice        (choose-residual
                          planned baseline-cost :bounded-domain #{}
                          trial (:producer-cost domain))
          selected?     (:selected? choice)]
      (when qplan/*explain*
        (vswap! qplan/*explain* update :bounded-domain-decisions (fnil conj [])
                {:anchor (get-in candidate [:anchor :form])
                 :target (get-in candidate [:target :form])
                 :equality-vars (:equality-vars candidate)
                 :path (mapv :form (:path candidate))
                 :domain-size (some-> domain :values count)
                 :producer-rows (:producer-rows domain)
                 :producer-cost (:producer-cost domain)
                 :stages (:stages domain)
                 :baseline-cost baseline-cost
                 :candidate-cost (:candidate-cost choice)
                 :physical-ir (:physical-ir choice)
                 :selected? (boolean selected?)
                 :reason (cond
                           (nil? domain) :producer-budget
                           (nil? trial) :insufficient-savings
                           selected? :lower-cost
                           :else :baseline-cheaper)}))
      (assoc (:context choice)
             :datalevin.query-optimizer/selective-preplanned? true))
    planned))

(defn materialize-selective-value-lookups
  "Compare selective anchors with the ordinary plan, then consider one bounded
  dimension domain. Reuse the baseline when neither alternative wins."
  [context]
  (let [planned (materialize-selective-value-lookups* context)]
    (if (and (:plan planned)
             (not= #{} (:result-set planned)))
      (propagate-bounded-domain planned)
      planned)))

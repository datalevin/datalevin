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
   [datalevin.query.optimizer.allowance :as allowance]
   [clojure.set :as set]
   [datalevin.db :as db]
   [datalevin.query.optimizer.acquisition :as acq]
   [datalevin.query.optimizer.evidence :as evidence]
   [datalevin.parser :as dp]
   [datalevin.query.plan-cache :as pc]
   [datalevin.query.shape :as shape]
   [datalevin.query-util :as qu]
   [datalevin.query.optimizer.domains :as domains]
   [datalevin.query.optimizer.memo :as memo]
   [datalevin.query.optimizer.memo.cost :as cost]
   [datalevin.query.optimizer.pricing :as pricing]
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
   [datalevin.query.optimizer.plan-build.producer :as producer
    :refer [estimated-context-work planned-context-for-cost
            relation-covering-vars]]
   [datalevin.query.optimizer.plan-cost
    :refer [final-plan-cost
            late-expansion-operation? late-operation]]
   [datalevin.query.optimizer.producer-trace :as trace]
   [datalevin.query.optimizer.rewrite
    :refer [pattern-var-symbol rel-bound-var?]]
   [datalevin.query.optimizer.schedule :as schedule]
   [datalevin.query.explain :as qe]
   [datalevin.query.plan :as qplan]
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
                        (when (db/indexed-attr? source (:value attr))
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
  ^double [planned source-sym entity-sym paid-root]
  (reduce
    (fn [^double best trace]
      ;; A reference carried by the paid root can still need a lookup.
      ;; The root's own filters, however, have already run.
      (loop [stages (seq trace)
             prior  nil]
        (if-let [stage (first stages)]
          (cond
            (identical? stage paid-root)
            (if (some #{entity-sym} (:out (peek (:steps stage))))
              best
              (recur (next stages) stage))

            (plan-binds-var? stage entity-sym)
            (let [before (if prior (plan-entry-cost prior) 0.0)]
              (max best (- (plan-entry-cost stage) before)))

            :else (recur (next stages) stage))
          best)))
    0.0
    (get-in planned [:plan source-sym])))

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
  [planned ^double base-cost candidates paid-root]
  (into []
        (keep
          (fn [{:keys [source-sym entity-sym source pattern] :as candidate}]
            ;; Even a free anchor cannot clear the search margin if the
            ;; delayed step is too small. Avoid a count in that case.
            (let [delayed   (delayed-anchor-cost planned source-sym
                                                entity-sym paid-root)
                  remaining (max 0.0 (- base-cost delayed))]
              (if (and (instance? DB source)
                       (< (* selective-anchor-dominance-margin remaining)
                          delayed))
                (let [fact   (evidence/planner-population
                               source entity-sym {:attr (second pattern)
                                                  :val (nth pattern 2)})
                      fanout (evidence/scan-size fact)
                      cost   (selective-anchor-cost fanout)
                      priced (assoc candidate :fanout fanout
                                    :delayed-cost delayed :anchor-cost cost
                                    :remaining-cost remaining
                                    :saving (- delayed cost))]
                  (if (< cost delayed)
                    priced
                    (when trace/*trace*
                      (trace/skip! :value-trial priced :no-saving))))
                (when trace/*trace*
                  (trace/skip! :value-trial candidate :insufficient-margin))))))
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
  (when qe/*explain*
    (vswap! qe/*explain* update :pre-materialization-decisions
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
    (if (and (<= 1 inline-size selective-rule-anchor-max-inline-size)
             (< (* selective-rule-anchor-dominance-margin
                   (double inline-size))
                (double baseline-size))
             (not (expands? inline-planned)))
      (let [inline-cost (double (estimated-context-work inline-planned))]
        (if (< (* selective-rule-anchor-dominance-margin inline-cost)
               baseline-cost)
          (let [rule-planned   (planned-context-for-cost
                                 (isolate-rule-expansion planned candidate))
                rule-plan-size (long (estimated-plan-size rule-planned))]
            (if (and (<= 1 rule-plan-size selective-rule-anchor-max-rule-size)
                     (not (expands? rule-planned)))
              (let [rule-plan-cost (double (estimated-context-work
                                             rule-planned))]
                (assoc candidate
                       :inline-size inline-size :inline-cost inline-cost
                       :rule-plan-size rule-plan-size :rule-plan-cost
                       rule-plan-cost
                       :saving
                       (- baseline-cost (+ inline-cost rule-plan-cost))))
              (when trace/*trace*
                (trace/skip! :rule-trial candidate :rule-size-or-expansion))))
          (when trace/*trace*
            (trace/skip! :rule-trial candidate :inline-cost))))
      (when trace/*trace*
        (trace/skip! :rule-trial candidate :inline-size-or-expansion)))))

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
    (when (and trace/*trial*
               rule-rows)
      (trace/charge! rule-rows rule-rows))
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
                               (reset-cost-planning (:context propagated)))]
        (assoc candidate
               :context residual
               :rule-rows rule-rows
               :materialization-cost (+ rule-cost propagation-cost)
               :materialization-stages (:stages propagated)
               :eligible? (some? residual)
               :guardrail (:guardrail propagated))))))

(defn- admit-trial?
  "A policy may decline speculative work. Only a completed trial can
  supply rows. Keep sources, runtime predicates and plans out of requests."
  [kind context candidate]
  (let [anchor (:anchor candidate)
        sym    (or (:source-sym candidate) (:src anchor)
                   (shape/clause-source (:clause candidate) '$))
        source (get (:sources context) sym)]
    (or (not (instance? DB source))
        (nil? (acq/policy source))
        (= :materialize
           (acq/decide
             source
             (merge {:quantity :materialization :kind kind
                     :revision (evidence/revision source) :source sym
                     :attribute (or (:attr anchor)
                                    (second (:pattern candidate)))}
                    (select-keys candidate [:rule :saving :fanout :anchor-cost
                                            :rule-plan-cost :input-rows
                                            :downstream-cost]))
             :materialize #{:materialize :skip}))
        (do (when trace/*trace*
              (trace/skip! kind candidate :policy))
            false))))

(defn- next-trial [kind context candidates]
  ;; Keep the original positions even for two different trials on one
  ;; clause. Only the winner may request materialization work.
  (let [pending (get-in context [:parsed-q :qorig-where])
        choices (map #(assoc % :idx (:clause-idx %)) (reverse candidates))
        offers  (map (fn [{:keys [idx clause trial-kind] :as candidate}]
                       {:kind (or trial-kind kind) :selected-idxs [idx]
                        :selected-clauses [clause] :candidate candidate})
                     choices)
        price   (fn [{:keys [candidate]}]
                  {:cost (- (double (:saving candidate))) :size 1})
        memo    (schedule/choose nil pending offers price)
        id      (when (and trace/*trace*
                           (seq choices))
                  (trace/trials! kind choices memo))]
    (when-let [trial (schedule/selected-clause memo)]
      (cond-> (assoc trial :clause-idx (:idx trial))
        id (assoc ::trace/trial-id id)))))

(defn- decide-rule-trial [planned candidate baseline-size baseline-cost]
  (let [trial     (try-selective-rule-anchor
                    planned candidate baseline-cost)
        choice    (producer/choose
                    planned baseline-cost
                    (producer/seed :rule-anchor (set (:rule-vars candidate))
                                   trial))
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
    (when selected? (:context choice))))

(defn- decide-value-trial [context planned candidate ^double base-cost]
  (let [trial         (try-selective-value-candidate
                        context candidate
                        (min (double (or (:trial-budget candidate) base-cost))
                             (double (:delayed-cost candidate))))
        choice        (producer/choose
                        planned base-cost
                        (producer/seed :value-anchor #{(:entity-sym candidate)}
                                       trial))
        selected?     (:selected? choice)
        decision      {:strategy (if selected?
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
    (when selected? [(:context trial) (:context choice)])))

(defn- value-offers [planned base-cost raw paid-root]
  (let [[src entity] (standalone-entity-scan planned)
        covered?     (fn [candidate]
                       (when (and entity
                                  (= src (:source-sym candidate))
                                  (= entity (:entity-sym candidate)))
                         (when trace/*trace*
                           (trace/skip! :value-trial candidate
                                        :standalone-scan))
                         true))]
    (costed-selective-value-candidates planned base-cost
                                       (remove covered? raw) paid-root)))

(defn- domain-winner [planned candidate baseline-cost]
  (let [domain        (domains/materialize candidate)
        trial         (when (and domain
                                 (domains/profitable? domain))
                        (-> planned
                            (domains/restrict-context domain)
                            reset-cost-planning))
        choice        (producer/choose
                        planned baseline-cost
                        {:kind :bounded-domain :variables #{} :context trial
                         :materialization-cost (:producer-cost domain)
                         :decline (if domain
                                    :insufficient-savings
                                    :producer-budget)})
        selected?     (:selected? choice)]
    (when qe/*explain*
      (vswap! qe/*explain* update :bounded-domain-decisions (fnil conj [])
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
               :trial-ir (:physical-ir candidate)
               :physical-ir (:physical-ir choice)
               :selected? (boolean selected?)
               :reason (cond
                         (nil? domain) :producer-budget
                         (nil? trial) :insufficient-savings
                         selected? :lower-cost
                         :else :baseline-cheaper)}))
    (when selected? (:context choice))))

(defn- decide-domain [planned candidate]
  (assoc (or (domain-winner planned candidate (estimated-context-work planned))
             planned)
         :datalevin.query-optimizer/selective-preplanned? true))

(defn- propagate-bounded-domain
  ([planned]
   (let [candidate (domains/next-trial planned)]
     (if (and candidate
              (admit-trial? :domain-trial planned candidate)
              (allowance/admit! :trials :domain-trial 1))
       (trace/with-trial candidate (decide-domain planned candidate))
       planned)))
  ([planned candidate cost] (domain-winner planned candidate cost)))

(defn- trial-offers [planned values rules size cost paid-root]
  (let [domain (when (and (:plan planned)
                          (not= #{} (:result-set planned)))
                 (domains/next-trial planned))
        rules  (if (< (long size) selective-rule-anchor-min-plan-size)
                 (when trace/*trace*
                   (doseq [rule rules]
                     (trace/skip! :rule-trial rule :small-baseline)))
                 (keep #(cost-selective-rule-anchor planned size cost %)
                       rules))]
    ;; The last occurrence wins a tie, including within each family.
    (vec (concat (map #(assoc % :trial-kind :rule-trial) rules)
                 (when domain
                   [(assoc domain :trial-kind :domain-trial
                           :clause-idx (:idx domain)
                           :saving (:downstream-cost domain))])
                 (map #(assoc % :trial-kind :value-trial)
                      (value-offers planned cost values paid-root))))))

(defn- run-trial [context planned candidate size cost]
  (let [kind (:trial-kind candidate)]
    (when (admit-trial? kind planned candidate)
      (if (allowance/admit! :trials kind 1)
        (trace/with-trial candidate
          (case kind
            :value-trial (decide-value-trial context planned candidate cost)
            :rule-trial [nil (decide-rule-trial planned candidate size cost)]
            :domain-trial
            [nil (propagate-bounded-domain planned candidate cost)]))
        (when trace/*trace*
          (trace/skip! kind candidate :budget))))))

(defn- covered-anchors?
  "A domain needs a producer, expansion and later anchor. With fewer
  stages we can rule out all trials if each lookup is already covered
  or even a free seed cannot clear the existing cost margin."
  [{:keys [plan] :as planned} values]
  (when (= 1 (count plan))
    (let [[src components] (first plan)
          stages           (first components)
          start            (first stages)]
      (when (and (= 1 (count components))
                 (<= 1 (count stages) 2)
                 (every? #(and (= src (:source-sym %))
                               (plan-binds-var? start (:entity-sym %)))
                         values))
        (let [[_ entity] (standalone-entity-scan planned)
              reason
              (cond
                (and entity
                     (every? #(= entity (:entity-sym %)) values))
                :standalone-scan
                (let [initial   (plan-entry-cost start)
                      remaining (- (final-plan-cost stages) initial)]
                  (<= initial (* selective-anchor-dominance-margin remaining)))
                :insufficient-margin)]
          (when (and reason
                     trace/*trace*)
            (doseq [v values] (trace/skip! :value-trial v reason)))
          reason)))))

(defn- trial-pricing
  "Only a single complete native component prices the entire continuation.
  A cached plan has no executed root and must pay for it again."
  [{:keys [plan sources rels late-clauses access-plans graph]
    reused? ::pc/reused?} rules]
  (when (and (empty? rules)
             (empty? rels)
             (empty? late-clauses)
             (empty? access-plans)
             (= 1 (count plan))
             (nil? memo/*select-plan*)
             (nil? pricing/*profile*))
    (let [[src components] (first plan)
          db               (get sources src)
          stages           (first components)]
      (when (and (= 1 (count components))
                 (seq stages)
                 (not-any? nil? stages)
                 (instance? DB db)
                 (not (acq/configured? db))
                 (not (evidence/estimator db)))
        (let [root (first stages)
              paid (when (:result (peek (:steps root))) root)
              work (if paid (plan-entry-cost root) 0.0)]
          {:remaining (max 0.0 (- (final-plan-cost stages) work))
           :paid-root paid
           ;; Amortize residual planning on reuse. The seed itself must
           ;; still pay for fresh rows on every invocation.
           :patterns (if reused?
                       0
                       (cost/pattern-count (vals (get graph src))))})))))

(defn- price-trial
  "A failed trial leaves the same incumbent. Quote the next seed and its
  own residual planning before reserving a trial or reading any rows."
  [candidate {:keys [remaining patterns] :as pricing}]
  (if pricing
    (let [kind   (:trial-kind candidate)
          seed   (if (= kind :domain-trial)
                   (domains/seed-cost candidate)
                   (double (:anchor-cost candidate)))
          work   (double remaining)
          n      (long patterns)]
      (if (cost/explore? :producer-trial work seed n)
        (assoc candidate :trial-budget (- work (cost/planning-cost n)))
        (when trace/*trace*
          (trace/skip! kind candidate :planning-cost))))
    candidate))

(defn- try-offers [context planned size cost pricing offers]
  (loop [offers (seq offers)]
    (when offers
      (let [kinds (distinct (map :trial-kind offers))
            kind  (if (next kinds) :mixed (first kinds))]
        (when-let [candidate (next-trial kind planned offers)]
          (let [[seed result]
                (when-let [offer (price-trial candidate pricing)]
                  (run-trial context planned offer size cost))]
            (if result
              [seed result]
              (let [tried? (fn [offer]
                             (and (= (:trial-kind candidate)
                                     (:trial-kind offer))
                                  (= (:key candidate) (:key offer))))]
                (recur (seq (remove tried? offers)))))))))))

(defn- trial-round [context planned values rules]
  (let [{:keys [remaining patterns paid-root] :as pricing}
        (trial-pricing planned rules)]
    (when (or (nil? pricing)
              (cost/explore? :producer-search (double remaining) 0.0
                             (long patterns)))
      (let [size   (estimated-plan-size planned)
            cost   (or remaining (estimated-context-work planned))
            offers (trial-offers planned values rules size cost paid-root)]
        (try-offers context planned size cost pricing offers)))))

(defn materialize-selective-value-lookups
  "Compare value, domain and nonrecursive rule seeds on one baseline.
  Keep the ordinary plan until a completed residual wins. Only a value
  rewrite can restart discovery, since it removes its anchor clause."
  [context]
  (loop [context context
         prior   nil]
    (let [values (selective-value-candidates context)
          rules  (selective-rule-anchor-candidates context)]
      (if (or prior (seq values) (seq rules))
        (let [planned       (or prior (planned-context-for-cost context))
              [seed result]
              (when-not (or (= #{} (:result-set planned))
                            (and (empty? rules)
                                 (covered-anchors? planned values)))
                (trial-round context planned values rules))]
          (if seed
            (recur seed result)
            (assoc (or result planned)
                   :datalevin.query-optimizer/selective-preplanned? true)))
        context))))

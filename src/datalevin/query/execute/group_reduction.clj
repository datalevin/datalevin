;;
;; Copyright (c) Huahai Yang. All rights reserved.
;; The use and distribution terms for this software are covered by the
;; Eclipse Public License 2.0 (https://opensource.org/license/epl-2-0)
;; which can be found in the file LICENSE at the root of this distribution.
;; By using this software in any fashion, you are agreeing to be bound by
;; the terms of this license.
;; You must not remove this notice, or any other, from this software.
;;
(ns ^:no-doc datalevin.query.execute.group-reduction
  "Planning and execution of terminal keyed group reductions."
  (:refer-clojure :exclude [update assoc])
  (:require
   [datalevin.inline
    :refer [update assoc]]
   [datalevin.join :as j]
   [datalevin.parser :as dp]
   [datalevin.query.optimizer.options :as o]
   [datalevin.query.optimizer.requirements :as req]
   [datalevin.query.optimizer.runtime :as runtime]
   [datalevin.query.parallel :as parallel]
   [datalevin.query.shape :as shape]
   [datalevin.query.aggregate :as qagg]
   [datalevin.query.execute.late
    :refer [late-or-join-branch-selector planned-bound-vars]]
   [datalevin.query.resolve :as qresolve]
   [datalevin.relation :as r]
   [datalevin.timeout :as timeout]
   [datalevin.util :as u])
  (:import
   [java.util HashSet List]
   [datalevin.parser FindRel Variable]
   [org.eclipse.collections.impl.list.mutable FastList]))

(defn- direct-sum-spec
  [{:keys [qfind qwith]}]
  (let [elements   (dp/find-elements qfind)
        aggregates (filterv dp/aggregate? elements)
        groups     (filterv (complement dp/aggregate?) elements)]
    (when (and (instance? FindRel qfind)
               (= 1 (count aggregates))
               (every? #(instance? Variable %) groups))
      (let [aggregate  (first aggregates)
            args       (:args aggregate)
            value      (last args)
            group-vars (mapv :symbol groups)
            with-vars  (mapv :symbol qwith)]
        (when (and (= 'sum (get-in aggregate [:fn :symbol]))
                   (= 1 (count args))
                   (instance? Variable value)
                   (= (count group-vars) (count (distinct group-vars)))
                   (= (count with-vars) (count (distinct with-vars))))
          {:group-vars group-vars
           :with-vars  with-vars
           :value-var  (:symbol value)})))))

(defn- constant-ground-binding
  [clause]
  (when (and (vector? clause)
             (= 2 (count clause)))
    (let [[call binding] clause]
      (when (and (shape/binding-var? binding)
                 (sequential? call)
                 (= 2 (count call))
                 (= 'ground (first call))
                 (empty? (shape/collect-vars (second call))))
        [binding (second call)]))))

(defn- constant-output-domain
  "Return a finite, proven constant domain for `var` in `form`, or nil when
  the form may produce another value. Conjunction intersects known constraints;
  disjunction requires a proof for every branch."
  [form var]
  (cond
    (and (vector? form)
         (= 2 (count form)))
    (when-let [[binding value] (constant-ground-binding form)]
      (when (= var binding) #{value}))

    (shape/and-branch? form)
    (when-let [domains (seq (keep #(constant-output-domain % var)
                                  (next form)))]
      (reduce u/intersection domains))

    (sequential? form)
    (let [op (first form)]
      (when (or (u/sym-name-eqs op "or")
                (u/sym-name-eqs op "or-join"))
        (let [branches (if (u/sym-name-eqs op "or") (next form) (nnext form))
              domains  (mapv #(constant-output-domain % var) branches)]
          (when (every? some? domains)
            (reduce into #{} domains)))))))

(defn- pairwise-disjoint-domains?
  [domains]
  (loop [seen    #{}
         domains domains]
    (if (seq domains)
      (let [domain (first domains)]
        (and (some? domain)
             (empty? (u/intersection seen domain))
             (recur (into seen domain) (next domains))))
      true)))

(defn- disjoint-producer-proof
  [branches identity-vars]
  (some
    (fn [var]
      (let [domains (mapv #(constant-output-domain % var) branches)]
        (when (pairwise-disjoint-domains? domains)
          {:var var :domains domains})))
    identity-vars))

(defn- simple-or-join-vars [clause]
  (when (and (shape/or-join-form? clause)
             (nil? (shape/clause-source clause)))
    (let [vars (second clause)]
      (when (and (vector? vars)
                 (not (sequential? (first vars))))
        vars))))

(defn plan-keyed-group-reduction
  "Recognize an exact terminal reduction frontier. The first physical
  implementation handles direct sum over a simple terminal or-join whose
  non-correlation outputs are precisely the aggregate identity."
  [{:keys [parsed-q late-clauses] :as context}]
  (let [candidate (last late-clauses)
        sum-spec  (when (o/enabled? :keyed-group-reduction?)
                    (direct-sum-spec parsed-q))
        vars-form (simple-or-join-vars candidate)]
    (if (and sum-spec
             vars-form
             (every? shape/binding-var? vars-form))
      (let [bound-before
            (reduce
              (fn [bound clause]
                (into bound (:provides (req/clause-deps context clause))))
              (planned-bound-vars context)
              (butlast late-clauses))
            declared-set   (set vars-form)
            outer-key-vars (filterv bound-before vars-form)

            {:keys [group-vars with-vars value-var]}
            sum-spec

            payload-vars   (conj (vec with-vars) value-var)
            expected-vars
            (into (set outer-key-vars) payload-vars)
            producer-proof
            (disjoint-producer-proof (nnext candidate) payload-vars)]
        (if (and (seq outer-key-vars)
                 (every? bound-before group-vars)
                 (not (bound-before value-var))
                 (every? #(not (bound-before %)) with-vars)
                 (= declared-set expected-vars))
          (assoc context :keyed-group-reduction
                 (merge sum-spec
                        {:mode               :distinct-sum
                         :clause             candidate
                         :outer-key-vars     outer-key-vars
                         :producer-disjoint? (boolean producer-proof)
                         :proof
                         {:terminal-late-clause             true
                          :group-vars-bound-before-frontier true
                          :payload-exclusive-to-fragment    true
                          :identity-vars                    (vec payload-vars)
                          :producer-disjoint                producer-proof}}))
          (dissoc context :keyed-group-reduction)))
      (dissoc context :keyed-group-reduction))))

(defn- keyed-group-reduction-profitable?
  [^long input-count ^long outer-count]
  (runtime/reduce-groups? (long qagg/*keyed-group-reduction-min-input*)
                          (double qagg/*keyed-group-reduction-min-ratio*)
                          input-count outer-count))

(defn- constant-branch-bindings
  [branch]
  (let [clauses  (shape/branch-clauses branch)
        bindings (mapv constant-ground-binding clauses)]
    (when (and (seq clauses)
               (every? some? bindings))
      (reduce
        (fn [constants [var value]]
          (if (and (contains? constants var)
                   (not= (get constants var) value))
            (reduced nil)
            (assoc constants var value)))
        {}
        bindings))))

(defn- nested-constant-stream-spec
  [branch value-var]
  (when (shape/and-branch? branch)
    (let [clauses (vec (next branch))
          prefix  (pop clauses)
          nested  (peek clauses)]
      (when-let [vars (when (seq prefix) (simple-or-join-vars nested))]
        (let [classified
              (mapv (fn [inner]
                      {:branch    inner
                       :constants (constant-branch-bindings inner)})
                    (nnext nested))
              constants (filterv #(contains? (:constants %) value-var)
                                 classified)
              residual  (filterv #(not (contains? (:constants %) value-var))
                                 classified)]
          (when (seq constants)
            {:prefix            prefix
             :inner-vars        vars
             :constant-branches constants
             :residual-branches residual}))))))

(defn- terminal-virtual-stream-spec
  [branches value-var]
  (let [candidates
        (into []
              (keep-indexed
                (fn [idx branch]
                  (when-let [spec (nested-constant-stream-spec
                                    branch value-var)]
                    (assoc spec :idx idx))))
              branches)]
    (when (= 1 (count candidates))
      (first candidates))))

(defn- producer-compatible?
  [producer required-vars]
  (let [attrs     (get-in producer [:rel :attrs])
        constants (:constants producer)]
    (and
      ;; A ground binding for an already-bound variable is a unification
      ;; constraint, not a replacement column. Leave those branches on the
      ;; ordinary resolver path instead of silently overriding the value.
      (not-any? #(contains? attrs %) (keys constants))
      (every? #(or (contains? attrs %) (contains? constants %))
              required-vars))))

(defn- branch-producer
  "A resolved relation is already distinct. Constant columns instead
  project a shared relation whose rows may still need deduplication."
  [rel branch value-var constants]
  {:rel       rel
   :constants (or constants {})
   :distinct? (nil? constants)
   :domain    (constant-output-domain branch value-var)})

(defn- joined-projected-relation
  [context rel vars]
  (-> (reduce j/hash-join
              (qresolve/collapse-rels (:rels context) rel))
      (r/project-distinct vars)))

(defn- terminal-virtual-producers
  [context vars branches {:keys [value-var] :as plan}]
  (when-let [{:keys [idx prefix inner-vars constant-branches
                     residual-branches]}
             (and (o/enabled? :keyed-group-virtual-producers?)
                  (terminal-virtual-stream-spec branches value-var))]
    (let [vars           (vec vars)
          var-set        (set vars)

          _              (qresolve/check-free-subset
                           (qresolve/bound-vars context) var-set branches)

          join-context   (qresolve/limit-context context var-set)
          prefix-context (qresolve/resolve-branch-clauses join-context prefix)
          prefix-rel     (reduce j/hash-join (:rels prefix-context))
          prefix-producers
          (mapv
            (fn [{:keys [branch constants]}]
              (branch-producer prefix-rel branch value-var constants))
            constant-branches)
          residual-forms (mapv :branch residual-branches)
          residual-rels
          (when (seq residual-forms)
            (qresolve/resolve-or-join-branch-relations
              prefix-context inner-vars residual-forms))
          residual-producers
          (mapv (fn [rel {:keys [branch]}]
                  (branch-producer
                    (joined-projected-relation prefix-context rel vars)
                    branch value-var nil))
                residual-rels residual-branches)
          outer-rel      (reduce j/hash-join (:rels context))
          other-producers
          (into []
                (mapcat
                  (fn [[branch-idx branch]]
                    (when (not= branch-idx idx)
                      (if-let [constants (constant-branch-bindings branch)]
                        [(branch-producer outer-rel branch value-var constants)]
                        (mapv #(branch-producer % branch value-var nil)
                              (qresolve/resolve-or-join-branch-relations
                                context vars [branch]))))))
                (map-indexed vector branches))
          producers      (into [] cat [other-producers prefix-producers
                                       residual-producers])]
      (when (and (seq producers)
                 (every? #(producer-compatible? % var-set) producers))
        (let [domains   (mapv :domain producers)
              disjoint? (pairwise-disjoint-domains? domains)
              proof     (cond-> (-> (:proof plan)
                                    (dissoc :producer-disjoint)
                                    (assoc :stream-producer-domains domains))
                          disjoint?
                          (assoc :producer-disjoint
                                 {:var value-var :domains domains}))]
          {:outer-rel outer-rel
           :producers producers
           :plan      (assoc plan :producer-disjoint? disjoint? :proof proof)
           :virtual-producer-count
           (count (filter #(seq (:constants %)) producers))})))))

(defn- materialize-virtual-producer
  [producer vars]
  (let [{:keys [rel constants distinct?]} producer]
    (if (and distinct?
             (empty? constants))
      rel
      (let [attrs        (:attrs rel)
            ^List tuples (:tuples rel)
            n            (.size tuples)
            output       (FastList. n)
            seen         (HashSet. n)
            plan         (qagg/producer-projection attrs constants vars)]
        (dotimes [i n]
          (timeout/check-every! i timeout/medium-mask (parallel/check!))
          (let [projected (qagg/project-producer!
                            (.get tuples i) plan (object-array (count plan)))]
            (when (.add seen (r/wrap-array projected))
              (.add output projected))))
        (parallel/check!)
        (r/relation! (zipmap vars (range)) output)))))

(defn- reduction-inputs
  [context [_ vars & branches]]
  (let [plan (:keyed-group-reduction context)]
    (or (terminal-virtual-producers context vars branches plan)
        {:producers (qresolve/resolve-or-join-branch-relations
                      context vars branches)
         :outer-rel (reduce j/hash-join (:rels context))
         :plan      plan})))

(defn- replay-union
  "Reuse resolved branches on either rejection, materializing virtual
  columns only if the reduction did not supply the result."
  [context vars producers virtual? plan]
  (let [rels  (if virtual?
                (mapv #(materialize-virtual-producer % vars) producers)
                producers)
        union (qresolve/union-or-join-branch-relations rels)]
    (-> context
        (update :rels qresolve/collapse-rels union)
        (assoc :keyed-group-reduction
               (assoc plan :input-count (.size ^List (:tuples union)))))))

(defn resolve-terminal-keyed-group-reduction
  [context clause]
  (binding [qresolve/*or-join-branch-selector*
            (late-or-join-branch-selector clause)]
    (let [{:keys [plan outer-rel producers virtual-producer-count]}
          (reduction-inputs context clause)
          virtual?    (some? virtual-producer-count)
          outer-count (.size ^List (:tuples outer-rel))
          rows        (qagg/producer-row-count producers)
          reduction
          (when (keyed-group-reduction-profitable? rows outer-count)
            (qagg/keyed-sum-producers outer-rel producers plan rows))
          reason      (cond
                        (nil? reduction) :below-runtime-cost-threshold
                        (not (keyed-group-reduction-profitable?
                               (:identity-count reduction) outer-count))
                        :below-distinct-runtime-cost-threshold)
          executed?   (nil? reason)
          report      (cond-> (assoc plan
                                     :producer-row-count rows
                                     :executed? executed?
                                     :direct-feed? executed?
                                     :union-materialized? (not executed?))
                        virtual? (assoc :virtual-producer-feed? executed?))]
      (if reason
        (replay-union context (second clause) producers virtual?
                      (assoc report :outer-count outer-count :reason reason))
        (assoc context
               :rels [(:relation reduction)]
               :keyed-group-reduction
               (cond-> (merge report (dissoc reduction :relation))
                 virtual? (assoc :virtual-producer-count
                                 virtual-producer-count)))))))

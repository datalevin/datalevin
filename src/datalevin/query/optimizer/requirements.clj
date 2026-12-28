;;
;; Copyright (c) Huahai Yang. All rights reserved.
;; The use and distribution terms for this software are covered by the
;; Eclipse Public License 2.0 (https://opensource.org/license/epl-2-0)
;; which can be found in the file LICENSE at the root of this distribution.
;; By using this software in any fashion, you are agreeing to be bound by
;; the terms of this license.
;; You must not remove this notice, or any other, from this software.
;;
(ns ^:no-doc datalevin.query.optimizer.requirements
  "Information a native query consumer can observe. These are semantic
  requirements, independent of the estimates used to price a plan."
  (:require
   [clojure.set :as set]
   [datalevin.db :as db]
   [datalevin.parser :as dp]
   [datalevin.query-util :as qu]
   [datalevin.query.access :as access]
   [datalevin.query.shape :as shape]
   [datalevin.rules.clause :as rule])
  (:import
   [datalevin.parser FindRel PlainSymbol Variable]))

;; Clause consumers ----------------------------------------------------------

(defn clause-ready?
  "Check binding requirements before comparing candidate costs."
  [bound {:keys [requires requires-any unavailable?]}]
  (and (not unavailable?)
       (every? bound requires)
       (or (empty? requires-any)
           (some bound requires-any))))

(defn external-inputs
  "Inputs a conjunction cannot produce on its own. Follow producers to a
  fixed point so a forward reference does not become a required rule seed."
  [entries]
  (let [outputs (into #{} (mapcat :provides) entries)
        inputs  (into #{} (comp (mapcat :requires) (remove outputs)) entries)]
    (loop [bound     inputs
           remaining entries]
      (let [ready? #(clause-ready? bound %)
            ready  (filter ready? remaining)]
        (if (seq ready)
          (recur (into bound (mapcat :provides) ready)
                 (into [] (remove ready?) remaining))
          (into inputs
                (comp (mapcat #(concat (:requires %) (:requires-any %)))
                      (remove bound))
                remaining))))))

(declare clause-deps)

(defn- negation
  [context clauses]
  (let [body     (mapv #(clause-deps context %) clauses)
        provided (into #{} (mapcat :provides) body)
        required (into #{} (comp (mapcat :requires) (remove provided)) body)
        vars     (into (into provided required) (mapcat :negated) body)]
    {:requires required :requires-any vars :negated vars}))

(defn- disjunction
  "A branch can only export declared variables. Any visible output missing
  from another branch must already be supplied by the caller."
  [context declared branches]
  (let [arms     (mapv #(mapv (partial clause-deps context)
                              (shape/branch-clauses %))
                       branches)
        outputs  (mapv #(into #{} (mapcat :provides) %) arms)
        common   (reduce set/intersection outputs)
        visible  (if declared (shape/collect-vars declared) identity)
        required (when (sequential? (first declared))
                   (shape/collect-vars (first declared)))
        inputs   (into (or required #{})
                       (comp (mapcat external-inputs) (filter visible)) arms)
        needed   (into inputs (remove common)
                       (if declared visible (reduce set/union outputs)))
        negated  (into #{} (comp cat (mapcat :negated) (filter visible))
                       arms)]
    (cond-> {:requires needed
             :provides (into #{} (comp (filter visible) (remove needed))
                             common)}
      (seq negated) (assoc :negated negated))))

(defn- pattern-deps
  [{:keys [sources]} clause]
  (let [[entity attr :as terms] (shape/strip-clause-source clause)
        deps   {:provides (into #{} (filter shape/binding-var?) terms)}
        source (get sources (shape/clause-source clause '$))]
    (if (and (keyword? attr)
             source
             (db/-searchable? source)
             (get-in (db/-schema source) [attr :db/noindex]))
      (cond
        (shape/binding-var? entity) (assoc deps :requires #{entity})
        (shape/placeholder? entity) (assoc deps :unavailable? true)
        :else deps)
      deps)))

(defn clause-deps
  "Bindings read and guaranteed by one clause, including nested rule calls.
  Only argument and binding positions count. Literal data is opaque."
  [context clause]
  (cond
    (shape/call-clause? clause)
    {:requires (shape/call-vars (first clause))
     :provides (shape/collect-vars (second clause))}

    (vector? clause) (pattern-deps context clause)

    :else
    (let [[head & args] (shape/strip-clause-source clause)
          context       (if-let [src (shape/clause-source clause)]
                          (assoc-in context [:sources '$]
                                    (get-in context [:sources src]))
                          context)]
      (case head
        not      (negation context args)
        not-join {:requires (shape/collect-vars (first args))}
        or       (disjunction context nil args)
        or-join  (disjunction context (first args) (next args))
        (let [required (rule/required-rule-vars context clause)]
          {:requires required
           :provides (into #{} (comp (filter shape/binding-var?)
                                     (remove required)) args)})))))

(defn needed-inputs
  "Include the transitive inputs of every producer of a requested binding."
  [requested entries]
  (loop [needed requested]
    (let [more (reduce (fn [vars {:keys [provides requires]}]
                         (if (some vars provides) (into vars requires) vars))
                       needed entries)]
      (if (= needed more) needed (recur more)))))

(defn- scope-negations
  "Correlate a plain not with preceding bindings and the inputs needed to
  compute them. A forward reference in an earlier call is already outer."
  [bound entries]
  (if (some :negated entries)
    (loop [outer bound
           todo  entries
           out   []]
      (if-let [{:keys [negated provides requires] :as entry} (first todo)]
        (let [shared  (when negated (set/intersection outer negated))
              inputs  (into (or requires #{}) shared)
              missing (set/difference inputs outer)
              outer   (if (seq missing)
                        (into outer (needed-inputs missing (next todo)))
                        outer)
              entry   (cond-> entry
                       (seq shared) (assoc :requires inputs)
                       (and negated
                            (nil? (:requires-any entry)))
                       (assoc :correlated shared)
                       (and negated
                            (or (seq inputs) (nil? (:requires-any entry))))
                       (assoc :locals (set/difference negated inputs)))]
          (recur (into outer provides)
                 (next todo) (conj out entry)))
        out))
    entries))

(defn clause-entries
  "Resolve scope in source order before moving any producers."
  [bound context clauses]
  (scope-negations
    bound (mapv #(assoc (clause-deps context %) :clause %) clauses)))

(defn- logical-filter? [clause]
  (and (shape/list-clause? clause)
       (#{'not 'not-join 'or 'or-join} (shape/clause-head clause))))

(defn- partial-call? [clause]
  (and (shape/call-clause? clause)
       (not (shape/scalar-comparison-predicate? clause))))

(defn- guard? [clause]
  ;; A predicate on any column can eliminate the row that would make a
  ;; later call fail, including a predicate on the entity itself.
  (or (logical-filter? clause) (shape/predicate-clause? clause)))

(defn guarded-predicate?
  "A partial predicate can follow guards already pushed onto the same
  variable. A filter on a different scan may run after this scan."
  [{:keys [parsed-q opt-clauses]} i]
  (let [forms  (:qorig-where parsed-q)
        clause (nth forms i)]
    (when (and (pos? (long i))
               (partial-call? clause))
      (let [inputs (shape/call-vars (first clause))
            pushed (set opt-clauses)]
        (some #(and (guard? %)
                    (not (and (pushed %)
                              (shape/predicate-clause? %)
                              (= inputs (shape/call-vars (first %))))))
              (take i forms))))))

(defn- guarded-call?
  "A function supplying a missing guard input must run before that guard.
  Other partial calls must wait, even while the guard awaits its inputs."
  [bound todo guards {:keys [clause provides]}]
  (and (seq guards)
       (partial-call? clause)
       (some (fn [guard]
               (or (empty? provides)
                   (clause-ready? bound guard)
                   (let [inputs (into (or (:requires guard) #{})
                                      (:requires-any guard))]
                     (not-any? (needed-inputs inputs todo) provides))))
             guards)))

(defn- break-guard-cycle
  "A forward reference can require a division behind a second guard.
  Run the first available filter, or supply a missing guard input from
  the innermost guard out. Leave unrelated partial calls blocked."
  [bound todo guards blocked]
  (or (some #(when (guard? (:clause (nth todo %))) %) blocked)
      (some (fn [{:keys [requires requires-any]}]
              (let [missing (into #{} (remove bound)
                                  (concat requires requires-any))
                    needed  (needed-inputs missing todo)]
                (some #(when (some needed (:provides (nth todo %))) %)
                      blocked)))
            (rseq guards))))

(defn ready-clause-indices
  "Eligible clauses in source order. Keep producers of private names behind
  their negations and calls behind filters that guard their inputs."
  [bound todo]
  (loop [i       0
         locals  #{}
         guards  []
         ready   []
         blocked []]
    (if (< i (count todo))
      (let [{:keys [clause provides] :as entry} (nth todo i)
            eligible? (and (clause-ready? bound entry)
                           (not-any? locals provides))
            blocked?  (and eligible?
                           (guarded-call? bound todo guards entry))]
        (recur (inc i)
               (if-let [more (:locals entry)] (into locals more) locals)
               (cond-> guards (guard? clause) (conj entry))
               (if (and eligible?
                        (not blocked?))
                 (conj ready i)
                 ready)
               (cond-> blocked blocked? (conj i))))
      (if (and (empty? ready)
               (seq blocked))
        (if-let [idx (break-guard-cycle bound todo guards blocked)] [idx] [])
        ready))))

(defn legal-prefix?
  "Check a proposed runtime prefix by original position. Recompute
  readiness after each binding, keeping the original negation scopes.
  An isolated access cannot skip past an opaque call."
  [bound entries positions]
  (loop [available bound
         todo      (mapv #(assoc %1 ::position %2) entries (range))
         pending   (seq positions)]
    (if pending
      (let [idx (first pending)]
        (when-let [i (some #(when (= idx (::position (nth todo %))) %)
                           (ready-clause-indices available todo))]
          (when-not (some #(partial-call? (:clause %)) (take i todo))
            (recur (into available (:provides (nth todo i)))
                   (into (subvec todo 0 i) (subvec todo (inc (long i))))
                   (next pending)))))
      true)))

(defn clause-vars
  "Variables visible outside a clause. Explicit joins hide their private
  witnesses. A plain negation may still correlate with outer bindings."
  [context clause]
  (let [{:keys [requires provides negated]} (clause-deps context clause)]
    (into (into (or requires #{}) provides) negated)))

(defn branch-vars
  "Names used for free-variable validation, respecting nested join scopes."
  [branch]
  (into #{} (mapcat (partial clause-vars {})) (shape/branch-clauses branch)))

(defn- visible-vars [parsed]
  (set (dp/find-vars (:qfind parsed))))

(defn basis
  "Variables distinguishing input tuples before :with is projected away."
  [parsed]
  (let [visible (visible-vars parsed)]
    (if-let [hidden (:qwith parsed)]
      (into visible (map :symbol) hidden)
      visible)))

(defn- projection [parsed]
  (let [visible (visible-vars parsed)
        hidden  (into #{} (map :symbol) (:qwith parsed))]
    {:find visible :with hidden :basis (set/union visible hidden)}))

(defn for-source
  "Preserve bindings used outside this source until their consumers run.
  A residual predicate may still need a variable absent from the basis."
  [{:keys [parsed-q rels late-clauses optimizable-not-joins graph]
    :as context} src]
  (let [consumer (projection parsed-q)
        residual
        (set/union
          (qu/rels-vars rels)
          (into #{} (mapcat (partial clause-vars context))
                (concat late-clauses optimizable-not-joins))
          (reduce-kv (fn [vars other-src nodes]
                       (if (= src other-src)
                         vars
                         (into vars (shape/collect-vars nodes))))
                     #{} graph))]
    (assoc consumer :residual residual
           :required (set/union (:basis consumer) residual))))

(defn join-bindings
  "Bindings each entity must supply to the join search. A key shared
  with another entity is required on both sides of a hash join."
  [nodes component materialized]
  (into {}
        (map (fn [e]
               [e (into #{e} (comp (keep :var) (filter materialized))
                        (:free (nodes e)))]))
        component))

(defn- aggregates [element]
  (cond
    (dp/aggregate? element)
    [(cond-> {:fn  (get-in element [:fn :symbol])
              :var (first (dp/-find-vars element))}
       (or (not (instance? PlainSymbol (:fn element)))
           (not= 1 (count (:args element))))
       (assoc :requires-bindings? true))]
    (dp/find-expr? element) (mapcat aggregates (:args element))))

(defn result
  "Describe the final consumer. Expand aggregate details only for callers
  that need them, reusing the source projection when available."
  ([parsed] (result parsed (projection parsed)))
  ([{:keys [qfind qorder qoffset qlimit]} consumer]
   (let [elements (dp/find-elements qfind)
         aggs     (into [] (mapcat aggregates) elements)]
     (cond-> consumer
       (seq qorder) (assoc :ordering qorder)
       (some? qoffset) (assoc :offset qoffset)
       (and (some? qlimit)
            (not= -1 qlimit)) (assoc :limit qlimit)
       (seq aggs)
       (assoc :aggregates aggs
              :group-by (into #{}
                              (comp (remove dp/aggregate?)
                                    (remove dp/find-expr?)
                                    (mapcat dp/-find-vars))
                              elements))))))

(defn- reduction [aggregates with columns]
  ;; The set determines group membership. Positions distinguish [k count]
  ;; from [count k] and preserve repeated keys in the result.
  (let [keys (into {} (keep-indexed (fn [i v] (when v [i v]))) columns)]
    (cond-> {:aggregates aggregates :group-by (set (vals keys)) :with with}
      (seq keys) (assoc :key-columns keys))))

(defn reduced-output
  "Describe the actual output of a reduction. Each column is a pair of
  :key or an aggregate symbol and its input variable."
  [outputs hidden]
  (when (and (seq outputs)
             (set? hidden)
             (every? shape/binding-var? hidden)
             (every? (fn [[op v :as column]]
                       (and (= 2 (count column))
                            (or (= :key op) (symbol? op))
                            (shape/binding-var? v)))
                     outputs))
    (reduction (into [] (keep (fn [[op v]]
                                (when (symbol? op) {:fn op :var v})))
                     outputs)
               hidden (map #(when (= :key (first %)) (second %)) outputs))))

(defn terminal
  "The final consumer accepts bindings or an exact reduction. After
  reduction only group keys remain bound. Witnesses still distinguish
  contributions, including variables projected away by :with."
  [parsed]
  (let [{:keys [basis group-by aggregates with] :as demand} (result parsed)]
    (cond-> (assoc demand :quality :exact :complete? true
                   :required-vars (or group-by basis))
      (seq aggregates)
      (assoc :reduction
             (let [elements (dp/find-elements (:qfind parsed))]
               (if (every? #(or (instance? Variable %) (dp/aggregate? %))
                           elements)
                 (reduction aggregates with (map :symbol elements))
                 {:requires-bindings? true}))))))

(defn result-order
  "Resolve sort variables to result columns with the comparator's first
  match. A count argument can have the same name as the grouping key."
  [order ^java.util.List find-vars]
  (mapv #(if (symbol? %) (.indexOf find-vars %) %) order))

(defn grouped-count
  "A count needs the distinct find/with basis within each group. The group
  key itself is constant within a run, so only the other witnesses remain."
  [{:keys [qfind qhaving qreturn-map qorder qlimit qoffset] :as parsed}]
  (when (and (instance? FindRel qfind)
             (= 2 (count (:elements qfind)))
             (empty? qhaving)
             (nil? qreturn-map))
    (let [[a b]     (:elements qfind)
          key-first (instance? Variable a)
          group     (if key-first a b)
          aggregate (if key-first b a)]
      (when (and (instance? Variable group)
                 (dp/aggregate? aggregate)
                 (instance? PlainSymbol (:fn aggregate))
                 (= 'count (get-in aggregate [:fn :symbol]))
                 (= 1 (count (:args aggregate)))
                 (instance? Variable (first (:args aggregate))))
        (let [key   (:symbol group)
              basis (basis parsed)]
          (cond-> {:operator   :grouped-count
                   :key        key
                   :key-column (if key-first 0 1)
                   :basis      basis
                   :witnesses  (disj basis key)
                   :preference {:grouping #{key} :ordering [key :asc]}}
            (seq qorder)
            (assoc :ordering (result-order qorder (dp/find-vars qfind)))
            (and (seq qorder)
                 (pos-int? qlimit))
            (assoc :required-count
                   (access/window-end (long (or qoffset 0))
                                      (long qlimit)))))))))

(defn- contribution [per group-by aggregate]
  (case (when-not (:requires-bindings? aggregate) (:fn aggregate))
    count :multiplicity
    count-distinct (if (= #{per} group-by) :multiplicity :distinct-keys)
    (sum avg) :sum
    min :min
    max :max
    :bindings))

(defn branch-needs
  "What must one independent value variable provide per retained key?
  A count of distinct values per key cannot deduplicate across keys."
  [{:keys [basis residual aggregates group-by with]} per variable]
  (cond
    (contains? residual variable) #{:bindings}
    (not (contains? basis variable)) #{:existence}
    (empty? aggregates) (if (seq with) #{:bindings} #{:distinct-keys})
    (contains? group-by variable) #{:distinct-keys}
    :else
    (into #{:multiplicity}
          (keep (fn [aggregate]
                  (when (= variable (:var aggregate))
                    (contribution per group-by aggregate))))
          aggregates)))

(defn independent-branches
  "Given independent patterns, check that the key survives projection,
  each value has one owner and the branches cover the entire basis."
  [{:keys [basis] :as consumer} per branches]
  (let [vars (into #{per} (map :var) branches)]
    (when (and (contains? basis per)
               (= (count vars) (inc (count branches)))
               (set/subset? basis vars))
      (mapv #(assoc % :per per :needs (branch-needs consumer per (:var %)))
            branches))))

(defn supplies?
  "Compare exact quantities for the same branch and key. Multiplicity
  establishes existence, but cannot recover keys or bindings."
  [needs delivers]
  (every? #(or (contains? delivers %)
               (and (= :existence %)
                    (contains? delivers :multiplicity)))
          needs))

(defn contributions
  "Index branch quantities by correlation key, attribute and witness.
  Even two occurrences of one attribute can have different consumers."
  [branches field]
  (into {}
        (map (fn [{:keys [per attr var] :as branch}]
               [[per attr var] (field branch)]))
        branches))

(defn with-result-processor
  "Ordinary bindings can be collected by name. Producers that already
  collected tuples must match every position expected by the processor."
  [demand {:keys [qfind qwith]}]
  (assoc demand :result-processor? true
         :tuple-columns (into (vec (dp/find-vars qfind)) (map :symbol) qwith)))

(defn producer-demand
  "Only the final result processor can sort a complete input and reduce
  ordinary rows. In that case require every basis variable, including
  hidden witnesses. A partial reduction cannot use this alternative."
  [provided demand]
  (if (and (:result-processor? demand)
           (:complete? provided)
           (nil? (:window provided)))
    (cond-> (dissoc demand :ordering)
      (nil? (:tuple-columns provided)) (dissoc :tuple-columns)

      (and (:reduction demand)
           (nil? (:reduction provided))
           (set? (:basis demand)))
      (-> (dissoc :reduction :contributions)
          (assoc :required-vars (into (:basis demand)
                                      (:required-vars demand)))))
    demand))

(defn covers?
  "Check semantic coverage within one logical subset. Raw bindings and
  reductions are separate properties. A conversion must be explicit."
  [provided required]
  (let [bindings (or (:required-vars required)
                     (:required required)
                     (:bindings required)
                     (:basis required))
        needs    (:contributions required)]
    (and (= (:reduction required) (:reduction provided))
         (= (:tuple-columns required) (:tuple-columns provided))
         (or (and (identical? bindings (:bindings provided))
                  (set? bindings))
             (empty? bindings)
             (set/subset? bindings (or (:bindings provided) #{})))
         (or (:reduction required)
             (and (or (empty? (:basis required))
                      (set/subset? (:basis required) (:bindings provided)))
                  (or (empty? (:with required))
                      (set/subset? (:with required) (:bindings provided)))))
         (or (empty? needs)
             (every? (fn [[scope quantities]]
                       (supplies? quantities
                                  (get (:contributions provided) scope)))
                     needs)))))

(defn access-boundary
  "Bindings a source must export before joins are enumerated. A removed
  clause can share a variable with a later clause even when the result
  omits it. Inputs remain available to the residual query."
  [{:keys [qwhere qorig-where qin]} expr outer-joins basis]
  (let [covered   (into (set (:covers expr)) (map :clause) outer-joins)
        originals (:covered-originals expr)
        [inside outside]
        (reduce-kv
          (fn [[inside outside] i clause]
            (let [form (nth qorig-where i)
                  vars (clause-vars {} form)]
              (if (or (contains? covered clause)
                      (contains? originals form))
                [(into inside vars) outside]
                [inside (into outside vars)])))
          [#{} #{}] (vec qwhere))
        inputs    (into #{} (map :symbol) (dp/collect-vars-distinct qin))]
    {:required-vars (set/difference
                      (set/intersection inside (set/union basis outside))
                      inputs)
     :remaining-vars (set/union outside inputs)}))

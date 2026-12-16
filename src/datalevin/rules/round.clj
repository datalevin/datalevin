(ns ^:no-doc datalevin.rules.round
  "Validation and synchronous evaluation of bounded aggregate components."
  (:require
   [datalevin.db :as db]
   [datalevin.query.shape :as shape]
   [datalevin.query-util :as qu]
   [datalevin.relation :as r]
   [datalevin.rules.aggregate :as aggregate]
   [datalevin.rules.clause :as clause]
   [datalevin.rules.fusion :as fusion]
   [datalevin.rules.invariant :as invariant]
   [datalevin.rules.paired :as paired]
   [datalevin.rules.relation :as rel]
   [datalevin.timeout :as timeout]
   [datalevin.util :as u :refer [raise]])
  (:import
   [java.util List]
   [org.eclipse.collections.impl.list.mutable FastList]))

(def ^:dynamic *compile-suffixes?*
  "Compile eligible grouped scalar bindings across rounds on the JVM."
  true)

(def ^:dynamic *compile-updates?*
  "Emit group updates inside compiled rule loops."
  true)

(def ^:dynamic *fuse-reductions?*
  "Run compatible adjacent aggregate stages in one loop."
  true)

(def ^:dynamic *observe-round*
  "Optional diagnostic receiving the round, output list and relations
  retained for the next update. The output list is mutable."
  nil)

(defn head-inputs
  "Return the branch-local variable at each ordinary output position.
  An aggregate result cannot serve as the round coordinate."
  [branches i]
  (if-let [{:keys [inputs ops]} (clause/aggregate-plan branches)]
    (mapv #(when-not %1 %2) ops (inputs i))
    (vec (rest (first (nth branches i))))))

(defn- invalid!
  [reason rule]
  (raise "Invalid bounded aggregate recursion: " reason " in " rule
         {:error :parser/rule-head :rule rule}))

(defn- guard-bound
  [name body previous required]
  (let [limits
        (into #{}
              (keep (fn [form]
                      (when (and (vector? form)
                                 (= 1 (count form))
                                 (seq? (first form))
                                 (= 3 (count (first form)))
                                 (= ['< previous] (take 2 (first form))))
                        (last (first form)))))
              body)
        limit (first limits)]
    (when-not (= 1 (count limits))
      (invalid! "expected one (< ?round bound) guard" name))
    (cond
      (nat-int? limit) [:literal limit]
      (contains? required limit) [:input (required limit)]
      :else (invalid! "expected a nonnegative integer or input bound" name))))

(defn- check-branch
  [rules positions name i calls]
  (let [branches (rules name)
        body     (vec (rest (nth branches i)))
        inputs   (head-inputs branches i)
        n        (clause/required-count branches)
        prefix   (vec (take n inputs))
        required (zipmap prefix (range))
        t        (inputs (positions name))]
    (when (or (nil? t) (required t))
      (invalid! "round must be a free grouping variable" name))
    (if (empty? calls)
      (do
        (when-not (some #{[(list 'ground 0) t]} body)
          (invalid! "expected a round-zero seed" name))
        {:kind :seed})
      (let [bounds
            (for [{:keys [source clause offset]} calls
                  :let [call (body clause)
                        args (vec (shape/clause-args call))]]
              (do
                (when-not (and (not (shape/clause-source call))
                               (= (count args)
                                  (count (rest (ffirst (rules source)))))
                               (= n (clause/required-count (rules source)))
                               (= prefix (take n args)))
                  (invalid! "recursive calls must preserve required inputs"
                            name))
                (when (= 1 offset)
                  (guard-bound name body (args (positions source)) required))))
            bounds (set (remove nil? bounds))]
        (when (< 1 (count bounds))
          (invalid! "inconsistent bounds" name))
        (if (seq bounds)
          {:kind :advance :bound (first bounds)}
          {:kind :same})))))

(defn- phase-branches
  "At zero omit updates. At later rounds omit seeds. Keep the original
  contribution projections aligned with the selected branches."
  [branches kinds omit]
  (let [indices (keep-indexed #(when (not= omit (:kind %2)) %1) kinds)
        plan    (clause/aggregate-plan branches)]
    (when (seq indices)
      (cond-> (mapv branches indices)
        plan (vary-meta assoc ::clause/aggregate
                        (update plan :inputs #(mapv % indices)))))))

(defn- previous-reads
  "Give each advancing call a separate relation name so one body can read
  the same predicate at two different rounds."
  [branches calls aliases]
  (reduce
    (fn [out {:keys [source branch clause offset]}]
      (if (zero? (long offset))
        out
        (update out branch
                (fn [form]
                  (update (vec form) (inc (long clause))
                          #(cons (aliases source) (rest %)))))))
    branches calls))

(defn- invariant-count?
  "Only unconditional counts over plain patterns. Do not move functions,
  input-dependent rules or potentially failing arithmetic ahead of a guard."
  [branches]
  (when-let [{:keys [ops]} (clause/aggregate-plan branches)]
    (and (zero? (clause/required-count branches))
         (every? #{'count} (remove nil? ops))
         (every? #(and (shape/entity-var-eav-pattern? %)
                       (or (shape/free-var? (nth % 2))
                           (= '_ (nth % 2))))
                 (mapcat rest branches)))))

(defn- invariant-counts
  [rules stages]
  (into #{}
        (for [stage stages
              [_ & body] (:later stage)
              call body
              :when (seq? call)
              :let [name (first call)]
              :when (invariant-count? (rules name))]
          name)))

(defn schedule
  "Validate the whole component before running any branch. The same-round
  graph is acyclic and its producers precede their consumers in order."
  [rules scc {:keys [positions calls order same]}]
  (when-not positions
    (invalid! "ambiguous round, hidden dependency or same-round cycle" scc))
  (let [by-rule (group-by :target calls)
        sources (into #{} (keep #(when (= 1 (:offset %)) (:source %))) calls)
        aliases (zipmap sources (repeatedly #(gensym "previous__")))
        stages
        (mapv
          (fn [name]
            (let [branches (rules name)
                  reads    (by-rule name)
                  by-index (group-by :branch reads)
                  kinds    (mapv #(check-branch rules positions name %
                                                (by-index %))
                                 (range (count branches)))
                  later    (previous-reads branches reads aliases)]
              {:name name
               :kinds kinds
               :initial (phase-branches branches kinds :advance)
               :later (phase-branches later kinds :seed)}))
          order)
        kinds  (mapcat :kinds stages)
        bounds (set (keep :bound kinds))]
    (when-not (some #(= :seed (:kind %)) kinds)
      (invalid! "missing round-zero seed" scc))
    (when-not (= 1 (count bounds))
      (invalid! "expected a common round bound" scc))
    {:stages     (mapv #(dissoc % :kinds) stages)
     :positions  positions
     :invariants (invariant-counts rules stages)
     :same       same
     :aliases    aliases
     :bound      (first bounds)}))

(defn- final-stages
  "There is no next update. Only compute the requested predicate and its
  same-round inputs, including when the iteration bound is zero."
  [stages same name]
  (let [needed (reduce (fn [needed {:keys [name]}]
                         (if (needed name)
                           (into needed (same name))
                           needed))
                       #{name} (rseq stages))]
    (filterv #(needed (:name %)) stages)))

(defn- fixed-input
  [context arg]
  (if (shape/free-var? arg)
    (let [values (clause/values-for-var context arg)]
      (when-not (= 1 (count values))
        (raise "Expected a single fixed input for bounded recursion: " arg
               {:error :query/where :var arg}))
      (first values))
    arg))

(defn- run-stage
  [ctx name branches inputs eval-body eval-branch resolve-fn]
  (timeout/assert-time-left)
  (if-not branches
    (rel/empty-rel-for-rule name (:rules ctx))
    (let [columns (rest (ffirst branches))
          seeds   (if (seq inputs)
                    [(r/relation! (zipmap (take (count inputs) columns) (range))
                                  (doto (FastList.)
                                    (.add (object-array inputs))))]
                    [])
          ctx     (assoc ctx :rels seeds)]
      (if (clause/aggregate-plan branches)
        (aggregate/evaluate ctx branches columns eval-branch resolve-fn)
        (eval-body ctx name branches resolve-fn)))))

(defn- requested-rounds
  "Nil means the round is unconstrained. Outer joins still enforce any
  correlations between selected rounds and other arguments."
  [context arg]
  (cond
    (= '_ arg) nil
    (shape/free-var? arg)
    (when ((clause/context-bound-vars context) arg)
      (set (clause/values-for-var context arg)))
    :else #{arg}))

(defn- initial-relations
  [context invariants eval-branch resolve-fn]
  ;; A rule relation is keyed by name alone. Never share across sources.
  (let [rels (:rule-rels context)
        src  qu/*implicit-source*]
    (if (and (seq invariants)
             (= 1 (count (:sources context)))
             (or (vector? src) (set? src) (db/-searchable? src)))
      (reduce
        (fn [out id]
          (let [branches (get (:rules context) id)
                columns  (rest (ffirst branches))]
            (if (contains? out id)
              out
              (assoc out id (aggregate/evaluate context branches columns
                                                eval-branch resolve-fn)))))
        rels invariants)
      rels)))

(defn- stage-loop
  [limit prior facts ops names]
  (let [ops (when *compile-updates?* ops)]
    {:suffix (fusion/loop-planner limit ops facts names)
     :facts  facts
     :prior  prior
     :join   (volatile! nil)
     :ops    ops
     :limit  limit}))

(defn- plan-stages
  "Earlier aggregate stages can supply invariant inputs to later ones.
  A combined loop and its ordinary fallback share the same fact slot."
  [rules limit stages same]
  (loop [todo  stages
         prior []
         out   []]
    (if-let [stage (first todo)]
      (if-let [plan (clause/aggregate-plan (rules (:name stage)))]
        (let [facts (volatile! nil)
              right (second todo)
              joint (when (and *fuse-reductions?*
                               (clause/aggregate-plan (:initial right)))
                      (paired/combine-reductions rules same stage right))
              names [(:name stage)]
              code  (stage-loop limit prior facts (:ops plan) names)
              stage (cond-> (assoc stage :rule-loop code)
                      joint
                      (assoc :joint
                             (assoc joint :next (:name right)
                                    :loop (stage-loop
                                            limit prior facts (:ops joint)
                                            (conj names (:name right))))))]
          (recur (next todo) (conj prior facts) (conj out stage)))
        (recur (next todo) prior (conj out stage)))
      out)))

(defn- publish-reductions
  "Restore the two public rule layouts, including empty groups."
  [rels left right result forms]
  (let [[_ t a b] (ffirst forms)
        project   (fn [stage v]
                    (let [cols (rest (ffirst (:initial stage)))]
                      (-> (rel/project-rule-result result [t v])
                          (rel/rename-rel-attrs cols)
                          (r/with-unique-key cols))))]
    (assoc rels (:name left) (project left a)
                (:name right) (project right b))))

(defn- run-stages
  "Check adjacency again after pruning the final round. A second model
  row can change each head's distinct contributions independently."
  [stages phase start evaluate!]
  (loop [rels start
         todo (seq stages)]
    (if-let [{:keys [name skip-pair paired joint rule-loop]} (first todo)]
      (cond
        (and joint
             (= (:next joint) (:name (second todo)))
             (= 1 (count (:tuples (get rels (:source joint))))))
        (let [forms  (:forms joint)
              result (evaluate! rels name forms (:loop joint))]
          (recur (publish-reductions rels (first todo) (second todo)
                                     result forms)
                 (nnext todo)))

        (and skip-pair
             (paired/available? rels skip-pair))
        (recur (dissoc rels name) (next todo))

        :else
        (let [[producer combined] paired
              forms (if (and paired
                             (not (contains? rels producer)))
                      combined
                      (phase (first todo)))]
          (recur (assoc rels name (evaluate! rels name forms rule-loop))
                 (next todo))))
      rels)))

(defn evaluate
  "Only advancing calls read across a round boundary. Keep those inputs
  complete even when the caller asks for just one row of one round."
  [context name args eval-body eval-branch resolve-fn optimize?]
  (let [rules    (:rules context)
        branches (rules name)
        columns  (rest (ffirst branches))
        {:keys [stages aliases bound same positions invariants]}
        (::clause/rounds (meta branches))
        inputs   (mapv #(fixed-input context %)
                       (take (clause/required-count branches) args))
        limit    (if (= :input (first bound))
                   (get inputs (second bound))
                   (second bound))
        program  (reduce-kv #(assoc %1 %3 (rules %2)) rules aliases)
        local    (cond-> (assoc (select-keys context [:sources :rules-deps])
                               :rules program)
                   optimize? (assoc :rule-call-fn (:rule-call-fn context)))
        history  (FastList.)]
    (when-not (= (count args) (count columns))
      (raise "Arity mismatch for bounded rule " name
             {:error :query/where :args args}))
    (when-not (nat-int? limit)
      (raise "Expected a nonnegative integer round bound: " limit
             {:error :query/where :bound limit}))
    (let [limit  (long limit)
          wanted (when optimize?
                   (requested-rounds context (nth args (positions name))))
          base   (if (and optimize?
                          (> limit 1))
                   (initial-relations context invariants eval-branch resolve-fn)
                   (:rule-rels context))
          fuse?  (and (:rule-call-fn local)
                      (empty? inputs))
          stages (if fuse? (paired/plan stages name same aliases) stages)
          stages (if (and fuse?
                          *compile-suffixes?*
                          (> limit 1)
                          (not (u/graal?)))
                   (plan-stages rules limit stages same)
                   stages)
          live   (keys aliases)
          final  (final-stages stages same name)
          run!   (fn [rels id forms code]
                   (let [ctx (assoc local :rule-rels rels :rule-loop code)]
                     (run-stage ctx id forms inputs eval-body eval-branch
                                resolve-fn)))]
      (try
        (loop [t        0
               previous {}]
          (timeout/assert-time-left)
          (let [start (reduce-kv #(assoc %1 %3 (previous %2)) base aliases)
                phase (if (zero? t) :initial :later)
                current (run-stages (if (= t limit) final stages)
                                    phase start run!)
                done? (or (= t limit)
                          (not-any? #(r/rel-not-empty (current (:name %)))
                                    stages))
                carry (when-not done?
                        (if optimize? (select-keys current live) current))]
            (when (or (nil? wanted) (contains? wanted t))
              (.addAll history ^List (:tuples (current name))))
            (when *observe-round*
              (*observe-round* t history (when carry (merge base carry))))
            (if done?
              (rel/map-rule-result
                (r/relation! (zipmap columns (range)) history) columns args)
              (recur (inc t) carry))))
        (finally
          (doseq [stage stages]
            (invariant/release! (:facts (:rule-loop stage)))))))))

(ns ^:no-doc datalevin.rules.round
  "Validation and synchronous evaluation of bounded aggregate components."
  (:require
   [datalevin.query.shape :as shape]
   [datalevin.relation :as r]
   [datalevin.rules.aggregate :as aggregate]
   [datalevin.rules.clause :as clause]
   [datalevin.rules.relation :as rel]
   [datalevin.timeout :as timeout]
   [datalevin.util :refer [raise]])
  (:import
   [java.util List]
   [org.eclipse.collections.impl.list.mutable FastList]))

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
    {:stages  (mapv #(dissoc % :kinds) stages)
     :same    same
     :aliases aliases
     :bound   (first bounds)}))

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

(defn evaluate
  "Keep the full requested history. Publish the completed current relations
  together as the previous round for the next iteration."
  [context name args eval-body eval-branch resolve-fn]
  (let [rules    (:rules context)
        branches (rules name)
        columns  (rest (ffirst branches))
        {:keys [stages aliases bound same]} (::clause/rounds (meta branches))
        inputs   (mapv #(fixed-input context %)
                       (take (clause/required-count branches) args))
        limit    (if (= :input (first bound))
                   (get inputs (second bound))
                   (second bound))
        program  (reduce-kv #(assoc %1 %3 (rules %2)) rules aliases)
        local    (assoc (select-keys context [:sources :rules-deps])
                        :rules program)
        history  (FastList.)]
    (when-not (= (count args) (count columns))
      (raise "Arity mismatch for bounded rule " name
             {:error :query/where :args args}))
    (when-not (nat-int? limit)
      (raise "Expected a nonnegative integer round bound: " limit
             {:error :query/where :bound limit}))
    (loop [t        0
           previous {}]
      (timeout/assert-time-left)
      (let [start (reduce-kv #(assoc %1 %3 (previous %2))
                             (:rule-rels context) aliases)
            phase (if (zero? t) :initial :later)
            current
            (reduce
              (fn [rels stage]
                (let [id  (:name stage)
                      ctx (assoc local :rule-rels rels)]
                  (assoc rels id
                         (run-stage ctx id (phase stage) inputs eval-body
                                    eval-branch resolve-fn))))
              start (if (= t limit) (final-stages stages same name) stages))]
        (.addAll history ^List (:tuples (current name)))
        (if (or (= t limit)
                (not-any? #(r/rel-not-empty (current (:name %))) stages))
          (rel/map-rule-result (r/relation! (zipmap columns (range)) history)
                               columns args)
          (recur (inc t) current))))))

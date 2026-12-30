(ns datalevin.query.plan-invariants
  "Check generated queries against the logical and physical schedule.
  Like the parser, deduplicate source forms once, before substitution."
  (:require
   [clojure.set :as set]
   [clojure.walk :as walk]
   [datalevin.constants :as c]
   [datalevin.parser :as dp]
   [datalevin.query.reference :as ref]
   [datalevin.query.shape :as shape]))

(defn- check [ok reason data]
  (when-not ok (throw (ex-info (name reason) (assoc data :invariant reason)))))

(defn- same-clauses [stage expected actual]
  (check (= (frequencies expected) (frequencies actual))
         :clause-coverage {:stage stage :expected expected :actual actual}))

(defn- variables [form] (shape/collect-vars form))

(defn- supplies [clause]
  (cond
    (shape/call-clause? clause) (variables (second clause))
    (#{'not 'not-join} (first clause)) #{}
    (= 'and (first clause)) (reduce into #{} (map supplies (next clause)))
    (= 'or (first clause)) (apply set/intersection (map supplies (next clause)))
    (= 'or-join (first clause)) (variables (second clause))
    :else (variables clause)))

(defn- dependencies
  "Determine correlation in source order, before reordering. A local in
  plain not becomes a constraint only if it was already in scope."
  [initial clauses rules]
  (loop [bound initial
         todo  (seq clauses)
         needs {}]
    (if-let [clause (first todo)]
      (let [args (cond
                   (shape/call-clause? clause) (variables (first clause))
                   (= 'not-join (first clause)) (variables (second clause))
                   (#{'not 'or} (first clause)) (variables clause)
                   (= 'or-join (first clause)) (variables (second clause))
                   :else
                   (let [required (second (ffirst (rules (first clause))))]
                     (if (vector? required)
                       (variables (take (count required) (rest clause)))
                       #{})))
            req  (cond
                   (= 'not (first clause))
                   (let [body    (next clause)
                         reads   (for [c body :when (shape/call-clause? c)]
                                   (variables (first c)))
                         written (reduce into #{} (map supplies body))]
                     (into (set/intersection bound args)
                           (remove written (mapcat seq reads))))
                   ;; An earlier predicate may consume an output produced
                   ;; by every arm. It need not supply that output.
                   (= 'or (first clause))
                   (set/difference (set/intersection bound args)
                                   (supplies clause))
                   (= 'or-join (first clause))
                   (let [[_ [head] & arms] clause
                         common (apply set/intersection (map supplies arms))]
                     (into (set/difference args common)
                           (when (vector? head) head)))
                   :else args)]
        ;; A forward reference in an earlier call is already in scope.
        (recur (into (into bound req) (supplies clause)) (next todo)
               (assoc needs clause req)))
      needs)))

(defn- require-bound [bound required clause]
  (check (set/subset? required bound) :unbound-input
         {:clause clause :missing (set/difference required bound)}))

(defn- connect [groups vs]
  (if (seq vs)
    (let [touches? #(some vs %)]
      (conj (filterv (complement touches?) groups)
            (reduce into vs (filter touches? groups))))
    groups))

(defn- connect-clause [groups clause]
  (if-let [outputs (not-empty (supplies clause))]
    (connect groups (into outputs
                          (when (shape/function-clause? clause)
                            (variables (first clause)))))
    groups))

(defn- product? [groups args]
  (next (filter #(some args %) groups)))

(defn- check-late
  "Walk the reported order verbatim. Source positions tell us which
  filters may guard a function, never which clause to execute next."
  [groups needs source clauses]
  (let [positions (zipmap source (range))
        earlier?  (fn [a b]
                    (< (long (get positions a -1))
                       (long (get positions b -1))))]
    (loop [groups groups
           todo   (seq clauses)]
      (when-let [clause (first todo)]
        (let [bound (reduce into #{} groups)
              reads (get needs clause (variables clause))]
          (require-bound bound reads clause)
          (when (= 'not (first clause))
            (check (= reads (set/intersection bound (variables clause)))
                   :captured-local {:clause clause :bound bound :inputs reads}))
          (when (and (shape/predicate-clause? clause)
                     (product? groups reads))
            ;; A function written after this predicate may depend on it
            ;; to reject invalid inputs. It cannot justify moving the guard.
            (let [available (remove #(and (shape/function-clause? %)
                                          (earlier? clause %))
                                    (next todo))]
              (check (product? (reduce connect-clause groups available) reads)
                     :premature-product
                     {:predicate clause :pending available})))
          (recur (connect-clause groups clause) (next todo)))))))

(defn- prepared-ground? [[call binding :as clause] bound]
  (and (shape/function-clause? clause)
       (= 'ground (first call))
       (= 2 (count call))
       (or (vector? (second call)) (set? (second call)))
       (vector? binding)
       (= 2 (count binding))
       (= '... (second binding))
       (contains? bound (first binding))))

(defn- prepared-clauses
  "The preparation passes consume bound patterns and can derive a value
  from another occurrence on a cardinality-one attribute."
  [schema {:keys [before after relations empty-preparation?]}]
  (let [bound (reduce into #{} relations)]
    (loop [todo (seq before)
           rest (seq after)]
      (if-let [[e a v :as clause] (first todo)]
        (cond
          (= clause (first rest))
          (recur (next todo) (next rest))

          (prepared-ground? clause bound)
          (recur (next todo) rest)

          :else
          (do
            (check (and (shape/eav-pattern? clause)
                        ;; An empty materialized input ends the join before
                        ;; subsequent patterns contribute their columns.
                        (or empty-preparation?
                            (set/subset? (variables clause) bound)
                            (and (bound v)
                                 (not= :db.cardinality/many
                                       (get-in schema [a :db/cardinality]))
                                 (some #(and (= [e a] (take 2 %))
                                             (empty? (variables (nth % 2))))
                                       after))))
                   :missing-prepared-pattern {:clause clause :bound bound})
            (recur (next todo) rest)))
        (check (empty? rest) :unexpected-preparation {:extra rest})))))

(defn- query-map [query]
  (if (map? query) query (dp/query->map query)))

(defn- keyed [needs clause]
  (case (first clause)
    not (list* 'not-join (needs clause) (next clause))
    not-join (list* 'not-join (set (second clause)) (nnext clause))
    clause))

(defn- inline-call [rules clause]
  (let [bodies (get rules (first clause))]
    (if (= 1 (count bodies))
      (let [[[_ & args] & body] (first bodies)]
        (walk/postwalk-replace (zipmap args (next clause)) body))
      [clause])))

(defn- check-union [rules call [op exports & arms]]
  ;; Each branch of an inlined rule substitutes its own private wildcard.
  (let [vars (variables call)
        arm  (fn [[head & body]]
               (let [form (walk/postwalk-replace
                            (zipmap (next head) (next call)) body)
                     forms (mapcat #(inline-call rules %) form)]
                 (if (next forms) (cons 'and forms) (first forms))))
        hide #(if (and (shape/binding-var? %)
                       (not (vars %))) '_ %)]
    (check (and (= op 'or-join)
                (= vars (set exports)))
           :rule-exports {:call call :exports exports})
    (same-clauses :rule-arms (map arm (rules (first call)))
                  (walk/postwalk hide arms))))

(defn- materialized-patterns [decisions]
  ;; A chosen lookup can also consume a group of bound patterns. Rejected
  ;; trials leave their clauses in the residual query.
  (for [{:keys [strategy materialization-stages]} decisions
        :when (= :pre-materialized-value-lookup strategy)
        {:keys [pattern patterns]} materialization-stages
        clause (or patterns [pattern])]
    clause))

(defn- source-coverage [query args schema report]
  (let [schedule (:clause-schedule report)
        {:keys [before after where]} schedule
        consumed (materialized-patterns (:pre-materialization-decisions report))
        inputs (zipmap (next (:in query)) args)
        rules  (group-by ffirst (get inputs '%))
        plug   (into {} (filter (fn [[k _]]
                                  (and (shape/binding-var? k)
                                       (not ((variables before) k)))))
                     inputs)
        source (walk/postwalk-replace plug (distinct (:where query)))
        needs  (dependencies (variables (:in query)) source rules)]
    (same-clauses :input (map #(keyed needs %) source)
                  (map #(keyed needs %) before))
    (prepared-clauses schema schedule)
    (let [expand
          (fn [i clause]
            (let [form (nth where i nil)]
              (cond
                ;; Required inputs and constrained outputs can keep a
                ;; rule boundary. Account for the call itself in that case.
                (= clause form) [clause]
                (and (rules (first clause))
                     (= 'or-join (first form)))
                (do (check-union rules clause form) [form])
                :else (inline-call rules clause))))
          ;; A private variable can become a wildcard in an inlined rule.
          forms  (mapcat expand (range) after)
          counts (frequencies (tree-seq coll? seq forms))
          used   (variables [(:find query) (:with query) (:in query)])
          unused (fn [v] (and (shape/binding-var? v)
                              (= 1 (counts v))
                              (not (used v))))
          canon  (fn [x]
                   (cond
                     (and (symbol? x)
                          (.startsWith (name x) "?placeholder__")) '_
                     (unused x) '_
                     :else x))]
      (same-clauses :rewrite
                    (walk/postwalk canon forms)
                    (walk/postwalk canon (concat consumed where))))))

(defn- component-steps [components]
  (mapcat #(tree-seq :target :target %) (mapcat identity components)))

(defn- check-component [needs initial steps]
  (reduce
    (fn [previous {:keys [index target cols clause] :as step}]
      (when clause
        (require-bound (variables previous)
                       (get needs clause (variables clause)) clause))
      (when (some? index)
        (check (< -1 (long index) (count previous))
               :bad-lookup-slot {:step step :previous previous}))
      (when (seq target)
        (let [indexed? (and (= :semi-join (:op step))
                            (#{:index :distinct-index} (:access step)))]
          (check-component needs (if indexed? previous initial) target)))
      cols)
    initial steps))

(defn- scan-alias [clause]
  (when (shape/predicate-clause? clause)
    (let [[op v a] (first clause)]
      (when (and (= '= op)
                 (symbol? a)
                 (.startsWith (name a) "?__scan"))
        [a v]))))

(defn- scheduled-clauses [{:keys [opt-clauses late-clauses clause-schedule]}]
  (let [{:keys [components where]} clause-schedule
        filters (keep :clause (component-steps components))
        all     (concat opt-clauses filters late-clauses)
        ;; Two scans assigning the same logical column may use an internal
        ;; alias, but only if an equality joins it back to the original.
        aliases (into {} (keep scan-alias) all)]
    (same-clauses :schedule
                  (concat where (map (fn [[_ v]] [(list '= v v)]) aliases))
                  (walk/postwalk-replace aliases all))))

(defn- interval [v [op x y]]
  (when (and (#{'< '<= '> '>=} op)
             (or (= x v) (= y v)))
    (let [lower? (= (= x v) (boolean (#{'> '>=} op)))]
      [(if lower? :lo :hi)
       [(if (#{'< '>} op) :open :closed) (if (= x v) y x)]])))

(defn- tighter [side [edge x :as left] [_ y :as right]]
  (if (or ((if (= side :lo) > <) (long x) (long y))
          (and (= x y)
               (= edge :open)))
    left right))

(defn- expected-range [v tests]
  ;; With IN, the only possible answers are its points. Test each point
  ;; against the remaining pushed constraints without interval arithmetic.
  (if-let [points (some #(when (= 'in (ffirst %)) (last (first %))) tests)]
    (let [query {:find [v] :in [[v '...]] :where tests}
          hits  (sort (map first (ref/q query points)))]
      (if (seq hits)
        (mapv #(vector [:closed %] [:closed %]) hits)
        :empty-range))
    (when (every? #(interval v (first %)) tests)
      (let [edges (group-by first (map #(interval v (first %)) tests))
            bound (fn [side]
                    (when-let [xs (seq (edges side))]
                      (reduce (partial tighter side) (map second xs))))
            lo    (bound :lo)
            hi    (bound :hi)]
        (if (and lo
                 hi
                 (or (> (long (second lo)) (long (second hi)))
                     (and (= (second lo) (second hi))
                          (some #{:open} [(first lo) (first hi)]))))
          :empty-range
          [[(or lo [:closed c/v0]) (or hi [:closed c/vmax])]])))))

(defn- check-bounds [schema entries predicates steps]
  (doseq [{:keys [attr var range pred]} entries
          :let [tests (filterv #(and ((variables %) var)
                                     (not (some #{(first %)} pred)))
                               predicates)]]
    ;; String bounds can be conservative when a residual enforces the test.
    (when (and (seq tests)
               (= :db.type/long (get-in schema [attr :db/valueType])))
      (when-let [expected (expected-range var tests)]
        (check (= expected range) :scan-bounds
               {:variable var :expected expected :range range})))
    (doseq [step steps
            :when (and (= :init (:op step))
                       (= attr (:attr step))
                       ((variables (:cols step)) var))]
      (check (= range (:range step)) :physical-bounds
             {:step step :expected range}))))

(defn- check-attributes [steps scans]
  (let [reads (frequencies (mapcat #(if (:attr %) [(:attr %)] (:attributes %))
                                   steps))]
    (doseq [[a n] (frequencies (map second scans))]
      (check (<= (long n) (long (get reads a 0)))
             :missing-scan {:attribute a :required n :observed reads}))))

(defn- point-projection? [report]
  (#{:bound-projection :entity-lookup}
   (get-in report [:selected-plan-alternative :physical-ir :input :op])))

(defn check-schedule!
  "Validate the clauses in this report against its own input relations.
  Replayed plans may have already materialized some source patterns."
  ([report] (check-schedule! report {} []))
  ([{:keys [clause-schedule late-clauses] :as report} query args]
   (when-not (and (point-projection? report)
                  (empty? late-clauses))
     (let [{:keys [relations components where]} clause-schedule
           inputs (zipmap (next (:in (query-map query))) args)
           rules  (group-by ffirst (get inputs '%))
           needs  (dependencies (reduce into #{} relations) where rules)]
       (check (some? where) :missing-schedule {:late-clauses late-clauses})
       (scheduled-clauses report)
       ;; A proved empty root never executes its residual clauses. The
       ;; explain report retains them in source order for coverage.
       (when-not (:proved-empty? clause-schedule)
         (let [outputs (map #(variables (check-component needs [] %))
                            components)]
           (check-late (reduce connect [] (concat relations outputs))
                       needs where late-clauses)))))
   true))

(defn- conventional!
  [query args schema
   {:keys [clause-schedule opt-clauses query-graph] :as report}]
  (let [{:keys [components where]} clause-schedule
        scans   (filter #(keyword? (second %)) opt-clauses)
        fields  (for [[e node] (get query-graph '$)
                      field (concat (:free node) (:bound node))]
                  (assoc field :entity e))
        preds   (filter shape/predicate-clause? opt-clauses)]
    (check (some? where) :missing-schedule {:query query})
    (source-coverage query args schema report)
    (check-schedule! report query args)
    (let [normalize (fn [[e a v]]
                      [(if (shape/lookup-ref? e) :literal
                           (if (int? e) :literal e))
                       a (if (or (= v '_)
                                 (and (symbol? v)
                                      (.startsWith (name v) "?blank")))
                           nil v)])]
      (same-clauses :graph (map normalize scans)
                    (for [{:keys [entity attr var val]} fields]
                      (normalize [entity attr (or var val)]))))
    (doseq [pred preds]
      (require-bound (variables scans) (variables pred) pred)
      (let [sites (filter #((variables pred) (:var %)) fields)]
        (check (some #(or (some #{(first pred)} (:pred %))
                          (and (:range %)
                               (#{'< '<= '> '>= '= 'in 'not-in 'like}
                                (ffirst pred))))
                     sites)
               :missing-predicate {:clause pred :sites sites})))
    (when (and (seq scans)
               (seq (:plan report)))
      (check (seq components) :missing-scan {:scans scans}))
    (let [steps (component-steps components)]
      (when (seq components)
        (check-attributes steps scans))
      (check-bounds schema fields preds steps))
    true))

(defn check-plan!
  "Check the complete plan-only explain report against its input query."
  [query args schema report]
  (let [query (query-map query)]
    (if (point-projection? report)
      (let [ir       (get-in report [:selected-plan-alternative :physical-ir])
            clauses  (:where query)
            scans    (filter shape/eav-pattern? clauses)
            checks   (filter shape/predicate-clause? clauses)
            ;; The input consumes one anchor. Its value stays in the
            ;; invocation and is deliberately absent from the physical IR.
            {:keys [entity attribute]} (:input ir)
            anchor   (when attribute
                       (some #(when (= [entity attribute] (take 2 %)) %)
                             scans))
            ;; Simple entity lookups attach comparisons to the field read.
            physical (if (= :entity-lookup (get-in ir [:input :op]))
                       (filter :comparison (:operators ir))
                       (get-in ir [:sink :checks]))]
        (same-clauses :point-clauses clauses (concat scans checks))
        (when attribute
          (check anchor :clause-coverage {:input (:input ir)}))
        (same-clauses :point-patterns (map next scans)
                      (cond-> (map (juxt :attr :v) (:operators ir))
                        anchor (conj (next anchor))))
        (same-clauses :point-checks (map #(take 2 (first %)) checks)
                      (map (juxt :comparison :v) physical))
        (require-bound (variables [scans (:in query)])
                       (variables checks) checks)
        true)
      (conventional! query args schema report))))

(defn- connected-before-guards? [clauses]
  ;; Patterns can move ahead of a filter. A function written after the
  ;; filter may need its protection, so it cannot establish a linear bound.
  (let [groups (reduce connect-clause [] (remove shape/call-clause? clauses))]
    (loop [groups groups
           calls  (seq (filter shape/call-clause? clauses))]
      (if-let [call (first calls)]
        (and (not (and (shape/predicate-clause? call)
                       (product? groups (variables (first call)))))
             (recur (connect-clause groups call) (next calls)))
        (= 1 (count groups))))))

(defn check-peak!
  "A regression budget for these small generated graphs. A connected
  many-to-many join in general need not have linear intermediates."
  [query datoms report]
  (check (contains? report :result) :missing-result {:query query})
  (let [peak   (or (:max-intermediate-size report)
                   (get-in report [:point-lookup-projection :output-tuples]))
        result (:result report)
        rows   (long (cond (nil? result) 0
                           (coll? result) (count result)
                           :else 1))
        limit  (* 8 (+ 1 (count datoms) rows))]
    (when (connected-before-guards? (:where (query-map query)))
      (check (and (nat-int? peak)
                  (<= (long peak) limit))
             :intermediate-size {:peak peak :limit limit :rows rows}))
    peak))

(ns datalevin.query.reference
  "A small, independent interpreter for differential tests. A database is a
  vector of [entity attribute value] facts. Environments map variables to
  values. No indexes, planner, Datalevin parser or query functions.

  The test language uses a single source, finite positive recursive rules
  and unordered results. Unsupported constructs should fail loudly."
  (:require
   [clojure.string :as str])
  (:import
   [java.util.regex Pattern]))

(defn- invalid [reason form]
  (throw (ex-info reason {:form form})))

(defn- variable? [x]
  (and (symbol? x)
       (str/starts-with? (name x) "?")))

(defn- value [env term]
  (if (variable? term)
    (if (contains? env term)
      (get env term)
      (invalid "Unbound variable" term))
    term))

(defn- unify
  "Return an extended environment, or nil for a failed equality.
  A bound false or nil is still a constraint. Each _ is independent."
  [env term v]
  (cond
    (= term '_) env
    (and (variable? term)
         (not (contains? env term))) (assoc env term v)
    (= (value env term) v) env))

(defn- match-row [env terms row]
  (reduce (fn [env [term v]]
            (or (unify env term v) (reduced nil)))
          env (map vector terms row)))

(defn- bind-value [env binding v]
  (cond
    (or (variable? binding) (= '_ binding))
    (when-let [row (unify env binding v)] [row])

    (and (vector? binding)
         (= '... (second binding)))
    (mapcat #(bind-value env (first binding) %) v)

    (and (vector? binding)
         (= 1 (count binding))
         (vector? (first binding)))
    (mapcat #(bind-value env (first binding) %) v)

    (and (vector? binding)
         (= (count binding) (count v)))
    (when-let [row (match-row env binding v)] [row])

    :else (invalid "Unsupported or mismatched binding" binding)))

(defn- inputs [spec args]
  (when-not (= (count spec) (count args))
    (invalid "Incorrect input count" spec))
  (reduce (fn [ctx [binding arg]]
            (case binding
              $ (assoc ctx :facts (vec (distinct arg)))
              % (assoc ctx :rules arg)
              (update ctx :envs
                      #(mapcat (fn [env] (bind-value env binding arg)) %))))
          {:facts [] :envs [{}]}
          (map vector spec args)))

(defn- like?
  "Compile SQL wildcards to a full Java regex. Dot includes newlines and
  matches one Unicode code point. Ignore a trailing escape."
  ([text pattern] (like? text pattern {}))
  ([text pattern {:keys [escape] :or {escape \!}}]
   (let [esc (str escape)]
     (loop [[c d & more :as chars] (re-seq #"(?s)." pattern)
            regex                  "(?s)"]
       (cond
         (nil? c) (boolean (re-matches (re-pattern regex) text))
         (= c esc)
         (if d
           (if (or (= d esc) (#{"%" "_"} d))
             (recur more (str regex (Pattern/quote d)))
             (invalid "Bad LIKE escape" pattern))
           (recur nil regex))
         :else
         (recur (next chars)
                (str regex (case c
                             "%" ".*"
                             "_" "."
                             (Pattern/quote c)))))))))

(defn- ordered [accept?]
  (fn [& args]
    (every? (fn [[a b]] (accept? (compare a b))) (partition 2 1 args))))

(def ^:private functions
  {'= = 'not= not= '!= not=
   '< (ordered neg?) '<= (ordered (complement pos?))
   '> (ordered pos?) '>= (ordered (complement neg?))
   '+ + '- - '* * 'inc inc 'dec dec 'mod mod
   'odd? odd? 'even? even? 'pos? pos? 'zero? zero?
   'true? true? 'false? false? 'nil? nil? 'some? some?
   'identity identity 'ground identity 'str str 'tuple vector
   're-pattern re-pattern 're-find re-find
   'clojure.string/includes? str/includes?
   'in (fn [x xs] (contains? (set xs) x))
   'not-in (fn [x xs] (not (contains? (set xs) x)))
   'like like? 'not-like (complement like?)})

(defn- expression [env form]
  (if (seq? form)
    (let [[op & args] form
          f           (get functions op)]
      (when-not f (invalid "Unknown reference function" op))
      (apply f (map #(expression env %) args)))
    (value env form)))

(defn- call [env [form binding :as clause]]
  (let [result (expression env form)]
    (case (count clause)
      1 (when result [env])
      2 (when (some? result) (bind-value env binding result))
      (invalid "Bad call" clause))))

(declare conjunction)

(defn- branches [ctx env exports arms]
  ;; Names omitted from the join vector are private even when a variable
  ;; with that name exists outside the branch.
  (let [seed (if exports (select-keys env exports) env)]
    (distinct
      (for [arm arms
            result (conjunction ctx [seed] [arm])]
        (if exports
          (reduce (fn [out v] (assoc out v (value result v))) env exports)
          result)))))

(defn- invoke-rule [{:keys [tables arities]} env [op & args :as clause]]
  (when-not (= (arities op) (count args))
    (invalid "Unknown rule or incorrect arity" clause))
  (keep #(match-row env args %) (tables op)))

(defn- clause-rows [ctx env clause]
  (cond
    (and (vector? clause)
         (seq? (first clause)))
    (call env clause)

    (vector? clause)
    (let [terms (if (= '$ (first clause)) (subvec clause 1) clause)
          ;; Resolve a literal lookup ref only in the entity position.
          ;; A vector passed to equality stays a vector.
          terms (if (vector? (first terms))
                  (let [[a v] (first terms)
                        ids   (for [[e k x] (:facts ctx)
                                    :when (and (= a k)
                                               (= v x))]
                                e)]
                    (when-not (= 1 (count ids))
                      (invalid "Expected a unique lookup ref" terms))
                    (assoc terms 0 (first ids)))
                  terms)]
      (when-not (<= 1 (count terms) 3)
        (invalid "Bad data pattern" clause))
      (keep #(match-row env terms %) (:facts ctx)))

    (seq? clause)
    (let [[op & body] clause]
      (case op
        and (conjunction ctx [env] body)
        not (when-not (seq (conjunction ctx [env] body)) [env])
        not-join
        (let [join (first body)
              _    (doseq [v join] (value env v))
              seed (select-keys env join)]
          (when-not (seq (conjunction ctx [seed] (next body))) [env]))
        or (branches ctx env nil body)
        or-join
        (let [[join & arms] body
              [required & other] join
              exports (if (vector? required) (into required other) join)]
          (when (vector? required)
            (doseq [v required] (value env v)))
          (branches ctx env exports arms))
        (invoke-rule ctx env clause)))

    :else (invalid "Unsupported clause" clause)))

(defn- conjunction [ctx envs clauses]
  (reduce (fn [rows clause]
            (mapcat #(clause-rows ctx % clause) rows))
          envs clauses))

(defn- rule-arities [rules]
  (reduce (fn [arities [[op & args :as head]]]
            (when-not (every? variable? args)
              (invalid "Expected a plain rule head" head))
            (when-not (= (get arities op (count args)) (count args))
              (invalid "Inconsistent rule arity" head))
            (assoc arities op (count args)))
          {} rules))

(defn- derive-rule [ctx tables [[op & args] & body]]
  ;; Start each rule with a fresh scope. Every call in the body reads the
  ;; entire preceding round, including both calls in non-linear recursion.
  (let [rows (conjunction ctx [{}] body)]
    (update tables op into (map (fn [env] (mapv #(value env %) args)) rows))))

(defn- fixpoint [{:keys [rules] :as ctx}]
  (let [arities (rule-arities rules)
        ctx     (assoc ctx :arities arities)]
    ;; Negation over base facts is fine. Negated derived relations need
    ;; stratification, which is outside this finite positive rule fragment.
    (doseq [[_ & body] rules
            form (tree-seq sequential? seq body)
            :when (and (seq? form)
                       (#{'not 'not-join} (first form)))]
      (when (some #(and (seq? %)
                        (contains? arities (first %)))
                  (tree-seq sequential? seq form))
        (invalid "Negated rule dependency" form)))
    (loop [tables (zipmap (keys arities) (repeat #{}))
           round  0]
      (when (= 128 round)
        (invalid "Reference rule iteration limit exceeded" rules))
      (let [snapshot (assoc ctx :tables tables)
            more     (reduce (partial derive-rule snapshot) tables rules)]
        (if (= more tables)
          snapshot
          (recur more (inc round)))))))

(defn- aggregate [rows [op arg :as form]]
  (when-not (= 2 (count form))
    (invalid "Expected a unary aggregate" form))
  (let [values (map #(value % arg) rows)]
    (case op
      count (count values)
      count-distinct (count (set values))
      distinct (set values)
      sum (reduce + 0 values)
      ;; Divide integers exactly before converting the result to a double.
      avg (double (apply / [(reduce + 0 values) (count values)]))
      min (first (sort values))
      max (last (sort values))
      (invalid "Unsupported aggregate" form))))

(defn- project [envs columns with]
  ;; Distinctness is over all find inputs together with :with, before
  ;; grouping. A hidden variable can therefore change the multiplicity.
  (let [basis (into (set with) (map #(if (seq? %) (second %) %)) columns)
        rows  (set (map #(select-keys % basis) envs))
        keys  (remove seq? columns)]
    (if (some seq? columns)
      (for [[_ group] (group-by #(select-keys % keys) rows)]
        (mapv #(if (seq? %) (aggregate group %) (value (first group) %))
              columns))
      (map (fn [row] (mapv #(value row %) columns)) rows))))

(defn- sections [query]
  (if (map? query)
    query
    (loop [parts {}
           part  nil
           items (seq query)]
      (if items
        (let [item (first items)]
          (if (keyword? item)
            (recur parts item (next items))
            (recur (update parts part (fnil conj []) item) part (next items))))
        parts))))

(defn result-shape
  "Tuple and scalar results have fixed positions. Collections and relations
  can arrive in any order."
  [query]
  (let [[head tail] (:find (sections query))]
    (cond
      (= '. tail) :scalar
      (vector? head) (if (= '... (second head)) :collection :tuple)
      :else :relation)))

(defn- results [{:keys [find with] :as query} envs]
  (let [shape   (result-shape query)
        columns (case shape
                  :scalar [(first find)]
                  :collection [(ffirst find)]
                  :tuple (first find)
                  :relation find)
        rows    (project envs columns with)]
    (case shape
      :scalar (ffirst rows)
      :collection (mapv first rows)
      :tuple (first rows)
      :relation (if (or (seq with) (some seq? columns))
                  (vec rows)
                  (set rows)))))

(defn q
  "Evaluate a query with the same argument order as d/q. Pass a vector of
  triples in place of $ and a vector of rule definitions in place of %."
  [query & args]
  (let [{:keys [in where] :as parts} (sections query)]
    (when-not (and (seq (:find parts))
                   (every? #{:find :in :where :with} (keys parts)))
      (invalid "Unsupported query" query))
    (let [ctx (fixpoint (inputs (or in '[$]) args))]
      (results parts (conjunction ctx (:envs ctx) where)))))

(ns datalevin.query.reference
  "A small, independent interpreter for differential tests. A database is a
  vector of [entity attribute value] facts. Environments map variables to
  values. No indexes, planner, Datalevin parser or query functions.

  The test language uses a single source, finite positive recursive rules
  and unordered results. Unsupported constructs should fail loudly."
  (:require
   [clojure.set :as set]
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

(defn- variables [form]
  (into #{} (filter variable?) (tree-seq sequential? seq form)))

(declare clause-io)

(defn- body-io [inputs clauses]
  (let [parts (map #(clause-io inputs %) clauses)
        outs  (reduce into #{} (map second parts))]
    [(set/difference (reduce into #{} (map first parts)) outs) outs]))

(defn- clause-io
  "External inputs and possible outputs, independent of clause order."
  [inputs [op & args :as clause]]
  (cond
    (vector? clause)
    (if (seq? op)
      ;; Collection literals in expressions are data.
      [(into #{} (filter variable?) (tree-seq seq? rest op))
       (variables (first args))]
      [#{} (variables clause)])

    (= op 'and) (body-io inputs args)
    (= op 'not) [(first (body-io inputs args)) #{}]
    (= op 'not-join) [(variables (first args)) #{}]
    (#{'or 'or-join} op)
    (let [join  (when (= op 'or-join) (first args))
          parts (map #(clause-io inputs %) (if join (rest args) args))
          needs (reduce into #{} (map first parts))
          outs  (apply set/intersection (map second parts))]
      (if join
        (let [exports (variables join)
              req     (when (vector? (first join)) (first join))]
          [(into (set/difference exports outs) (concat req needs)) exports])
        [needs outs]))
    :else
    (let [terms (vec args)
          idxs  (get inputs op #{})]
      [(variables (map terms idxs))
       (variables (keep-indexed #(when-not (idxs %1) %2) terms))])))

(defn- invoke-rule [{:keys [tables requests inputs definitions]}
                    env [op & args :as clause]]
  (let [terms (vec args)
        head  (:args (first (get definitions op)))]
    (when-not (and head (= (count head) (count terms)))
      (invalid "Unknown rule or incorrect arity" clause))
    (let [seed (into {} (for [i (inputs op)]
                          (do (when (= '_ (terms i))
                                (invalid "Wildcard rule input" clause))
                              [i (value env (terms i))])))
          key  [op seed]]
      (vswap! requests conj key)
      (keep #(match-row env terms %) (tables key)))))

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

(declare scoped)

(defn- scoped-form [inputs scope [op & args :as clause]]
  ;; Freeze correlations before moving producers, including those outside
  ;; a disjunction. Each arm gets its own lexical scope.
  (case op
    not (let [[reads] (body-io inputs args)
              shared  (into reads (filter scope (variables clause)))]
          (list* 'not-join (vec (sort shared)) args))
    and (cons 'and (map second (scoped inputs scope args)))
    or (cons 'or (map #(scoped-form inputs scope %) args))
    or-join (let [[join & arms] args
                  local         (set/intersection scope (variables join))]
              (list* op join (map #(scoped-form inputs local %) arms)))
    clause))

(defn- scoped [inputs initial clauses]
  (loop [scope initial
         todo  (seq clauses)
         out   []]
    (if-let [clause (first todo)]
      (let [form          (scoped-form inputs scope clause)
            [needs gives] (clause-io inputs form)]
        (recur (into (into scope needs) gives) (next todo)
               (conj out [needs form])))
      out)))

(defn shuffle-clauses
  "Preserve plain not's correlations when a permutation changes scope."
  [{:keys [in where]} order]
  (let [forms    #(map second (scoped {} (variables in) %))
        original (zipmap where (forms where))]
    (mapv (fn [clause form]
            (if (= form (original clause)) clause (original clause)))
          order (forms order))))

(defn- conjunction [{:keys [inputs] :as ctx} envs clauses]
  (loop [rows envs
         todo (scoped inputs (set (keys (first envs))) clauses)]
    (if (and (seq todo) (seq rows))
      (let [bound (first rows)
            ready (fn [[needs]] (every? #(contains? bound %) needs))
            [before [[_ clause] & after]] (split-with (complement ready) todo)]
        (when-not clause
          (invalid "Unbound variable in remaining clauses" (mapv second todo)))
        (recur (mapcat #(clause-rows ctx % clause) rows)
               (concat before after)))
      rows)))

(defn- definition [[[op & terms :as head] & body]]
  (let [required (when (vector? (first terms)) (first terms))
        args     (if required (into required (next terms)) (vec terms))]
    (when-not (every? variable? args)
      (invalid "Invalid rule head" head))
    {:op op :args args :required (count required) :body body}))

(defn- rule-inputs [definitions]
  ;; A plain head can also consume an argument that its body never
  ;; produces. Propagate those requirements through nested calls.
  (let [declared
        (into {} (for [[op [branch & more]] definitions]
                   (do
                     (when-not (every? #(and (= (:required branch)
                                                (:required %))
                                             (= (count (:args branch))
                                                (count (:args %)))) more)
                       (invalid "Inconsistent rule head" op))
                     [op (set (range (:required branch)))])))]
    (loop [inputs declared]
      (let [more
            (reduce (fn [m {:keys [op args body]}]
                      (let [[needs] (body-io inputs body)]
                        (update m op into (keep-indexed #(when (needs %2) %1)
                                                        args))))
                    inputs (mapcat val definitions))]
        (if (= inputs more) inputs (recur more))))))

(defn- derive-rule [{:keys [definitions] :as ctx} [op seed]]
  (set (for [{:keys [args body]} (definitions op)
             :let [env (into {} (for [[i v] seed] [(args i) v]))]
             row (conjunction ctx [env] body)]
         (mapv #(value row %) args))))

(defn contains-rule-call?
  "Check a clause and its subclauses against the supplied rule names."
  [names clause]
  (some #(and (seq? %)
              (contains? names (first %)))
        (tree-seq sequential? seq clause)))

(defn- fixpoint [{:keys [rules envs] :as ctx} where]
  (let [defs (group-by :op (map definition rules))
        ctx  (assoc ctx :definitions defs :inputs (rule-inputs defs)
                    :requests (volatile! #{}))]
    (doseq [[_ & body] rules
            form (tree-seq sequential? seq body)
            :when (and (seq? form)
                       (#{'not 'not-join} (first form)))]
      (when (contains-rule-call? defs form)
        (invalid "Negated rule dependency" form)))
    ;; Calls discover input tuples. Each round reads only the previous
    ;; tables, including both calls in non-linear recursion.
    (loop [tables {}
           round  0]
      (when (= 128 round)
        (invalid "Reference rule iteration limit exceeded" rules))
      (let [snapshot (assoc ctx :tables tables)
            rows     (vec (conjunction snapshot envs where))
            requests @(:requests ctx)
            more     (into {} (for [key requests]
                                [key (derive-rule snapshot key)]))]
        (if (and (= tables more) (= requests @(:requests ctx)))
          rows
          (recur more (inc round)))))))

(defn- aggregate [rows [op arg :as form]]
  (let [input  (last form)
        values (map #(value % input) rows)]
    (cond
      (and (= 3 (count form))
           (#{'min 'max} op))
      (let [n      (max 0 (long (value (first rows) arg)))
            select (if (= op 'min) take take-last)]
        (vec (select n (sort values))))

      (= 2 (count form))
      (case op
        count (count values)
        count-distinct (count (set values))
        distinct (set values)
        sum (reduce + 0 values)
        ;; Divide integers exactly before converting the result to a double.
        avg (double (apply / [(reduce + 0 values) (count values)]))
        min (first (sort values))
        max (last (sort values))
        (invalid "Unsupported aggregate" form))

      :else (invalid "Unsupported aggregate arity" form))))

(defn- project [envs columns with]
  ;; Distinctness is over all find inputs together with :with, before
  ;; grouping. A hidden variable can therefore change the multiplicity.
  (let [terms (mapcat #(if (seq? %) (rest %) [%]) columns)
        basis (into (set with) (filter variable?) terms)
        rows  (set (map #(select-keys % basis) envs))
        keys  (remove seq? columns)]
    (if (some seq? columns)
      (for [[_ group] (group-by #(select-keys % keys) rows)]
        (mapv #(if (seq? %) (aggregate group %) (value (first group) %))
              columns))
      (map (fn [row] (mapv #(value row %) columns)) rows))))

(defn query-map [query]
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
  (let [[head tail] (:find (query-map query))]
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
        labels  (cond
                  (:keys query) (map keyword (:keys query))
                  (:strs query) (map str (:strs query))
                  :else (:syms query))
        _       (when (and labels
                           (or (not (#{:tuple :relation} shape))
                               (not= (count labels) (count columns))))
                  (invalid "Invalid return map" query))
        rows    (project envs columns with)
        rows    (if labels (map #(zipmap labels %) rows) rows)]
    (case shape
      :scalar (ffirst rows)
      :collection (mapv first rows)
      :tuple (first rows)
      :relation (if (and (nil? labels)
                         (or (seq with) (some seq? columns)))
                  (vec rows)
                  (set rows)))))

(defn q
  "Evaluate a query with the same argument order as d/q. Pass a vector of
  triples in place of $ and a vector of rule definitions in place of %."
  [query & args]
  (let [{:keys [in where] :as parts} (query-map query)]
    (when-not (and (seq (:find parts))
                   (every? #{:find :in :where :with :keys :strs :syms}
                           (keys parts)))
      (invalid "Unsupported query" query))
    (let [ctx (inputs (or in '[$]) args)]
      (results parts (if (seq (:rules ctx))
                       (fixpoint ctx where)
                       (conjunction ctx (:envs ctx) where))))))

(defn edge-query
  "Interpret a single binary relation as EAV facts with a fixed attribute.
  Keep predicates intact and match the two columns named by each pattern."
  [query edges]
  (let [{:keys [in] :as parts} (query-map query)
        source                 (first in)
        pattern                (fn [[op a b :as clause]]
                                 (if (= source op) [a :edge b] clause))]
    (q (-> parts (dissoc :in) (update :where #(mapv pattern %)))
       (mapv (fn [[a b]] [a :edge b]) edges))))

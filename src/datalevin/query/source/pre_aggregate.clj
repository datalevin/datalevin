;;
;; Copyright (c) Huahai Yang. All rights reserved.
;; The use and distribution terms for this software are covered by the
;; Eclipse Public License 2.0 (https://opensource.org/license/epl-2-0)
;; which can be found in the file LICENSE at the root of this distribution.
;; By using this software in any fashion, you are agreeing to be bound by
;; the terms of this license.
;; You must not remove this notice, or any other, from this software.
;;
(ns ^:no-doc datalevin.query.source.pre-aggregate
  "Aggregate one source's part of a grouped cross-source query before the
  join. The source part runs as a child query, which can be delegated to the
  source whole, and the rest of the query combines its partial aggregates.

  For an entity ?t of source $S, the rewrite groups $S's clauses by K: the
  variables they share with the rest of the query and the grouping variables
  they bind. It requires ?t among the deduplicated variables, ?t private to
  $S, and every K variable a single-valued attribute of ?t. Then each ?t has
  one K value, the original groups count each ?t once, and the outer query
  counts each (K value, group) pair once, so the results are equal. Only
  `count` and decimal `sum` are combined: their partials add exactly. Long
  sums may overflow in a different step, and floating sums depend on order."
  (:require
   [clojure.set :as set]
   [clojure.walk :as walk]
   [datalevin.parser :as parser]
   [datalevin.query.shape :as shape]))

(defn- lvar? [x] (and (symbol? x) (.startsWith (name x) "?")))
(defn- src? [x] (and (symbol? x) (.startsWith (name x) "$")))

(defn- clause-sources
  "Collect sources from clauses and all reachable rule bodies. Visit each
  rule once, including when rules are mutually recursive."
  [clauses rules]
  (loop [clauses clauses
         unseen  (group-by ffirst rules)
         sources #{}]
    (let [forms   (tree-seq coll? seq clauses)
          sources (cond-> (into sources (filter src?) forms)
                    (some #(not (and (sequential? %)
                                     (src? (first %)))) clauses)
                    (conj '$))
          calls   (when (seq unseen)
                    (into #{}
                          (comp (filter sequential?)
                                (map shape/clause-head)
                                (filter symbol?)
                                (filter unseen))
                          forms))]
      (if (seq calls)
        (recur (mapcat rest (mapcat unseen calls))
               (reduce dissoc unseen calls)
               sources)
        sources))))

(defn- vars [form]
  (into #{} (filter lvar?) (tree-seq coll? seq form)))

(defn query-map
  "The map form of a query, or nil for syntax this rewrite leaves alone."
  [query]
  (cond
    (map? query) query
    (vector? query)
    (let [m (parser/query->map query)]
      (when (every? #{:find :with :in :where :having :timeout :query-source}
                    (keys m))
        (cond-> m
          (:timeout m)      (update :timeout first)
          (:query-source m) (update :query-source first))))))

(defn- aggregate
  [element]
  (when (and (seq? element)
             (#{'count 'sum} (first element))
             (= 2 (count element))
             (lvar? (second element)))
    [(first element) (second element)]))

(defn candidate
  "The query map for a grouped cross-source rewrite candidate."
  [form]
  (when-let [qm (query-map form)]
    (when (and (vector? (:find qm))
               (some aggregate (:find qm))
               (next (filter src? (:in qm))))
      qm)))

(defn- pattern
  "An explicit-source EAV pattern with a constant attribute."
  [clause]
  (when (and (vector? clause)
             (= 4 (count clause))
             (src? (nth clause 0))
             (keyword? (nth clause 2))
             (not (coll? (nth clause 3))))
    {:source (nth clause 0) :e (nth clause 1) :a (nth clause 2)
     :v (nth clause 3)}))

(defn- predicate? [clause]
  (and (vector? clause) (= 1 (count clause)) (seq? (first clause))))

(defn- reach
  "What the rest of the query joins besides the aggregated source: :context
  for a source in another compute context, :native for native data. Joins
  within one compute context delegate whole and need neither."
  [rest-sources sources descriptors context-id]
  (into #{}
        (keep (fn [src]
                (when (contains? sources src)
                  (if-let [d (get descriptors src)]
                    (when (not= context-id (:compute-context-id d))
                      :context)
                    :native))))
        rest-sources))

(defn- inputs
  "Argument positions of the :in bindings: sources and scalars. Nil for a
  collection that is not sequential: only the invocation may consume it."
  [in arguments]
  (when (and (sequential? arguments)
             (= (count in) (count arguments)))
    (reduce (fn [m [binding argument]]
              (cond
                (src? binding)  (assoc-in m [:sources binding] argument)
                (lvar? binding) (assoc-in m [:scalars binding] argument)
                (= '% binding)  (assoc m :rules argument)
                :else           m))
            {} (map vector in arguments))))

(defn- fresh
  [taken i]
  (first (remove taken (map #(symbol (str "?__partial" i "_" %))
                            (range)))))

(defn- side
  "The single source whose one entity carries every aggregated variable."
  [where descriptors aggregated]
  (let [patterns (keep pattern where)
        by-src   (group-by :source patterns)
        fits     (for [[src ps] by-src
                       :let [entities (set (map :e ps))
                             d        (get descriptors src)]
                       :when (and d
                                  (= 1 (count entities))
                                  (lvar? (first entities))
                                  (set/subset?
                                    aggregated
                                    (into entities (map :v) ps)))]
                   {:source src :entity (first entities) :patterns ps
                    :descriptor d})]
    (when (= 1 (count fits)) (first fits))))

(defn- attribute
  [descriptor a k]
  (case k
    :cardinality (get-in descriptor [:logical-schema :attributes a k])
    :value-type  (get-in descriptor [:pattern-contract :attributes a k])))

(defn- rule-call? [clause]
  (and (seq? clause) (symbol? (first clause)) (not (src? (first clause)))
       (not ('#{not not-join or or-join and} (first clause)))))

(defn- single-rules
  "Rules with one body whose clauses call no rules, by name."
  [rules]
  (when (and (vector? rules) (every? vector? rules))
    (into {}
          (keep (fn [[name branches]]
                  (let [[[head & body]] branches]
                    (when (and (= 1 (count branches))
                               (seq? head)
                               (every? lvar? (rest head))
                               (not-any? #(or (rule-call? %)
                                              (some rule-call?
                                                    (when (seq? %) %)))
                                         body))
                      [name {:params (vec (rest head)) :body (vec body)}]))))
          (group-by ffirst rules))))

(defn- body-expander
  "Give each expansion its own private variables. A wildcard leaves its
  parameter private, so all uses of that parameter still join on one value."
  [taken prefix]
  (let [n (volatile! 0)]
    (fn [clause {:keys [params body]}]
      (let [i       (vreset! n (inc (long @n)))
            bound   (into {} (remove #(= '_ (val %)))
                          (zipmap params (rest clause)))
            private (remove #(contains? bound %) (vars body))
            rename  (fn [v]
                      (let [suffix (subs (name v) 1)]
                        (first
                          (remove taken
                                  (map #(symbol (str prefix i "_" % "_" suffix))
                                       (range))))))
            subst   (into bound (map (juxt identity rename)) private)]
        (walk/postwalk-replace subst body)))))

(defn- inline
  "Replace calls to single-body rules with their renamed bodies."
  [where rules taken]
  (let [defs   (single-rules rules)
        expand (body-expander taken "?__rule")]
    (if (empty? defs)
      where
      (into []
            (mapcat
              (fn [clause]
                (let [rule (when (rule-call? clause) (defs (first clause)))]
                  (if (and rule
                           (shape/inlinable-rule-args? clause)
                           (= (count (:params rule)) (count (rest clause))))
                    (expand clause rule)
                    [clause]))))
            where))))

(def ^:private aggregate-names
  '#{count count-distinct sum avg min max median variance stddev distinct
     rand sample})

(defn- having-aggregates
  "Aggregate calls in :having clauses."
  [having]
  (filter #(and (seq? %) (aggregate-names (first %)))
          (tree-seq coll? seq having)))

(defn split
  "Return {:inner q :inner-args args :outer q :outer-args args} for a
  query that can aggregate one source's part first, else nil. The outer
  arguments end with the binding for the inner rows; callers append them.
  :probe is the inner query without grouping, and :filtered? tells whether
  the rest of the query filters its rows. :native-rest? tells that the rest
  joins only native data and the query has no :having, so a fragment plan
  may already group the part. Descriptors are the invocation's captured
  external definitions keyed by source symbol."
  [descriptors query arguments]
  (let [qm (query-map query)]
    (when (and qm
               (nil? *math-context*)
               (vector? (:find qm))
               (every? #(or (lvar? %) (aggregate %)) (:find qm))
               (some aggregate (:find qm))
               (vector? (:where qm))
               (every? #(#{:find :with :in :where :having :timeout
                           :query-source} %)
                       (keys qm))
               ;; :having may test only the aggregates that :find returns.
               (every? (set (:find qm)) (having-aggregates (:having qm))))
      (let [in         (or (:in qm) '[$])
            {:keys [sources scalars rules]} (inputs in arguments)
            elements   (:find qm)
            groups     (filterv lvar? elements)
            aggregates (keep aggregate elements)
            aggregated (set (map second aggregates))
            with       (set (:with qm))
            where      (inline (:where qm) rules (vars qm))]
        (when-let [{:keys [source entity patterns] :as a}
                   (and sources (side where descriptors aggregated))]
          (let [a-clauses  (set (filter #(= source (:source (pattern %)))
                                        where))
                a-vars     (vars (vec a-clauses))
                own        (fn [clause]
                             (or (and (predicate? clause)
                                      (seq (set/intersection (vars clause)
                                                             a-vars))
                                      (set/subset? (vars clause)
                                                   (into a-vars
                                                         (keys scalars))))
                                 ;; An absence on the entity, such as
                                 ;; (not [$S ?t :a _]): a column test the
                                 ;; source evaluates with the part.
                                 (and (seq? clause)
                                      (= 'not (first clause))
                                      (seq (rest clause))
                                      (every? #(when-let [p (pattern %)]
                                                 (and (= source (:source p))
                                                      (= entity (:e p))))
                                              (rest clause))
                                      (= #{entity} (vars clause)))))
                inner-where (filterv #(or (a-clauses %) (own %)) where)
                rest-where  (filterv #(not (or (a-clauses %) (own %))) where)
                rest-vars   (vars rest-where)
                outer-refs  (clause-sources rest-where rules)
                reach       (reach outer-refs sources descriptors
                                   (:compute-context-id (:descriptor a)))
                k           (filterv #(contains? (into rest-vars groups) %)
                                     (sort (disj a-vars entity)))
                values      (into {} (map (juxt :v :a)) patterns)
                single?     (fn [v]
                              (when-let [attr (values v)]
                                (= :one (attribute (:descriptor a) attr
                                                   :cardinality))))
                decimal?    (fn [v]
                              (when-let [attr (values v)]
                                (= :bigdec (attribute (:descriptor a) attr
                                                      :value-type))))]
            (when (and (seq rest-where)
                       (seq k)
                       ;; The partial rows replace this source in outer :in.
                       (not (contains? outer-refs source))
                       ;; The inner query takes only sources and scalars. A
                       ;; collection, tuple or relation binding of the
                       ;; source's variables would restrict rows only after
                       ;; grouping. Bindings of rest variables stay outside.
                       (empty? (set/intersection
                                 a-vars
                                 (vars (remove #(or (src? %) (lvar? %)
                                                    (= '% %))
                                               in))))
                       (seq reach)
                       (contains? (into with aggregated) entity)
                       (set/subset? with (conj (set groups) entity))
                       (not (contains? rest-vars entity))
                       (empty? (set/intersection aggregated rest-vars))
                       (empty? (set/intersection aggregated (set groups)))
                       (every? single? k)
                       ;; The partial rows bind K in the outer :in; a scalar
                       ;; input there would bind its variable twice.
                       (not-any? #(contains? scalars %) k)
                       (every? (fn [[op v]] (or (= 'count op) (decimal? v)))
                               aggregates))
              (let [taken    (into (vars qm) (keys sources))
                    partials (vec (map-indexed (fn [i _] (fresh taken i))
                                               aggregates))
                    used     (filterv (vars inner-where) (keys scalars))
                    narrow   (fn [options keep]
                                   (cond-> (dissoc options :native-extrema
                                                   :ignore-nil-extrema)
                                     (:sources options)
                                     (update :sources keep)))
                    options  (some-> (:query-source qm)
                                     (narrow #(select-keys % [source])))
                    inner    (cond-> {:find  (into k (map (fn [[op v]]
                                                            (list op v))
                                                          aggregates))
                                      :in    (into [source] used)
                                      :where inner-where}
                               (not (aggregated entity)) (assoc :with [entity])
                               (:timeout qm) (assoc :timeout (:timeout qm))
                               options (assoc :query-source options))
                    combine  (zipmap aggregates partials)
                    k-rest   (filterv #(not (contains? (set groups) %)) k)
                    keep-in  (fn [binding] (not= binding source))
                    outer-in (conj (filterv keep-in in)
                                   [(into k partials)])
                    combined (fn [form]
                                (if-let [ag (aggregate form)]
                                  (list 'sum (combine ag))
                                  form))
                    outer    (cond-> {:find  (mapv combined elements)
                                      :in    outer-in
                                      :where rest-where}
                               (:having qm)
                               (assoc :having
                                      (walk/prewalk combined (:having qm)))
                               (seq k-rest)          (assoc :with k-rest)
                               (:timeout qm)         (assoc :timeout
                                                            (:timeout qm))
                               (:query-source qm)
                               (assoc :query-source
                                      (narrow (:query-source qm)
                                              #(dissoc % source))))]
                {:inner      inner
                 :source     source
                 :entity     entity
                 ;; The same rows ungrouped: what an unsplit plan reads.
                 :probe      (-> inner
                                 (dissoc :with)
                                 (assoc :find (conj k entity)))
                 ;; A fragment plan may group the part itself, unless
                 ;; :having rules it out.
                 :native-rest?
                 (and (not (contains? reach :context))
                      (empty? (:having qm)))
                 :filtered?  (boolean
                               (some #(or (not (vector? %))
                                          (predicate? %)
                                          (let [v (peek %)]
                                            (not (or (symbol? v) (coll? v)))))
                                     rest-where))
                 :inner-args (into [(sources source)] (map scalars) used)
                 :outer      outer
                 ;; By binding, not value: nil is a legitimate argument.
                 :outer-args (into []
                                   (comp (filter (comp keep-in first))
                                         (map second))
                                   (map vector in arguments))}))))))))

(defn- multi-rules
  "Rules with several bodies, none of which calls a rule, by name."
  [rules]
  (when (and (vector? rules) (every? vector? rules))
    (into {}
          (keep (fn [[name branches]]
                  (let [heads (map first branches)
                        n     (count (rest (first heads)))]
                    (when (and (< 1 (count branches))
                               (every? #(and (seq? %)
                                             (every? lvar? (rest %))
                                             (= n (count (rest %))))
                                       heads)
                               (not-any? #(or (rule-call? %)
                                              (some rule-call?
                                                    (when (seq? %) %)))
                                         (mapcat rest branches)))
                      [name (mapv (fn [[head & body]]
                                    {:params (vec (rest head))
                                     :body   (vec body)})
                                  branches)]))))
          (group-by ffirst rules))))

(defn- within-variant-limit?
  "Divide the remaining budget by each branch count to avoid overflow."
  [calls defs ^long limit]
  (loop [calls  (seq calls)
         budget limit]
    (if-let [call (first calls)]
      (let [n (count (defs (first call)))]
        (and (<= n budget)
             (recur (next calls) (quot budget n))))
      true)))

(defn- choices
  "Each combination of bodies for the calls, as where vectors: at most
  limit, else nil."
  [where defs taken ^long limit]
  (let [calls (filter #(and (rule-call? %)
                            (shape/inlinable-rule-args? %)
                            (when-let [bodies (defs (first %))]
                              (= (count (:params (first bodies)))
                                 (count (rest %)))))
                      where)]
    (when (and (seq calls)
               (within-variant-limit? calls defs limit))
      (let [expand (body-expander taken "?__body")]
        (reduce (fn [alternatives clause]
                  (if (some #{clause} calls)
                    (vec (for [where  alternatives
                               branch (defs (first clause))]
                           (into where (expand clause branch))))
                    (mapv #(conj % clause) alternatives)))
                [[]]
                where)))))

(defn- absence-pattern
  "Only a negated wildcard rules out every value of the attribute."
  [clause]
  (when (and (seq? clause)
             (= 'not (first clause))
             (= 2 (count clause)))
    (when-let [p (pattern (second clause))]
      (when (= '_ (:v p)) p))))

(defn- disjoint?
  "Whether no entity of the aggregated source satisfies both inner parts:
  one requires an attribute of the entity that the other's absence denies."
  [a b]
  (let [present (fn [{:keys [inner source entity]}]
                  (set (keep #(when-let [p (pattern %)]
                                (when (and (= source (:source p))
                                           (= entity (:e p)))
                                  (:a p)))
                             (:where inner))))
        absent  (fn [{:keys [inner source entity]}]
                  (set (keep #(when-let [p (absence-pattern %)]
                                (when (and (= source (:source p))
                                           (= entity (:e p)))
                                  (:a p)))
                             (:where inner))))]
    (and (= (:source a) (:source b))
         (= (:entity a) (:entity b))
         (or (seq (set/intersection (present a) (absent b)))
             (seq (set/intersection (absent a) (present b)))))))

(defn rule-unions
  "For a relation of variables that calls rules with several bodies, the
  query once per combination of bodies, as [{:query :arguments}], else nil.
  Its rows are the set union of theirs, since a rule holds when one of its
  bodies does. A variant that calls no rule takes no rules."
  [query arguments]
  (let [qm (query-map query)]
    (when (and qm
               (every? #{:find :in :where :timeout :query-source} (keys qm))
               (vector? (:find qm))
               (every? lvar? (:find qm))
               (vector? (:where qm)))
      (let [in    (or (:in qm) '[$])
            rules (:rules (inputs in arguments))
            defs  (multi-rules rules)
            alts  (when (seq defs)
                    (choices (:where qm) defs (vars qm) 8))
            names (set (map ffirst rules))
            calls (fn [where]
                    (some #(and (seq? %) (contains? names (first %)))
                          (tree-seq coll? seq where)))
            kept  (keep-indexed (fn [i binding] (when-not (= '% binding) i))
                                in)]
        (when alts
          (mapv (fn [where]
                  (if (calls where)
                    {:query (assoc qm :where where) :arguments arguments}
                    {:query     (assoc qm :where where
                                       :in (mapv in kept))
                     :arguments (mapv (vec arguments) kept)}))
                alts))))))

(defn drops-entity?
  "Whether a query without aggregates reads one explicit source only, through
  patterns and predicates, and projects away the entity of one of its
  patterns, so that its rows can repeat."
  [query]
  (when-let [qm (query-map query)]
    (let [find     (:find qm)
          where    (:where qm)
          out      (into (set (:with qm)) (when (vector? find) find))
          patterns (keep pattern where)]
      (and (vector? find)
           (vector? where)
           (every? lvar? find)
           (every? #(or (pattern %) (predicate? %)) where)
           (= 1 (count (into #{} (map :source) patterns)))
           (some #(and (lvar? (:e %))
                       (not (contains? out (:e %))))
                 patterns)))))

(defn rest-keys
  "For a split part, the query that projects the rest of the query, without
  the partial rows, on the grouping keys its data patterns bind:
  {:query q :variables keys}, arguments the part's :outer-args. Every
  partial row the rest joins has its keys among the result, so a source may
  return only those groups. Nil when the rest mentions a partial aggregate
  or binds none of the keys."
  [{:keys [inner outer]}]
  (let [grouping  (filterv lvar? (:find inner))
        [joined]  (peek (:in outer))
        partials  (set (remove (set grouping) joined))
        where     (:where outer)
        bound     (into #{}
                        (comp (filter #(and (vector? %)
                                            (not (seq? (first %)))))
                              (mapcat identity)
                              (filter lvar?))
                        where)
        keys      (filterv bound grouping)]
    (when (and (vector? where)
               (seq keys)
               (not-any? partials (vars where)))
      {:variables keys
       :query     (cond-> {:find  keys
                           :in    (pop (:in outer))
                           :where where}
                    (:timeout outer)
                    (assoc :timeout (:timeout outer))
                    (:query-source outer)
                    (assoc :query-source (:query-source outer)))})))

(defn- renamed
  "Extend the variable renaming m, from b's variables to a's, so that it
  turns form b into form a; nil when none does. The renaming is one to one."
  [m a b]
  (cond
    (nil? m) nil
    (and (lvar? a) (lvar? b))
    (if-let [to (get m b)]
      (when (= to a) m)
      (when-not (contains? (set (vals m)) a)
        (assoc m b a)))
    (and (coll? a) (coll? b))
    (when (and (= (map? a) (map? b))
               (= (vector? a) (vector? b))
               (= (seq? a) (seq? b))
               (= (count a) (count b)))
      (reduce (fn [m [x y]] (or (renamed m x y) (reduced nil)))
              m
              (map vector (seq a) (seq b))))
    :else (when (= a b) m)))

(defn- fusion
  "Whether variant parts a and b read their source in one query: their
  source parts are equal up to renaming but at one clause, where a binds
  grouping key ?v to an attribute of the entity and b denies the attribute.
  Then {:inner q :at i}: q binds ?v to the value, or to nil when the
  entity has none, so its rows with a value are a's partial rows and the
  others, without column i, b's. Values are never nil, so the two cannot
  mix."
  [a b]
  (let [qa     (:inner a)
        qb     (:inner b)
        wa     (:where qa)
        wb     (:where qb)
        entity (:entity a)
        source (:source a)]
    (when (and (= source (:source b))
               (= entity (:entity b))
               (= (:in qa) (:in qb))
               (= (dissoc qa :find :where :with)
                  (dissoc qb :find :where :with))
               (= (count wa) (count wb)))
      (let [at (filterv (fn [i]
                          (let [p (pattern (wa i))
                                d (absence-pattern (wb i))]
                            (and p d
                                 (= source (:source p) (:source d))
                                 (= entity (:e p) (:e d))
                                 (= (:a p) (:a d))
                                 (lvar? (:v p)))))
                        (range (count wa)))]
        (when (= 1 (count at))
          (let [k     (first at)
                v     (:v (pattern (wa k)))
                fixed (into {} (map (juxt identity identity))
                            (cons entity (filter lvar? (:in qa))))
                m     (reduce (fn [m i]
                                (if (= i k)
                                  m
                                  (or (renamed m (wa i) (wb i))
                                      (reduced nil))))
                              fixed
                              (range (count wa)))
                fa    (:find qa)
                i     (.indexOf ^java.util.List fa v)
                fresh (fn [form] (walk/postwalk-replace m form))]
            (when (and m
                       (not (contains? (set (vals m)) v))
                       (= 1 (count (filter #{v} fa)))
                       (= 1 (count (filter #{v} (flatten (seq wa)))))
                       (= (mapv fresh (:find qb))
                          (into (subvec fa 0 i) (subvec fa (inc i))))
                       (= (some->> (:with qb) (mapv fresh)) (:with qa)))
              {:inner (assoc-in qa [:where k]
                                (list 'or-join [[entity] v]
                                      (wa k)
                                      (list 'and
                                            (list 'not
                                                  [source entity
                                                   (:a (pattern (wa k)))
                                                   '_])
                                            [(list 'ground [nil]) [v]])))
               :at    i})))))))

(defn- fusions
  "Pairs of variant parts that one source query can read, each part in at
  most one pair: [{:present i :absent j :inner q :at k}]."
  [parts]
  (loop [pairs []
         used  #{}
         ij    (for [i (range (count parts))
                     j (range (count parts))
                     :when (not= i j)]
                 [i j])]
    (if-let [[[i j] & more] (seq ij)]
      (if-let [f (when-not (or (used i) (used j))
                   (fusion (parts i) (parts j)))]
        (recur (conj pairs (assoc f :present i :absent j))
               (conj used i j)
               more)
        (recur pairs used more))
      pairs)))

(defn variants
  "For a grouped query that calls rules with several bodies, one split
  query per combination of bodies, and the query that adds their results:
  {:variants [split ...] :combine q :fused [...]}, else nil. Each variant
  runs without :having and returns rows in :find order; :combine takes them
  as its last input, each row ending with its variant's index. Adding is
  exact only because every pair of variants is disjoint on the aggregated
  entity. :fused pairs variants whose source parts differ only in one
  attribute's presence: see fusion."
  [descriptors query arguments]
  (let [qm (query-map query)]
    (when (and qm
               (vector? (:where qm))
               (vector? (:find qm))
               (some aggregate (:find qm))
               (every? (set (:find qm)) (having-aggregates (:having qm))))
      (let [in    (or (:in qm) '[$])
            defs  (multi-rules (:rules (inputs in arguments)))
            alts  (when (seq defs)
                    (choices (:where qm) defs (vars qm) 8))
            parts (when alts
                    (mapv #(split descriptors
                                  (-> qm
                                      (assoc :where %)
                                      (dissoc :having))
                                  arguments)
                          alts))]
        (when (and parts
                   (every? some? parts)
                   (every? (fn [[i j]]
                             (disjoint? (parts i) (parts j)))
                           (for [i (range (count parts))
                                 j (range (inc (long i)) (count parts))]
                             [i j])))
          (let [elements (:find qm)
                taken    (vars qm)
                fresh-of (vec (map-indexed
                                (fn [i e]
                                  (if (aggregate e)
                                    (first (remove taken
                                                   (map #(symbol
                                                           (str "?__total" i
                                                                "_" %))
                                                        (range))))
                                    e))
                                elements))
                variant  (first (remove taken
                                        (map #(symbol (str "?__variant" %))
                                             (range))))
                by-agg   (into {}
                               (keep (fn [[e v]]
                                       (when-let [ag (aggregate e)]
                                         [ag v])))
                               (map vector elements fresh-of))
                combined (fn [form]
                           (if-let [ag (aggregate form)]
                             (list 'sum (by-agg ag))
                             form))]
            {:variants parts
             :fused    (fusions parts)
             :combine  (cond-> {:find  (mapv combined elements)
                                :with  [variant]
                                :in    [[(conj fresh-of variant)]]
                                :where []}
                         (:having qm)
                         (assoc :having (walk/prewalk combined (:having qm)))
                         (:timeout qm)
                         (assoc :timeout (:timeout qm)))}))))))

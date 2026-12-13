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
   [datalevin.inline :as inl]
   [datalevin.parser :as parser]
   [datalevin.query.source :as source]))

(defn- lvar? [x] (and (symbol? x) (.startsWith (name x) "?")))
(defn- src? [x] (and (symbol? x) (.startsWith (name x) "$")))

(defn- vars-of-sources
  "Explicit source symbols in clauses, including inside rule calls."
  [form]
  (into #{} (filter src?) (tree-seq coll? seq form)))

(defn- vars [form]
  (into #{} (filter lvar?) (tree-seq coll? seq form)))

(defn- query-map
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

(defn- descriptor
  [provider]
  (when (inl/implements-protocol? source/IQuerySource provider)
    (try (source/-source-info provider) (catch Exception _ nil))))

(defn- inputs
  "Argument positions of the :in bindings: sources and scalars."
  [in arguments]
  (when (= (count in) (count arguments))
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
  [where sources aggregated]
  (let [patterns (keep pattern where)
        by-src   (group-by :source patterns)
        fits     (for [[src ps] by-src
                       :let [entities (set (map :e ps))
                             d        (descriptor (sources src))]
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

(defn- inline
  "Replace calls to single-body rules with their renamed bodies."
  [where rules taken]
  (let [defs (single-rules rules)
        n    (volatile! 0)]
    (if (empty? defs)
      where
      (into []
            (mapcat
              (fn [clause]
                (let [{:keys [params body]}
                      (when (rule-call? clause) (defs (first clause)))]
                  (if (and body (= (count params) (count (rest clause))))
                    (let [i       (vswap! n inc)
                          private (remove (set params) (vars body))
                          renamed (zipmap private
                                          (map #(first
                                                  (remove
                                                    taken
                                                    (map (fn [j]
                                                           (symbol
                                                             (str "?__rule" i
                                                                  "_" j "_"
                                                                  (subs (name %)
                                                                        1))))
                                                         (range))))
                                               private))
                          smap    (merge renamed
                                         (zipmap params (rest clause)))]
                      (walk/postwalk-replace smap body))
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
  the rest of the query filters its rows. :keys has, per join key, a :rest
  query for the rest's distinct values over the outer arguments and a
  :source query grouped by that key over the inner arguments."
  [query arguments]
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
            {:keys [sources scalars]} (inputs in arguments)
            elements   (:find qm)
            groups     (filterv lvar? elements)
            aggregates (keep aggregate elements)
            aggregated (set (map second aggregates))
            with       (set (:with qm))
            where      (inline (:where qm) (:rules (inputs in arguments))
                               (vars qm))]
        (when-let [{:keys [source entity patterns] :as a}
                   (and sources (side where sources aggregated))]
          (let [a-clauses  (set (filter #(= source (:source (pattern %)))
                                        where))
                a-vars     (vars (vec a-clauses))
                own        (fn [clause]
                             (and (predicate? clause)
                                  (seq (set/intersection (vars clause)
                                                         a-vars))
                                  (set/subset? (vars clause)
                                               (into a-vars
                                                     (keys scalars)))))
                inner-where (filterv #(or (a-clauses %) (own %)) where)
                rest-where  (filterv #(not (or (a-clauses %) (own %))) where)
                rest-vars   (vars rest-where)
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
                       ;; Joins within one compute context delegate whole,
                       ;; and native data joins delegate grouped fragments.
                       ;; Only a join with another context needs the split.
                       (some (fn [src]
                               (when-let [d (descriptor (sources src))]
                                 (not= (:compute-context-id d)
                                       (:compute-context-id (:descriptor a)))))
                             (vars-of-sources rest-where))
                       (contains? (into with aggregated) entity)
                       (set/subset? with (conj (set groups) entity))
                       (not (contains? rest-vars entity))
                       (empty? (set/intersection aggregated rest-vars))
                       (empty? (set/intersection aggregated (set groups)))
                       (every? single? k)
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
                 ;; The same rows ungrouped: what an unsplit plan reads.
                 :probe      (-> inner
                                 (dissoc :with)
                                 (assoc :find (conj k entity)))
                 :filtered?  (boolean
                               (some #(or (not (vector? %))
                                          (predicate? %)
                                          (let [v (peek %)]
                                            (not (or (symbol? v) (coll? v)))))
                                     rest-where))
                 ;; Per join key: the rest's distinct values, and the
                 ;; source's values grouped by that key alone. Placement
                 ;; restricts the source by one key at a time.
                 :keys       (vec
                               (for [v k
                                     :when (contains? rest-vars v)]
                                 {:rest   (cond-> {:find  [v]
                                                   :in    (pop outer-in)
                                                   :where rest-where}
                                            (:timeout qm)
                                            (assoc :timeout (:timeout qm))
                                            (:query-source qm)
                                            (assoc :query-source
                                                   (narrow
                                                     (:query-source qm)
                                                     #(dissoc % source))))
                                  :source (-> inner
                                              (dissoc :with)
                                              (assoc :find
                                                     [v (list 'count
                                                              entity)]))}))
                 :inner-args (into [(sources source)] (map scalars) used)
                 :outer      outer
                 :outer-args (into []
                                   (keep (fn [[binding argument]]
                                           (when (keep-in binding) argument)))
                                   (map vector in arguments))}))))))))

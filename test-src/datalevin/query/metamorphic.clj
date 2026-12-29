(ns datalevin.query.metamorphic
  "Query equivalences shared by the smoke and large-data suites."
  (:require
   [clojure.set :as set]
   [clojure.test :refer [is testing]]
   [datalevin.core :as d])
  (:import
   [java.util ArrayList Collection Collections Random]))

(def schema
  {:score {:db/valueType :db.type/long}
   :group {:db/valueType :db.type/long}
   :next  {:db/valueType :db.type/ref}
   :tag   {:db/valueType :db.type/long
           :db/cardinality :db.cardinality/many}})

(defn entities
  "A cycle with skew at zero, repeated values and optional, overlapping tags."
  [seed n]
  (let [rng (Random. (long seed))
        n   (long n)]
    (mapv (fn [^long i]
            (let [v (if (even? i) 0 (- (.nextInt rng 17) 8))]
              (cond-> {:db/id (inc i)
                       :score v
                       :next (inc (rem (inc i) n))
                       :group (if (zero? (rem i 3)) v (- (.nextInt rng 9) 4))}
                (not (zero? (rem i 5)))
                (assoc :tag (if (even? i) [v (inc v)] [(inc v) -9])))))
          (range n))))

(defn orders [clauses seed]
  (let [rng (Random. (long seed))]
    (distinct
      (into [clauses (vec (reverse clauses))]
            (repeatedly 4
              #(let [copy (ArrayList. ^Collection clauses)]
                 (Collections/shuffle copy rng)
                 (vec copy)))))))

(defn rows [db query & args]
  (try
    (let [result (apply d/q query db args)
          _      (when-not (coll? result)
                   (throw (ex-info "Expected a relation" {:result result})))
          ;; A spillable result supports in-place disjoin. Keep the inputs
          ;; to union, intersection and difference independent.
          unique (into #{} result)]
      (is (= (count result) (count unique)) (pr-str [query args]))
      unique)
    (catch Exception e
      (throw (ex-info "Query failed" {:query query :inputs args} e)))))

(defn same! [expected actual]
  ;; Limit the counterexample even if a whole posting crossed a boundary.
  (is (= (count expected) (count actual)))
  (when-not (= expected actual)
    (is (empty? (take 3 (remove actual expected))) "missing rows")
    (is (empty? (take 3 (remove expected actual))) "extra rows")))

(def base '{:find [?e ?v] :where [[?e :score ?v]]})

(defn- restrict [query & clauses]
  (update query :where into clauses))

(def correlated
  (restrict base '[(inc ?v) ?x] '(not [?e :tag ?x])))

(def joined
  (restrict base '[?e :next ?n] '[?n :group ?g] '[(< ?g ?v)]))

(def alternatives
  (restrict base '(or-join [?e ?v] [?e :group ?v] [?e :tag ?v])))

(defn- compare-query! [db expected query & args]
  (testing (pr-str [query args])
    (same! expected (apply rows db query args))))

(defn- check-order! [db seed]
  ;; #403. Declare both inputs so moving not before either producer cannot
  ;; turn a shared variable into a local. Check plain not separately below.
  (let [explicit (assoc-in correlated [:where 2]
                           '(not-join [?e ?x] [?e :tag ?x]))]
    (compare-query! db (rows db correlated) explicit)
    (doseq [query [explicit joined alternatives]
            :let [expected (rows db query)]]
      (testing (pr-str query)
        (doseq [order (rest (orders (:where query) seed))]
          (compare-query! db expected (assoc query :where order)))))))

(defn- check-predicates! [db x]
  (let [gt     [(list '> '?v x)]
        ge     [(list '>= '?v x)]
        ne     [(list 'not= '?v x)]
        lt     '[(< ?v 5)]
        inside [(list '< x '?v 5)]
        above  (rows db (restrict base gt))]
    (compare-query! db above (restrict base ge ne))
    (compare-query! db (rows db (restrict base inside))
                    (restrict base gt lt))
    ;; #405. Materialize membership before applying the second constraint.
    (doseq [values [[5 -2 0 4 1] [-8 -7] [0] [99]]
            :let [member [(list 'in '?v values)]
                  points (rows db (restrict base member))]
            [pred accept?] [[gt #(> (long %) (long x))]
                            [lt #(< (long %) 5)]
                            ['[(in ?v [0 1 5])] #{0 1 5}]]
            :let [expected (into #{} (filter #(accept? (second %))) points)]]
      (compare-query! db expected (restrict base member pred))
      (compare-query! db expected (restrict base pred member)))))

(defn- check-partition! [db query positive negative accept?]
  ;; The projected score determines the exact split, including empty sides.
  (let [whole (rows db query)
        left  (into #{} (filter #(accept? (second %))) whole)]
    (compare-query! db left (restrict query positive))
    (compare-query! db (set/difference whole left) (restrict query negative))))

(defn- check-binding! [db query-for x]
  (let [bound    (query-for '?x)
        expected (rows db (query-for x))]
    (compare-query! db expected (assoc bound :in '[$ ?x]) x)
    (compare-query! db expected (restrict bound [(list 'ground x) '?x]))
    (compare-query! db expected (assoc bound :in '[$ [?x ...]]) [x])))

(defn- check-collection-bindings! [db]
  (let [values   [-2 0 3]
        expected (rows db (assoc base :in '[$ [?v ...]]) values)
        ground   [(list 'ground values) '[?v ...]]]
    (compare-query! db expected (restrict base ground))
    (compare-query! db expected (update base :where #(into [ground] %))))
  (doseq [v [-2 0 3]]
    (let [by-attr #(rows db (restrict base ['?e % v]))]
      (compare-query! db (set/union (by-attr :group) (by-attr :tag))
                      (assoc (restrict base '[?e ?a ?x])
                             :in '[$ [?a ...] ?x])
                      [:group :tag] v))))

(defn- check-logic! [db]
  (let [by-group (rows db (restrict base '[?e :group ?v]))
        by-tag   (rows db (restrict base '[?e :tag ?v]))
        matching (rows db (restrict base '[(inc ?v) ?x] '[?e :tag ?x]))
        rules    '[[(higher ?id ?value)
                    [?id :score ?value] [?id :next ?neighbor]
                    [?neighbor :group ?other] [(< ?other ?value)]]]]
    (compare-query! db (set/union by-group by-tag) alternatives)
    (compare-query! db (set/difference (rows db base) matching) correlated)
    (compare-query! db (rows db joined)
                    '{:find [?e ?v] :in [$ %] :where [(higher ?e ?v)]}
                    rules)))

(defn- check-redundancy! [db]
  (let [expected (rows db joined)]
    (compare-query! db expected (restrict joined '[?e :score ?v]))
    (compare-query! db expected (restrict joined '[(= ?v ?v)]))
    (compare-query! db expected
                    '{:find [?person ?score]
                      :where [[?person :score ?score] [?person :next ?other]
                              [?other :group ?level] [(< ?level ?score)]]})))

(defn check-rewrites! [db seed]
  (testing (str "seed " seed)
    (check-order! db seed)
    (check-collection-bindings! db)
    (check-logic! db)
    (check-redundancy! db)
    (doseq [x [-3 0 2]]
      (testing (str "threshold " x)
        (check-predicates! db x)
        (doseq [query [base joined]]
          (testing (pr-str query)
            (check-partition! db query [(list '> '?v x)]
                              [(list '<= '?v x)] #(> (long %) (long x)))))))
    (check-partition! db joined '[(in ?v [3 0 -1])] '[(not-in ?v [3 0 -1])]
                      #{3 0 -1})
    (doseq [attr [:group :tag]
            x    [-2 0 1 99]]
      (testing (pr-str [attr x])
        (check-binding! db #(restrict base ['?e attr %] [(list '>= '?v %)])
                        x)))
    (doseq [id [1 7 999999]]
      (testing (str "reference " id)
        (check-binding! db #(restrict base ['?e :next %] [% :score '?s])
                        id)))
    ;; Both projections use the same distinct basis, even with tag fanout.
    (doseq [query [base joined alternatives correlated
                   (restrict base '[?e :tag ?t])]]
      (testing (pr-str query)
        (let [ids (rows db (assoc query :find '[?e]))]
          (is (= (when (seq ids) (count ids))
                 (d/q (assoc query :find '[(count ?e) .]) db))))))))

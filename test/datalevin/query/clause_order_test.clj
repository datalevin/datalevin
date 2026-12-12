(ns datalevin.query.clause-order-test
  "Planning and scheduling decisions depend on the set of :where clauses,
   never on the order in which a query or rule lists them."
  (:require
   [clojure.string :as str]
   [clojure.test :refer [deftest is testing]]
   [datalevin.core :as d]
   [datalevin.query :as q]
   [datalevin.query.execute.late :as late]
   [datalevin.query.optimizer.ordered-minimum :as minimum]))

(def ^:private where
  '[[?n :name ?nm]
    [?ci :cast/person ?n]
    [?ci :cast/movie ?t]
    [?mk :mk/movie ?t]
    [?mk :mk/keyword ?k]
    [?k :keyword "rare"]
    [?mc :mc/movie ?t]
    [?mc :mc/company ?cn]
    [?cn :country "us"]])

(defn- permutations
  "The written order, its reverse and seeded shuffles."
  [clauses]
  (into [clauses (vec (reverse clauses))]
        (for [seed (range 6)]
          (let [l (java.util.ArrayList. ^java.util.Collection clauses)]
            (java.util.Collections/shuffle l (java.util.Random. seed))
            (vec l)))))

(def ^:private schema
  {:name        {:db/valueType :db.type/string}
   :keyword     {:db/valueType :db.type/string}
   :country     {:db/valueType :db.type/string}
   :title       {:db/valueType :db.type/string}
   :cast/person {:db/valueType :db.type/ref}
   :cast/movie  {:db/valueType :db.type/ref}
   :mk/movie    {:db/valueType :db.type/ref}
   :mk/keyword  {:db/valueType :db.type/ref}
   :mc/movie    {:db/valueType :db.type/ref}
   :mc/company  {:db/valueType :db.type/ref}})

(defn- tx-data
  "Names in order; only the last person's movie carries the rare keyword,
   while every movie has a US company."
  [^long n]
  (concat
    [{:db/id -1 :keyword "rare"} {:db/id -2 :keyword "common"}
     {:db/id -3 :country "us"}]
    (mapcat
      (fn [i]
        (let [p (- -100 (* 10 i))
              t (dec p) ci (- p 2) mk (- p 3) mc (- p 4)]
          [{:db/id p :name (format "n%04d" i)}
           {:db/id t :title (format "t%04d" i)}
           {:db/id ci :cast/person p :cast/movie t}
           {:db/id mk :mk/movie t :mk/keyword (if (= i (dec n)) -1 -2)}
           {:db/id mc :mc/movie t :mc/company -3}]))
      (range n))))

(deftest ordered-minimum-witness-ignores-clause-order
  (with-open [conn (d/create-conn nil schema
                                  {:kv-opts {:inmemory? true}})]
    (d/transact! conn (tx-data 300))
    (binding [q/*cache?* false]
      (let [runs (for [w (permutations where)]
                   (d/explain {:run? true}
                              {:find '[(min ?nm)] :where w} @conn))]
        (testing "every order returns the same answer"
          (is (apply = (map :result runs)))
          (is (= [["n0299"]] (vec (:result (first runs))))))
        (testing "every order takes the same path with the same work"
          (is (apply = (map #(select-keys (:ordered-minimum %)
                                          [:reason :postings :seeks])
                            runs)))
          (is (apply = (map :executed-plan-alternative runs))))))))

(deftest witness-steps-follow-selectivity-not-position
  (let [aids    (zipmap (keys schema) (range 1 100))
        plan-schema
        (into {} (map (fn [[attr props]]
                        [attr (assoc props :db/aid (aids attr))]))
              schema)
        ;; The rare keyword matches one entry in a thousand; the country
        ;; matches every company.
        sel     (fn [{:keys [attr]}]
                  (case attr :keyword 0.001 :country 1.0 nil))
        pattern (fn [[e a v]] {:e e :attr a :v v})
        plans   (for [w (permutations where)]
                  (minimum/plan {:targets  '[?nm]
                                 :patterns (mapv pattern w)}
                                plan-schema sel))
        steps   (map #(mapv (juxt :op :attr) (:steps (first %))) plans)]
    (is (apply = steps))
    (testing "the branch leading to the selective check is opened first"
      (is (< (.indexOf ^java.util.List (first steps) [:ave :mk/movie])
             (.indexOf ^java.util.List (first steps) [:ave :mc/movie]))))))

(defn- answers
  [query db & inputs]
  (set (map (fn [w] (set (map vec (apply d/q (assoc query :where w) db
                                              inputs))))
            (permutations (:where query)))))

(deftest disjunctions-wait-for-the-clauses-that-bind-them
  (with-open [conn (d/create-conn nil {} {:kv-opts {:inmemory? true}})]
    (d/transact! conn [{:db/id 1 :p "HIGH"} {:db/id 2 :p "LOW"}])
    (binding [q/*cache?* false]
      (is (= #{#{[1 1] [2 0]}}
             (answers '{:find  [?e ?h]
                        :where [[?e :p ?p]
                                [(= ?p "HIGH") ?hi]
                                (or-join [?hi ?h]
                                  (and [(= ?hi true)] [(ground 1) ?h])
                                  (and [(= ?hi false)] [(ground 0) ?h]))]}
                      @conn)))
      (is (= #{#{[1 1] [2 2]}}
             (answers '{:find  [?x ?y]
                        :in    [$ %]
                        :where [(r ?x ?y) (or [(= ?y 1)] [(= ?y 2)])]}
                      @conn '[[(r ?x ?y) [?x :p _] [(identity ?x) ?y]]]))))))

(deftest bound-rule-supplies-lookup-keys
  (let [rules  '{anc [[(anc ?x ?y) [?x :parent ?y]]
                      [(anc ?x ?y) [?x :parent ?z] (anc ?z ?y)]]}
        scan   '[?person :name ?name]
        call   '(anc ?person ?root)
        lookup '[?person :name "Ada"]]
    (testing "the bound rule supplies entity IDs before reading names"
      (doseq [body [[call scan] [scan call]]]
        (is (= [call scan] (late/sort-late-clauses #{'?root} rules body))))
      (is (= ['(anc ?person 1) scan]
             (late/sort-late-clauses #{} rules [scan '(anc ?person 1)]))))
    (testing "a constrained name or a free rule keeps the pattern first"
      (is (= [lookup call]
             (late/sort-late-clauses #{'?root} rules [call lookup])))
      (is (= [scan call]
             (late/sort-late-clauses #{'?root '?name} rules [call scan])))
      (is (= [scan call] (late/sort-late-clauses #{} rules [call scan]))))))

(deftest rule-inputs-do-not-depend-on-body-order
  (with-open [conn (d/create-conn nil {:node   {:db/unique
                                                :db.unique/identity}
                                       :parent {:db/valueType :db.type/long}
                                       :root   {:db/valueType
                                                :db.type/boolean}}
                                  {:kv-opts {:inmemory? true}})]
    (d/transact! conn [{:db/id 1 :node 1 :root true}
                       {:db/id 2 :node 2 :parent 1}
                       {:db/id 3 :node 3 :parent 2}])
    (let [base  '[[?e :node ?m] [?e :root true] [(identity ?m) ?r]]
          step  '[[?e :node ?m] [?e :parent ?p] (root ?p ?r)]
          query '[:find [?r ...] :in $ % ?m :where (root ?m ?r)]]
      (binding [q/*cache?* false]
        (is (= #{#{1}}
               (set (for [b (permutations base)
                          s (permutations step)]
                      (set (d/q query @conn
                                [(into '[(root ?m ?r)] b)
                                 (into '[(root ?m ?r)] s)]
                                3))))))))))

(defn- plan-text
  [explain]
  (str/replace (pr-str (:plan explain)) #"\?blank\d+" "?blank"))

(deftest one-way-links-form-one-component
  (with-open [conn (d/create-conn nil
                                  {:start/id {:db/valueType :db.type/long}
                                   :knows/from {:db/valueType :db.type/ref}
                                   :knows/to   {:db/valueType :db.type/ref}
                                   :msg/by     {:db/valueType :db.type/ref}
                                   :msg/tag    {:db/valueType :db.type/ref}
                                   :tag/name   {:db/valueType
                                                :db.type/string}}
                                  {:kv-opts {:inmemory? true}})]
    (d/transact! conn
                 (concat
                   [{:db/id 1 :start/id 1} {:db/id 9 :tag/name "t"}]
                   (for [p (range 100 110)]
                     {:db/id (+ 1000 p) :knows/from 1 :knows/to p})
                   (for [i (range 50)]
                     {:db/id (+ 5000 i) :msg/by (+ 100 (mod i 10))
                      :msg/tag 9})))
    (binding [q/*cache?* false]
      (let [where '[[?start :start/id 1]
                    (or-join [?start ?person]
                      (and [?k :knows/from ?start] [?k :knows/to ?person]))
                    [?tag :tag/name "t"]
                    [?m :msg/tag ?tag]
                    [?m :msg/by ?person]]
            runs  (for [w (permutations where)]
                    (d/explain {:run? true} {:find '[?m] :where w} @conn))]
        (is (apply = (map plan-text runs)))
        (is (= 1 (count (get (:plan (first runs)) '$))))
        (is (= 50 (count (:result (first runs)))))))))

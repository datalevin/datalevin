(ns datalevin.query.reference-test
  (:require
   [clojure.test :refer [deftest is testing use-fixtures]]
   [datalevin.query.corpus :as corpus]
   [datalevin.query.reference :as ref]
   [datalevin.query.reference-cases :as cases]
   [datalevin.test.core :refer [db-fixture]]))

(use-fixtures :each db-fixture)

(deftest reference-bindings
  (let [facts [[1 :a false] [2 :a true] [2 :b 4]]]
    (is (= #{[1 false]}
           (ref/q '[:find ?e ?v :in $ ?v :where [?e :a ?v]] facts false)))
    (is (= #{} (ref/q '[:find ?e :in $ ?v :where [?e :a ?v]] facts nil)))
    (is (= #{[2 4]}
           (ref/q '[:find ?e ?x :in $ [[?e ?v]] :where
                    [?e :a ?v] [(ground [3 4]) [?x ...]] [?e :b ?x]]
                  facts [[1 false] [2 true]])))
    (is (= #{[2]}
           (ref/q '[:find ?e :where [?e :a ?v]
                    (not-join [?e] [?e :a ?v] [(false? ?v)])] facts)))
    (is (= #{[1 false] [2 true]}
           (ref/q '[:find ?e ?v :where [?e :a ?v]
                    (or-join [?e] (and [?e :a] [?v :b 4]) [?e :b 4])]
                  facts)))
    (is (thrown? clojure.lang.ExceptionInfo
                 (ref/q '[:find ?e :where [(unknown ?e)]] facts)))))

(deftest reference-like
  (let [matches (fn [s pattern]
                  (ref/q '[:find ?s . :in ?s ?p :where [(like ?s ?p)]]
                         s pattern))]
    (is (= "💡" (matches "💡" "_")))
    (is (= "a\nb" (matches "a\nb" "a%b")))
    (is (= "a%_!" (matches "a%_!" "a!%!_!!")))
    (is (= "a" (matches "a" "a!")))
    (is (nil? (matches "A" "a")))
    (is (nil? (matches "abc" "b")))
    (is (= #{["%"]}
           (ref/q '[:find ?s :in [?s ...] :where
                    [(like ?s "|%" {:escape \|})] [(not-like ?s "a%")]]
                  ["a" "%" "_"])))))

(deftest reference-aggregate-basis
  (let [facts [[1 :a 0] [2 :a 1] [3 :a 3] [4 :a 1] [4 :b 1] [4 :b 2]]]
    (is (= [[3 4 (double 4/3)]]
           (ref/q '[:find (count ?x) (sum ?x) (avg ?x)
                    :where [?e :a ?x]] facts)))
    (is (= [[4 5 3]]
           (ref/q '[:find (count ?x) (sum ?x) (count-distinct ?x)
                    :with ?e :where [?e :a ?x]] facts)))
    (is (= [4 3]
           (ref/q '[:find [(sum ?x) (count ?x)] :where [?e :a ?x]] facts)))
    (is (= [[1 1 2]]
           (ref/q '[:find ?x (min ?b) (max ?b) :where
                    [?e :a ?x] [?e :b ?b]] facts)))
    (is (nil? (ref/q '[:find (count ?e) . :where [?e :missing]] facts)))))

(defn- verify [expected schema datoms query & args]
  ;; Check the oracle against a hand-derived answer before trusting it.
  (is (= expected (apply ref/q query datoms args)))
  (is (cases/check! {:schema schema :datoms datoms :query query :args args})))

(def ^:private many-refs
  {:db/valueType :db.type/ref :db/cardinality :db.cardinality/many})

(deftest known-counterexamples
  (testing "#376, two independent bindings on the same attribute"
    (verify #{[1]} {} [[1 :name "A"] [1 :email "a"] [2 :name "B"]]
            '[:find ?e :where [?e :name ?x] [?e :email ?y] [?e :name ?z]]))
  (testing "#400, correlated entity and value in a single branch"
    (verify #{[3]} {:page {:db/valueType :db.type/ref} :refs many-refs}
            [[1 :page 10] [2 :page 10] [3 :page 10] [1 :refs 11] [3 :refs 10]]
            '[:find ?e :where [?e :page ?p]
              (or-join [?e ?p] [?e :refs ?p])]))
  (testing "#402, an input constrains one occurrence of a multivalued attr"
    (verify #{[1 "a"] [1 "b"]} {:tag {:db/cardinality :db.cardinality/many}}
            [[1 :tag "a"] [1 :tag "b"] [2 :tag "b"]]
            '[:find ?e ?y :in $ ?x :where [?e :tag ?x] [?e :tag ?y]] "a"))
  (testing "#402, bound nil and false cannot act as wildcards"
    (let [schema {:open {:db/valueType :db.type/boolean}}
          facts  [[1 :open true] [2 :open false]]]
      (verify #{} schema facts '[:find ?e :in $ ?x :where [?e :open ?x]] nil)
      (verify #{[2]} schema facts
              '[:find ?e :where [?e :open ?x] [(= ?x false)]])))
  (testing "#402, shared values stay equal after following a reference"
    (verify #{[1 2]} {:edge many-refs :a {:db/valueType :db.type/long}}
            [[1 :a 6] [2 :a 6] [3 :a 7] [1 :edge 2] [1 :edge 3]]
            '[:find ?e ?f :where [?e :a ?v] [?e :edge ?f] [?f :a ?v]
              [(> ?v 5)]]))
  (testing "#402, a branch-local variable shadows the outer name"
    (verify #{[1]} {:edge many-refs}
            [[1 :edge 2] [2 :edge 3] [3 :admin true]]
            '[:find ?p :in $ ?a ?b :where [?p :edge ?f]
              (or-join [?f ?a ?b] [(= ?f ?a)]
                (and [(= ?f ?b)] [?p :admin true]))]
            4 2))
  (testing "#402, non-linear recursion reaches a fixed point on a cycle"
    (let [graph  [[1 :edge 2] [2 :edge 3] [3 :edge 1]]
          rules  '[[(path ?x ?y) [?x :edge ?y]]
                   [(path ?x ?y) (path ?x ?m) (path ?m ?y)]
                   [(linked ?e) (path ?e _)]]
          schema {:edge many-refs}]
      (verify (set (for [x [1 2 3] y [1 2 3]] [x y])) schema graph
              '[:find ?x ?y :in $ % :where (path ?x ?y)] rules)
      (verify #{[1] [2] [3]} schema graph
              '[:find ?x :in $ % :where (linked ?x)] rules)))
  (testing "#405, a point set intersected with another restriction"
    (let [facts (mapv (fn [^long n] [(inc n) :a n]) (range 6))
          query '[:find ?v :where [?e :a ?v] [(in ?v [1 3 4 5])]]]
      (verify #{[3] [4] [5]} {:a {:db/valueType :db.type/long}}
              facts (conj query '[(>= ?v 3)]))
      (verify #{[1] [4] [5]} {:a {:db/valueType :db.type/long}}
              facts (conj query '[(not-in ?v [3])])))))

(deftest issue-seeds
  (let [ids (map :id corpus/seeds)]
    (is (apply distinct? ids))
    (is (= (set (range 1 13))
           (into #{} (keep #(some-> (re-find #"^402\.(\d+)/" %)
                                    second parse-long)) ids))))
  (doseq [{:keys [id] :as example} corpus/seeds]
    (testing id (is (cases/check! example)))))

(deftest generated-query-smoke
  (doseq [seed cases/smoke-seeds
          [family generator] cases/families]
    (testing (str family " seed " seed)
      (is (nil? (cases/failure generator cases/smoke-trials seed))))))

(ns datalevin.query.optimizer.bindings-test
  (:require
   [clojure.test :refer [deftest is testing use-fixtures]]
   [datalevin.core :as d]
   [datalevin.interpret :as i]
   [datalevin.query :as query]
   [datalevin.query.resolve :as resolve]
   [datalevin.test.core :refer [db-fixture]])
  (:import
   [clojure.lang ExceptionInfo]
   [java.io Closeable]))

(use-fixtures :each db-fixture)

(defn- database [schema data]
  (let [conn (d/create-conn nil schema {:wal? false})]
    (d/transact! conn data)
    conn))

(deftest repeated-pattern-inputs
  (with-open [^Closeable conn
              (database {:tag {:db/cardinality :db.cardinality/many}}
                        [{:db/id 1 :tag ["a" "b"]}
                         {:db/id 2 :tag ["b" "c"]}
                         {:db/id 3 :tag ["a" "c"]}])]
    (is (= #{[3]}
           (d/q '[:find ?e :in $ ?x ?z :where [?e :tag ?x] [?e :tag ?z]]
                @conn "a" "c")))
    (is (= #{[1 "a"] [1 "b"] [3 "a"] [3 "c"]}
           (d/q '[:find ?e ?y :in $ ?x :where [?e :tag ?x] [?e :tag ?y]]
                @conn "a")))))

(deftest input-substitution-preserves-literals
  (with-open [^Closeable conn
              (database {:tag {:db/cardinality :db.cardinality/many}}
                        [{:db/id 1 :name "a"} {:db/id 2 :name "a"}])]
    (d/transact! conn [[:db/add 1 :tag '[?x]] [:db/add 2 :tag ["a"]]
                       [:db/add 1 :tag '?y] [:db/add 2 :tag '_]])
    (let [db @conn]
      (is (= #{[1 '[?x]] [1 '?y]}
             (d/q '[:find ?e ?y :in $ ?x :where [?e :name ?x]
                    [?e :tag [?x]] [?e :tag ?y]]
                  db "a")))
      (is (= #{[1 '[?x]] [2 '[?x]]}
             (d/q '[:find ?e ?v :in $ ?x :where [?e :name ?x]
                    [(ground [?x]) ?v]]
                  db "a")))
      (doseq [[value id] [['?y 1] ['_ 2]]]
        (is (= #{[id]}
               (d/q '[:find ?e :in $ ?x :where [?e :tag ?x]] db value)))
        (is (= #{[id]}
               (d/q '[:find ?e :in $ [?x ...] :where [?e :tag ?x]]
                    db [value])))
        (is (= #{[id]}
               (d/q '[:find ?e :in $ ?x :where [?e :tag ?x] [?e :tag ?y]]
                    db value)))))))

(deftest scalar-inputs-constrain-function-outputs
  (let [rows  [[1 :n 1] [2 :n 2]]
        cases [['[(inc ?n) ?x] #{[1]}]
               ['[(tuple ?n ?n) [?x ?other]] #{[2]}]
               ['[(ground [2 4]) [?x ...]] #{[1] [2]}]
               ['[(ground [[2 4]]) [[?x ?other]]] #{[1] [2]}]]]
    (with-open [^Closeable conn
                (database {:n {:db/valueType :db.type/long}}
                          (mapv #(into [:db/add] %) rows))]
      (doseq [[clause matches] cases]
        (let [q    (conj '[:find ?e :in $ ?x :where [?e :n ?n]] clause)
              read (d/prepare-q @conn q)]
          (doseq [[x expected] [[2 matches] [99 #{}]]]
            (is (= expected (d/q q rows x) (d/q q @conn x)
                   (read [x]) (:result (d/explain {:run? true} q @conn x)))
                (pr-str [clause x]))))))))

(deftest plain-symbol-function-inputs
  (let [q    '[:find ?out ?literal :in $ decorate
               :where [?e :name ?name]
               [(decorate ?name) ?out]
               [(ground [decorate]) ?literal]]
        rows [[1 :name "Ada"]]
        host #(str % "!")]
    (is (= #{["Ada!" '[decorate]]} (d/q q rows host)))
    (binding [resolve/*resolver-mode* :server-safe]
      (is (= #{["Ada!" '[decorate]]}
             (d/q q rows (i/inter-fn [s] (clojure.core/str s "!")))))
      (is (thrown-with-msg?
            ExceptionInfo #"Server query cannot call unregistered function"
            (d/q q rows host))))))

(deftest function-inputs-in-join-branches
  (let [rows [[1 :selected true] [2 :selected true] [3 :selected false]
              [1 :value 1] [2 :value 2] [3 :value 3]]
        q    '[:find ?e ?out :in $ ?pred ?f
               :where [?e :selected true]
               (or-join [?e ?out]
                 (and [?e :value ?v] [(?pred ?v)] [(?f ?v) ?out]))]]
    (is (= #{[1 2]} (d/q q rows odd? inc)))
    (is (= #{[2 1]} (d/q q rows even? dec)))
    (is (= #{[2]}
           (d/q '[:find ?e :in $ ?pred
                  :where [?e :selected true]
                  (not-join [?e] [?e :value ?v] [(?pred ?v)])]
                rows odd?)))
    (testing "an explicitly declared predicate remains a join binding"
      (is (= #{[1]}
             (d/q '[:find ?e :in $ ?pred
                    :where [?e :selected true]
                    (or-join [?e ?pred]
                      (and [?e :value ?v] [(?pred ?v)]))]
                  rows odd?))))
    (testing "a local binding can share the input function's name"
      (is (= #{[1] [2]}
             (d/q '[:find ?e :in $ ?f
                    :where [?e :selected true]
                    (or-join [?e] [(identity ?e) ?f])]
                  rows inc))))))

(deftest equality-checks-all-arguments
  (with-open [^Closeable conn
              (database {:flag {:db/valueType :db.type/boolean}}
                        [{:db/id 1 :flag false} {:db/id 2 :flag true}])]
    (let [db @conn]
      (is (= #{} (d/q '[:find ?e :where [?e :flag ?v] [(= ?v false true)]]
                      db)))
      (is (= #{[1]} (d/q '[:find ?e :where [?e :flag ?v] [(= false ?v ?v)]]
                         db)))
      (is (= #{[1] [2]} (d/q '[:find ?e :where [?e :flag ?v] [(= ?v ?v)]]
                             db))))))

(deftest nil-and-false-bindings
  (with-open [^Closeable conn
              (database {:name {:db/unique :db.unique/identity}}
                        [{:db/id 1 :name "a" :open false}
                         {:db/id 2 :name "b" :open true}])]
    (let [db @conn]
      (is (= #{} (d/q '[:find ?e :in $ ?x :where [?e :name ?x]] db nil)))
      (is (= #{} (d/q '[:find ?e :in $ [?x ...] :where [?e :name ?x]]
                      db [nil])))
      (is (= #{} (d/q '[:find ?e :in $ ?x :where [?e :name ?n] [(= ?n ?x)]]
                      db nil)))
      (is (= #{[1]} (d/q '[:find ?e :where [?e :open ?v] [(= ?v false)]] db)))
      (is (= #{[1]} (d/q '[:find ?e :where [?e :open ?v] [(= false ?v)]] db)))
      (is (= #{[1]} (d/q '[:find ?e :in $ ?x :where [?e :open ?v] [(= ?v ?x)]]
                         db false))))))

(deftest contradictory-ranges-on-known-entities
  (with-open [^Closeable conn
              (database {:name {:db/unique :db.unique/identity}
                         :age  {:db/valueType :db.type/long}}
                        [{:db/id 1 :name "a" :age 10}])]
    (is (= #{} (d/q '[:find ?a :where [1 :age ?a] [(> ?a 15)] [(< ?a 12)]]
                    @conn)))
    (is (= #{} (d/q '[:find ?a :where [[:name "a"] :age ?a]
                      [(> ?a 15)] [(< ?a 12)]]
                    @conn)))
    (is (= #{} (d/q '[:find ?a :in $ ?e ?lo ?hi
                      :where [?e :age ?a] [(> ?a ?lo)] [(< ?a ?hi)]]
                    @conn 1 15 12)))))

(deftest input-correlated-negation
  (with-open [^Closeable conn
              (database {:friend {:db/valueType :db.type/ref}}
                        [{:db/id 1 :name "a" :friend 2 :banned true}
                         {:db/id 2 :name "b" :friend 1}])]
    (let [q '[:find ?f :in $ ?p :where [?p :friend ?f] (not [?p :banned _])]
          n '[:find ?f :in $ ?n :where [?p :friend ?f]
              (not [?x :name ?n] [?x :banned true])]]
      (is (= #{} (d/q q @conn 1)))
      (is (= #{[1]} (d/q q @conn 2)))
      (is (= #{} (d/q n @conn "a")))
      (is (= #{[1] [2]} (d/q n @conn "b"))))))

(deftest inputs-respect-private-join-variables
  (let [schema {:a {:db/valueType :db.type/long}
                :b {:db/valueType :db.type/long}}
        rows   [[1 :a 5] [2 :a 6] [1 :b 7] [2 :b 5]]
        cases  [['(not-join [?e] [?e :b ?v]) #{}]
                ['(or-join [?e] [?e :b ?v] [?e :b 0]) #{[1]}]
                ['(or-join [?e]
                    (and [?e :b ?b] [(identity ?b) ?v])
                    [?e :b 0]) #{[1]}]]]
    (with-open [^Closeable conn
                (database schema (mapv #(into [:db/add] %) rows))]
      (let [db @conn]
        (doseq [[clause expected] cases]
          (let [q (conj '[:find ?e :in $ ?v :where [?e :a ?v]] clause)]
            (is (= expected (d/q q rows 5) (d/q q db 5)
                   ((d/prepare-q db q) [5])
                   (:result (d/explain {:run? true} q db 5))))))))))

(deftest equality-branches-preserve-scope-and-value-type
  (with-open [^Closeable conn
              (database {:friend {:db/valueType :db.type/ref}
                         :name   {:db/unique :db.unique/identity}}
                        [{:db/id 10 :name "Ann"}
                         {:db/id 11 :name "Bob"}
                         {:db/id 1 :friend 11}
                         {:db/id 2 :friend 11 :admin true}
                         {:db/id 3 :friend 10}])]
    (testing "the second branch has its own local ?p"
      (is (= #{[1] [2] [3]}
             (d/q '[:find ?p :in $ ?a ?b :where [?p :friend ?f]
                    (or-join [?f ?a ?b]
                      [(= ?f ?a)]
                      (and [(= ?f ?b)] [?p :admin true]))]
                  @conn 10 11))))
    (testing "equality compares an input lookup ref literally"
      (let [q '[:find ?p :in $ ?a ?b :where [?p :friend ?f]
                (or-join [?f ?a ?b] [(= ?f ?a)] [(= ?f ?b)])]]
        (is (= #{[1] [2] [3]} (d/q q @conn 11 10)))
        (is (= #{[3]} (d/q q @conn [:name "Bob"] 10)))))))

(deftest equality-branches-preserve-negation-scope
  (let [rows    [[1 :n 1] [2 :n 2] [4 :ok true] [4 :link 1]]
        pattern '[?e :n ?v]
        exclude '(not [?a :link ?e])
        either  '(or-join [?v ?x ?y] [(= ?v ?x)] [(= ?v ?y)])]
    (with-open [^Closeable conn
                (database {:n    {:db/valueType :db.type/long}
                           :link {:db/valueType :db.type/ref}}
                          (mapv #(into [:db/add] %) rows))]
      ;; Only a preceding pattern correlates ?e with the negation.
      (doseq [[clauses expected] [[[pattern exclude] #{[2]}]
                                  [[exclude pattern] #{}]]]
        (let [q (into '[:find ?e :in $ ?x ?y :where [?a :ok true]]
                      (conj clauses either))]
          (is (= expected (d/q q rows 1 2) (d/q q @conn 1 2)
                 ((d/prepare-q @conn q) [1 2])
                 (:result (d/explain {:run? true} q @conn 1 2)))))))))

(deftest equality-branches-skip-incompatible-lookup-keys
  (let [rows [[1 :name "Ada"] [2 :name "Bob"]]
        q    '[:find ?e :in $ ?x ?y :where [?e :name ?v]
               (or-join [?v ?x ?y] [(= ?x ?v)] [(= ?v ?y)])]]
    (with-open [^Closeable conn
                (database {:name {:db/valueType :db.type/string}}
                          (mapv #(into [:db/add] %) rows))]
      (let [read (d/prepare-q @conn q)]
        (doseq [[x expected] [["Ada" #{[1] [2]}] [:Ada #{[2]}] [1 #{[2]}]]]
          (is (= expected (d/q q rows x "Bob") (d/q q @conn x "Bob")
                 (read [x "Bob"])
                 (:result (d/explain {:run? true} q @conn x "Bob")))))))))

(deftest equality-branches-preserve-source-and-numeric-equivalence
  (let [schema {:n {:db/valueType :db.type/long}
                :d {:db/valueType :db.type/bigdec}}
        rows   [{:db/id 1 :n 1 :d 1.0M} {:db/id 2 :n 2 :d 1.00M}]]
    (with-open [^Closeable a (database schema rows)
                ^Closeable b (database schema [{:db/id 11 :n 1}])]
      (testing "moving a pattern under another source preserves its origin"
        (let [q '[:find ?e :in $ $other ?x ?y
                  :where [?e :n ?v]
                  ($other or-join [?v ?x ?y] [(= ?x ?v)] [(= ?v ?y)])]]
          (is (= #{[1] [2]} (d/q q @a @b 1 2)
                 (:result (d/explain {:run? true} q @a @b 1 2))))))
      (testing "predicate equality can match different numeric keys"
        (doseq [[attr x expected] [[:n 1N #{[1]}] [:d 1.000M #{[1] [2]}]]]
          (let [q {:find  '[?e]
                   :in    '[$ ?x ?y]
                   :where [['?e attr '?v]
                           '(or-join [?v ?x ?y] [(= ?x ?v)] [(= ?v ?y)])]}]
            (is (= expected (d/q q @a x 9)
                   ((d/prepare-q @a q) [x 9])
                   (:result (d/explain {:run? true} q @a x 9))))))))))

(deftest sampled-merge-respects-inserted-filter
  (with-open [^Closeable conn
              (database {:rank   {:db/valueType :db.type/long}
                         :age    {:db/valueType :db.type/long}
                         :mentor {:db/valueType :db.type/ref}}
                        (mapv (fn [i]
                                (cond-> {:db/id i :age (mod i 7)}
                                  (zero? (mod i 3)) (assoc :rank (mod i 5))
                                  (< 1 i) (assoc :mentor (dec i))))
                              (range 1 61)))]
    (binding [query/*cache?* false]
      (dotimes [_ 2]
        (is (= #{[51 50] [54 53] [57 56] [60 59]}
               (d/q '[:find ?e ?m :where [?e :rank ?r] [?e :age ?a]
                      [?e :mentor ?m] [?m :age ?ma] [(> ?e 50)]]
                    @conn)))))))

(deftest filtered-merge-keeps-shared-value-equality
  (with-open [^Closeable conn
              (database {:friend {:db/valueType :db.type/ref}}
                        (into [{:db/id 1 :kind "k" :age 40 :friend 2}
                               {:db/id 2 :age 40}
                               {:db/id 3 :kind "k" :age 20 :friend 4}
                               {:db/id 4 :age 40}]
                              ;; Favor the ref link over the common age.
                              (for [i (range 100 700)] {:db/id i :age 40})))]
    (is (= #{[1 2]}
           (d/q '[:find ?f ?x :where [?f :kind "k"] [?f :age ?a]
                  [?f :friend ?x] [?x :age ?a] [(> ?a 5)]]
                @conn)))))

(deftest reverse-links-preserve-entity-filters
  (with-open [^Closeable conn
              (database {:name  {:db/unique :db.unique/identity}
                         :boss  {:db/valueType :db.type/ref}
                         :likes {:db/valueType   :db.type/ref
                                 :db/cardinality :db.cardinality/many}}
                        [{:db/id 1 :name "ann"}
                         {:db/id 500 :name "bob"}
                         {:db/id 2 :boss 1}
                         {:db/id 3 :boss 500}
                         {:db/id 4 :likes [1 500] :age 30}])]
    (is (= #{} (d/q '[:find ?e :where [?m :name "ann"] [?e :boss ?m]
                      [(> ?m 100)]] @conn)))
    (is (= #{} (d/q '[:find ?e :where [?m :name "ann"] [?e :boss ?m]
                      [(not= ?m 1)]] @conn)))
    (let [q '[:find ?m ?e :in $ ?n :where [?m :name ?n] [?e :likes ?m]
              [?e :age ?a] [(> ?m 100)]]]
      (is (= #{} (d/q q @conn "ann")))
      (is (= #{[500 4]} (d/q q @conn "bob"))))))

(deftest nested-rule-wildcards
  (with-open [^Closeable conn
              (database {:child {:db/valueType :db.type/ref}}
                        [{:db/id 1 :child 2} {:db/id 2 :child 3}])]
    (is (= #{[1] [2] [3]}
           (d/q '[:find ?s :in $ % :where (linked ?s)]
                @conn
                '[[(kid ?u ?v) [?u :child ?v]]
                  [(link ?a ?b) (kid ?a ?b)]
                  [(link ?a ?b) (kid ?b ?a)]
                  [(linked ?s) (link ?s _)]])))))

(deftest nonlinear-recursion-combines-old-and-new-rows
  (with-open [^Closeable conn
              (database {:child {:db/valueType :db.type/ref}}
                        (mapv #(hash-map :db/id % :child (inc %)) (range 1 6)))]
    (let [rules '[[(anc ?a ?b) [?a :child ?b]]
                  [(anc ?a ?b) (anc ?a ?x) (anc ?x ?b)]]]
      (is (= #{[2] [3] [4] [5] [6]}
             (d/q '[:find ?b :in $ % :where (anc 1 ?b)] @conn rules)))
      (is (= (set (for [a (range 1 6)
                        b (range (inc a) 7)]
                    [a b]))
             (d/q '[:find ?a ?b :in $ % :where (anc ?a ?b)] @conn rules))))
    (testing "only one side of a mutually recursive join has new rows"
      (is (= #{[2] [3] [4] [5] [6]}
             (d/q '[:find ?b :in $ % :where (path 1 ?b)]
                  @conn
                  '[[(path ?a ?b) [?a :child ?b]]
                    [(path ?a ?b) (path ?a ?x) (via ?x ?b)]
                    [(via ?a ?b) (path ?a ?b)]]))))))

(deftest recursion-through-disjunctions
  (with-open [^Closeable conn
              (database {:child {:db/valueType :db.type/ref}}
                        (mapv #(hash-map :db/id % :child (inc %)) (range 1 5)))]
    (let [db    @conn
          pairs (set (for [a (range 1 5)
                           b (range (inc a) 6)]
                       [a b]))]
      (doseq [rules
              '[[[(anc ?a ?b) [?a :child ?b]]
                 [(anc ?a ?b) (anc ?a ?x) (or (anc ?x ?b) [?x :other ?b])]]
                [[(anc ?a ?b) [?a :child ?b]]
                 [(anc ?a ?b) (anc ?a ?x)
                  (or-join [?x ?b] (anc ?x ?b) [?b :other ?x])]]
                [[(anc ?a ?b)
                  (or-join [?a ?b]
                    [?a :child ?b]
                    (and (anc ?a ?x) (anc ?x ?b)))]]]]
        (is (= pairs (d/q '[:find ?a ?b :in $ % :where (anc ?a ?b)]
                          db rules)))
        (is (= #{[2] [3] [4] [5]}
               (d/q '[:find ?b :in $ % :where (anc 1 ?b)] db rules)))
        (is (= #{[1] [2] [3] [4]}
               (d/q '[:find ?a :in $ % :where (anc ?a 5)] db rules)))))))

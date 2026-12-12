(ns datalevin.query.triangle-test
  (:require
   [clojure.test :refer [deftest is testing use-fixtures]]
   [datalevin.core :as d]
   [datalevin.query :as q]
   [datalevin.query.execute.triangle :as triangle]
   [datalevin.test.core :refer [db-fixture]]
   [datalevin.timeout :as timeout])
  (:import
   [java.util Random]))

(use-fixtures :each db-fixture)

(def ^:private transitive
  '[:find (count ?a) :with ?b ?c :in $edges :where
    [$edges ?a ?b] [$edges ?b ?c] [$edges ?a ?c]])

(def ^:private cyclic
  '[:find (count ?c) . :with ?a ?b :in $edges :where
    [$edges ?c ?a] [$edges ?b ?c] [$edges ?a ?b]])

(defn- pad [edges]
  (into (vec edges) (for [i (range 256)] [(+ 1000 i) (+ 2000 i)])))

(defn- ordinary [form rows]
  (binding [triangle/*enabled?* false
            q/*cache?*          false]
    (d/q form rows)))

(deftest directed-triples
  (let [edges (pad [[5 1] [1 -2] [5 -2] [5 -2] [-2 5]
                    [Long/MAX_VALUE Long/MAX_VALUE]])]
    (doseq [[form kind answer] [[transitive :transitive [[2]]]
                                [cyclic :cycle 4]]]
      (let [plan (d/explain {:run? true} form edges)]
        (is (= answer (ordinary form edges) (d/q form edges)))
        (is (= :triangle-count
               (get-in plan [:executed-plan-alternative :kind])))
        (is (= kind (get-in plan [:fused-aggregation :orientation])))
        (is (= 261 (get-in plan [:fused-aggregation :edge-count])))))
    (testing "HAVING and limit see the final aggregate"
      (let [form (into transitive '[:having [(> (count ?a) 2)] :limit 1])]
        (is (= [] (ordinary form edges) (d/q form edges))))))
  (testing "a missing match preserves empty aggregate semantics"
    (let [edges (pad [])]
      (is (empty? (d/q transitive edges)))
      (is (nil? (d/q cyclic edges))))))

(deftest compare-with-ordinary-joins
  (doseq [seed (range 5)]
    (let [rng   (Random. seed)
          edges (vec (repeatedly 300
                                 #(vector (.nextInt rng 52)
                                          (.nextInt rng 52))))]
      (doseq [form [cyclic transitive
                    '[:find (count ?z) :with ?x ?y :in $r :where
                      [$r ?z ?y] [$r ?x ?y] [$r ?x ?z]]]]
        (let [plan (d/explain {:run? true} form edges)]
          (is (= :triangle-count (get-in plan [:fused-aggregation :operator])))
          (is (= (ordinary form edges) (d/q form edges))))))))

(deftest high-fanout-hub
  ;; Every negative ID reaches every positive ID through zero. Only the
  ;; diagonal closes, so 4,194,304 paths contribute 2,048 triples.
  (let [edges (into [] (mapcat (fn [i] [[(- i) 0] [0 i] [(- i) i]]))
                    (range 1 2049))
        plan  (d/explain {:run? true} transitive (mapv object-array edges))]
    (is (= :triangle-count (get-in plan [:fused-aggregation :operator])))
    (is (= [[2048]] (:result plan)))))

(deftest sources-and-bindings
  (let [data  (pad [[1 2] [2 3] [1 3]])
        other (pad [[2 4]])
        form  '[:find (count ?a) :with ?b ?c :in $r $s :where
                [$r ?a ?b] [$s ?b ?c] [$r ?a ?c]]
        plan  (d/explain {:run? true} form data other)]
    (is (nil? (:fused-aggregation plan)))
    (is (empty? (:result plan)))
    (testing "a prepared query uses the relation supplied on each call"
      (with-open [conn (d/create-conn nil)]
        (let [query '[:find (count ?a) :with ?b ?c :in $ $r :where
                      [$r ?a ?b] [$r ?b ?c] [$r ?a ?c]]
              read! (d/prepare-q @conn query)]
          (is (= [[1]] (read! [data])))
          (is (empty? (read! [other])))
          (is (= [[2]] (read! [(conj data [1 4] [2 4])]))))))))

(deftest ordinary-fallback
  (let [data (pad [[1 2] [2 3] [1 3] [1 4] [2 4]])]
    (doseq [[form rows]
            [[transitive (subvec data 0 5)]
             [transitive (conj data [:other :node])]
             [transitive (conj data [8 9 10])]
             [(into transitive '[[(< ?b ?c)]]) data]
             ['[:find (count ?a) :with ?b :in $r :where
                [$r ?a ?b] [$r ?b ?c] [$r ?a ?c]] data]
             ['[:find (count ?a) :with ?b ?c :in $r :where
                [$r ?a ?b] [$r ?b ?a] [$r ?a ?c]] data]
             [(assoc transitive 1 '(count-distinct ?a)) data]]]
      (let [plan (d/explain {:run? true} form rows)]
        (is (nil? (:fused-aggregation plan)))
        (is (= (ordinary form rows) (d/q form rows)))))))

(deftest shared-selection
  (with-open [conn (d/create-conn nil {:e/a {:db/valueType :db.type/long}
                                       :e/b {:db/valueType :db.type/long}})]
    (d/transact! conn (mapv (fn [[a b]] {:e/a a :e/b b})
                             (pad [[1 2] [2 3] [1 3] [2 4] [1 4] [1 4]])))
    (let [query '[:find ?x ?y :in $ ?limit :where
                  [?e :e/a ?x] [?e :e/b ?y] [(< ?y ?limit)]]
          edges (list 'q query '$ 3000)
          form  (into '[:find (count ?a) :with ?b ?c :in $ :where]
                      [[edges '[[?a ?b]]] [edges '[[?b ?c]]]
                       [edges '[[?a ?c]]]])
          plan  (d/explain {:run? true} form @conn)]
      (is (= [{:rows 261 :consumers 3}] (:shared-independent-relations plan)))
      (is (= :triangle-count (get-in plan [:fused-aggregation :operator])))
      (is (= [[2]] (:result plan) (ordinary form @conn) (d/q form @conn)))
      (testing "an empty shared selection produces no group"
        (let [none (list 'q query '$ 0)
              form (into '[:find (count ?a) :with ?b ?c :in $ :where]
                         [[none '[[?a ?b]]] [none '[[?b ?c]]]
                          [none '[[?a ?c]]]])]
          (is (empty? (d/q form @conn))))))))

(deftest checks-query-deadline
  (is (thrown-with-msg?
        clojure.lang.ExceptionInfo #"too long"
        (binding [timeout/*deadline* 0]
          (triangle/execute {:sources {'$edges (pad [])}}
                            {:source '$edges :summary {}})))))

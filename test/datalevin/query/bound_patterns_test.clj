(ns datalevin.query.bound-patterns-test
  (:require
   [clojure.string :as str]
   [clojure.test :refer [deftest is testing use-fixtures]]
   [datalevin.constants :as c]
   [datalevin.core :as d]
   [datalevin.db :as db]
   [datalevin.parser :as parser]
   [datalevin.query :as query]
   [datalevin.query.execute.point-lookup :as point]
   [datalevin.query.resolve.pattern :as pattern]
   [datalevin.test.core :refer [db-fixture]]
   [datalevin.timeout :as timeout]))

(use-fixtures :each db-fixture)

(deftest fanout-count-stops-when-lookup-cost-exceeds-the-alternative
  (let [probed  (atom [])
        counts  {[:e :a nil] 10 [nil :a :v] 30 [nil :a :w] 4}
        cases   [[:e :a nil] [nil :a :v] [nil :a :w]]
        source  (reify db/ISearch
                  (-count [_ clause]
                    (swap! probed conj clause)
                    (counts clause)))
        cost    (fn [ceiling]
                  (#'pattern/bounded-side-cost source cases 3 ceiling))]
    (binding [c/magic-cost-link-probe     1.0
              c/magic-cost-link-retrieval 1.0
              c/magic-cost-hash-join      0.0]
      (is (= 3.0 (cost 2.0)))
      (is (empty? @probed))
      (is (= 13.0 (cost 12.0)))
      (is (= (subvec cases 0 1) @probed))
      (reset! probed [])
      (is (= 43.0 (cost 13.0)))
      (is (= (subvec cases 0 2) @probed))
      (reset! probed [])
      (is (= 47.0 (cost 100.0)))
      (is (= cases @probed)))))

(deftest fanout-count-checks-the-deadline-between-probes
  (let [probed (atom [])
        source (reify db/ISearch
                 (-count [_ clause]
                   (swap! probed conj clause)
                   ;; The first index read consumes the remaining time.
                   (set! timeout/*deadline* 0)
                   1))
        cases  [[nil :a :v] [nil :a :w]]]
    (binding [timeout/*deadline* Long/MAX_VALUE]
      (is (= :query/timeout
             (try
               (#'pattern/bounded-side-cost source cases 2 ##Inf)
               (catch clojure.lang.ExceptionInfo ex (:type (ex-data ex)))))))
    (is (= (subvec cases 0 1) @probed))))

(deftest point-projection-accounts-for-every-pattern
  (let [query {:find '[[?b ?a]] :in '[$ ?id]
               :where '[[?e :a ?a] [?e :id ?id] [?e :b ?b]]}
        shape {:find-type :tuple :entity '?e :input '?id :identity :id
               :projections '[{:value ?b :attr :b} {:value ?a :attr :a}]}]
    (doseq [[form expected] [[query shape]
                             [(assoc query :find '[[?a ?a]]) nil]
                             [(assoc query :find '[[?a ?id]]) nil]
                             [(assoc-in query [:where 2 0] '?other) nil]
                             [(assoc-in query [:where 1 0] '?id) nil]]]
      (let [raw      (parser/parse-query form)
            prepared (point/prepare-query raw)]
        (is (= expected (point/point-lookup-projection-shape raw)
                        (point/point-lookup-projection-shape prepared)))
        (is (= raw prepared))))))

(def ^:private stock-query
  '[:find (count-distinct ?item) .
    :in $ ?warehouse [?order ...] ?threshold
    :where [?line :line/order ?order] [?line :line/stock ?supply]
    [?supply :stock/item ?item] [?stock :stock/item ?item]
    [?stock :stock/warehouse ?warehouse] [?stock :stock/quantity ?quantity]
    [(< ?quantity ?threshold)]])

(deftest bound-reference-chain
  (with-open [conn (d/create-conn
                    nil {:order/id {:db/unique :db.unique/identity}
                         :line/order {:db/valueType :db.type/ref}
                         :line/stock {:db/valueType :db.type/ref}
                         :stock/item {:db/valueType :db.type/ref}
                         :stock/warehouse {:db/valueType :db.type/ref}
                         :stock/quantity {:db/valueType :db.type/long}}
                    {:background-sampling? false})]
    (d/transact! conn [{:db/id 1 :order/id "first"}
                      {:db/id 2 :order/id "second"}
                      {:db/id 10 :stock/item 100 :stock/warehouse 200
                       :stock/quantity 5}
                      {:db/id 11 :stock/item 100 :stock/warehouse 201
                       :stock/quantity 50}
                      {:db/id 12 :stock/item 101 :stock/warehouse 200
                       :stock/quantity 50}
                      {:db/id 13 :stock/item 101 :stock/warehouse 201
                       :stock/quantity 5}
                      {:db/id 20 :line/order 1 :line/stock 11}
                      {:db/id 21 :line/order 1 :line/stock 11}
                      {:db/id 22 :line/order 2 :line/stock 13}
                      {:db/id 23 :line/order 2}])
    (binding [query/*cache?* false]
      (testing "remote supply uses home quantity; repeated lines count once"
        (is (= 1 (d/q stock-query @conn 200 [1 1 2 999] 10)))
        (is (nil? (d/q stock-query @conn 200 [2] 10)))
        (is (nil? (d/q stock-query @conn 200 [] 10)))
        (let [plan   (d/explain {:run? true} stock-query @conn 200 [1 2] 10)
              stages (:input-bound-eav-groups plan)]
          (is (= 1 (:result plan)))
          (is (= 2 (count (filter #(= :bound-ave (:strategy %)) stages))))
          (is (= 3 (count (filter #(= :grouped-bound-eav (:strategy %))
                                  stages))))))
      (testing "lookup references keep their input representation"
        (is (= 1 (d/q stock-query @conn 200 [[:order/id "first"]] 10))))
      (testing "pending data follows the merged database view"
        (let [pending (d/db-with @conn [[:db/add 12 :stock/quantity 4]])]
          (is (= 2 (d/q stock-query pending 200 [1 2] 10))))))))

(deftest bound-scans-retain-correlations-and-many-values
  (with-open [conn (d/create-conn
                    nil {:edge/to {:db/valueType :db.type/ref
                                   :db/cardinality :db.cardinality/many}
                         :node/tag {:db/valueType :db.type/keyword
                                    :db/cardinality :db.cardinality/many}}
                    {:background-sampling? false})]
    (d/transact! conn [{:db/id 1 :edge/to [10 11]}
                      {:db/id 2 :edge/to 10}
                      {:db/id 10 :node/tag [:a :b]}
                      {:db/id 11 :node/tag :c}])
    (is (= #{[:x 10 1 :a] [:x 10 1 :b] [:x 10 2 :a] [:x 10 2 :b]
             [:y 11 1 :c]}
           (d/q '[:find ?label ?target ?source ?tag
                  :in $ [[?label ?target]]
                  :where [?source :edge/to ?target] [?target :node/tag ?tag]]
                @conn [[:x 10] [:y 11] [:z 999]])))
    (is (= #{[1 10 :a] [1 10 :b] [1 11 :c] [2 10 :a] [2 10 :b]}
           (d/q '[:find ?source ?target ?tag
                  :in $ [?source ...]
                  :where [?source :edge/to ?target] [?target :node/tag ?tag]]
                @conn [1 2])))
    (testing "fan-out cannot inherit uniqueness of the input key"
      (is (= 3 (d/q '[:find (count ?target) . :with ?source
                      :in $ [?target ...] :where [?source :edge/to ?target]]
                    @conn [10 11])))
      (is (= 5 (d/q '[:find (count ?tag) . :with ?source ?target
                      :in $ [?source ...]
                      :where [?source :edge/to ?target]
                      [?target :node/tag ?tag]]
                    @conn [1 2]))))
    (testing "reverse ref probes retain representation-sensitive key equality"
      (is (= #{} (d/q '[:find ?source ?target :in $ [?target ...]
                         :where [?source :edge/to ?target]]
                       @conn [10N]))))))

(deftest selective-range-precedes-bound-posting-expansion
  (with-open [conn (d/create-conn
                    nil {:event/group {:db/valueType :db.type/ref}
                         :event/time  {:db/valueType :db.type/long}}
                    {:background-sampling? false})]
    (d/transact!
      conn
      (into [{:db/id 10 :event/group 1 :event/time 20}
             {:db/id 11 :event/group 2 :event/time 21}
             {:db/id 12 :event/group 1 :event/time 22}
             {:db/id 13 :event/group 3 :event/time 21}]
            (for [id (range 100 200)]
              {:db/id id :event/group 1 :event/time id})))
    (let [query '[:find ?label ?event
                  :in $ [[?label ?group]] ?start ?end
                  :where
                  [?event :event/group ?group]
                  [?event :event/time ?time]
                  [(<= ?start ?time)]
                  [(< ?time ?end)]]
          input [[:a 1] [:b 2] [:c 1]]
          plan  (d/explain {:run? true} query @conn input 20 22)]
      (is (= #{[:a 10] [:b 11] [:c 10]} (:result plan)))
      (is (empty? (:input-bound-eav-groups plan)))
      (is (some #(str/includes? % " by range ")
                (get-in plan [:plan '$ 0 0 :steps])))
      (let [plan (d/explain {:run? true} query @conn input 20 200)]
        (is (= :bound-ave (get-in plan [:input-bound-eav-groups 0
                                       :strategy])))))))

(deftest correlated-bound-postings-use-the-cheaper-key
  (with-open [conn (d/create-conn nil {:stock/item {:db/valueType :db.type/ref}
                                     :stock/warehouse
                                         {:db/valueType :db.type/ref}
                                     :stock/period
                                         {:db/valueType :db.type/long}}
                                  {:background-sampling? false})]
    (d/transact! conn
      (into [{:db/id 1 :stock/item 100 :stock/warehouse 200 :stock/period -1}
             {:db/id 2 :stock/item 100 :stock/warehouse 200 :stock/period -1}
             {:db/id 3 :stock/item 101 :stock/warehouse 200 :stock/period -1}
             {:db/id 4 :stock/item 100 :stock/warehouse 200 :stock/period -2}]
            (for [i (range 400)]
              {:db/id (+ 1000 i) :stock/item 100 :stock/warehouse (+ 300 i)
               :stock/period -2})))
    (let [query    '[:find ?label ?stock
                     :in $ [[?item ?warehouse ?period ?label]]
                     :where [?stock :stock/item ?item]
                     [?stock :stock/warehouse ?warehouse]
                     [?stock :stock/period ?period]]
          inputs   (mapv #(vector 100 200 -1 %) (range 256))
          expected (set (for [label (range 256) stock [1 2]] [label stock]))]
      (is (= expected (d/q query @conn inputs)))
      (let [explain (d/explain {:run? true} query @conn inputs)
            stage   (first (:input-bound-eav-groups explain))]
        (is (= expected (:result explain)))
        (is (= {:strategy :bound-posting-hash :bound '?period
                :distinct-keys 1 :postings 3 :input-tuples 256
                :output-tuples 512}
               (select-keys stage [:strategy :bound :distinct-keys :postings
                                   :input-tuples :output-tuples]))))
      (testing "small expansions retain the ordinary bound scan"
        (let [explain (d/explain {:run? true} query @conn (subvec inputs 0 1))]
          (is (= #{[0 1] [0 2]} (:result explain)))
          (is (= :bound-ave (get-in explain [:input-bound-eav-groups 0
                                             :strategy])))))
      (testing "the chosen key may have no postings"
        (let [missing (mapv #(assoc % 2 -3) inputs)
              explain (d/explain {:run? true} query @conn missing)]
          (is (empty? (:result explain)))
          (is (= 0 (get-in explain [:input-bound-eav-groups 0 :postings])))))
      (testing "pending writes retain their merged view"
        (let [pending (d/db-with @conn [[:db/add 3 :stock/item 100]])]
          (is (= (into expected (map #(vector % 3)) (range 256))
                 (d/q query pending inputs))))))))

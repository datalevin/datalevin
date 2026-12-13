(ns datalevin.query.factored-count-test
  (:require
   [clojure.test :refer [deftest is testing use-fixtures]]
   [datalevin.core :as d]
   [datalevin.query :as q]
   [datalevin.query.cache :as cache]
   [datalevin.query.execute :as execute]
   [datalevin.query.execute.factored-count :as factored]
   [datalevin.test.core :refer [db-fixture]]
   [datalevin.timeout :as timeout])
  (:import
   [java.util Random]))

(use-fixtures :each db-fixture)

(def ^:private many
  {:db/cardinality :db.cardinality/many :db/valueType :db.type/long})

(def ^:private grouped
  '[:find ?e (count ?a) :with ?b :where [?e :a ?a] [?e :b ?b]])

(def ^:private total
  '[:find (count ?e) . :with ?a ?b :where [?e :a ?a] [?e :b ?b]])

(defn- ordinary [form db]
  (binding [q/*cache?*          false
            factored/*enabled?* false]
    (d/q form db)))

(defn- operator [db form]
  (get-in (d/explain {:run? true} form db) [:executed-plan-alternative :kind]))

(deftest complete-identity
  (with-open [conn (d/create-conn nil {:a many :b many})]
    (d/transact! conn [{:db/id 1 :a [2 2 3] :b [1 2 3]}
                       {:db/id 2 :a [2 3] :b [1 2 3]}
                       {:db/id 3 :a [2]}
                       {:db/id 4 :b [4]}
                       [:db/add 2 :b 3]])
    (let [db    @conn
          pairs '[:find (count ?a) . :with ?b :where [?e :a ?a] [?e :b ?b]]
          self  '[:find ?e (count ?a) :with ?b :where [?e :a ?a] [?e :a ?b]]
          order '[:find (count ?b) ?e :with ?a
                  :where [?e :b ?b] [?e :a ?a]
                  :having [(> (count ?b) 5)] :order-by [?e :desc] :limit 1]]
      (is (= 12 (ordinary total db) (d/q total db)))
      (is (= #{[1 6] [2 6]} (set (ordinary grouped db)) (set (d/q grouped db))))
      (is (= [[6 2]] (ordinary order db) (d/q order db)))
      (is (= #{[1 4] [2 4] [3 1]} (set (ordinary self db)) (set (d/q self db))))
      (doseq [form [total grouped order self]]
        (is (= :factored-count (operator db form))))
      (testing "dropping the entity merges identical pairs"
        (is (= 6 (ordinary pairs db) (d/q pairs db)))
        (is (not= :factored-count (operator db pairs))))
      (testing "two proofs of the same fact still contribute once"
        (let [form '[:find (count ?a) . :with ?e ?b
                     :where [?e :a ?a]
                     (or [?e :b ?b] [?e :b ?b])]]
          (is (= 12 (ordinary form db) (d/q form db)))
          (is (not= :factored-count (operator db form)))))
      (testing "filters, shared variables and other aggregates"
        (doseq [form [(into grouped '[[(< ?a ?b)]])
                      '[:find ?e (count ?a) :where [?e :a ?a] [?e :b ?a]]
                      '[:find ?e (count ?a) :where [?e :a ?a] [?e :b ?b]]
                      '[:find ?e (sum ?a) :with ?b :where [?e :a ?a] [?e :b ?b]]
                      '[:find ?e (count-distinct ?a) :with ?b
                        :where [?e :a ?a] [?e :b ?b]]]]
          (is (not= :factored-count (operator db form)))
          (is (= (set (ordinary form db)) (set (d/q form db)))))))))

(deftest selective-branch
  (with-open [conn (d/create-conn nil {:a many :b many})]
    (d/transact! conn [{:db/id 1 :a [1] :b [1 2]}
                       {:db/id 2 :b (vec (range 100))}])
    (is (not= :factored-count (operator @conn total)))
    (is (= 2 (ordinary total @conn) (d/q total @conn)))))

(deftest wide-branches
  (with-open [conn (d/create-conn nil {:a many :b many})]
    (let [values (vec (range 1024))
          form   '[:find (count ?a) . :with ?e ?b
                   :where [?e :a ?a] [?e :b ?b]]]
      (d/transact! conn [{:db/id 1 :a values :b values}])
      (let [plan (d/explain {:run? true} form @conn)]
        (is (= :factored-count (get-in plan [:fused-aggregation :operator])))
        (is (= 1048576 (:result plan)))))))

(deftest compare-on-sparse-groups
  (doseq [seed [42 396 2027]]
    (with-open [conn (d/create-conn nil {:a many :b many})]
      (let [rng  (Random. seed)
            draw #(vec (repeatedly (.nextInt rng 12) (fn [] (.nextInt rng 7))))
            data (for [i (range 1 129)] {:db/id i :a (draw) :b (draw)})]
        (d/transact! conn data)
        (let [rows (set (for [{:keys [db/id a b]} data
                              :when (and (seq a)
                                         (seq b))]
                          [id (* (count (set a)) (count (set b)))]))]
          (is (= :factored-count (operator @conn grouped)))
          (is (= rows (set (ordinary grouped @conn)) (set (d/q grouped @conn))))
          (is (= (reduce + (map second rows)) (d/q total @conn))))))))

(deftest empty-and-giant-values
  (with-open [conn (d/create-conn nil {:a many
                                       :b (assoc many :db/valueType
                                                 :db.type/string)})]
    (let [prefix (apply str (repeat 1024 "x"))
          values [prefix (str prefix "y")]]
      (d/transact! conn [{:db/id 1 :a [1 2]} {:db/id 2 :b values}])
      (is (= :factored-count (operator @conn total)))
      (is (nil? (d/q total @conn)))
      (is (empty? (d/q grouped @conn)))
      (d/transact! conn [{:db/id 1 :b values}])
      (is (= 4 (ordinary total @conn) (d/q total @conn))))))

(deftest schema-and-deadline
  (with-open [conn (d/create-conn nil {:a many :b many})]
    (d/transact! conn [{:db/id 1 :a [1 2] :b [3]}])
    (let [context (execute/plan-context* (cache/parsed-q total) [@conn])
          plan    (::factored/plan context)]
      (when (is (some? plan))
        (let [stale (update plan :schema-revision inc)]
          (is (nil? (factored/execute context stale))))
        (is (thrown-with-msg?
              clojure.lang.ExceptionInfo #"too long"
              (binding [timeout/*deadline* 0]
                (factored/execute context plan))))
        (is (= 2 (d/q total @conn)))))
    (d/with-transaction [tx conn]
      (d/transact! tx [[:db/add 1 :b 4]])
      (is (not= :factored-count (operator @tx total)))
      (is (= 4 (d/q total @tx)))
      (d/abort-transact tx))
    (is (= 2 (d/q total @conn))))
  (doseq [b [{:db/valueType :db.type/long}
             (assoc many :db/valueType :db.type/double)]]
    (with-open [conn (d/create-conn nil {:a many :b b})]
      (d/transact! conn [{:db/id 1 :a [1 2]
                          :b (if (:db/cardinality b) [3.0] 3)}])
      (is (not= :factored-count (operator @conn total))))))

(defn- check-filter [db form expected]
  (is (= expected (set (ordinary form db))))
  (doseq [access [:probe :scan nil]]
    (binding [factored/*filter-access* access]
      (let [plan (d/explain {:run? true} form db)
            info (:fused-aggregation plan)]
        (is (= :factored-count (:operator info)))
        (when access (is (= access (:access info))))
        (is (= expected (set (:result plan))))))))

(deftest filtered-count
  (with-open [conn (d/create-conn nil {:a many :b many :tag many})]
    (d/transact! conn [{:db/id 1 :a [1 2] :b [3 4] :tag [1 1 2]}
                       {:db/id 2 :a [1 2] :b [3 4] :tag [2]}
                       {:db/id 3 :a [1] :tag [1 2]}
                       {:db/id 4 :b [2] :tag [1 2]}
                       {:db/id 5 :a [1 2] :b [3 4] :tag [1]}])
    (let [db   @conn
          form (conj grouped '[?e :tag 1])]
      (check-filter db form #{[1 4] [5 4]})
      (check-filter db '[:find (count ?b) ?e :with ?a
                         :where [?e :tag 2] [?e :b ?b] [?e :a ?a]]
                    #{[4 1] [4 2]})
      (check-filter db '[:find ?e (count ?a) :with ?b
                         :where [?e :a ?a] [?e :tag 1] [?e :a ?b]]
                    #{[1 4] [3 1] [5 4]})
      (doseq [access [:probe :scan]]
        (binding [factored/*filter-access* access
                  q/*cache?*               false]
          (is (= 8 (d/q (conj total '[?e :tag 1]) db)))
          (is (nil? (d/q (conj total '[?e :tag 99]) db)))))
      (testing "no cross-entity filter or lost identity"
        (doseq [query [(conj grouped '[?other :tag 1])
                       (conj grouped '[?e :a 1])
                       (conj form '[?e :tag 2])
                       '[:find (count ?a) :with ?b :where
                         [?e :a ?a] [?e :b ?b] [?e :tag 1]]]]
          (is (not= :factored-count (operator db query)))
          (is (= (set (ordinary query db)) (set (d/q query db)))))))))

(deftest filtered-values
  (with-open [conn (d/create-conn nil {:a many :b many
                                       :active {:db/valueType :db.type/boolean}
                                       :name {:db/valueType :db.type/string}})]
    (let [prefix (apply str (repeat 1024 "x"))]
      (d/transact! conn [{:db/id 1 :a [1 2] :b [3] :name prefix :active false}
                         {:db/id 2 :a [1] :b [4] :name (str prefix "y")
                          :active true}])
      (check-filter @conn (conj grouped '[?e :active false]) #{[1 2]})
      (check-filter @conn (conj grouped ['?e :name prefix]) #{[1 2]}))))

(deftest choose-access-from-selected-entities
  (with-open [conn (d/create-conn nil {:a many :b many :tag many})]
    (d/transact! conn (for [i (range 1 257)]
                        {:db/id i :a [1] :b [2] :tag (if (< i 5) [1 2] [2])}))
    (doseq [[tag n access] [[1 4 :probe] [2 256 :scan]]]
      (let [form (conj total ['?e :tag tag])
            plan (d/explain {:run? true} form @conn)
            info (:fused-aggregation plan)]
        (is (= n (:selected info) (:result plan) (ordinary form @conn)))
        (is (= access (:access info)))
        (is (= 512 (:scan-work info)))))
    (let [form    (conj total '[?e :tag 1])
          context (execute/plan-context* (cache/parsed-q form) [@conn])
          choice  (::factored/plan context)]
      (when (is (some? choice))
        (is (thrown-with-msg?
              clojure.lang.ExceptionInfo #"too long"
              (binding [timeout/*deadline* 0]
                (factored/execute context choice))))
        (is (= 4 (d/q form @conn)))))))

(deftest range-membership
  (with-open [conn (d/create-conn nil {:a many :b many :k many})]
    (d/transact! conn [{:db/id 1 :a [1 2] :b [3 4] :k [-3 0 1 2 3]}
                       {:db/id 2 :a [1 2] :b [3 4] :k [0]}
                       {:db/id 3 :a [1] :b [3 4] :k [2]}
                       {:db/id 4 :a [1] :k [1]}
                       {:db/id 5 :b [3] :k [1]}
                       {:db/id 6 :a [1] :b [3]}])
    (let [db    @conn
          base  (conj grouped '[?e :k ?k])
          form  (into base '[[(<= 0 ?k)] [(< ?k 2)]])
          info  (:fused-aggregation (d/explain {:run? true} form db))]
      (check-filter db form #{[1 4] [2 4]})
      (is (= [[:closed 0] [:open 2]] (:filter-range info)))
      (is (= 5 (:filter-size info)))
      (is (= 4 (:selected info)))
      (is (= 2 (:entities info)))
      (is (= 8 (:input-tuples info)))
      (check-filter db (conj base '[(< 0 ?k 2)]) #{[1 4]})
      (check-filter db (conj base '[(>= 2 ?k 0)]) #{[1 4] [2 4] [3 2]})
      (check-filter db (conj base '[(> ?k 1)]) #{[1 4] [3 2]})
      (check-filter db (conj base '[(> 0 ?k)]) #{[1 4]})
      (check-filter db (conj base '[(<= 2 ?k 2)]) #{[1 4] [3 2]})
      (check-filter db (conj base '[(< 1 ?k 2)]) #{})
      (check-filter db '[:find ?e (count ?b) :with ?a
                         :where [?e :k ?k] [(>= ?k 2)]
                         [?e :b ?b] [?e :a ?a]]
                    #{[1 4] [3 2]})
      (testing "retained filter values and residual predicates"
        (doseq [query ['[:find ?e (count ?a) :with ?b ?k
                        :where [?e :a ?a] [?e :b ?b] [?e :k ?k] [(< ?k 2)]]
                       (conj base '[(< ?a ?k)])
                       (conj base '[(> ?k 0)] '[(odd? ?k)])
                       (conj base '[(> ?k 0)] '[(< ?a 2)])
                       (conj base '[(< ?k 0)] '[(> ?k 2)])]]
          (is (not= :factored-count (operator db query)))
          (is (= (set (ordinary query db)) (set (d/q query db)))))))))

(deftest instant-range
  (with-open [conn (d/create-conn nil {:a many :b many
                                       :k {:db/valueType :db.type/instant}})]
    (d/transact! conn [{:db/id 1 :a [1 2] :b [3] :k #inst "1969-01-01"}
                       {:db/id 2 :a [1] :b [3] :k #inst "1970-01-01"}
                       {:db/id 3 :a [1] :b [3] :k #inst "1971-01-01"}])
    (let [form '[:find (count ?e) . :with ?a ?b
                 :where [?e :a ?a] [?e :k ?k] [?e :b ?b]
                 [(<= #inst "1969-01-01" ?k)] [(< ?k #inst "1971-01-01")]]]
      (is (= :factored-count (operator @conn form)))
      (is (= 3 (ordinary form @conn) (d/q form @conn))))))

(deftest sparse-range-oracle
  (doseq [seed [42 396 2027]]
    (with-open [conn (d/create-conn nil {:a many :b many :k many})]
      (let [rng  (Random. seed)
            item #(long (- (.nextInt rng 13) 6))
            draw #(vec (repeatedly (.nextInt rng 9) item))
            data (vec (for [i (range 1 129)]
                        {:db/id i :a (draw) :b (draw) :k (draw)}))]
        (d/transact! conn data)
        (doseq [[lo hi] [[-5 -3] [-2 4] [-6 7]]]
          (let [form (into grouped [['?e :k '?k] [(list '<= lo '?k)]
                                    [(list '< '?k hi)]])
                rows (set (for [{:keys [db/id a b k]} data
                                :when (and (seq a)
                                           (seq b)
                                           (some #(and (<= lo %)
                                                       (< % hi)) k))]
                            [id (* (count (set a)) (count (set b)))]))]
            (check-filter @conn form rows)))))))

(deftest unsupported-range-domain
  (with-open [conn (d/create-conn nil {:a many :b many
                                       :k {:db/valueType :db.type/double}})]
    (d/transact! conn [{:db/id 1 :a [1 2] :b [3] :k 0.5}])
    (let [form (into total '[[?e :k ?k] [(< ?k 1.0)]])]
      (is (not= :factored-count (operator @conn form)))
      (is (= 2 (ordinary form @conn) (d/q form @conn))))))

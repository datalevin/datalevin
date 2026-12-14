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
      (testing "filters, shared variables and incomplete identity"
        (doseq [form [(into grouped '[[(< ?a ?b)]])
                      '[:find ?e (count ?a) :where [?e :a ?a] [?e :b ?a]]
                      '[:find ?e (count ?a) :where [?e :a ?a] [?e :b ?b]]]]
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
                sums (assoc form 2 '(sum ?a))
                rows (fn [aggregate]
                       (set (for [{:keys [db/id a b k]} data
                                  :when (and (seq a)
                                             (seq b)
                                             (some #(and (<= lo %)
                                                         (< % hi)) k))]
                              [id (* (aggregate (set a)) (count (set b)))])))]
            (check-filter @conn form (rows count))
            (is (= :factored-sum (operator @conn sums)))
            (is (= (rows #(reduce + %)) (set (d/q sums @conn))))))))))

(deftest unsupported-range-domain
  (with-open [conn (d/create-conn nil {:a many :b many
                                       :k {:db/valueType :db.type/double}})]
    (d/transact! conn [{:db/id 1 :a [1 2] :b [3] :k 0.5}])
    (let [form (into total '[[?e :k ?k] [(< ?k 1.0)]])]
      (is (not= :factored-count (operator @conn form)))
      (is (= 2 (ordinary form @conn) (d/q form @conn))))))

(def ^:private grouped-sum
  '[:find ?e (sum ?a) :with ?b :where [?e :a ?a] [?e :b ?b]])

(def ^:private global-sum
  '[:find (sum ?a) . :with ?e ?b :where [?e :a ?a] [?e :b ?b]])

(deftest parameterized-ranges
  (with-open [conn (d/create-conn nil {:a many :b many :k many})]
    (d/transact! conn (for [i (range 1 257)]
                        {:db/id i :a [(- i)] :b [1 2] :k [i (inc i)]}))
    (let [counts '[:find (count ?e) . :with ?a ?b :in $ ?lo ?hi
                   :where [?e :a ?a] [?e :k ?k] [?e :b ?b]
                   [(<= ?lo ?k)] [(< ?k ?hi)]]
          sums   '[:find (sum ?a) . :with ?e ?b :in $ ?lo ?hi
                   :where [?e :k ?k] [(<= ?lo ?k ?hi)] [?e :a ?a] [?e :b ?b]]
          db     @conn]
      (doseq [[form op] [[counts :factored-count] [sums :factored-sum]]]
        (let [run (d/prepare-q db form)]
          (doseq [[lo hi] [[2 4] [1 258] [300 310] [3 9] [2 4]]]
            (let [plan (d/explain {:run? true} form db lo hi)
                  info (:fused-aggregation plan)
                  want (binding [q/*cache?*          false
                                 factored/*enabled?* false]
                         (d/q form db lo hi))]
              (is (= want (run [lo hi]) (:result plan)))
              (if (= lo 300)
                ;; The planner can prove an empty result before execution.
                (is (nil? (:result plan)))
                (let [end (if (= form sums) :closed :open)]
                  (is (= op (:operator info)))
                  (is (= [[:closed lo] [end hi]] (:filter-range info)))
                  (is (= (if (= hi 258) :scan :probe) (:access info))))))))))))

(deftest sum-multiplicity
  (with-open [conn (d/create-conn nil {:a many :b many :k many})]
    (d/transact! conn [{:db/id 1 :a [-2 1 1] :b [3 4] :k [0 1]}
                       {:db/id 2 :a [-2 1] :b [3 4] :k [1 2]}
                       {:db/id 3 :a [-1 1] :b [3] :k [2 3]}
                       {:db/id 4 :a [5] :b [1 2 3] :k [1]}
                       {:db/id 5 :a [1] :k [1]}
                       {:db/id 6 :b [3] :k [1]}])
    (let [db @conn]
      (doseq [[form rows] [[grouped-sum #{[1 -2] [2 -2] [3 0] [4 15]}]
                           ['[:find (sum ?b) ?e :with ?a
                              :where [?e :b ?b] [?e :a ?a]]
                            #{[14 1] [14 2] [6 3] [6 4]}]
                           ['[:find ?e (sum ?a) :with ?b
                              :where [?e :a ?a] [?e :a ?b]]
                            #{[1 -2] [2 -2] [3 0] [4 5] [5 1]}]]]
        (is (= :factored-sum (operator db form)))
        (is (= rows (set (ordinary form db)) (set (d/q form db))))
        (let [query (into form '[[?e :k ?k] [(<= 0 ?k 2)]])]
          (doseq [access [:probe :scan]]
            (binding [factored/*filter-access* access]
              (let [plan (d/explain {:run? true} query db)]
                (is (= access (get-in plan [:fused-aggregation :access])))
                (is (= rows (set (:result plan))
                       (set (ordinary query db)))))))))
      (is (= 11 (d/q global-sum db) (ordinary global-sum db)))
      (is (= 0 (d/q (conj global-sum '[?e :k 3]) db)))
      (is (nil? (d/q (conj global-sum '[?e :k 9]) db)))
      (let [form '[:find (sum ?e) . :with ?a ?b :where [?e :a ?a] [?e :b ?b]]]
        (is (= :factored-sum (operator db form)))
        (is (= 30 (ordinary form db) (d/q form db))))
      (testing "a discarded entity merges pairs across people"
        (let [form '[:find (sum ?a) . :with ?b :where [?e :a ?a] [?e :b ?b]]]
          (is (not= :factored-sum (operator db form)))
          (is (= (ordinary form db) (d/q form db))))))))

(deftest sum-numeric-contract
  (with-open [conn (d/create-conn nil {:a many :b many})]
    (d/transact! conn [{:db/id 1 :a [9007199254740992 1] :b [0]}
                       {:db/id 2 :a [Long/MIN_VALUE] :b [1]}
                       {:db/id 3 :a [Long/MAX_VALUE 1]}])
    (let [rows (d/q grouped-sum @conn)]
      (is (= :factored-sum (operator @conn grouped-sum)))
      (is (every? #(instance? Long (second %)) rows))
      (is (= #{[1 9007199254740993] [2 Long/MIN_VALUE]} (set rows)))))
  (testing "a change of order may overflow even with a representable sum"
    (with-open [conn (d/create-conn nil {:a many :b many})]
      (d/transact! conn [{:db/id 1 :a [Long/MAX_VALUE 1 -1] :b [1]}])
      (let [ctx  (execute/plan-context* (cache/parsed-q global-sum) [@conn])
            plan (::factored/plan ctx)]
        (when (is (some? plan))
          (is (= {:fallback :sum-overflow-risk}
                 (factored/execute ctx plan))))
        (let [run (fn [enabled?]
                    (binding [q/*cache?*          false
                              factored/*enabled?* enabled?]
                      (try (d/q global-sum @conn)
                           (catch ArithmeticException _ :overflow))))]
          (is (= (run true) (run false)))))))
  (testing "checked multiplication and addition across entities"
    (doseq [data [[{:db/id 1 :a [Long/MAX_VALUE] :b [1 2]}]
                  [{:db/id 1 :a [Long/MIN_VALUE] :b [1]}
                   {:db/id 2 :a [-1] :b [1]}]]]
      (with-open [conn (d/create-conn nil {:a many :b many})]
        (d/transact! conn data)
        (is (thrown? ArithmeticException (ordinary global-sum @conn)))
        (is (thrown? ArithmeticException (d/q global-sum @conn))))))
  (with-open [conn (d/create-conn nil {:a (assoc many :db/valueType
                                                  :db.type/double)
                                       :b many})]
    (d/transact! conn [{:db/id 1 :a [0.1 0.2] :b [1 2]}])
    (is (not= :factored-sum (operator @conn global-sum)))
    (is (= (ordinary global-sum @conn) (d/q global-sum @conn)))))

(deftest prepared-instant-and-reference-sums
  (with-open [conn (d/create-conn nil {:a (assoc many :db/valueType
                                                  :db.type/ref)
                                       :b many
                                       :k {:db/valueType :db.type/instant}})]
    (d/transact! conn [{:db/id 1 :a [2 3] :b [1 2] :k #inst "2000"}
                       {:db/id 2 :a [3] :b [1] :k #inst "2001"}
                       {:db/id 3 :a [1 2] :b [2] :k #inst "2002"}])
    (let [query '[:find (sum ?a) . :with ?e ?b :in $ ?lo ?hi
                  :where [?e :a ?a] [?e :b ?b] [?e :k ?day]
                  [(<= ?lo ?day)] [(< ?day ?hi)]]
          db    @conn
          run   (d/prepare-q db query)]
      (doseq [[lo hi expected] [[#inst "2000" #inst "2002" 13]
                                [#inst "2001" #inst "2003" 6]
                                [#inst "2000" #inst "2001" 10]]]
        (let [plan (d/explain {:run? true} query db lo hi)]
          (is (= :factored-sum (get-in plan [:fused-aggregation :operator])))
          (is (= expected (run [lo hi]) (:result plan))))))))

(def ^:private product
  '[:find (count ?e) . :with ?a ?b ?c
    :where [?e :a ?a] [?e :b ?b] [?e :c ?c]])

(def ^:private statistics
  '[:find ?e (count ?a) (sum ?a) (avg ?b) (min ?a) (max ?b)
          (count-distinct ?c)
    :where [?e :a ?a] [?e :b ?b] [?e :c ?c]])

(defn- check-product [db form op]
  (let [want (ordinary form db)
        plan (d/explain {:run? true} form db)
        norm (if (and (seq? want)
                      (not-any? #{:order-by} form))
               set identity)]
    (is (= op (get-in plan [:fused-aggregation :operator])) (pr-str form))
    (is (= (norm want) (norm (:result plan))) (pr-str form))))

(deftest independent-branches
  (with-open [conn (d/create-conn nil {:a many :b many :c many :d many})]
    (d/transact! conn [{:db/id 1 :a [-3 1] :b [1 3 4] :c [5 6] :d [7]}
                       {:db/id 2 :a [0 1] :b [-5] :c [6] :d [7 8 9]}
                       {:db/id 3 :a [1] :b [4] :d [7]}
                       {:db/id 4 :b [1] :c [5]}
                       {:db/id 5 :a [0] :c [5]}])
    (let [db     @conn
          global '[:find [(avg ?a) (avg ?e) (sum ?b) (sum ?e)
                          (min ?a) (max ?c) (count-distinct ?e) (count ?a)]
                   :where [?e :a ?a] [?e :b ?b] [?e :c ?c]]
          fourth '[:find (sum ?a) . :with ?e ?b ?c ?d
                   :where [?e :a ?a] [?e :b ?b] [?e :c ?c] [?e :d ?d]]]
      (is (= 14 (d/q product db)))
      (is (= -9 (d/q fourth db)))
      (is (= #{[1 12 -12 (double 8/3) -3 4 2] [2 2 1 -5.0 0 -5 1]}
             (set (d/q statistics db))))
      (is (= [(double -11/14) (double 8/7) 22 16 -3 6 2 14]
             (d/q global db)))
      (doseq [[form op] [[product :factored-count]
                         [fourth :factored-sum]
                         [global :factored-aggregate]
                         [statistics :factored-aggregate]
                         [(assoc product 1 '(avg ?e)) :factored-avg]
                         [(assoc grouped 2 '(avg ?a)) :factored-avg]
                         [(assoc grouped 2 '(count-distinct ?a))
                          :factored-count-distinct]
                         [(assoc grouped 2 '(max ?a)) :factored-max]
                         [(assoc grouped 2 '(min ?a)) :factored-min]]]
        (check-product db form op))
      (let [form (into statistics '[:having [(> (count ?a) 2)]
                                    :order-by [?e :desc] :limit 1])]
        (check-product db form :factored-aggregate)
        (is (= [1] (mapv first (d/q form db)))))
      (testing "independent variables can read the same attribute"
        (let [form '[:find (sum ?x) ?e (count-distinct ?z) :with ?y ?w
                     :where [?e :a ?x] [?e :a ?y] [?e :b ?z] [?e :a ?w]]]
          (check-product db form :factored-aggregate)
          (is (= #{[-24 1 3] [4 2 1] [1 3 1]} (set (d/q form db))))))

      (testing "incomplete identity, correlated branches and global distinct"
        (doseq [form ['[:find (count ?a) . :with ?e ?b
                        :where [?e :a ?a] [?e :b ?b] [?e :c ?c]]
                      '[:find (count ?e) . :with ?a ?b
                        :where [?e :a ?a] [?e :b ?b] [?e :c ?a]]
                      '[:find (count-distinct ?c) . :with ?e ?a ?b
                        :where [?e :a ?a] [?e :b ?b] [?e :c ?c]]
                      '[:find (min 2 ?a) . :with ?e ?b ?c
                        :where [?e :a ?a] [?e :b ?b] [?e :c ?c]]]]
          (is (not (contains? #{:factored-count :factored-min
                                :factored-count-distinct}
                              (operator db form))))
          (is (= (ordinary form db) (d/q form db))))))))

(deftest sparse-branch-statistics
  (with-open [conn (d/create-conn nil (array-map :c many :k many
                                                 :a many :b many))]
    (let [rng  (Random. 396)
          draw #(vec (repeatedly (.nextInt rng 7)
                                 (fn [] (- (.nextInt rng 11) 5))))]
      (d/transact! conn (for [e (range 1 129)]
                          {:db/id e :a (draw) :b (draw) :c (draw) :k (draw)})))
    (d/transact! conn [{:db/id 130 :k [12]} {:db/id 131 :k [12]}])
    (doseq [form [(conj statistics '[?e :k -1])
                  (into statistics '[[?e :k ?k] [(<= -2 ?k)] [(< ?k 4)]])
                  (conj statistics '[?e :k 12])
                  (conj product '[?e :k 3])]
            access [:scan :probe]]
      (binding [factored/*filter-access* access]
        (let [db   @conn
              plan (d/explain {:run? true} form db)
              norm (if (= (second form) '?e) set identity)]
          (is (= access (get-in plan [:fused-aggregation :access]))
              (pr-str form))
          (is (= (norm (ordinary form db)) (norm (:result plan)))))))))

(deftest large-product
  (with-open [conn (d/create-conn nil {:a many})]
    (d/transact! conn [{:db/id 1 :a (vec (range 100))}])
    (let [form    '[:find (count ?e) . :with ?a ?b ?c ?d ?f ?g
                    :where [?e :a ?a] [?e :a ?b] [?e :a ?c]
                           [?e :a ?d] [?e :a ?f] [?e :a ?g]]
          context (execute/plan-context* (cache/parsed-q form) [@conn])
          plan    (::factored/plan context)]
      ;; Avoid materializing a trillion rows if plan selection regresses.
      (when (is (= :factored-count (get-in plan [:summary :operator])))
        (is (= [[1000000000000]]
               (get-in (factored/execute context plan)
                       [:fused-aggregation :rows])))))))

(deftest multi-aggregate-overflow
  (with-open [conn (d/create-conn nil {:a many :b many :c many})]
    (d/transact! conn [{:db/id 1 :a [1 Long/MAX_VALUE] :b [1]}
                       {:db/id 2 :a [-1 2] :b [3] :c [4 5]}])
    (check-product @conn statistics :factored-aggregate)
    (d/transact! conn [[:db/add 1 :c 10]])
    (let [form '[:find (avg ?a) . :with ?b ?c ?e
                 :where [?e :a ?a] [?e :b ?b] [?e :c ?c]]]
      (is (thrown? ArithmeticException (ordinary form @conn)))
      (is (thrown? ArithmeticException (d/q form @conn))))
    (check-product @conn (assoc grouped 2 '(max ?a)) :factored-max)))

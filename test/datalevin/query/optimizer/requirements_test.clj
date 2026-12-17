(ns datalevin.query.optimizer.requirements-test
  (:require
   [clojure.test :refer [deftest is testing use-fixtures]]
   [datalevin.core :as d]
   [datalevin.parser :as dp]
   [datalevin.query :as q]
   [datalevin.query.cache :as cache]
   [datalevin.query.execute.factored-count :as factored]
   [datalevin.query.optimizer.requirements :as req]
   [datalevin.test.core :refer [db-fixture]])
  (:import
   [java.io Closeable]))

(use-fixtures :each db-fixture)

(def ^:private many
  {:db/valueType :db.type/long :db/cardinality :db.cardinality/many})

(defn- database []
  (d/create-conn nil {:i many :l many :k many}
                 {:wal? false :cache-limit 0}))

(defn- compare-plan [db form]
  (binding [q/*cache?*     false
            cache/*cache?* false]
    (let [ordinary (binding [factored/*enabled?* false] (d/q form db))
          plan     (d/explain {:run? true} form db)]
      (is (= ordinary (:result plan) (d/q form db)) (pr-str form))
      plan)))

(deftest source-dependencies-are-separate-from-witness-identity
  (let [parsed   (dp/parse-query '[:find ?p (avg ?i) :with ?l
                                   :where [?p :i ?i] [?p :l ?l]])
        context  '{:rels                  [{:attrs {?input 0}}]
                   :graph                 {$ {?local {}} $other {?join {}}}
                   :late-clauses          [[(odd? ?i)] [(pos? ?late)]]
                   :optimizable-not-joins [(not-join [?x] [?x :k 1])]}
        source   (req/for-source (assoc context :parsed-q parsed) '$)
        consumer (req/result parsed source)]
    (is (= '#{?p ?i ?l} (:basis source) (req/basis parsed)))
    (is (= '#{?input ?join ?i ?late ?x} (:residual source)))
    (is (= '#{?p ?i ?l ?input ?join ?late ?x} (:required source)))
    (is (= '#{?p} (:group-by consumer)))
    (is (= #{:bindings} (req/branch-needs consumer '?p '?i)))
    (is (= #{:sum :multiplicity}
           (req/branch-needs (req/result parsed) '?p '?i)))
    (is (= #{:multiplicity} (req/branch-needs consumer '?p '?l)))
    (is (= #{:existence} (req/branch-needs consumer '?p '?z)))))

(deftest counts-cannot-recover-identities
  (is (req/supplies? #{:existence} #{:multiplicity}))
  (is (not (req/supplies? #{:multiplicity} #{:existence})))
  (doseq [need [:bindings :distinct-keys :sum :min :max]]
    (is (not (req/supplies? #{need} #{:multiplicity}))))
  (let [form '[:find (count-distinct ?i) . :with ?p
               :where [?p :i ?i] [?p :l ?l]]
        reqs (req/result (dp/parse-query form))]
    (is (contains? (req/branch-needs reqs '?p '?i) :distinct-keys))))

(deftest retained-witnesses-determine-the-product
  (with-open [^Closeable conn (database)]
    (d/transact! conn [{:db/id 1 :i [1 2 3] :l [2 3 4 5]}
                       {:db/id 2 :i [1 2]}
                       {:db/id 3 :l [3 4]}])
    (let [match #{:existence}
          count #{:multiplicity}]
      (doseq [[with expected needs]
              [[[] 1 [match match]]
               ['[:with ?i] 3 [count match]]
               ['[:with ?l] 4 [match count]]
               ['[:with ?i ?l] 12 [count count]]]]
        (let [form     (into (into '[:find (count ?p) .] with)
                             '[:where [?p :i ?i] [?p :l ?l]])
              plan     (compare-plan @conn form)
              summary  (:fused-aggregation plan)
              branches (:branches summary)]
          (is (= expected (:result plan) (:input-tuples summary)))
          (is (= 1 (:entities summary)))
          (is (= needs (mapv :needs branches)))
          (is (= '[?p ?p] (mapv :per branches)))
          (is (= '[?i ?l] (mapv :var branches)))
          (is (= (set (rest with))
                 (get-in plan [:consumer-requirements :with])))
          (is (every? #(req/supplies? (:needs %) (:delivers %))
                      branches)))))))

(deftest contributions-ignore-unretained-values
  (with-open [^Closeable conn (database)]
    (d/transact! conn [{:db/id 1 :i [-3 1] :l [1 2 3] :k [3 4]}
                       {:db/id 2 :i [1] :l [3 4] :k [4]}
                       {:db/id 3 :i [8] :k [3]}])
    (let [db   @conn
          form '[:find ?p (sum ?i) (avg ?i) (count-distinct ?i)
                 (min ?i) (max ?i)
                 :where [?p :i ?i] [?p :l ?l] :order-by [?p :asc]]
          plan (compare-plan db form)]
      (is (= [[1 -2 -1.0 2 -3 1] [2 1 1.0 1 1 1]] (:result plan)))
      (is (= [#{:multiplicity :min :max :sum} #{:existence}]
             (mapv :needs (get-in plan [:fused-aggregation :branches]))))
      (testing "one attribute can provide multiple independent witnesses"
        (let [self '[:find (sum ?i) . :with ?p ?j
                     :where [?p :i ?i] [?p :i ?j] [?p :i ?z] [?p :l ?l]]
              plan (compare-plan db self)]
          (is (= -3 (:result plan)))
          (is (= 5 (get-in plan [:fused-aggregation :input-tuples])))))
      (testing "overlapping range matches contribute once on both paths"
        (doseq [access [:scan :probe]]
          (binding [factored/*filter-access* access]
            (let [form '[:find (sum ?i) . :with ?p
                         :where [?p :i ?i] [?p :l ?l]
                         [?p :k ?k] [(<= 3 ?k 4)]]
                  plan (compare-plan db form)]
              (is (= -1 (:result plan)))
              (is (= access (get-in plan [:fused-aggregation :access]))))))))))

(deftest correlated-and-cross-entity-results-need-identities
  (with-open [^Closeable conn (database)]
    (d/transact! conn [{:db/id 1 :i [1 2] :l [1 3] :k [3 4]}
                       {:db/id 2 :i [1 2] :l [1 3] :k [3]}])
    (doseq [form ['[:find (count ?i) . :with ?l
                    :where [?p :i ?i] [?p :l ?l]]
                  '[:find (count-distinct ?i) . :with ?p
                    :where [?p :i ?i] [?p :l ?l]]
                  '[:find (count ?p) . :where [?p :i ?i] [?p :l ?i]]
                  '[:find (count ?p) . :with ?i
                    :where [?p :i ?i] [?p :l ?l] [(< ?i ?l)]]
                  '[:find (count ?p) . :with ?k
                    :where [?p :i ?i] [?p :l ?l] [?p :k ?k] [(> ?k 2)]]]]
      (let [plan (compare-plan @conn form)]
        (is (nil? (get-in plan [:fused-aggregation :branches])))))))

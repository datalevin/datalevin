(ns datalevin.storage.scan-range-test
  (:require
   [clojure.test :refer [deftest is testing use-fixtures]]
   [datalevin.core :as d]
   [datalevin.db :as db]
   [datalevin.query.optimizer.plan-build.scan :as plan]
   [datalevin.storage :as storage]
   [datalevin.test.core :refer [db-fixture]]))

(use-fixtures :each db-fixture)

(def ^:private ranges
  [[[[:closed 3] [:closed 5]]]
   [[[:closed 3] [:closed 3]] [[:closed 5] [:closed 5]]]])

(defn- scan-reader [conn rows attrs]
  (let [input  (mapv object-array rows)
        reader (storage/prepare-eav-scan-v-list (d/schema conn) attrs)]
    #(mapv vec (db/-eav-scan-v-list @conn input 0 attrs reader))))

(deftest repeated-scalar-range-checks
  (with-open [conn (d/create-conn nil {:score {:db/valueType :db.type/long}})]
    (d/transact! conn [{:db/id 1 :score 2}
                       {:db/id 2 :score 5}
                       {:db/id 3 :other 1}
                       {:db/id 4 :score 7}])
    (doseq [bounds ranges
            skip?  [true false]]
      (let [calls (atom [])
            opts  (plan/merge-pred-options '?v {:range bounds})
            check (fn [v]
                    (swap! calls conj v)
                    ((:pred opts) v))
            rows  [[2 :a] [1 :b] [3 :c] [4 :d] [1 :e] [2 :f] [3 :g] [4 :h]]
            attrs [[:score (assoc opts :pred check :skip? skip?)]]
            scan  (scan-reader conn rows attrs)
            want  (fn [xs] (if skip? xs (mapv #(conj % 5) xs)))]
        (is (= (want [[2 :a] [2 :f]]) (scan)))
        (is (= [2 5 7] @calls))
        (testing "a prepared reader sees changes to rejected and missing IDs"
          (d/transact! conn [[:db/add 1 :score 5] [:db/add 3 :score 5]])
          (is (= (want [[1 :b] [1 :e] [2 :a] [2 :f] [3 :c] [3 :g]]) (scan)))
          (d/transact! conn [[:db/add 1 :score 2]
                             [:db/retract 3 :score 5]]))))))

(deftest range-reuse-exclusions
  (with-open [conn (d/create-conn nil {:score {:db/valueType :db.type/long}})]
    (d/transact! conn [{:db/id 1 :score 5} {:db/id 2 :score 2}])
    (doseq [bounds ranges]
      (let [rows [[1 2] [1 5]]
            opts (plan/merge-pred-options '?v {:range bounds})]
        (testing "a bound value can differ between tuples for one entity"
          (let [attrs [[:score (assoc opts :skip? true :fidx 1)]]]
            (is (= [[1 5]] ((scan-reader conn rows attrs))))))
        (testing "a residual predicate can reject just the first occurrence"
          (let [calls  (atom 0)
                clause {:range bounds :pred (fn [_] (= 2 (swap! calls inc)))}
                check  (plan/merge-pred-options '?v clause)
                attrs  [[:score (assoc check :skip? false)]]]
            (is (= [[1 5 5]] ((scan-reader conn rows attrs))))))
        (testing "explicitly disabled reuse checks each input"
          (let [calls (atom 0)
                check (fn [v] (swap! calls inc) ((:pred opts) v))
                attrs [[:score (assoc opts :pred check :skip? true
                                     :cache-eids? false)]]]
            (is (empty? ((scan-reader conn [[2 :a] [2 :b]] attrs))))
            (is (= 2 @calls))))))))

(ns datalevin.query.ordered-witness-test
  (:require
   [clojure.test :refer [deftest is testing]]
   [clojure.walk :as walk]
   [datalevin.core :as d]
   [datalevin.query :as query]
   [datalevin.query.resolve.witness :as witness]))

(def ^:private comparison-query
  '[:find ?part ?market ?limit ?label
    :in $ [[?part ?market ?limit ?label]]
    :where (not-join [?part ?market ?limit]
             [?offer :offer/part ?part]
             [?offer :offer/price ?price]
             [(< ?price ?limit)]
             [?offer :offer/supplier ?supplier]
             [?supplier :supplier/market ?market])])

(deftest grouped-ordered-negation-keeps-the-full-outer-key
  (with-open [^java.lang.AutoCloseable conn (d/create-conn nil
                    {:offer/part {:db/valueType :db.type/ref}
                     :offer/price {:db/valueType :db.type/double}
                     :offer/supplier {:db/valueType :db.type/ref}
                     :supplier/market {:db/valueType :db.type/ref}}
                    {:background-sampling? false})]
    (d/transact! conn [{:db/id 10 :supplier/market 201}
                      {:db/id 11 :supplier/market 202}
                      {:offer/part 100 :offer/price 2.0 :offer/supplier 10}
                      {:offer/part 100 :offer/price 2.0 :offer/supplier 10}
                      {:offer/part 100 :offer/price 7.0 :offer/supplier 10}
                      {:offer/part 100 :offer/price 1.0 :offer/supplier 11}])
    (let [inputs (vec (for [[part market] [[100 201] [100 202] [101 201]]
                            threshold (map double (range 32))
                            label [:a :b]]
                        [part market threshold label]))]
      (binding [query/*cache?* false]
        (doseq [[comparison candidate?]
                [['(< ?price ?limit) (fn [threshold market]
                                       (<= (double threshold)
                                           (if (= 201 market) 2.0 1.0)))]
                 ['(> ?limit ?price) (fn [threshold market]
                                       (<= (double threshold)
                                           (if (= 201 market) 2.0 1.0)))]
                 ['(>= ?price ?limit) (fn [threshold market]
                                        (> (double threshold)
                                           (if (= 201 market) 7.0 1.0)))]]]
          (let [q        (walk/postwalk-replace {'(< ?price ?limit) comparison}
                                                comparison-query)
                expected (into #{} (filter (fn [[part market threshold]]
                                             (or (= 101 part)
                                                 (candidate?
                                                   threshold market)))) inputs)
                explain  (d/explain {:run? true} q @conn inputs)
                plan     (first (:existence-witness-plans explain))]
            (is (= expected (:result explain)
                   (binding [witness/*enabled?* false] (d/q q @conn inputs))))
            (is (= {:strategy :grouped-extremum :groups 3 :witnesses 4
                    :extrema 2}
                   (select-keys plan [:strategy :groups :witnesses
                                      :extrema])))))
        (testing "a threshold used as a pattern binding is not removable"
          (let [q       (update comparison-query (dec (count comparison-query))
                                #(concat % '[[?offer :offer/price ?limit]]))
                explain (d/explain {:run? true} q @conn inputs)]
            (is (= (set inputs) (:result explain)))
            (is (empty? (:existence-witness-plans explain)))))))))

(ns datalevin.query.execute.group-reduction-test
  (:require
   [clojure.test :refer [deftest is testing use-fixtures]]
   [datalevin.core :as d]
   [datalevin.query :as query]
   [datalevin.query.aggregate :as agg]
   [datalevin.test.core :refer [db-fixture]])
  (:import
   [java.io Closeable]))

(use-fixtures :once db-fixture)

(def ^:private overlapping-scores
  '[:find ?owner (sum ?score)
    :with ?item
    :where
    [?owner :owner/active true]
    (or-join [?owner ?item ?score]
      (and [?item :item/owner ?owner]
           [(ground 2) ?score])
      (and [?item :item/owner ?owner]
           (or-join [?item ?score]
             [(ground 2) ?score]
             [(ground 3) ?score])))])

(deftest terminal-sum-checks-input-and-distinct-counts
  (with-open [^Closeable conn
              (d/create-conn nil {:item/owner {:db/valueType :db.type/ref}}
                             {:kv-opts {:inmemory? true}})]
    (d/transact! conn [{:db/id 1 :owner/active true}
                       {:db/id 2 :item/owner 1}])
    ;; The three producer rows contain only two distinct item/score pairs.
    (doseq [virtual? [false true]
            [minimum reason] [[4 :below-runtime-cost-threshold]
                              [3 :below-distinct-runtime-cost-threshold]
                              [2 nil]]]
      (testing (str "virtual? " virtual? ", minimum " minimum)
        (binding [query/*cache?* false
                  agg/*keyed-group-virtual-producers?* virtual?
                  agg/*keyed-group-reduction-min-input* minimum
                  agg/*keyed-group-reduction-min-ratio* 1.0]
          (let [report (d/explain {:run? true} overlapping-scores @conn)
                plan   (:keyed-group-reduction report)]
            (is (= #{[1 5]} (set (d/q overlapping-scores @conn))))
            (is (= 3 (:producer-row-count plan)))
            (is (= reason (:reason plan)))
            (is (= (nil? reason) (:executed? plan) (:direct-feed? plan)))
            (is (= (some? reason) (:union-materialized? plan)))
            (is (= (if reason 2 3) (:input-count plan)))
            (is (= (when virtual? (nil? reason))
                   (:virtual-producer-feed? plan)))
            (is (= (when (and virtual?
                              (nil? reason))
                     2)
                   (:virtual-producer-count plan)))))))))

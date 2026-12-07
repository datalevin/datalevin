(ns datalevin.query.partition-test
  (:require [clojure.test :refer [deftest is testing]]
            [datalevin.db]
            [datalevin.query.plan.partition :as partition]))

(deftest on-demand-ranges-preserve-multiplicity-order-and-counts
  (let [expand (fn [n] (repeat (mod n 5) n))
        sizes  (atom [])
        step   (fn [op _ rows]
                 (case op
                   :expand (do (swap! sizes conj (count rows))
                               (vec (mapcat expand rows)))
                   :filter (filterv odd? rows)))]
    (doseq [n [7 257]]
      (testing (str "nonempty input ranges over " n " rows")
        (reset! sizes [])
        (let [input    (vec (range n))
              expanded (mapcat expand input)
              expected (filterv odd? expanded)
              ranges   (min n (* 4 16))
              result   (#'partition/execute-partitioned-steps
                        nil [:expand :filter] input 4 step nil)]
          (is (= ranges (:range-count result) (count @sizes)))
          (is (every? pos? @sizes))
          (is (= [(count expanded) (count expected)] (:counts result)))
          (is (= expected (vec (:tuples result)))))))))

(ns datahike-bench.core-test
  (:require
   [clojure.test :refer [deftest is run-tests successful?]]
   [datahike-bench.core :as bench]
   [datahike-bench.workloads :as w]))

(deftest case-selection
  (let [cases (mapcat :cases (bench/select-fixtures []))
        jobs  (bench/select-fixtures ["q2" "aggregates" "q-agg-avg" "q2"])]
    (is (= {:queries 15 :aggregates 6 :joins 5 :rules 7}
           (frequencies (map :group cases))))
    (is (= 33 (count (distinct (map :id cases)))))
    (is (= 1 (count jobs)))
    (is (= 7 (count (:cases (first jobs)))))
    (is (thrown? clojure.lang.ExceptionInfo
                 (bench/select-fixtures ["q2" "typo"])))))

(deftest deterministic-fixtures
  (let [people (w/people)
        org    (w/organization)]
    (is (= 20000 (count people)))
    (is (= people (w/people)))
    (is (= org (w/organization)))
    (is (= 20110 (count org)))
    (is (= "dept-99" (:p/dept (peek org))))
    (is (= "div-9" (:d/div (nth org 109))))
    (is (= 2875 (count (filter #(> (:p/salary % 0) 90000) org))))))

(deftest compare-logical-entities
  (let [job   {:id :q-rule :group :queries :id-columns [0 1]}
        check #(bench/check-results! job {1 "a" 2 "b"} {9 "b" 8 "a"}
                                     [[1 2]] %)]
    (is (= 1 (check [[8 9]])))
    (is (thrown? clojure.lang.ExceptionInfo (check [[9 8]])))
    (is (thrown? clojure.lang.ExceptionInfo (check [[8 10]])))))

(deftest compare-join-values
  (let [job   {:id :q-join-ref-1 :group :joins}
        check #(bench/check-results! job {} {} %1 %2)]
    (is (thrown? clojure.lang.ExceptionInfo (check [] [])))
    (is (thrown? clojure.lang.ExceptionInfo (check [[1] [1]] [[1] [1]])))
    (is (thrown? clojure.lang.ExceptionInfo
                 (check [["p-99" "dept-99"]] [["p-1" "dept-99"]])))))

(deftest compare-grouped-aggregates
  (let [job   {:id :q-agg-pred :group :aggregates}
        check #(bench/check-results! job {} {} [[:male 1/3] [:female 2]] %)]
    (is (= 2 (check [[:female 2.0] [:male 0.3333333333333]])))
    (is (thrown? clojure.lang.ExceptionInfo
                 (check [[:female 2.0] [:male 0.33333]])))
    (is (thrown? clojure.lang.ExceptionInfo
                 (check [[:female ##Inf] [:male 1/3]])))
    (is (thrown? clojure.lang.ExceptionInfo
                 (check [[:female 2.0 1/3] [:male]])))))

(defn -main [& _]
  (let [result (run-tests 'datahike-bench.core-test)]
    (shutdown-agents)
    (when-not (successful? result)
      (System/exit 1))))

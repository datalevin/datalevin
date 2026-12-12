(ns temporel-bench.compare-test
  (:require
   [clojure.test :as test :refer [deftest is]]
   [temporel-bench.core :as bench]
   [temporel-bench.duckdb :as duckdb]
   [temporel-bench.souffle :as souffle]))

;; One full width-30 window, zero variance, repeated points and a tie.
(def edge-rows
  (mapv (fn [row x] (assoc row :v 2 :x x :y x))
        (bench/data 30)
        (cycle [20 20 50 75])))

(deftest duckdb-variants
  (let [reports (duckdb/run-rows edge-rows)]
    (is (= {:recursive 5 :window 3 :keyed 2}
           (frequencies (map :variant reports))))
    (doseq [task [:hadamard :k-means]]
      (is (re-find #"USING KEY" (duckdb/sql task 10 :keyed)))
      (is (not (re-find #"USING KEY" (duckdb/sql task 10 :recursive)))))))

(deftest compiled-souffle
  (let [reports (souffle/run-benchmark [edge-rows (bench/data 64)])]
    (is (= (set (for [n [30 64]
                      [task param] (remove #(= :k-means (first %)) bench/cases)]
                  [n task param]))
           (set (map (juxt :n :task :parameter) reports))))))

(defn -main [& _]
  (let [{:keys [fail error]} (test/run-tests 'temporel-bench.compare-test)]
    (shutdown-agents)
    (when (pos? (+ fail error))
      (System/exit 1))))

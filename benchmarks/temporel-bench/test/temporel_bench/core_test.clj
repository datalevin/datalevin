(ns temporel-bench.core-test
  (:require
   [clojure.test :as test :refer [deftest is]]
   [datalevin.core :as d]
   [datalevin.query.cache :as cache]
   [temporel-bench.core :as bench]
   [temporel-bench.queries :as queries]))

(deftest generated-inputs
  (binding [cache/*cache?* false]
    (with-open [conn (d/create-conn nil {} {:background-sampling? false})]
      (let [rows (bench/data 64)]
        (d/transact! conn rows)
        (doseq [[task _ run expected] (bench/workloads @conn rows)]
          (is (nil? (bench/check! task expected (run))) (name task)))))))

(deftest window-boundaries
  (with-open [conn (d/create-conn nil {} {:background-sampling? false})]
    (d/transact! conn (mapv (fn [i x] {:db/id i :v x})
                            (range 1 6) [2 2 2 -1 5]))
    (doseq [mode [:pattern :lookup]]
      (is (= #{[3 6] [4 3] [5 6]} ((queries/win-sum @conn 3 mode))))
      (is (empty? ((queries/win-sum @conn 6 mode)))))
    (is (nil? (bench/check! :z [[3 0.0] [4 (- (Math/sqrt 2.0))]
                                [5 (/ 3.0 (Math/sqrt 6.0))]]
                            ((queries/win-zscore @conn 3)))))))

(deftest repeated-points-and-ties
  (with-open [conn (d/create-conn nil {} {:background-sampling? false})]
    (d/transact! conn (mapv (fn [i x] {:db/id i :x x :y x})
                            (range 1 5) [20 20 50 75]))
    (is (= #{[0 30.0 30.0] [1 75.0 75.0]} ((queries/k-means @conn 1))))))

(defn -main [& _]
  (let [{:keys [fail error]} (test/run-tests 'temporel-bench.core-test)]
    (shutdown-agents)
    (when (pos? (+ fail error))
      (System/exit 1))))

(ns temporel-bench.compare
  (:require
   [temporel-bench.core :as bench]
   [temporel-bench.duckdb :as duckdb]
   [temporel-bench.souffle :as souffle]))

(defn -main [& args]
  (try
    (let [single (#{"duckdb" "souffle"} (first args))
          sizes  (bench/sizes (if single (rest args) args))
          inputs (mapv bench/data sizes)]
      (when-not single
        (doseq [rows inputs
                report (bench/run-rows rows true)]
          (prn (assoc report :engine :datalevin))))
      (when (or (nil? single) (= "duckdb" single))
        (doseq [rows inputs
                report (duckdb/run-rows rows)]
          (prn report)))
      (when (or (nil? single) (= "souffle" single))
        (doseq [report (souffle/run-benchmark inputs)]
          (prn report))))
    (finally (shutdown-agents))))

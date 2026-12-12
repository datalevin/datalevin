(ns pokec-bench.oracle-test
  (:require
   [clojure.java.io :as io]
   [clojure.java.shell :as shell]
   [clojure.test :as test :refer [deftest is]]
   [datalevin.core :as d]
   [datalevin.query :as q]
   [datalevin.query.cache :as cache]
   [datalevin.util :as u]
   [pokec-bench.core :as pokec]
   [pokec-bench.release :as release]
   [pokec-bench.rounds :as rounds])
  (:import
   [java.nio.file Files]
   [java.nio.file.attribute FileAttribute]))

(deftest pokec-oracles
  (let [root    (.toFile (Files/createTempDirectory
                           "pokec-oracle-" (make-array FileAttribute 0)))
        dataset (str (io/file root "data"))
        store   (str (io/file root "db"))]
    (try
      (let [{:keys [exit err]}
            (shell/sh "python3" "-B" "pokec.py" "fixture" dataset)]
        (when-not (zero? exit)
          (throw (ex-info "Pokec oracle generation failed" {:error err}))))
      (pokec/prepare-store dataset store)
      (with-open [conn (d/get-conn store nil {:background-sampling? false})]
        (binding [q/*cache?* false
                  cache/*cache?* false]
          (let [{:keys [order pagerank] :as fixture}
                (release/load-fixture dataset)
                samples (release/checked-pass @conn fixture (first order) true)
                full    (:full (rounds/rank-cases @conn 5))]
            (is (= 28 (count samples)))
            (is (= 226 (reduce + (map count (vals samples)))))
            (is (nil? (release/check-rank pagerank (full)))))))
      (finally (u/delete-files root)))))

(deftest reject-bad-scores
  ;; A permutation and a missing vertex can both preserve total mass.
  (doseq [wrong [{1 0.75 2 0.25} {1 1.0} {1 0.25 3 0.75}]]
    (is (thrown? clojure.lang.ExceptionInfo
                 (release/check-rank {1 0.25 2 0.75} wrong)))))

(defn -main [& _]
  (let [{:keys [fail error]} (test/run-tests 'pokec-bench.oracle-test)]
    (shutdown-agents)
    (when (pos? (+ fail error))
      (System/exit 1))))

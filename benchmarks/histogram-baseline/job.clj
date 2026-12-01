(ns job
  (:require [clojure.java.io :as io]
            [datalevin.core :as d]
            [datalevin.query.optimizer.histogram :as h]
            [datalevin.query.plan :as p]))

(binding [*command-line-args* ["--library"]]
  (load-file "benchmarks/histogram-baseline/paired.clj"))

(def relations {:companies {:anchor :company-name/name :columns [:company-name/country-code]}
                :credits {:anchor :movie-companies/company
                          :references {:movie-companies/company :companies}}})
(def prefix '[:find ?company ?credit :in $ ?country :where
              [?company :company-name/country-code ?country]
              [?credit :movie-companies/company ?company]])
(let [[path out] *command-line-args*
      conn (d/get-conn path nil {:background-sampling? false})
      db (d/db conn)]
  (try
    (.mkdirs (io/file out))
    (let [[catalog collection] (paired/collect db relations)
          view (h/with-estimator db catalog :histogram :synopsis)
          countries (into {} (map (juxt :e :v)) (d/datoms db :ave :company-name/country-code))
          freq (frequencies (vals countries))
          credits (d/datoms db :ave :movie-companies/company)
          joined (frequencies (map #(countries (:v %)) credits))]
      (paired/tsv out "companies.tsv" (for [d (d/datoms db :ave :company-name/name)]
                                        [(:e d) (get countries (:e d) "\\N")]))
      (paired/tsv out "credits.tsv" (map (juxt :e :v) credits))
      (spit (io/file out "collection.edn")
            (pr-str (assoc collection :column-counts (into {} (map (fn [[k v]] [k (:n v)])) (:columns catalog)))))
      (paired/tsv out "job.tsv"
        (for [code ["[de]" "[nl]" "[sm]" "[us]"]
              :let [plan (paired/fresh 396 #(paired/inspect-plan view prefix [code]))
                    n (paired/fresh 396 #(d/q (assoc prefix 1 '(count ?credit) 2 '.) view code))]]
          (do (assert (= n (joined code)))
              [code (h/equality (h/column catalog :company-name/country-code) code)
               (freq code) (:estimate plan) n (:root plan)]))))
    (finally (d/close conn) (p/shutdown-pipe-thread-pool!) (shutdown-agents))))

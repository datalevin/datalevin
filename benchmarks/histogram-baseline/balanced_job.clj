(ns balanced-job
  (:require [clojure.java.io :as io]
            [datalevin.core :as d]
            [datalevin.query.optimizer.histogram :as h]
            [datalevin.query.plan :as plan]
            [job-catalog :as catalog]))

(binding [*command-line-args* ["--library"]] (load-file "benchmarks/histogram-baseline/full_job.clj"))

(defn screened [file]
  (with-open [r (io/reader file)]
    (let [[header & lines] (d/read-csv r)
          rows (map #(zipmap header %) lines)]
      (sort (set (for [r rows
                       :when (and (= "396" (r "seed")) (#{"native" "histogram"} (r "arm"))
                                  (or (not= "clear" (r "execution_classification"))
                                      (not= "clear" (r "total_classification"))))]
                   (r "query")))))))

(let [[path stats trials file] *command-line-args*
      expected (full-job/answers)]
  (try
    (with-open [conn (d/get-conn path nil {:background-sampling? false})
                out (io/writer file)]
      (let [db @conn c (catalog/read-catalog path db stats)
            views (zipmap full-job/labels
                          (for [[base joins] paired/arms]
                            (if (= :native base) db (h/with-estimator db c base joins))))]
        (doseq [id (full-job/shuffled (screened trials) 1441)]
          (let [order (full-job/shuffled full-job/labels (hash id))]
            ;; Round zero warms every candidate. Rotate the next five rounds
            ;; so that each policy occupies every timing position exactly once.
            (doseq [round (range 6)
                    label (take 5 (drop round (cycle order)))]
              (full-job/trial! out id 396 round label (views label) (expected id)))))))
    (finally (plan/shutdown-pipe-thread-pool!) (shutdown-agents))))

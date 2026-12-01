(ns inject-job
  (:require [clojure.java.io :as io]
            [datalevin.core :as d]
            [datalevin.db :as db]
            [datalevin.query.plan :as p]
            [datalevin.query.optimizer.histogram :as h]
            [job-catalog :as catalog]
            [jsonista.core :as json]))

(binding [*command-line-args* ["--library"]] (load-file "benchmarks/histogram-baseline/full_job.clj"))

(def keyword-edge [:keyword/keyword ["character-name-in-title"] :movie-keyword/keyword])
(def keyword-prefix '[:find (count ?mk) . :where [?k :keyword/keyword "character-name-in-title"]
                      [?mk :movie-keyword/keyword ?k] [?mk :movie-keyword/movie ?t]])

(def cases
  {"2c" keyword-edge "17c" keyword-edge
   "22d" [:keyword/keyword ["murder" "murder-in-title" "blood" "violence"] :movie-keyword/keyword]
   "18a" [:info-type/info ["votes"] :movie-info-idx/info-type]})

(def prefixes
  {"2c" keyword-prefix "17c" keyword-prefix
   "22d" '[:find (count ?mk) . :where [?k :keyword/keyword ?v]
           [(in ?v ["murder" "murder-in-title" "blood" "violence"])]
           [?mk :movie-keyword/keyword ?k] [?mk :movie-keyword/movie ?t]]
   "18a" '[:find (count ?mi) . :where [?it :info-type/info "votes"]
           [?mi :movie-info-idx/info-type ?it] [?mi :movie-info-idx/movie ?t]
           [?mi :movie-info-idx/info ?v]]})

(defn measure! [db catalog out id [attr literals fk] expected]
  (let [view (h/with-estimator db catalog :histogram :synopsis)
        keys (vec (for [v literals d (d/datoms db :ave attr v)] (:e d)))
        exact (reduce + (map #(d/count-datoms db nil fk %) keys))
        hits (atom 0)
        correct (fn [prev link]
                  (let [[root & rest] (:steps prev)]
                    (when (and (= attr (:attr root)) (= :init (p/step-type root))
                               (empty? rest)
                               (if (= 1 (count literals))
                                 (= (first literals) (:val root))
                                 (= (set (map #(vector [:closed %] [:closed %]) literals))
                                    (set (:range root))))
                               (= :_ref (:type link)) (= fk (:attr link)))
                      (swap! hits inc)
                      [exact exact])))
        patched (db/with-runtime-opts view (assoc (db/runtime-opts view)
                         :datalevin.query.optimizer.plan-build.join/correct-prefix correct))]
    (assert (= exact (d/q (prefixes id) db)) "Prefix count differs from raw FK matches")
    (doseq [i (range 6) mode (if (even? i) [:control :corrected] [:corrected :control])]
      (let [v (if (= mode :control) view patched)
            t (full-job/prepare v (catalog/queries id) 396)
            row (merge (dissoc t :ctx) (full-job/replay v (:ctx t) expected)
                       {:id id :mode mode :round i :exact exact :key-count (count keys)})]
        (.write ^java.io.Writer out (str (json/write-value-as-string row) "\n"))
        (.flush ^java.io.Writer out)))
    (assert (pos? @hits) "Offline estimator intervention was never applied")))

(let [[path stats file] *command-line-args*]
  (try
    (with-open [conn (d/get-conn path nil {:background-sampling? false})
                out (io/writer file)]
      (let [db @conn c (catalog/read-catalog path db stats) expected (full-job/answers)]
        (doseq [[id spec] cases] (measure! db c out id spec (expected id)))))
    (finally (p/shutdown-pipe-thread-pool!) (shutdown-agents))))

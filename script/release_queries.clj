;; clojure -M:test script/release_queries.clj BASELINE [CANDIDATE-JAR]
(require '[clojure.edn :as edn]
         '[clojure.java.io :as io]
         '[datalevin.query.corpus :as corpus]
         '[datalevin.query.reference :as ref]
         '[datalevin.query.reference-cases :as cases]
         '[datalevin.query.replay :as replay])
(import '[java.nio.file Files]
        '[java.util.concurrent TimeUnit])

(defn release-cases []
  ;; Generate once. Both engines see the same IDs, fact order and parameters.
  (concat corpus/seeds
          (mapcat #(apply corpus/range-cases %)
                  [[2000 20000] [10000 1000] [10000 10000] [20000 5000]])
          (cases/smoke-cases)))

(defn run-jar! [dir version]
  (when-not (re-matches #"\d+\.\d+\.\d+" version)
    (throw (ex-info "Expected a release version" {:version version})))
  ;; No checkout or user deps.edn on the jar classpath.
  (let [deps {:deps {'datalevin/datalevin {:mvn/version version}}}
        cmd  ["clojure" "-Srepro" "-Sdeps" (pr-str deps) "-J-Xmx4g"
              "-J-Dclojure.compiler.direct-linking=true"
              "-J--enable-native-access=ALL-UNNAMED"
              "-J--add-opens=java.base/java.nio=ALL-UNNAMED"
              "-J--add-opens=java.base/java.lang=ALL-UNNAMED"
              "-J--add-opens=java.base/java.util=ALL-UNNAMED"
              "-J--add-opens=java.base/sun.nio.ch=ALL-UNNAMED"
              "-M" "-i" (.getCanonicalPath
                          (io/file "test/datalevin/query/replay.clj"))
              "-e" (pr-str (list 'datalevin.query.replay/jar! version))]
        proc (-> (ProcessBuilder. ^java.util.List cmd)
                 (.directory dir) .inheritIO .start)]
    (when-not (.waitFor proc 15 TimeUnit/MINUTES)
      (.destroyForcibly proc)
      (throw (ex-info "Query replay timed out" {:version version})))
    (when-not (zero? (.exitValue proc))
      (throw (ex-info "Query replay failed" {:version version})))
    (io/file dir (str version ".edn"))))

(defn load-rows [file]
  (with-open [r (io/reader file)]
    (mapv edn/read-string (line-seq r))))

(defn verdict [{:keys [query runs pair-limit] :or {runs 1}} expected
               {:keys [answers error calls]}]
  (cond
    error :exception
    (not= runs (count answers)) :incomplete
    (not-every? #(cases/answers-agree? query expected %) answers) :wrong-answer
    (and pair-limit
         (not (<= 1 calls pair-limit))) :excess-work
    :else :ok))

(defn triage [{:keys [id query datoms args] :as example} old new]
  (let [expected (apply ref/q query datoms args)
        before   (verdict example expected old)
        after    (verdict example expected new)]
    (when-not (= :ok before after)
      {:id id :before before :after after
       :status (cond (= after :ok) :fixed
                     (= before :ok) :regression
                     :else :unresolved)
       :expected expected :baseline old :candidate new})))

(defn compare! [dir file prior current]
  (let [examples (load-rows file)
        baseline (load-rows prior)
        candidate (load-rows current)
        ids (mapv :id examples)]
    (when-not (and (seq ids)
                   (= (count ids) (count (set ids)))
                   (= ids (mapv :id baseline) (mapv :id candidate)))
      (throw (ex-info "Missing or duplicate query results" {:dir dir})))
    (let [issues (keep identity (map triage examples baseline candidate))
          report (io/file dir "triage.edn")]
      (spit report (pr-str (vec issues)))
      (doseq [{:keys [id before after status]} issues]
        (println id status before "->" after))
      (println (count ids) "queries" (frequencies (map :status issues)))
      (println "Triage report" (str report))
      (when (some #(not= :fixed (:status %)) issues)
        (throw (ex-info "Query correctness check failed" {:report report}))))))

(let [[baseline candidate] *command-line-args*
      dir (.toFile (Files/createTempDirectory
                     "datalevin-query-release-"
                     (make-array java.nio.file.attribute.FileAttribute 0)))
      input (io/file dir "cases.edn")]
  (println "Query corpus and results" (str dir))
  (flush)
  (with-open [writer (io/writer input)]
    (binding [*out* writer]
      (run! prn (release-cases))))
  (let [old (run-jar! dir baseline)
        new (if candidate
              (run-jar! dir candidate)
              (let [out (io/file dir "checkout.edn")]
                (replay/replay! input out)
                out))]
    (compare! dir input old new))
  (shutdown-agents))

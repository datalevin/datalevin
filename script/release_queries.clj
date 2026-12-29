;; clojure -M:test script/release_queries.clj BASELINE [CANDIDATE-JAR]
(set! *warn-on-reflection* true)
(set! *unchecked-math* :warn-on-boxed)

(require '[clojure.edn :as edn]
         '[clojure.java.io :as io]
         '[datalevin.query.corpus :as corpus]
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

(defn run-jar! [dir version role]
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
              "-M"
              "-e" "(set! *warn-on-reflection* true)"
              "-e" "(set! *unchecked-math* :warn-on-boxed)"
              "-i" (.getCanonicalPath
                     (io/file "test/datalevin/query/replay.clj"))
              "-e" (pr-str (list 'datalevin.query.replay/jar!
                                 version role))]
        proc (-> (ProcessBuilder. ^java.util.List cmd)
                 (.directory dir) .inheritIO .start)]
    (when-not (.waitFor proc 15 TimeUnit/MINUTES)
      (.destroyForcibly proc)
      (throw (ex-info "Query replay timed out" {:version version})))
    (when-not (zero? (.exitValue proc))
      (throw (ex-info "Query replay failed" {:version version})))
    (io/file dir (str role ".edn"))))

(defn load-rows [file]
  (with-open [r (io/reader file)]
    (mapv edn/read-string (line-seq r))))

(defn compare! [dir file prior current]
  (let [examples (load-rows file)
        issues   (cases/compare-replays examples (load-rows prior)
                                        (load-rows current))
        report   (io/file dir "triage.edn")]
    (spit report (pr-str issues))
    (doseq [{:keys [id before after status]} issues]
      (println id status before "->" after))
    (println (count examples) "queries" (frequencies (map :status issues)))
    (println "Triage report" (str report))
    (when (some #(not= :fixed (:status %)) issues)
      (throw (ex-info "Query correctness check failed" {:report report})))))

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
  (let [old (run-jar! dir baseline "baseline")
        new (if candidate
              (run-jar! dir candidate "candidate")
              (let [out (io/file dir "checkout.edn")]
                (replay/replay! input out)
                out))]
    (compare! dir input old new))
  (shutdown-agents))

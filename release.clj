#!/usr/bin/env clojure

"USAGE: ./release.clj <new-version>

The release compares suite totals by unit with the previous release.
A 1.25x slowdown in summed latency or inverse total rate blocks publication."

(def new-v (first *command-line-args*))

(assert (re-matches #"\d+\.\d+\.\d+" (or new-v ""))
        "Use ./release.clj <new-version>")
(println "Releasing version" new-v)

(require '[clojure.string :as str])
(require '[clojure.java.shell :as sh])
(import '[java.time LocalDate])
(import '[java.io File])

(defn update-file [f fn]
  (print "Updating" (str f "...")) (flush)
  (spit f (fn (slurp f)))
  (println "OK"))

(defn current-version []
  (second (re-find #"def version \"([0-9\.]+)\"" (slurp "project.clj"))))

(def ^:dynamic *env* {})
(def dtlvtest-dir "../dtlvtest")
(def federation-dir "../federation")
(def cljdoc-dir "../cljdoc")
(def repo-dir (.getCanonicalPath (File. ".")))

(defn sh [& args]
  (apply println "Running" (if (empty? *env*) ""
                             (str :env " " (sort (keys *env*)))) args)
  (let [res (apply sh/sh
                   (concat args
                           [:env (merge (into {} (System/getenv)) *env*)]))]
    (if (== 0 (:exit res))
      (do
        (println (:out res))
        (:out res))
      (binding [*out* *err*]
        (println "Process" args "exited with code" (:exit res))
        (println (:out res))
        (println (:err res))
        (throw (ex-info
                 (str "Process" args "exited with code" (:exit res)) res))))))

(defn update-version []
  (println "\n\n[ Updating version number ]\n")
  (let [old-v    (current-version)
        old->new #(str/replace % old-v new-v)]
    (update-file "CHANGELOG.md"
                 #(str/replace % "# WIP" (str "# " new-v " ("
                                              (.toString (LocalDate/now))
                                              ")")))
    (update-file "project.clj" #(str/replace-first % old-v new-v))
    (update-file "test-jar/deps.edn" old->new)
    (update-file "test-jar/test-uber.sh" old->new)
    (update-file "doc/install.md" old->new)
    (update-file "doc/dtlv.md" old->new)
    (update-file "examples/java/README.md" old->new)
    (update-file "src/datalevin/constants.clj" old->new)
    (update-file "bindings/javascript/package.json" old->new)
    (update-file "bindings/javascript/package-lock.json" old->new)
    (update-file "bindings/python/pyproject.toml" old->new)
    (update-file "bindings/python/src/datalevin/__init__.py" old->new)
    (update-file "README.md" old->new)))

(defn make-commit []
  (println "\n\n[ Making a commit ]\n")
  (sh "git" "add"
      "CHANGELOG.md"
      "project.clj"
      "test-jar/deps.edn"
      "test-jar/test-uber.sh"
      "doc/install.md"
      "doc/dtlv.md"
      "examples/java/README.md"
      "src/datalevin/constants.clj"
      "bindings/javascript/package.json"
      "bindings/javascript/package-lock.json"
      "bindings/python/pyproject.toml"
      "bindings/python/src/datalevin/__init__.py"
      "README.md")

  (sh "git" "commit" "-m" (str "Version " new-v))
  (sh "git" "tag" "-l" new-v)
  (sh "git" "push" "origin" "master"))

(defn cljdoc-check []
  (println "\n\n[ Checking cljdoc analysis ]\n")
  (when-not (.isDirectory (File. cljdoc-dir))
    (throw (ex-info "Sibling cljdoc checkout not found"
                    {:dir cljdoc-dir})))
  (sh "lein" "with-profile" "core-release" "do" "clean," "pom," "jar")
  (sh "clojure" "-T:build" "compile-java" :dir cljdoc-dir)
  (sh "clojure" "-M"
      "-i" (str repo-dir "/script/datalevin/release_cljdoc.clj")
      "-e" (pr-str
              (list 'datalevin.release-cljdoc/check!
                    {:project "datalevin/datalevin"
                     :version new-v
                     :jar (str repo-dir "/target/datalevin-" new-v ".jar")
                     :pom (str repo-dir "/pom.xml")
                     :scm-url repo-dir
                     :scm-rev "HEAD"}))
      :dir cljdoc-dir))

(defn run-binding-tests []
  (println "\n\n[ Running Java binding tests ]\n")
  (sh "test-jar/test-java.sh")

  (println "\n\n[ Building native engine for JavaScript and Python tests ]\n")
  (sh "clojure" "-T:build" "native-library")
  (sh "python3" "script/build-native-bindings" "node")

  (println "\n\n[ Running JavaScript binding tests ]\n")
  (sh "npm" "ci" "--omit=optional" :dir "bindings/javascript")
  (sh "npm" "test" :dir "bindings/javascript")

  (println "\n\n[ Running Python binding tests ]\n")
  (let [python "bindings/python/.venv/bin/python"]
    (when-not (.isFile (File. python))
      (sh "python3" "-m" "venv" "bindings/python/.venv"))
    (sh python "-m" "pip" "--disable-pip-version-check" "install"
        "--editable" "./bindings/python[dev]")
    (sh python "-m" "pytest" "bindings/python/tests" "-q")))

(defn- run-postgres-tests
  "Use the suite's URL, POSTGRES_TEST_URL, or a temporary local cluster."
  [dir url-var]
  (sh "python3" (str repo-dir "/script/postgres-test.py") url-var :dir dir))

(defn- previous-release []
  (let [version-key #(mapv parse-long (str/split % #"\."))
        current     (current-version)
        target      (version-key new-v)
        earlier?    #(neg? (compare (version-key %) target))]
    (if (earlier? current)
      current
      ;; The checkout may already carry the version being released.
      (let [tags (sh "git" "tag" "--merged" "HEAD" "--sort=-v:refname")]
        (or (first (filter #(and (re-matches #"\d+\.\d+\.\d+" %)
                                 (earlier? %))
                           (str/split-lines tags)))
            (throw (ex-info "No previous release for benchmark comparison"
                            {:version new-v})))))))

(defn- run-benchmark-and-federation-tests [baseline]
  ;; Each test alias loads its own Clojure dependencies.
  (println
    "\n\n[ Preparing Java classes for benchmark and federation tests ]\n")
  (sh "clojure" "-T:build" "compile-java")

  (println "\n\n[ Comparing query answers with" baseline "]\n")
  (sh "clojure" "-M:test" "script/release_queries.clj" baseline)

  (println "\n\n[ Checking query answers against Datahike ]\n")
  (sh "clojure" "-M:bench" "--check" :dir "benchmarks/datahike-bench")

  (println "\n\n[ Running TPC-C benchmark tests ]\n")
  (run-postgres-tests "benchmarks/tpcc-bench" "TPCC_TEST_PG_URL")

  (println "\n\n[ Running TPC-H benchmark tests ]\n")
  (sh "clojure" "-M:test" :dir "benchmarks/tpch-bench")

  (println "\n\n[ Running DSB query tests ]\n")
  (sh "clojure" "-M:test" :dir "benchmarks/tpcds-bench")

  (println "\n\n[ Checking RDF benchmarks ]\n")
  (sh "python3" "-B" "-m" "unittest" "test_prepare"
      :dir "benchmarks/rdf-bench")
  (sh "clojure" "-M:test" :dir "benchmarks/rdf-bench")

  (println "\n\n[ Running federation tests ]\n")
  (run-postgres-tests federation-dir "POSTGRES_TEST_URL")

  (println "\n\n[ Checking benchmark performance against" baseline "]\n")
  (doseq [suite ["math" "job" "datahike" "ldbc" "openrulebench" "pokec"
                 "temporel" "idoc" "write" "ycsb" "tpcc" "tpch"
                 "watdiv" "wdbench"]]
    (sh "python3" "script/release-perf.py" baseline suite))

  ;; These checks also time each binding using their freshly verified fixtures.
  (println "\n\n[ Verifying all JCC-H queries against SQLite ]\n")
  (sh "./scripts/verify-regression.sh" "1" baseline
      :dir "benchmarks/tpch-bench")

  (println "\n\n[ Checking all 480 DSB SPJ bindings against SQL answers ]\n")
  (sh "./scripts/verify-regression.sh" baseline :dir "benchmarks/tpcds-bench")

  (println "\n\n[ Checking all 146 STATS-CEB bindings against SQL counts ]\n")
  (sh "./scripts/verify-regression.sh" baseline :dir "benchmarks/stats-ceb"))

(defn- test-native-cli []
  (println "\n\n[ Testing native dtlv ]\n")
  (let [banner (str "Datalevin (version: " (current-version) ")")
        repl   (sh "./dtlv" :in "(exit)\n")]
    (when-not (str/includes? repl banner)
      (throw (ex-info "Unexpected dtlv REPL banner" {:expected banner}))))
  (let [code
        '(let [conn (create-conn nil {} {:kv-opts {:inmemory? true}})]
           (try
             (transact! conn [{:db/id 1 :answer 42}])
             (q '[:find ?x . :where [_ :answer ?x]] @conn)
             (finally (close conn))))
        result (str/trim (sh "./dtlv" "exec" (pr-str code)))]
    (when-not (= "42" result)
      (throw (ex-info "Unexpected dtlv query result" {:result result})))))

(defn run-tests []
  (println "\n\n[ Running lein tests ]\n")
  (sh "./lein-test" :dir "script")

  (println "\n\n[ Running test1 lein tests (dtlvtest) ]\n")
  (sh "lein" "test" :dir dtlvtest-dir)

  (println "\n\n[ Running Jepsen lein tests ]\n")
  (sh "lein" "test" :dir "jepsen")

  (println "\n\n[ Running JOB tests ]\n")
  (sh "./job-test" :dir "script")

  (println "\n\n[ Running math tests ]\n")
  (sh "./math-test" :dir "script")

  (println "\n\n[ Running LDBC-SNB tests ]\n")
  (sh "./ldbc-snb-test" :dir "script")

  (println "\n\n[ Running idoc tests ]\n")
  (sh "clojure" "-M:test" :dir "benchmarks/idoc-bench")

  (println "\n\n[ Running OpenRuleBench tests ]\n")
  (sh "clojure" "-M:test" :dir "benchmarks/openrulebench")

  (println "\n\n[ Checking Pokec reads, rules and PageRank ]\n")
  (sh "clojure" "-M:test" :dir "benchmarks/Pokec-bench")

  (println "\n\n[ Checking Temporel windows, Hadamard and K-means ]\n")
  (sh "clojure" "-M:test" :dir "benchmarks/temporel-bench")

  (println "\n\n[ Running YCSB benchmark tests ]\n")
  (sh "clojure" "-M:test" :dir "benchmarks/ycsb-bench")

  (println "\n\n[ Running write benchmark tests ]\n")
  (sh "clojure" "-M:test" :dir "benchmarks/write-bench")

  (run-benchmark-and-federation-tests (previous-release))

  (println "\n\n[ Testing jar ]\n")
  (sh "./jar" :dir "script")
  (sh "test-jar/test.sh")

  (println "\n\n[ Testing uberjar ]\n")
  (sh "./uberjar" :dir "script")
  (sh "test-jar/test-uber.sh")

  (println "\n\n[ Testing native jar ]\n")
  (sh "test-jar/test-native.sh")

  (println "\n\n[ Running native tests ]\n")
  (sh "script/compile-native")
  (test-native-cli)
  (sh "./dtlv-test0")
  (sh "./script/compile-native-test1" :dir dtlvtest-dir)
  (sh "./dtlv-test1" :dir dtlvtest-dir)

  (run-binding-tests))

(defn- str->json [s]
  (-> s
      (str/replace "\\" "\\\\")
      (str/replace "\"" "\\\"")
      (str/replace "\n" "\\n")))

(defn- map->json [m]
  (str "{ "
    (->>
      (map (fn [[k v]] (str "\"" (str->json k) "\": \"" (str->json v) "\"")) m)
      (str/join ",\n"))
    " }"))

(def GITHUB_AUTH (System/getenv "GITHUB_AUTH"))

(defn github-release []
  (let [changelog (->> (slurp "CHANGELOG.md")
                       str/split-lines
                       (drop-while #(not= (str "# " new-v) %))
                       next
                       (take-while #(not (re-matches #"# .+" %)))
                       (remove str/blank?)
                       (str/join "\n"))
        request   { "tag_name" new-v
                    "name"     new-v
                    "target_commitish" "master"
                    "body" changelog}]
    (sh "curl" "-u" GITHUB_AUTH
        "-X" "POST"
        "--data" (map->json request)
        "https://api.github.com/repos/datalevin/datalevin/releases")))

(defn -main []
  (run-tests)
  (update-version)
  (cljdoc-check)
  (make-commit)
  (github-release)
  (sh "./deploy" :dir "script")
  (System/exit 0)
  )

(-main)

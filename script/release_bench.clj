;; Run one suite with its own benchmark classpath and write per-case medians.
(require '[clojure.edn :as edn]
         '[clojure.java.io :as io]
         '[clojure.string :as str]
         '[datalevin.core :as d]
         '[datalevin.constants :as c]
         '[datalevin.query :as q]
         '[datalevin.query.cache :as cache]
         '[datalevin.timeout :as timeout]
         '[datalevin.util :as u]
         '[jsonista.core :as json])

(when-let [expected (System/getProperty "datalevin.release.baseline")]
  (when-not (= expected c/version)
    (throw (ex-info "Unexpected Datalevin baseline on the classpath"
                    {:expected expected :actual c/version}))))

(defn median [xs]
  (let [xs (vec (sort xs))
        n  (count xs)
        i  (quot n 2)]
    (if (odd? n) (xs i) (/ (+ (xs (dec i)) (xs i)) 2.0))))

(defn median-metrics [reports]
  (let [reports (vec reports)
        cases   (keys (first reports))]
    (when-not (and (seq cases)
                   (every? #(= (set cases) (set (keys %))) reports))
      (throw (ex-info "Incomplete benchmark repetitions" {})))
    (into {} (for [k cases] [k (median (map #(get % k) reports))]))))

(defn measured-queries [cases run]
  (let [pass (fn []
               (into {}
                     (for [case cases]
                       (let [start (System/nanoTime)]
                         (run case)
                         [(str case "/ms")
                          (/ (- (System/nanoTime) start) 1e6)]))))]
    (pass)
    (median-metrics (repeatedly 3 pass))))

(defn math [scratch]
  (let [load-db (requiring-resolve 'datalevin-bench.core/load-data)
        latency (requiring-resolve 'datalevin-bench.core/query-latency)
        counts  {"q1" 2 "q2" 34073 "q3" 29317 "q4" 135}]
    (with-open [conn (load-db (str (io/file scratch "db")))]
      (into {}
            (for [[id expected] (sort counts)
                  :let [run (requiring-resolve
                              (symbol "datalevin-bench.core" (str "run-" id)))]]
              (do
                (when-not (= expected (count (run @conn)))
                  (throw (ex-info "Incorrect Math Genealogy result"
                                  {:query id})))
                [(str id "/ms") (latency run @conn)]))))))

(defn job [db-dir]
  (let [queries (var-get (requiring-resolve 'datalevin-bench.core/queries))
        forms   (into (sorted-map)
                      (for [id queries]
                        [(name id) (var-get
                                     (ns-resolve 'datalevin-bench.core id))]))]
    (with-open [conn (d/get-conn db-dir)]
      (measured-queries (keys forms)
                        (fn [id]
                          (.clear q/*plan-cache*)
                          (d/q (forms id) @conn))))))

(defn ldbc [scratch db-dir]
  (let [run    (requiring-resolve 'ldbc-snb-bench.core/run-benchmark)
        report (run {:db-path db-dir :warmup 1 :iterations 3
                     :results-path (str (io/file scratch "rows.csv"))
                     :perf-path (str (io/file scratch "latency.csv"))
                     :output nil})]
    (when-not (zero? (:exit-code report))
      (throw (ex-info "LDBC benchmark failed" {})))
    (into {} (for [{:keys [name source-index samples-ms]} (:results report)]
               [(str name "/" source-index "/ms") (median samples-ms)]))))

(defn openrules []
  (let [cases ["tc:50k-cyclic-ff" "tc:50k-acyclic-ff"
               "sg:6k-cyclic-ff" "sg:6k-acyclic-ff" "join1:50k"]
        bench (requiring-resolve 'openrulebench.core/run-benchmark-passes)
        run   (requiring-resolve 'openrulebench.datalevin/run-benchmark)
        rows  (bench "datalevin" cases run
                     {:warmup 1 :iterations 3 :verify? true})]
    (into {} (for [{:keys [benchmark status samples-ms]} rows]
               (do (when-not (= status :ok)
                     (throw (ex-info "OpenRuleBench failed" {:case benchmark})))
                   [(str benchmark "/ms") (median samples-ms)])))))

(defn pokec [scratch dataset mode]
  (let [run     (requiring-resolve 'pokec-bench.release/samples)
        heads?  (case mode "ordinary" false "heads" true)
        store   (str (io/file scratch "db"))
        samples (run dataset store heads?)]
    (when-not (= (if heads? 28 24) (count samples))
      (throw (ex-info "Incomplete Pokec coverage" {:keys (keys samples)})))
    (into {} (for [[task times] samples] [task (median times)]))))

(defn temporel [mode]
  (let [run     (requiring-resolve 'temporel-bench.core/run-benchmark)
        heads?  (case mode "ordinary" false "heads" true)
        metrics (into {}
                      (for [n [512 2048]
                            {:keys [task parameter median-ms]} (run n heads?)]
                        [(str (name task) "/" parameter "/" n "/ms")
                         median-ms]))]
    (when-not (= (if heads? 10 8) (count metrics))
      (throw (ex-info "Incomplete Temporel coverage" {:keys (keys metrics)})))
    metrics))

(defn transaction-metrics [prefix rate operations]
  (into {(str prefix "/ops-per-sec") rate}
        (for [[op stats] operations]
          [(str prefix "/" (name op) "/p99/ms") (:p99 stats)])))

(defn idoc []
  (let [run  (requiring-resolve 'idoc-bench.core/run-benchmark)
        opts (var-get (requiring-resolve 'idoc-bench.core/default-opts))]
    (apply merge
           (for [work [:A :C :F] threads [1 10]]
             (let [trial (fn []
                           (let [config (assoc opts :workload work
                                               :threads threads)
                                 result (first (:results (run config)))]
                             (transaction-metrics
                               (str (name work) "/" threads)
                               (:throughput-ops-per-second result)
                               (get-in result [:latency-ms :operations]))))]
               (median-metrics (repeatedly 3 trial)))))))

(defn ycsb []
  (let [run    (requiring-resolve 'ycsb-bench.core/run-benchmark)
        report (run {:api :all :system :datalevin :mode :all :workload :all
                     :client-counts [1 8] :records 10000 :ops 15000
                     :warmup 5000 :batch-size 100 :repetitions 3
                     :server-mode :in-process})
        groups (group-by #(select-keys (:configuration %)
                                       [:api :mode :workload :threads])
                         (:results report))]
    (into {}
          (mapcat
            (fn [[{:keys [api mode workload threads]} trials]]
              (let [k (str/join "/" [(name api) (name mode)
                                     (name workload) threads])]
                [[(str k "/ops-per-sec")
                  (median (map #(get-in % [:measured :ops-per-second]) trials))]
                 [(str k "/p99/ms")
                  (/ (median (map #(get-in % [:measured :latency-us :p99])
                                  trials)) 1000.0)]]))
            groups))))

(defn write-metrics [label row]
  {(str label "/ops-per-sec") (:throughput-writes-sec row)
   (str label "/p99/ms") (get-in row [:completion-latency :p99-ms])})

(defn writes [scratch]
  (let [write (requiring-resolve 'datalevin-bench.core/write)
        mixed (requiring-resolve 'datalevin-bench.core/run-mixed-pass)
        cases [['dl-sync-wal 1 1] ['dl-sync-wal 1 8] ['dl-sync-wal 100 1]
               ['dl-async-wal 1 1] ['kv-sync-wal 1 1] ['kv-sync-wal 1 8]
               ['dl-sync 100 1] ['kv-sync 100 1]]]
    (apply merge
           (for [[task batch threads] cases]
             (let [label (str task "-b" batch "-t" threads)
                   wal?  (str/ends-with? (name task) "-wal")
                   trial
                   (fn [i]
                     (let [dir  (io/file scratch label (str i))
                           opts (cond-> {:f task :total 40000 :seed 42
                                         :report 0}
                                  wal? (assoc :durability-profile :strict))]
                       (write (assoc opts :base-dir (str dir) :batch batch
                                     :threads threads))
                       (let [row (:measurement
                                  (edn/read-string
                                    (slurp (io/file dir "results.edn"))))]
                         (cond-> (write-metrics label row)
                           (and wal? (= 1 batch threads))
                           (merge (write-metrics
                                    (str task "/mixed")
                                    (mixed (assoc opts :dir (:target row)
                                                  :initial-total 40000))))))))]
               (median-metrics (map trial (range 3))))))))

(defn tpcc [scratch]
  (let [run  (requiring-resolve 'datalevin-tpcc.datalevin/bench)
        rows (for [_ (range 3)]
               (let [result (run {:dir (str (io/file scratch "db")) :threads 4
                                  :warmup 1000 :txns 20000 :seed 42})]
                 (into {"new-order/tpmC" (:tpmc result)}
                       (for [[op stats] (:stats result)]
                         [(str (name op) "/p99/ms") (:p99 stats)]))))]
    (median-metrics rows)))

(defn tpch [db-dir workload data-dir]
  (let [queries (requiring-resolve 'datalevin-tpch.queries/workload-queries)
        config  ((requiring-resolve 'datalevin-tpch.common/workload)
                 {:workload workload :data-dir data-dir})
        forms   (queries config)]
    (with-open [conn (d/get-conn db-dir)]
      (measured-queries (sort (keys forms))
                        (fn [id] (d/q (get forms id) @conn))))))

(defn dsb [db-dir data-dir]
  (let [bench (requiring-resolve 'datalevin-tpcds.runner/bench)
        csv   (with-out-str
                (bench {:db-dir db-dir :data-dir data-dir :runs 3}))
        rows  (for [line (str/split-lines csv)
                    :when (str/starts-with? line "datalevin,")]
                (str/split line #","))]
    (when-not (= (* 3 480) (count rows))
      (throw (ex-info "Incomplete DSB timing report" {})))
    (into {} (for [[id runs] (group-by #(nth % 2) rows)]
               [(str id "/ms")
                (median (map #(parse-double (nth % 3)) runs))]))))

(defn stats [db-dir data-dir]
  (let [rows  (json/read-value (slurp (io/file data-dir "workload.json")))
        by-id (into (sorted-map) (map (juxt #(get % "id") identity)) rows)]
    (with-open [conn (d/get-conn db-dir)]
      (measured-queries
        (keys by-id)
        (fn [id]
          (let [{:strs [query answer]} (by-id id)
                limit  (timeout/to-deadline 120000)
                actual (binding [timeout/*deadline* limit]
                         (q/count-plan (edn/read-string query) @conn))]
            (when-not (= answer actual)
              (throw (ex-info "Incorrect STATS-CEB result" {:id id})))))))))

(let [[suite scratch db-dir data-dir] *command-line-args*
      metrics
      (binding [q/*cache?* false
                cache/*cache?* false
                u/*reservoir-sampling-seed* 396]
        (case suite
          "math" (math scratch)
          "job" (job db-dir)
          "ldbc" (ldbc scratch db-dir)
          "openrulebench" (openrules)
          "pokec" (pokec scratch db-dir data-dir)
          "temporel" (temporel db-dir)
          "idoc" (idoc)
          "ycsb" (ycsb)
          "write" (writes scratch)
          "tpcc" (tpcc scratch)
          "tpch" (tpch db-dir :tpch nil)
          "jcch" (tpch db-dir :jcch data-dir)
          "dsb" (dsb db-dir data-dir)
          "stats" (stats db-dir data-dir)))]
  (spit (io/file scratch "metrics.json") (json/write-value-as-string metrics))
  (shutdown-agents)
  (System/exit 0))

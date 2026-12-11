(ns datalevin-tpch.postgres
  "Load the benchmark tables into PostgreSQL and run the query set.

  PostgreSQL is optional: it requires a running server reachable through a JDBC
  URL. Connection settings come from JVM properties (`pg.url`, `pg.user`,
  `pg.pass`) or the options map."
  (:require
   [clojure.java.io :as io]
   [clojure.string :as s]
   [datalevin-tpch.common :as c]
   [datalevin-bench.host :as host])
  (:import
   [java.io File PipedReader PipedWriter]
   [java.sql Connection DriverManager SQLException]
   [org.postgresql PGConnection]
   [org.postgresql.copy CopyManager]))

(defn- conn-opts
  [{:keys [url user pass]} {:keys [workload]}]
  [(or url (System/getProperty "pg.url")
       (str "jdbc:postgresql://localhost:5432/" (if (= workload :jcch) "jcch"
                                                  "postgres")))
   (or user (System/getProperty "pg.user" (System/getenv "USER")))
   (or pass (System/getProperty "pg.pass" ""))])

(defn- get-connection ^Connection [opts]
  (DriverManager/getConnection (first opts) (second opts) (nth opts 2)))

(defn- strip-sql-comments [s] (s/replace s #"(?m)--[^\n]*" ""))

(defn- exec-sql-file! [^Connection conn ^File f]
  (with-open [stmt (.createStatement conn)]
    (doseq [ddl (->> (s/split (strip-sql-comments (slurp f)) #";\s*")
                     (map s/trim)
                     (remove s/blank?))]
      (.executeUpdate stmt ddl))))

(defn- strip-trailing-pipe [^String line]
  (if (and (pos? (.length line))
           (= \| (.charAt line (dec (.length line)))))
    (subs line 0 (dec (.length line)))
    line))

(defn- copy-tbl!
  "COPY a pipe-delimited .tbl file after removing the trailing delimiter that
  dbgen appends to every line. A pipe reader streams the rewrite so no
  intermediate file is created."
  [^Connection conn data-dir table]
  (let [mgr (CopyManager. (.unwrap conn PGConnection))
        ;; Reserve distinct control bytes for CSV quoting and NULL, so an
        ;; empty comment is stored as an empty string.
        sql (str "COPY " table " FROM STDIN WITH (FORMAT csv, DELIMITER '|',"
                 " QUOTE E'\\x01', NULL E'\\x02')")
        pr  (PipedReader.)
        pw  (PipedWriter. pr)
        producer
        (future
          (try
            (with-open [rdr (io/reader (c/tbl-file data-dir table))]
              (doseq [line (line-seq rdr)]
                (.write pw (str (strip-trailing-pipe line) "\n"))))
            (finally
              (.close pw))))]
    (.copyIn mgr sql pr)
    @producer))

(defn db
  "Load the selected workload into PostgreSQL.

  Options:
    :workload :jcch or :tpch (default :jcch)
    :data-dir directory containing generated tables
    :url  JDBC URL (default jdbc:postgresql://localhost:5432/jcch for JCC-H)
    :user PostgreSQL user (default $USER)
    :pass PostgreSQL password"
  [opts]
  (let [{:keys [data-dir] :as config} (c/workload opts)
        c-opts                        (conn-opts opts config)]
    (c/require-data! config)
    (with-open [conn (get-connection c-opts)]
      (with-open [stmt (.createStatement conn)]
        (doseq [t (reverse c/table-order)]
          (try (.executeUpdate stmt (str "DROP TABLE IF EXISTS " t " CASCADE"))
               (catch Exception _))))
      (println "Creating schema...")
      (exec-sql-file! conn (io/file (c/data-dir) "schema-postgres.sql"))
      (let [t0 (System/nanoTime)]
        (doseq [table c/table-order]
          (println "  Loading" table "...")
          (copy-tbl! conn data-dir table))
        (println (format "Load time: %.2fs"
                         (/ (- (System/nanoTime) t0) 1.0e9))))
      (println "Creating indexes...")
      (exec-sql-file! conn (io/file (c/data-dir) "indexes-postgres.sql"))
      (println "Running ANALYZE...")
      (with-open [stmt (.createStatement conn)]
        (.executeUpdate stmt "ANALYZE")))
    (println "Done. Data loaded into PostgreSQL."))
  (shutdown-agents)
  (System/exit 0))

;; ---------------------------------------------------------------------------
;; Benchmark

(defn- query-numbers
  [queries]
  (cond
    (or (nil? queries) (= queries :all)) (range 1 23)
    (sequential? queries) (map long queries)
    :else (throw (ex-info "Unsupported :queries value" {:queries queries}))))

(defn- run-one [^Connection conn sql]
  (try
    (with-open [stmt (.createStatement conn)
                rs   (.executeQuery stmt sql)]
      (when-not (.next rs)
        (throw (ex-info "EXPLAIN returned no plan" {})))
      (let [json      (.getString rs 1)
            plan-time (second (re-find #"\"Planning Time\": ([0-9.]+)" json))
            exec-time (second (re-find #"\"Execution Time\": ([0-9.]+)" json))]
        (println (str plan-time " + " exec-time " ms"))
        [plan-time exec-time]))
    (catch Exception e
      (if (and (instance? SQLException e)
               (= "57014" (.getSQLState ^SQLException e)))
        (do (println "TIMEOUT") ["timeout" ""])
        (do (println "ERROR:" (.getMessage e)) ["error" ""])))))

(defn bench
  "Run the selected PostgreSQL workload using EXPLAIN (ANALYZE, FORMAT JSON).

  Options:
    :workload :jcch or :tpch (default :jcch)
    :data-dir directory containing generated query inputs
    :url      JDBC URL
    :user     PostgreSQL user
    :pass     PostgreSQL password
    :queries  vector of query numbers, or :all
    :timeout  per-query timeout in seconds (default 120)
    :out      CSV output path (default \"jcch_postgres_pass.csv\" for JCC-H)"
  [{:keys [out queries] :as opts}]
  (let [config     (c/workload opts)
        out        (or out (c/timing-file config "postgres"))
        c-opts     (conn-opts opts config)
        timeout-ms (c/benchmark-timeout-ms opts)]
    (host/with-paused-media
      (with-open [conn (get-connection c-opts)
                  w    (io/writer (c/project-file out))]
        (with-open [stmt (.createStatement conn)]
          (.execute stmt (str "SET statement_timeout = " timeout-ms)))
        (c/write-timing-row! w ["Query" "Planning (ms)" "Execution (ms)"])
        (doseq [n (query-numbers queries)]
          (let [sql (str "EXPLAIN (ANALYZE, FORMAT JSON) "
                         (s/replace (s/trim (c/query-sql config :postgres n))
                                    #";\s*$" ""))]
            (print (format "  q%-2d ... " n)) (flush)
            (c/write-timing-row! w (into [n] (run-one conn sql)))))))
    (println "Results written to" out))
  (shutdown-agents)
  (System/exit 0))

(defn -main
  [& args]
  (bench (if (seq args) {:out (first args)} {})))

(ns datalevin-tpch.sqlite
  "Load the benchmark tables into SQLite and run the SQLite-dialect query set.

  SQLite is the local reference implementation: its results are the oracle the
  Datalevin translations are checked against. It uses WAL and a memory map for
  read performance, matching the JOB-bench SQLite runner."
  (:require
   [clojure.java.io :as io]
   [clojure.string :as s]
   [datalevin-tpch.common :as c]
   [datalevin-bench.host :as host])
  (:import
   [java.io File]
   [java.sql Connection DriverManager]
   [java.util.concurrent Executors TimeUnit TimeoutException]))

(defn- db-url [^File f] (str "jdbc:sqlite:" (.getPath f)))

(defn- strip-sql-comments
  [s]
  (s/replace s #"(?m)--[^\n]*" ""))

(defn- exec-sql-file!
  [^Connection conn ^File f]
  (with-open [stmt (.createStatement conn)]
    (doseq [ddl (->> (s/split (strip-sql-comments (slurp f)) #";\s*")
                     (map s/trim)
                     (remove s/blank?))]
      (.executeUpdate stmt ddl))))

(defn- set-param!
  [^java.sql.PreparedStatement ps idx t ^String v]
  (case t
    :long   (.setLong ps idx (Long/parseLong v))
    :double (.setDouble ps idx (Double/parseDouble v))
    (.setString ps idx v)))

(defn- load-table!
  [^Connection conn data-dir table]
  (let [{:keys [columns types]}
        (c/table-specs table)
        n            (count columns)
        placeholders (s/join "," (repeat n "?"))
        sql          (str "INSERT INTO " table " VALUES (" placeholders ")")
        t0           (System/nanoTime)
        cnt          (atom 0)]
    (c/tbl-rows
     data-dir table
     (fn [rows]
       (with-open [ps (.prepareStatement conn sql)]
         (doseq [row rows]
           (dotimes [i n]
             (set-param! ps (inc i) (nth types i) (nth row i)))
           (.addBatch ps)
           (when (zero? (mod (swap! cnt inc) 10000))
             (.executeBatch ps)))
         (.executeBatch ps))))
    (println (format "  %-9s %10d rows  %6.2fs" table @cnt
                     (/ (- (System/nanoTime) t0) 1.0e9)))))

(defn db
  "Load the selected workload into a fresh SQLite database.

  Options:
    :workload :jcch or :tpch (default :jcch)
    :data-dir directory containing generated tables
    :path     database file (default \"jcch.sqlite.db\" for JCC-H)"
  [{:keys [path] :as opts}]
  (let [{:keys [data-dir] :as config}
        (c/workload opts)
        f (c/project-file (or path (c/sqlite-name config)))]
    (c/require-data! config)
    (when (.exists f)
      (println "Deleting existing" (.getPath f))
      (.delete f))
    (with-open [conn (DriverManager/getConnection (db-url f))]
      (println "Creating schema...")
      (exec-sql-file! conn (io/file (c/data-dir) "schema-sqlite.sql"))
      (.setAutoCommit conn false)
      (let [t0 (System/nanoTime)]
        (doseq [table c/table-order]
          (load-table! conn data-dir table))
        (.commit conn)
        (println (format "Load time: %.2fs"
                         (/ (- (System/nanoTime) t0) 1.0e9))))
      (.setAutoCommit conn true)
      (println "Creating indexes...")
      (exec-sql-file! conn (io/file (c/data-dir) "indexes-sqlite.sql"))
      (println "Running ANALYZE...")
      (with-open [stmt (.createStatement conn)]
        (.executeUpdate stmt "ANALYZE")))
    (println "Done. SQLite database created at" (.getPath f)))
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

(defn bench
  "Run the selected SQLite workload and write a CSV timing report.

  Options:
    :workload :jcch or :tpch (default :jcch)
    :data-dir directory containing generated query inputs
    :path     database file (default \"jcch.sqlite.db\" for JCC-H)
    :queries  vector of query numbers, or :all
    :out      CSV output path (default \"jcch_sqlite_pass.csv\" for JCC-H)
    :timeout  per-query timeout in seconds (default 120)"
  [{:keys [path queries out] :as opts}]
  (let [config     (c/workload opts)
        out        (or out (c/timing-file config "sqlite"))
        timeout-ms (c/benchmark-timeout-ms opts)
        f          (c/project-file (or path (c/sqlite-name config)))]
    (when-not (.isFile f)
      (throw (ex-info "Benchmark database missing. Run :sqlite-db."
                      {:path (.getPath f) :workload (:workload config)})))
    (host/with-paused-media
      (with-open [conn (DriverManager/getConnection (db-url f))
                  w    (io/writer (c/project-file out))]
      (with-open [stmt (.createStatement conn)]
        (.execute stmt "PRAGMA journal_mode=WAL")
        (.execute stmt "PRAGMA mmap_size=1073741824")
        ;; SQLite's LIKE is case-insensitive for ASCII by default; TPC-H and
        ;; PostgreSQL require case-sensitive matching, and Datalevin's `like`
        ;; is case-sensitive.
        (.execute stmt "PRAGMA case_sensitive_like=ON"))
      (let [pool (Executors/newSingleThreadExecutor)]
        (try
          (c/write-timing-row! w ["Query" "Rows" "Wall (ms)"])
          (doseq [n (query-numbers queries)]
            (let [sql  (c/query-sql config :sqlite n)
                  stmt (.createStatement conn)
                  fut  (.submit pool
                                ^Callable
                                (fn []
                                  (let [t0   (System/nanoTime)
                                        rs   (.executeQuery stmt sql)
                                        rows (loop [k 0] (if (.next rs)
                                                           (recur (inc k)) k))]
                                    (.close rs)
                                    [rows (/ (- (System/nanoTime) t0)
                                             1.0e6)])))]
              (print (format "  q%-2d ... " n)) (flush)
              (let [row
                    (try
                      (let [[rows ms] (.get fut timeout-ms
                                            TimeUnit/MILLISECONDS)]
                        (println (format "%,.1f ms (%d rows)" (double ms) rows))
                        [n rows (format "%.3f" (double ms))])
                      (catch TimeoutException _
                        (.cancel fut true)
                        (try (.cancel stmt) (catch Exception _))
                        (println "TIMEOUT")
                        [n "timeout" ""])
                      (catch Exception e
                        (println "ERROR:" (.getMessage e))
                        [n "error" ""])
                      (finally (.close stmt)))]
                (c/write-timing-row! w row))))
          (finally
            (.shutdown pool))))))
    (println "Results written to" out))
  (shutdown-agents)
  (System/exit 0))

(defn -main
  [& args]
  (bench (if (seq args) {:out (first args)} {})))

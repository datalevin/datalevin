(ns temporel-bench.duckdb
  (:require
   [clojure.string :as str]
   [temporel-bench.core :as bench])
  (:import
   [java.sql Connection DriverManager PreparedStatement]))

(defn- load-data! [^Connection conn rows]
  (with-open [stmt (.createStatement conn)]
    (.execute stmt "SET threads = 1")
    (.execute stmt "CREATE TABLE samples (
                      i INTEGER PRIMARY KEY, v BIGINT,
                      initial DOUBLE, factor DOUBLE, x INTEGER, y INTEGER)"))
  (with-open [stmt (.prepareStatement conn
                     "INSERT INTO samples VALUES (?, ?, ?, ?, ?, ?)")]
    (doseq [{:keys [db/id v initial factor x y]} rows]
      (.setInt stmt 1 id)
      (.setLong stmt 2 v)
      (.setDouble stmt 3 initial)
      (.setDouble stmt 4 factor)
      (.setInt stmt 5 x)
      (.setInt stmt 6 y)
      (.addBatch stmt))
    (.executeBatch stmt)))

(defn sql [task parameter variant]
  (let [suffix (when (= variant :window) "-window")
        source (slurp (str "sql/" (name task) suffix ".sql"))]
    (cond-> (-> source
                (str/replace "PREV " (str (dec parameter) " "))
                (str/replace #"WIDTH|STEPS" (str parameter)))
      (= variant :recursive) (str/replace #" USING KEY \(\w+\)" ""))))

(defn- fetch [^PreparedStatement stmt]
  (with-open [rs (.executeQuery stmt)]
    (let [cols (.getColumnCount (.getMetaData rs))]
      (loop [rows (transient [])]
        (if (.next rs)
          (recur (conj! rows
                        (cond-> [(.getObject rs 1) (.getObject rs 2)]
                          (= cols 3) (conj (.getObject rs 3)))))
          (persistent! rows))))))

(defn run-rows [rows]
  (with-open [conn (DriverManager/getConnection "jdbc:duckdb:")]
    (load-data! conn rows)
    (vec
      (for [[task parameter] bench/cases
            :let [window? (#{:win-sum :win-zscore} task)
                  answer  (bench/expected rows task parameter)]
            variant [:recursive (if window? :window :keyed)]
            :let [query (sql task parameter variant)]]
        (with-open [stmt (.prepareStatement conn query)]
          (.setQueryTimeout stmt 30)
          (let [run #(fetch stmt)]
            (assoc (bench/measure (count rows) task parameter answer
                                  #(bench/timed run))
                   :engine :duckdb :variant variant)))))))

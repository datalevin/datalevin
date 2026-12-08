(ns datalevin-tpcds.runner
  (:require
   [clojure.edn :as edn]
   [clojure.java.io :as io]
   [clojure.string :as str]
   [datalevin.core :as d]
   [datalevin.query :as dq]
   [datalevin.query.cache :as cache]
   [datalevin-tpcds.data :as data]
   [datalevin-tpcds.query :as query])
  (:import
   [java.io File InputStream]
   [java.math BigDecimal]
   [java.sql Connection DriverManager PreparedStatement Statement]
   [org.postgresql PGConnection]))

(def ^:private engines [:datalevin :sqlite :postgres])

(defn- elapsed-seconds [start]
  (/ (- (System/nanoTime) start) 1.0e9))

(defn- config [{:keys [data-dir db-dir sqlite-file url user pass]
                :or {data-dir "data/sf1"} :as opts}]
  (let [workload (data/read-workload data-dir)
        source   (select-keys (:manifest workload) [:revision :scale])
        db-base  (io/file "db" (str "sf" (:scale source)))]
    (merge opts
           {:workload workload :queries (query/workload-queries workload)
            :source source
            :db-dir (io/file (or db-dir (io/file db-base "datalevin")))
            :sqlite-file (io/file (or sqlite-file
                                      (io/file db-base "sqlite.db")))
            :url (or url (System/getenv "DSB_PG_URL")
                     "jdbc:postgresql://localhost:5432/dsb")
            :user (or user (System/getenv "DSB_PG_USER")
                      (System/getProperty "user.name"))
            :pass (or pass (System/getenv "DSB_PG_PASSWORD") "")})))

(defn- require-new-file! [^File path]
  (when (.exists path)
    (throw (ex-info "Choose a fresh database path" {:path (str path)})))
  (io/make-parents path))

(defn- load-datalog-table [db workload table columns]
  (let [row-count
        (volatile! 0)
        base    (get-in workload [:bases table])
        primary (first (keep-indexed #(when (:primary? %2) %1)
                                     (get-in workload [:tables table])))
        start   (System/nanoTime)
        xf      (comp
                 (map-indexed
                  (fn [i ^objects row]
                    (let [n   (inc i)
                          k   (if primary (Long/parseLong (aget row primary)) n)
                          eid (data/entity-id base k)]
                      (vreset! row-count n)
                      (into []
                            (keep (fn [[index {:keys [attr] :as spec}]]
                                    (when-some [value (data/parse-field
                                                        spec (aget row index))]
                                      (d/datom eid attr (if (:reference spec)
                                                          (data/entity-id
                                                            (:base spec) value)
                                                          value)))))
                            columns))))
                 cat)
        db      (data/with-rows workload table #(d/fill-db db (eduction xf %)))]
    (println (format "  %-24s %9d rows  %7.2fs"
                     table @row-count (elapsed-seconds start)))
    db))

(defn- load-datalevin! [{:keys [db-dir workload queries source mapsize]
                         :or {mapsize 32768}}]
  (require-new-file! db-dir)
  (let [attrs  (into #{} (mapcat :attrs) queries)
        tables (keep (fn [[table columns]]
                       (let [used (filterv (fn [[_ col]]
                                             (or (:primary? col)
                                                 (attrs (:attr col))))
                                           (map-indexed vector columns))]
                         (when (seq used) [table used])))
                     (:tables workload))
        schema (into {}
                     (for [[_ columns] tables
                           [_ {:keys [attr type reference]}] columns]
                       [attr {:db/valueType (if reference :db.type/ref
                                              (case type
                                                (:long :date) :db.type/long
                                                :double :db.type/double
                                                :string :db.type/string))}]))
        db     (d/empty-db (str db-dir) schema {:closed-schema? true
                                               :kv-opts {:mapsize mapsize}})]
    (try
      (let [loaded (reduce (fn [current [table columns]]
                             (load-datalog-table current workload table
                                                 columns))
                           db tables)]
        (println "Analyzing Datalevin")
        (d/analyze loaded))
      (finally (d/close-db db))))
  (spit (io/file db-dir "dsb-source.edn")
        (pr-str (assoc source :encoding :references-v1))))

(defn- sql-connection ^Connection [engine {:keys [sqlite-file url user pass]}]
  (case engine
    :sqlite (DriverManager/getConnection (str "jdbc:sqlite:" sqlite-file))
    :postgres (DriverManager/getConnection url user pass)))

(defn- sql! [^Statement stmt ^String sql]
  (.execute stmt sql))

(defn- copy-postgres-table! [^Connection conn workload table]
  (let [copy (.getCopyAPI ^PGConnection (.unwrap conn PGConnection))
        sql  (str "COPY " table
                  " FROM STDIN (FORMAT csv, DELIMITER '|', QUOTE E'\\x01')")]
    (with-open [^InputStream in
                (io/input-stream (data/data-file workload table))]
      (.copyIn copy sql in))))

(defn- insert-sqlite-table! [^Connection conn workload table columns]
  (let [width (count columns)
        sql   (str "INSERT INTO " table " VALUES ("
                   (str/join "," (repeat width "?")) ")")]
    (with-open [^PreparedStatement stmt (.prepareStatement conn sql)]
      (let [append (fn [n ^objects row]
                     (dotimes [i width]
                       (.setObject stmt (inc i)
                                   (data/parse-field (columns i) (aget row i))))
                     (.addBatch stmt)
                     (let [n (inc n)]
                       (when (zero? (mod n 4096))
                         (.executeBatch stmt))
                       n))
            n      (data/with-rows workload table #(reduce append 0 %))]
        (.executeBatch stmt)
        n))))

(defn- load-sql! [engine {:keys [sqlite-file workload queries source] :as opts}]
  (when (= engine :sqlite) (require-new-file! sqlite-file))
  (with-open [conn (sql-connection engine opts)
              stmt (.createStatement conn)]
    (.setAutoCommit conn false)
    (try
      (doseq [ddl (:ddl workload)] (sql! stmt ddl))
      (doseq [[table columns] (:tables workload)]
        (let [start
              (System/nanoTime)
              n (case engine
                  :postgres (copy-postgres-table! conn workload table)
                  :sqlite (insert-sqlite-table! conn workload table columns))]
          (println (format "  %-24s %9d rows  %7.2fs" table n
                           (elapsed-seconds start)))))
      (println "Indexing filter and join columns")
      (doseq [attr (sort (into #{} (mapcat :filter-attrs) queries))]
        (sql! stmt (format "CREATE INDEX dsb_%s ON %s (%s)"
                           (name attr) (namespace attr) (name attr))))
      (sql! stmt "CREATE TABLE dsb_source (manifest varchar(255) NOT NULL)")
      (with-open [^PreparedStatement insert
                  (.prepareStatement conn "INSERT INTO dsb_source VALUES (?)")]
        (.setString insert 1 (pr-str source))
        (.executeUpdate insert))
      (println "Analyzing" (name engine))
      (sql! stmt "ANALYZE")
      (.commit conn)
      (catch Throwable ex
        (.rollback conn)
        (throw ex)))))

(defn load-db
  "Load the DSB workload with :engine :datalevin, :sqlite, or :postgres."
  [{:keys [engine] :or {engine :datalevin} :as opts}]
  (let [opts  (config opts)
        start (System/nanoTime)]
    (case engine
      :datalevin (load-datalevin! opts)
      (:sqlite :postgres) (load-sql! engine opts)
      (throw (ex-info "Unknown benchmark engine" {:engine engine})))
    (println (format "%s load complete in %.2fs" (name engine)
                     (elapsed-seconds start)))))

(defn- sql-row [^Statement stmt ^String sql]
  (with-open [rs (.executeQuery stmt sql)]
    (when-not (.next rs)
      (throw (ex-info "Expected a SQL MIN result row" {:sql sql})))
    (let [n   (.getColumnCount (.getMetaData rs))
          row (mapv #(.getObject rs (int %)) (range 1 (inc n)))]
      (when (.next rs)
        (throw (ex-info "Expected a single SQL MIN result row" {:sql sql})))
      row)))

(defn- check-source! [engine expected actual]
  (when-not (= expected actual)
    (throw (ex-info "The database was built from a different DSB source"
                    {:engine engine :expected expected :actual actual}))))

(defn- with-engine [engine {:keys [source db-dir sqlite-file] :as opts} f]
  (case engine
    :datalevin
    (let [manifest (io/file db-dir "dsb-source.edn")]
      (when-not (.isFile manifest)
        (throw (ex-info "Load the Datalevin database first" {:db-dir db-dir})))
      (let [stored (edn/read-string (slurp manifest))]
        (when-not (= :references-v1 (:encoding stored))
          (throw
            (ex-info "Load a fresh DSB Datalevin database with reference keys"
                     {:db-dir db-dir :stored stored})))
        (check-source! engine source (dissoc stored :encoding)))
      (let [db (d/empty-db (str db-dir))]
        (try
          (binding [dq/*cache?*    false
                    cache/*cache?* false]
            (f (fn [{:keys [datalog nullable projection-bases]}]
                 (query/minimum-row nullable projection-bases
                                    (d/q datalog db)))))
          (finally (d/close-db db)))))

    (:sqlite :postgres)
    (do
      (when (and (= engine :sqlite)
                 (not (.isFile ^File sqlite-file)))
        (throw (ex-info "Load the SQLite database first"
                        {:sqlite-file sqlite-file})))
      (with-open [conn (sql-connection engine opts)
                  stmt (.createStatement conn)]
        (check-source! engine source
                       (edn/read-string
                         (first
                           (sql-row stmt "SELECT manifest FROM dsb_source"))))
        (f #(sql-row stmt (engine %)))))

    (throw (ex-info "Unknown benchmark engine" {:engine engine}))))

(defn- select-queries [{:keys [queries] :as opts} query-ids]
  (if (or (nil? query-ids) (= :all query-ids))
    opts
    (let [ids      (set query-ids)
          selected (filterv #(ids (:id %)) queries)]
      (when (or (empty? selected) (not= ids (set (map :id selected))))
        (throw (ex-info "Choose IDs from the DSB SPJ suite"
                        {:queries query-ids :available query/query-ids})))
      (assoc opts :queries selected))))

(defn bench
  "Run full warmup passes, then print a CSV row per measured query instance."
  [{:keys [engine warmup runs queries]
    :or {engine :datalevin warmup 1 runs 1} :as opts}]
  (when-not (and (nat-int? warmup)
                 (pos-int? runs))
    (throw (ex-info "Expected a nonnegative warmup count and positive run count"
                    {:warmup warmup :runs runs})))
  (let [{:keys [queries] :as opts} (select-queries (config opts) queries)]
    (with-engine
      engine opts
      (fn [run-query]
        (dotimes [_ warmup]
          (doseq [q queries] (run-query q)))
        (println "engine,run,query,elapsed_ms")
        (dotimes [run runs]
          (doseq [{:keys [label] :as q} queries]
            (let [start (System/nanoTime)]
              (run-query q)
              (println (format "%s,%d,%s,%.3f"
                               (name engine) (inc run) label
                               (* 1000.0 (elapsed-seconds start)))))))))))

(defn- comparable-row [row]
  (mapv (fn [v]
          (cond
            (number? v) (.stripTrailingZeros ^BigDecimal (bigdec v))
            (string? v) (str/trimr v)
            :else v))
        row))

(defn verify-answers
  "Check every generated Datalevin binding against an EDN map of SQL answers."
  [{:keys [answers-file] :as opts}]
  (let [{:keys [queries] :as opts} (config opts)
        answers                    (edn/read-string (slurp answers-file))
        labels                     (set (map :label queries))
        expected-labels            (set (keys answers))]
    (when-not (and (seq queries)
                   (= labels expected-labels)
                   (= (count labels) (count queries)))
      (throw (ex-info "DSB query bindings differ from the SQL answer fixture"
                      {:queries (count queries)
                       :missing-queries (sort (remove labels expected-labels))
                       :missing-answers (sort
                                          (remove expected-labels labels))})))
    (with-engine :datalevin opts
      (fn [run-query]
        (doseq [{:keys [label] :as q} queries]
          (let [expected (comparable-row (get answers label))
                actual   (comparable-row (run-query q))]
            (when-not (= expected actual)
              (throw (ex-info (str "DSB result mismatch for " label)
                              {:query label :expected expected
                               :actual actual})))))))
    (println (count queries) "DSB query instances matched their SQL answers.")))

(defn verify
  "Compare every selected result with the original PostgreSQL SQL."
  [{:keys [queries] :as opts}]
  (let [{:keys [queries] :as opts}
        (select-queries (config opts) queries)
        results (into {}
                      (for [engine engines]
                        (do
                          (println "Reading DSB results from" (name engine))
                          [engine
                           (with-engine engine opts
                             (fn [run-query]
                               (mapv #(comparable-row (run-query %))
                                     queries)))])))]
    (doseq [[i {:keys [label]}] (map-indexed vector queries)]
      (let [rows (update-vals results #(nth % i))]
        (when-not (apply = (vals rows))
          (throw (ex-info "DSB result mismatch" {:query label :results rows})))
        (println label "OK")))
    (println (count queries)
             "DSB query instances agree across all three engines.")))

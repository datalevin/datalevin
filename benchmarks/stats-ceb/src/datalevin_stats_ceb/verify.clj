(ns datalevin-stats-ceb.verify
  (:require
   [clojure.edn :as edn]
   [clojure.java.io :as io]
   [clojure.string :as str]
   [datalevin.core :as d]
   [datalevin.query :as q]
   [datalevin.query.cache :as cache]
   [datalevin.query.execute :as execute]
   [datalevin.query.plan :as plan]
   [datalevin.timeout :as timeout]
   [datalevin.util :as u]
   [jsonista.core :as json])
  (:import
   [java.lang AutoCloseable]))

(defn- read-json [root name]
  (json/read-value (slurp (io/file root name))))

(defn- schema [tables]
  (into {}
        (for [[table metadata] tables
              column (metadata "columns")]
          [(keyword table column)
           (cond-> {:db/valueType (if (contains? (metadata "references") column)
                                    :db.type/ref :db.type/long)}
             (= column "Id") (assoc :db/unique :db.unique/identity))])))

(defn- row-datoms [attrs line]
  (let [[entity & fields] (str/split line #"\t" -1)
        eid               (parse-long entity)]
    (keep-indexed (fn [i field]
                    (when-not (empty? field)
                      (d/datom eid (attrs i) (parse-long field))))
                  fields)))

(defn- load-tables! [conn root tables]
  (doseq [[table metadata] (sort tables)]
    (let [attrs    (mapv #(keyword table %) (metadata "columns"))
          expected (metadata "rows")]
      (with-open [reader (io/reader (io/file root (str table ".tsv")))]
        (doseq [batch (partition-all 10000 (line-seq reader))]
          (d/fill-db @conn (into [] (mapcat #(row-datoms attrs %)) batch))))
      (let [actual (d/count-datoms @conn nil (keyword table "Id") nil)]
        (when-not (= expected actual)
          (throw (ex-info "STATS-CEB table row count mismatch"
                          {:table table :expected expected
                           :actual actual})))))))

(defn verify-count! [db {:strs [id query answer]}]
  (let [actual (try
                 (binding [timeout/*deadline* (timeout/to-deadline 120000)]
                   (execute/count-plan* (cache/parsed-q (edn/read-string query))
                                        [db]))
                 (catch Exception e
                   (throw (ex-info (str "STATS-CEB binding " id " failed")
                                   {:binding id} e))))]
    (when-not (= answer actual)
      (throw (ex-info (str "STATS-CEB binding " id " expected " answer
                           " rows, counted " actual)
                      {:binding id :expected answer :actual actual})))))

(defn- verify! [root]
  (let [tables   (read-json root "tables.json")
        workload (read-json root "workload.json")
        db-dir   (io/file root "db")]
    (when-not (= (range 1 147) (map #(get % "id") workload))
      (throw (ex-info "Expected all 146 STATS-CEB bindings" {})))
    (when (.exists db-dir)
      (throw (ex-info "STATS-CEB verification requires a fresh database"
                      {:dir (str db-dir)})))
    (with-open [^AutoCloseable conn
                (d/create-conn (str db-dir) (schema tables)
                               {:background-sampling? false})]
      (load-tables! conn root tables)
      (let [db @conn]
        (binding [q/*cache?*                  false
                  u/*reservoir-sampling-seed* 396]
          (doseq [query workload]
            (verify-count! db query)))))
    (println "Verified all" (count workload) "STATS-CEB counts.")))

(defn -main [root]
  (try
    (verify! root)
    (finally
      (plan/shutdown-pipe-thread-pool!)
      (shutdown-agents))))

(ns datalevin-tpcds.data
  (:require [clojure.edn :as edn]
            [clojure.java.io :as io]
            [clojure.string :as str])
  (:import [java.io BufferedReader]
           [java.time LocalDate]
           [java.util.regex Pattern]
           [net.sf.jsqlparser.parser CCJSqlParserUtil]
           [net.sf.jsqlparser.statement.create.table ColDataType ColumnDefinition
            CreateTable]))

(defn epoch-day [^String date]
  (.toEpochDay (LocalDate/parse date)))

(defn read-workload [data-dir]
  (let [dir (io/file data-dir)
        manifest (io/file dir "workload.edn")]
    (when-not (.isFile manifest)
      (throw (ex-info "Generate the DSB workload with scripts/generate.sh first"
                      {:data-dir data-dir})))
    (let [ddl (into []
                    (remove #(= "dbgen_version" (.getName (.getTable ^CreateTable %))))
                    (CCJSqlParserUtil/parseStatements (slurp (io/file dir "schema.sql"))))
          tables
          (into (sorted-map)
                (for [^CreateTable table ddl
                      :let [name (.getName (.getTable table))]]
                  [name
                   (mapv (fn [^ColumnDefinition col]
                           (let [column (.getColumnName col)]
                             {:name column
                              :attr (keyword name column)
                              :nullable? (not (some #{"NOT"}
                                                    (map str/upper-case (.getColumnSpecs col))))
                              :type (case (str/lower-case
                                           (.getDataType ^ColDataType (.getColDataType col)))
                                      ("integer" "bigint") :long
                                      ("decimal" "numeric") :double
                                      ("char" "varchar") :string
                                      "date" :date)}))
                         (.getColumnDefinitions table))]))]
      {:dir dir :manifest (edn/read-string (slurp manifest))
       :ddl (mapv str ddl) :tables tables})))

(defn data-file [workload table]
  (io/file (:dir workload) (str table ".dat")))

(defn parse-field [{:keys [type]} ^String field]
  (when-not (.isEmpty field)
    (case type
      :long (Long/parseLong field)
      :double (Double/parseDouble field)
      :date (epoch-day field)
      :string (str/trimr field))))

(def ^:private ^Pattern delimiter #"\|")

(defn with-rows
  "Read the DSB generator's pipe-delimited rows without retaining the input."
  [workload table f]
  (let [file (data-file workload table)
        width (count (get-in workload [:tables table]))
        readers (volatile! [])
        lines (reify Iterable
                (iterator [_]
                  (let [^BufferedReader reader (io/reader file)]
                    (vswap! readers conj reader)
                    (.iterator (.lines reader)))))
        split (map (fn [^String line]
                     (let [^objects fields (.split delimiter line -1)]
                       (when-not (= width (alength fields))
                         (throw (ex-info "Unexpected DSB row width"
                                         {:table table :expected width :actual (alength fields)})))
                       fields)))]
    (try
      (f (eduction split lines))
      (finally
        (doseq [^BufferedReader reader @readers] (.close reader))))))

(ns datalevin-tpch.jcch
  "Read a dbgen/qgen data set and adapt its query stream to each SQL dialect."
  (:require
   [clojure.java.io :as io]
   [clojure.string :as str])
  (:import
   [java.time LocalDate]))

(defn shift-date
  [date unit amount]
  (let [date (LocalDate/parse date)]
    (str (case unit
           "day" (.plusDays date (long amount))
           "month" (.plusMonths date (long amount))
           "year" (.plusYears date (long amount))))))

(defn parameters
  [dir]
  (let [file (io/file dir "parameters.tsv")]
    (when-not (.isFile file)
      (throw
        (ex-info "Missing JCC-H query parameters. Run scripts/generate-data.sh."
                 {:file (.getPath file)})))
    (let [rows   (str/split-lines (slurp file))
          params (into {} (map (fn [row]
                                 (let [[n & values] (str/split row #"\t")]
                                   [(parse-long n) (vec values)]))) rows)]
      (when-not (and (= 22 (count rows))
                     (= (set (range 1 23)) (set (keys params))))
        (throw (ex-info "Expected one JCC-H parameter row for each query"
                        {:file (.getPath file)})))
      params)))

(defn- inline-revenue-view
  "Turn Q15 into one SQL statement for JDBC and EXPLAIN."
  [sql]
  (if-let [[_ columns revenue query]
           (re-matches (re-pattern
                         (clojure.core/str
                           "(?is)\\s*create view revenue0 (\\([^)]*\\)) "
                           "as\\s+(.*?);\\s*(select.*?;)\\s*drop view "
                           "revenue0;\\s*")) sql)]
    (str "with revenue0 " columns " as (\n" revenue "\n)\n" query)
    (throw (ex-info "Unexpected JCC-H Q15 revenue view" {}))))

(defn- group-part-quantities
  "Evaluate Q17's threshold per part and keep groups with qualifying lines."
  [sql]
  (if-let [[_ predicates]
           (re-find (re-pattern
                      (clojure.core/str
                        "(?s)and (p_brand = '[^']+'\\s+and p_container = "
                        "'[^']+')\\s+and l_quantity <")) sql)]
    (str "with eligible_parts as (
  select p_partkey from part where " predicates "
), quantities as (
  select l_partkey, 0.2 * avg(l_quantity) as threshold
  from lineitem join eligible_parts on l_partkey = p_partkey
  group by l_partkey
  having min(l_quantity) < 0.2 * avg(l_quantity)
)
select sum(l.l_extendedprice) / 7.0 as avg_yearly
from lineitem l join quantities q on l.l_partkey = q.l_partkey
where l.l_quantity < q.threshold;")
    (throw (ex-info "Unexpected JCC-H Q17 part predicates" {}))))

(defn query-sql
  [dir dialect n]
  (let [raw   (slurp (io/file dir "queries" (str n ".sql")))
        limit (some-> (re-find #"(?m)^--#SET ROWS_FETCH (\d+)\s*$" raw)
                      second parse-long)
        sql   (-> raw
                  (str/replace #"(?m)^--[^\n]*\n?" "")
                  (str/replace #"\r" "")
                  (str/replace
                    (re-pattern
                      (clojure.core/str
                        "date '(\\d{4}-\\d{2}-\\d{2})' ([+-]) interval "
                        "'(\\d+)' (day|month|year)(?: \\(3\\))?"))
                    (fn [[_ date op amount unit]]
                      (str "date '" (shift-date date unit
                                                  (* (if (= op "-") -1 1)
                                                     (parse-long amount)))
                           "'")))
                  str/trim)
        sql   (case n
                13 (-> sql
                       (str/replace "count(o_orderkey)"
                                    "count(o_orderkey) as c_count")
                       (str/replace "as c_orders (c_custkey, c_count)"
                                    "as c_orders"))
                15 (inline-revenue-view sql)
                17 (group-part-quantities sql)
                sql)
        sql   (if (and limit
                       (pos? limit))
                (str/replace sql #";\s*$" (str "\nlimit " limit ";"))
                sql)]
    (case dialect
      :postgres sql
      :sqlite (-> sql
                  ;; SQL's decimal bounds must be rounded before SQLite
                  ;; compares them as double-precision numbers.
                  (cond-> (= n 6)
                    (str/replace #"(\d*\.\d+) ([+-]) 0\.01"
                                 (fn [[_ value op]]
                                   (str ((if (= op "-") - +)
                                          (bigdec value) 0.01M)))))
                  (str/replace #"date '(\d{4}-\d{2}-\d{2})'" "'$1'")
                  (str/replace #"extract\(year from (\w+)\)"
                               "cast(substr($1, 1, 4) as integer)")
                  (str/replace #"substring\((\w+) from 1 for 2\)"
                               "substr($1, 1, 2)")))))

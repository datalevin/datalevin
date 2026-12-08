(ns datalevin-tpcds.data
  (:require
   [clojure.edn :as edn]
   [clojure.java.io :as io]
   [clojure.string :as str])
  (:import
   [java.io BufferedReader]
   [java.time LocalDate]
   [java.util.regex Pattern]
   [net.sf.jsqlparser.parser CCJSqlParserUtil]
   [net.sf.jsqlparser.statement.create.table ColDataType
    ColumnDefinition
    CreateTable]))

(defn epoch-day [^String date]
  (.toEpochDay (LocalDate/parse date)))

;; Single-column dimension keys in the DSB schema. Fact tables, whose
;; declared keys are composite, receive independent row entities.
(def primary-keys
  {"customer_address" "ca_address_sk"
   "customer_demographics" "cd_demo_sk"
   "date_dim" "d_date_sk"
   "warehouse" "w_warehouse_sk"
   "ship_mode" "sm_ship_mode_sk"
   "time_dim" "t_time_sk"
   "reason" "r_reason_sk"
   "income_band" "ib_income_band_sk"
   "item" "i_item_sk"
   "store" "s_store_sk"
   "call_center" "cc_call_center_sk"
   "customer" "c_customer_sk"
   "web_site" "web_site_sk"
   "household_demographics" "hd_demo_sk"
   "web_page" "wp_web_page_sk"
   "promotion" "p_promo_sk"
   "catalog_page" "cp_catalog_page_sk"})

;; Group foreign-key columns by their declared destination. Column names are
;; unique across tables in this schema. Include the customer/review-date and
;; web-page/customer relationships omitted by the kit's RI script.
(def reference-targets
  (into {}
        (for [[table columns]
              {"call_center" ["cr_call_center_sk" "cs_call_center_sk"]
               "catalog_page" ["cr_catalog_page_sk" "cs_catalog_page_sk"]
               "customer" ["cr_refunded_customer_sk" "cr_returning_customer_sk"
                           "cs_bill_customer_sk" "cs_ship_customer_sk"
                "sr_customer_sk" "ss_customer_sk" "wp_customer_sk"
                           "wr_refunded_customer_sk"
                "wr_returning_customer_sk" "ws_bill_customer_sk"
                           "ws_ship_customer_sk"]
               "customer_address" ["c_current_addr_sk" "cr_refunded_addr_sk"
                                   "cr_returning_addr_sk" "cs_bill_addr_sk"
                "cs_ship_addr_sk" "sr_addr_sk" "ss_addr_sk"
                                   "wr_refunded_addr_sk"
                "wr_returning_addr_sk" "ws_bill_addr_sk" "ws_ship_addr_sk"]
               "customer_demographics" ["c_current_cdemo_sk"
                                        "cr_refunded_cdemo_sk"
                                        "cr_returning_cdemo_sk"
                                        "cs_bill_cdemo_sk"
                "cs_ship_cdemo_sk" "sr_cdemo_sk" "ss_cdemo_sk"
                                        "wr_refunded_cdemo_sk"
                "wr_returning_cdemo_sk" "ws_bill_cdemo_sk" "ws_ship_cdemo_sk"]
               "date_dim" ["c_first_sales_date_sk" "c_first_shipto_date_sk"
                           "c_last_review_date_sk" "cc_closed_date_sk"
                "cc_open_date_sk" "cp_end_date_sk" "cp_start_date_sk"
                           "cr_returned_date_sk"
                "cs_ship_date_sk" "cs_sold_date_sk" "inv_date_sk"
                           "p_end_date_sk"
                "p_start_date_sk" "s_closed_date_sk" "sr_returned_date_sk"
                           "ss_sold_date_sk"
                "web_close_date_sk" "web_open_date_sk" "wp_access_date_sk"
                           "wp_creation_date_sk"
                "wr_returned_date_sk" "ws_ship_date_sk" "ws_sold_date_sk"]
               "household_demographics" ["c_current_hdemo_sk"
                                         "cr_refunded_hdemo_sk"
                                         "cr_returning_hdemo_sk"
                                         "cs_bill_hdemo_sk"
                "cs_ship_hdemo_sk" "sr_hdemo_sk" "ss_hdemo_sk"
                                         "wr_refunded_hdemo_sk"
                "wr_returning_hdemo_sk" "ws_bill_hdemo_sk" "ws_ship_hdemo_sk"]
               "income_band" ["hd_income_band_sk"]
               "item" ["cr_item_sk" "cs_item_sk" "inv_item_sk" "p_item_sk"
                "sr_item_sk" "ss_item_sk" "wr_item_sk" "ws_item_sk"]
               "promotion" ["cs_promo_sk" "ss_promo_sk" "ws_promo_sk"]
               "reason" ["cr_reason_sk" "sr_reason_sk" "wr_reason_sk"]
               "ship_mode" ["cr_ship_mode_sk" "cs_ship_mode_sk"
                            "ws_ship_mode_sk"]
               "store" ["sr_store_sk" "ss_store_sk"]
               "time_dim" ["cr_returned_time_sk" "cs_sold_time_sk"
                           "sr_return_time_sk" "ss_sold_time_sk"
                "wr_returned_time_sk" "ws_sold_time_sk"]
               "warehouse" ["cr_warehouse_sk" "cs_warehouse_sk"
                            "inv_warehouse_sk" "ws_warehouse_sk"]
               "web_page" ["wr_web_page_sk" "ws_web_page_sk"]
               "web_site" ["ws_web_site_sk"]}
              column columns]
          [column table])))

(def ^:private key-stride (bit-shift-left 1 40))

(defn entity-id
  "Map one table's SQL key or fact ordinal into its disjoint entity range."
  ^long [^long base ^long key]
  (let [k (long key)]
    (when-not (<= (- (quot key-stride 2)) k (dec (quot key-stride 2)))
      (throw (ex-info "DSB key outside entity range" {:key k})))
    (+ (long base) k)))

(defn sql-key
  "Decode a dimension reference to the external SQL key, preserving a missing
  MIN."
  ^long [^long value ^long base]
  (if (= value Long/MAX_VALUE) value (- (long value) (long base))))

(defn read-workload [data-dir]
  (let [dir      (io/file data-dir)
        manifest (io/file dir "workload.edn")]
    (when-not (.isFile manifest)
      (throw (ex-info "Generate the DSB workload with scripts/generate.sh first"
                      {:data-dir data-dir})))
    (let [ddl   (into []
                      (remove #(= "dbgen_version"
                                  (.getName (.getTable ^CreateTable %))))
                      (CCJSqlParserUtil/parseStatements
                        (slurp (io/file dir "schema.sql"))))
          bases (zipmap (sort (map #(.getName (.getTable ^CreateTable %)) ddl))
                        (map #(* key-stride %) (iterate inc 1)))
          tables
          (into (sorted-map)
                (for [^CreateTable table ddl
                      :let [name (.getName (.getTable table))]]
                  [name
                   (mapv (fn [^ColumnDefinition col]
                           (let [column (.getColumnName col)
                                 target (reference-targets column)]
                             {:primary? (= column (primary-keys name))
                              :reference target :base (bases (or target name))
                              :name column
                              :attr (keyword name column)
                              :nullable? (not (some #{"NOT"}
                                                    (map str/upper-case
                                                         (.getColumnSpecs
                                                           col))))
                              :type (case (str/lower-case
                                           (.getDataType ^ColDataType
                                                         (.getColDataType col)))
                                      ("integer" "bigint") :long
                                      ("decimal" "numeric") :double
                                      ("char" "varchar") :string
                                      "date" :date)}))
                         (.getColumnDefinitions table))]))]
      {:dir dir :manifest (edn/read-string (slurp manifest))
       :ddl (mapv str ddl) :tables tables :bases bases})))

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
  (let [file    (data-file workload table)
        width   (count (get-in workload [:tables table]))
        readers (volatile! [])
        lines   (reify Iterable
                  (iterator [_]
                    (let [^BufferedReader reader (io/reader file)]
                      (vswap! readers conj reader)
                      (.iterator (.lines reader)))))
        split   (map (fn [^String line]
                       (let [^objects fields (.split delimiter line -1)]
                         (when-not (= width (alength fields))
                           (throw (ex-info "Unexpected DSB row width"
                                           {:table table :expected width
                                            :actual (alength fields)})))
                         fields)))]
    (try
      (f (eduction split lines))
      (finally
        (doseq [^BufferedReader reader @readers] (.close reader))))))

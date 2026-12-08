(ns datalevin-tpcc.payload-test
  (:require
   [clojure.java.io :as io]
   [clojure.string :as str]
   [clojure.test :refer [deftest is testing use-fixtures]]
   [datalevin.core :as d]
   [datalevin.util :as u]
   [datalevin-tpcc.common :as c]
   [datalevin-tpcc.datalevin :as datalevin]
   [datalevin-tpcc.generate :as g]
   [datalevin-tpcc.postgres :as postgres]
   [datalevin-tpcc.sqlite :as sqlite]
   [datalevin-tpcc.txns :as t]
   [datalevin-tpcc.test-data :as td])
  (:import
   [java.sql Connection DriverManager]
   [java.util Locale Locale$Category]))

(def ^:dynamic *test-dir* nil)

(use-fixtures :each
  (fn [f]
    (let [dir (u/tmp-dir (str "datalevin-tpcc-payload-" (random-uuid)))]
      (try
        (binding [*test-dir* dir] (f))
        (finally
          (when (.exists (u/file dir))
            (u/delete-files dir)))))))

(def ^:private old-data
  (apply str (take 500 (cycle "abcdefghijklmnopqrstuvwxyz"))))

(defn- dist-info [w item district]
  (format "W%02dI%02dD%02d%015d" w item district 0))

(defn- seed-rows []
  (let [customer (first (g/customer-rows 42 1))
        stock    (first (g/stock-rows 42 1))]
    {"warehouse" (for [row (g/warehouse-rows 42 2)]
                   (assoc row 2 (if (= 2 (first row)) 0.07 0.01)
                          3 (str "WAREHOUSE" (first row))))
     "district" (for [row (g/district-rows 42 2)]
                  (assoc row 3 (if (odd? (first row)) 0.13 0.0)
                         5 (str "DISTRICT" (first row))))
     "customer" (for [district (range 1 11)
                      [cid first-name credit data]
                      [[17 "ALICE" "BC" old-data]
                       [29 "ZOE" "GC" "good-credit-data"]]]
                  (assoc customer 0 cid 1 district 2 2 3 first-name 5 "SHARED"
                         13 credit 15 (if (= cid 17) 0.2 0.0) 20 data))
     "item" (mapv (fn [row price] (assoc row 2 (str "ITEM" (first row)) 3 price
                                         4 (if (= 1 (first row)) "xORIGINALx"
                                             "generic")))
                  (take 2 (g/item-rows 42)) [1.0 3.5])
     "stock" (for [w [1 2] item [1 2]]
               (reduce (fn [row district]
                         (assoc row (+ 2 district) (dist-info w item district)))
                       (assoc stock 0 item 1 w 2 100
                              16 (if (= w 2) "stockORIGINAL" "generic"))
                       (range 1 11)))}))

(deftest payment-payload-formatting
  (let [locale (Locale/getDefault Locale$Category/FORMAT)]
    (try
      (Locale/setDefault Locale$Category/FORMAT Locale/FRANCE)
      (is (= "11 22 33 44 55 12.34 | previous"
             (c/bad-credit-data 11 22 33 44 55 12.34 "previous"))
          (clojure.core/str
            "all five IDs retain their order and amounts always use a "
            "decimal point"))
      (let [prefix "11 22 33 44 55 1.00 | "
            data   (c/bad-credit-data 11 22 33 44 55 1.0 old-data)]
        (is (= 500 (count data)))
        (is (= (str prefix (subs old-data 0 (- 500 (count prefix)))) data)))
      (finally (Locale/setDefault Locale$Category/FORMAT locale))))
  (is (= "WAREHOUSE2    DISTRICT10"
         (c/payment-history-data "WAREHOUSE2" "DISTRICT10"))))

(defn- check-payloads!
  [{:keys [new-order! order-lines payment! customer-data history]}]
  (testing
    "New-Order returns the taxed, discounted total and stores raw line amounts"
    ;; Five lines total 50, with repeated items and local/remote supply.
    ;; Odd districts charge 13% tax, even districts charge none; home tax is
    ;; 7%, and only customer 17 has a 20% discount. Expected totals are fixed
    ;; independently of the shared production calculation.
    (doseq [district (range 1 11)
            [customer expected-total] (if (odd? district)
                                        [[17 48.0] [29 60.0]]
                                        [[17 42.8] [29 53.5]])]
      (let [lines  (mapv (fn [[w item]] {:supply-w w :i-id item :qty 5})
                         [[2 1] [1 1] [2 2] [1 2] [2 1]])
            result (new-order! {:w 2 :d district :c customer :ol lines})]
        (is (= :ok (:status result)))
        (is (c/close-enough? expected-total (:amount result)))
        (is (= {:id customer :last "SHARED" :credit (if (= customer 17) "BC"
                                                      "GC")
                :discount (if (= customer 17) 0.2 0.0)} (:customer result)))
        (is (= [0.07 (if (odd? district) 0.13 0.0) 5]
               ((juxt :w-tax :d-tax :ol-cnt) result)))
        (is (string? (:entry-d result)))
        (is (= [["ITEM1" "B" 1.0 5.0] ["ITEM1" "G" 1.0 5.0]
                ["ITEM2" "G" 3.5 17.5] ["ITEM2" "G" 3.5 17.5]
                ["ITEM1" "B" 1.0 5.0]]
               (mapv (juxt :item-name :brand :price :amount)
                     (:order-lines result))))
        (when (and (= district 1)
                   (= customer 17))
          (is (= [100 100 100 100 95] (mapv :stock-quantity
                                            (:order-lines result)))
              "each line reports stock read before its own update"))
        (is (= (mapv (fn [n {:keys [supply-w i-id]} amount]
                       [(inc n) i-id supply-w (dist-info supply-w i-id district)
                        amount])
                     (range) lines [5.0 5.0 17.5 17.5 5.0])
               (order-lines district (:o-id result)))
            (clojure.core/str
              "S_DIST_xx comes from the supplying stock row and ordering "
              "district")))))
  (testing
    "Payment stores selected IDs, amount, prior C_DATA, and current names"
    (let [expected-history (atom [])
          totals           (atom {})
          rows             (seed-rows)]
      (doseq [district [1 7 10]
              [input selected prefix]
              [[{:by-name? true :c 29 :amount 12.34} 17
                (str "17 " district " 2 " district " 2 12.34 | ")]
               [{:by-name? false :c 17 :amount 5000.0} 17
                (str "17 " district " 2 " district " 2 5000.00 | ")]
               [{:by-name? false :c 29 :amount 1.01} 29 nil]]]
        (let [before   (customer-data district selected)
              result   (payment! (merge {:w 2 :d district :last-name "SHARED"}
                                        input))
              after    (customer-data district selected)
              expected (if prefix (subs (str prefix before) 0 500) before)]
          (is (= :ok (:status result)))
          (is (= selected (:c result))
              "surname selection uses the real customer ID")
          (is (= expected after)
              "only bad-credit data is prepended and truncated")
          (is (= "good-credit-data" (customer-data district 29)))
          (let [customer-row (first (filter #(and (= selected (nth % 0))
                                                  (= district (nth % 1)))
                                            (rows "customer")))
                [paid count] (get @totals [district selected] [0.0 0])
                expected
                (zipmap [:id :first :middle :last :street-1 :street-2
                         :city
                         :state :zip :phone :since :credit :credit-lim
                         :discount]
                        (map customer-row [0 3 4 5 6 7 8 9 10 11 12 13
                                           14 15]))]
            (is (= expected (select-keys (:customer result) (keys expected))))
            (is (c/close-enough? (- -10.0 paid (:amount input))
                                 (get-in result [:customer :balance])))
            (is (c/close-enough? (+ 10.0 paid (:amount input))
                                 (get-in result [:customer :ytd-payment])))
            (is (= (+ 2 count) (get-in result [:customer :payment-cnt])))
            (swap! totals assoc [district selected]
                   [(+ paid (:amount input)) (inc count)]))
          (doseq [[table id row] [["warehouse" 2 (second (rows "warehouse"))]
                                  ["district" district
                                   (first (filter #(and (= district (first %))
                                                        (= 2 (second %)))
                                                  (rows "district")))]]]
            (let [offset (if (= table "warehouse") 3 5)]
              (is (= (zipmap [:name :street-1 :street-2 :city :state :zip]
                             (subvec row offset (+ offset 6)))
                     (dissoc (get result (keyword table)) :id :w-id)))
              (is (= id (get-in result [(keyword table) :id])))))
          (if prefix
            (is (= (subs after 0 200) (get-in result [:customer :data])))
            (is (not (contains? (:customer result) :data))))
          (swap! expected-history conj
                 [selected district 2 district 2 (:amount input)
                  (str "WAREHOUSE2    DISTRICT" district)])))
      (is (= (set @expected-history) (set (history))))
      (is (= 9 (count (history))))))
  (testing "remote Payment keeps the home and customer locations distinct"
    (doseq [by-name? [false true]]
      (let [before (customer-data 3 17)
            result (payment! {:w 1 :d 4 :c-w 2 :c-d 3 :c 17
                              :last-name "SHARED" :by-name? by-name?
                              :amount 2.5})]
        (is (= [1 4 2 3 17] ((juxt :w :d :c-w :c-d :c) result)))
        (is (= (subs (str "17 3 2 4 1 2.50 | " before) 0 500)
               (customer-data 3 17)))
        (is (some #{[17 3 2 4 1 2.5 "WAREHOUSE1    DISTRICT4"]} (history)))))))

(deftest datalevin-transaction-payloads
  (let [conn (d/get-conn *test-dir* datalevin/schema)]
    (try
      (td/transact-rows! conn (seed-rows))
      (check-payloads!
       {:new-order! #(t/new-order! conn %)
        :payment! #(t/payment! conn %)
        :order-lines
        (fn [district order]
          (vec (sort (d/q '[:find ?n ?item ?supply ?info ?amount :in $ ?d ?o
                            :where [?e :order-line/key]
                            [?e :order-line/order ?order] [?order :orders/id ?o]
                            [?order :orders/district ?district]
                            [?district :district/id ?d]
                            [?district :district/warehouse ?warehouse]
                            [?warehouse :warehouse/id 2]
                            [?e :order-line/number ?n]
                            [?e :order-line/stock ?stock]
                            [?stock :stock/item ?i] [?i :item/id ?item]
                            [?stock :stock/warehouse ?sw]
                            [?sw :warehouse/id ?supply]
                            [?e :order-line/dist-info ?info]
                            [?e :order-line/amount ?amount]]
                          (d/db conn) district order))))
        :customer-data
        (fn [district customer]
          (:customer/data (d/pull (d/db conn) [:customer/data]
                                 (td/lookup-ref (d/db conn) "customer"
                                                [2 district customer]))))
        :history
        #(d/q '[:find ?cid ?cd ?cw ?district ?w ?amount ?data
                :with ?e
                :where [?e _] [?e :history/customer ?customer]
                [?customer :customer/id ?cid]
                [?customer :customer/district ?customer-district]
                [?customer-district :district/id ?cd]
                [?customer-district :district/warehouse ?customer-warehouse]
                [?customer-warehouse :warehouse/id ?cw]
                [?e :history/district ?home-district]
                [?home-district :district/id ?district]
                [?home-district :district/warehouse ?home-warehouse]
                [?home-warehouse :warehouse/id ?w] [?e :history/amount ?amount]
                [?e :history/data ?data]] (d/db conn))})
      (finally (d/close conn)))))

(defn- check-sql-payloads!
  [^Connection conn dialect new-order! payment!]
  (with-open [stmt (.createStatement conn)]
    (doseq [sql (->
                  (slurp (io/file (c/data-dir) (str "schema-" dialect ".sql")))
                  (str/replace #"(?m)--[^\n]*" "")
                  (str/split #";"))
            :when (not (str/blank? sql))]
      (.execute stmt sql)))
  (doseq [[table rows] (seed-rows)
          :let [sql (#'sqlite/insert-sql table
                                         (:columns (c/table-specs table)))]
          row rows]
    (apply #'sqlite/exec! conn sql row))
  (check-payloads!
   {:new-order! #(new-order! conn %)
    :payment! #(payment! conn %)
    :order-lines #(mapv (fn [row] (update row 4 double))
                        (#'sqlite/qall conn
                                       (clojure.core/str
                                         "SELECT ol_number, ol_i_id, "
                                         "ol_supply_w_id, ol_dist_info, "
                                         "ol_amount FROM order_line WHERE "
                                         "ol_w_id=2 AND ol_d_id=? AND "
                                         "ol_o_id=? ORDER BY ol_number")
                                       %1 %2))
    :customer-data #(first (#'sqlite/q1 conn
                                        (clojure.core/str
                                          "SELECT c_data FROM customer "
                                          "WHERE c_w_id=2 AND c_d_id=? AND c"
                                          "_id=?")
                                        %1 %2))
    :history #(mapv (fn [row] (update row 5 double))
                    (#'sqlite/qall conn
                                   (clojure.core/str
                                     "SELECT h_c_id, h_c_d_id, h_c_w_id, "
                                     "h_d_id, h_w_id, h_amount, h_data FROM "
                                     "history")))}))

(deftest sqlite-transaction-payloads
  (with-open [conn (DriverManager/getConnection "jdbc:sqlite::memory:")]
    (check-sql-payloads! conn "sqlite" sqlite/new-order! sqlite/payment!)))

(deftest postgres-transaction-payloads
  (if-let [url (System/getenv "TPCC_TEST_PG_URL")]
    (with-open [conn (DriverManager/getConnection
                      url (or (System/getenv "TPCC_TEST_PG_USER")
                              (System/getenv "USER"))
                      (or (System/getenv "TPCC_TEST_PG_PASS") ""))]
      (let [schema (str "tpcc_payload_" (str/replace (str (random-uuid)) "-"
                                                     ""))]
        (#'sqlite/exec! conn (str "CREATE SCHEMA " schema))
        (try
          (#'sqlite/exec! conn (str "SET search_path TO " schema))
          (check-sql-payloads! conn "postgres" postgres/new-order!
                               postgres/payment!)
          (finally
            (when-not (.getAutoCommit conn) (.rollback conn))
            (.setAutoCommit conn true)
            (#'sqlite/exec! conn (str "DROP SCHEMA " schema " CASCADE"))))))
    (println
      "Skipping PostgreSQL payload test; set TPCC_TEST_PG_URL to enable it.")))

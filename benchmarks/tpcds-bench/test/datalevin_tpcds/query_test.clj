(ns datalevin-tpcds.query-test
  (:require
   [clojure.test :refer [deftest is run-tests testing]]
   [datalevin.core :as d]
   [datalevin.util :as u]
   [datalevin-tpcds.data :as data]
   [datalevin-tpcds.query :as q]))

(def ^:private tables
  {"sales" [{:name "sale_id" :attr :sales/sale_id :type :long}
            {:name "sold_on" :attr :sales/sold_on :type :date}
            {:name "price" :attr :sales/price :type :double :nullable? true}]
   "returns" [{:name "return_sale" :attr :returns/return_sale :type :long}
              {:name "reason" :attr :returns/reason :type :string
               :nullable? true}]})

(deftest min-projection-and-outer-joins
  (let [dir (u/tmp-dir (str "datalevin-dsb-" (random-uuid)))
        db  (d/empty-db dir {:sales/sale_id {:db/valueType :db.type/long}
                             :sales/sold_on {:db/valueType :db.type/long}
                             :sales/price {:db/valueType :db.type/double}
                             :returns/return_sale {:db/valueType :db.type/long}
                             :returns/reason {:db/valueType :db.type/string}})]
    (try
      (let [day     (data/epoch-day "2001-01-01")
            db      (d/fill-db db [(d/datom 1 :sales/sale_id 1)
                                   (d/datom 1 :sales/sold_on day)
                                   (d/datom 2 :sales/sale_id 2)
                                   (d/datom 2 :sales/sold_on (+ day 2))
                                   (d/datom 2 :sales/price 10.0)
                                   (d/datom 3 :returns/return_sale 1)
                                   (d/datom 3 :returns/reason "wrong size")])
            min-row (fn [sql]
                      (let [{:keys [datalog nullable]} (q/compile-query
                                                         tables sql)]
                        (q/minimum-row nullable (d/q datalog db))))
            select  "SELECT min(sale_id), min(price) FROM sales
                    LEFT JOIN returns ON sale_id = return_sale WHERE "]
        (testing "an unused optional join cannot change MIN"
          (is (= [1 10.0]
                 (min-row
                   (str select (clojure.core/str
                                 "sold_on BETWEEN cast('2001-01-01' AS "
                                 "date)\n                                   "
                                 "      AND cast('2001-01-01' AS date) + "
                                 "interval '2 day'"))))))
        (testing "a mandatory right-side predicate rejects null-extended rows"
          (is (= [1 nil] (min-row (str select "reason LIKE 'wrong%'")))))
        (testing "an empty result still returns a row of SQL NULLs"
          (is (= [nil nil] (min-row (str select "reason = 'other'")))))
        (testing "disjunctions preserve the join and match either arm"
          (is (= [1 nil]
                 (min-row (str select
                               (clojure.core/str
                                 "(sale_id = return_sale AND reason = "
                                 "'other')\n                                "
                                 "OR (sale_id = return_sale AND reason = "
                                 "'wrong size')"))))))
        (testing "disjunctions with different null requirements are rejected"
          (is (thrown-with-msg? clojure.lang.ExceptionInfo #"Unsupported DSB"
                                (min-row
                                  (str select
                                       (clojure.core/str
                                         "sale_id = 2 OR reason = 'wrong "
                                         "size'")))))))
      (finally
        (d/close-db db)
        (u/delete-files dir)))))

(deftest dimension-joins-and-sql-keys
  (let [dir  (u/tmp-dir (str "datalevin-dsb-refs-" (random-uuid)))
        cols {"item" [{:name "pk" :attr :item/pk :type :long :primary? true
                       :base 1000}
                      {:name "shade" :attr :item/shade :type :string}]
              "sales" [{:name "fk" :attr :sales/fk :type :long :reference "item"
                        :base 1000 :nullable? true}
                       {:name "price" :attr :sales/price :type :long}]}
        db   (d/empty-db dir {:item/pk {:db/valueType :db.type/long}
                              :item/shade {:db/valueType :db.type/string}
                              :sales/fk {:db/valueType :db.type/ref}
                              :sales/price {:db/valueType :db.type/long}})]
    (try
      (let [db    (d/fill-db db [(d/datom 1000 :item/pk 0)
                                 (d/datom 1000 :item/shade "blue")
                                 (d/datom 1008 :item/pk 8)
                                 (d/datom 1008 :item/shade "red")
                                 (d/datom 2001 :sales/fk 1000)
                                 (d/datom 2001 :sales/price 3)
                                 (d/datom 2002 :sales/fk 1008)
                                 (d/datom 2002 :sales/price 4)
                                 (d/datom 2003 :sales/price 1)
                                 (d/datom 2004 :sales/fk 1009)
                                 (d/datom 2004 :sales/price 7)])
            query (fn [sql]
                    (let [{:keys [datalog nullable projection-bases]}
                          (q/compile-query cols sql)]
                      (q/minimum-row nullable projection-bases
                                     (d/q datalog db))))
            sql   (clojure.core/str
                    "SELECT min(fk), min(pk) FROM sales, item WHERE fk=pk AND "
                    "shade='blue'")
            clauses
            (:datalog (q/compile-query cols sql))]
        (is (some #{'[?row_sales :sales/fk ?row_item]} clauses))
        (is (= [0 0] (query sql)))
        (is
          (= [8] (query "SELECT min(fk) FROM sales WHERE fk BETWEEN 1 AND 9")))
        (is (= [nil] (query "SELECT min(fk) FROM sales WHERE price=1")))
        (is (= [9] (query "SELECT min(fk) FROM sales WHERE price=7")))
        (is
          (= [nil]
             (query
               "SELECT min(price) FROM sales,item WHERE fk=pk AND price=7")))
        (is
          (= [3]
             (query (clojure.core/str
                      "SELECT min(a.price) FROM sales a,sales b WHERE "
                      "a.fk=b.fk AND b.price=3")))))
      (finally (d/close-db db) (u/delete-files dir)))))

(defn -main [& _]
  (let [{:keys [fail error]} (run-tests 'datalevin-tpcds.query-test)]
    (when (pos? (+ fail error))
      (System/exit 1))))

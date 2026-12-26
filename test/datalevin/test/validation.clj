(ns datalevin.test.validation
  (:require
   [datalevin.test.core :as tdc :refer [db-fixture]]
   [clojure.test :refer [deftest are is use-fixtures]]
   [datalevin.util :as u]
   [datalevin.core :as d]
   [datalevin.prepare :as prepare])
  (:import
   [java.util Date UUID]))

(use-fixtures :each db-fixture)

(defn- coerced-inst-ms
  ^long [v]
  (.getTime ^Date (prepare/coerce-inst v)))

(deftest test-with-validation
  (let [dir (u/tmp-dir (str "query-or-" (UUID/randomUUID)))
        db  (d/empty-db dir {:profile { :db/valueType :db.type/ref }
                             :id      {:db/unique :db.unique/identity}})]
    (are [tx]
         (thrown-with-msg? Throwable
                           #"Expected number, string or lookup ref for :db/id"
                           (d/db-with db tx))
      [{:db/id #"" :name "Ivan"}])

    (are [tx] (thrown-with-msg? Throwable #"Bad entity attribute"
                                (d/db-with db tx))
      [[:db/add -1 nil "Ivan"]]
      [[:db/add -1 17 "Ivan"]]
      [{:db/id -1 17 "Ivan"}])

    (are [tx] (thrown-with-msg? Throwable #"Cannot store nil as a value"
                                (d/db-with db tx))
      [[:db/add -1 :name nil]]
      [{:db/id -1 :name nil}]
      [[:db/add -1 :id nil]]
      [{:db/id -1 :id "A"}
       {:db/id -1 :id nil}])

    (are [tx] (thrown-with-msg? Throwable
                                #"Expected number or lookup ref for entity id"
                                (d/db-with db tx))
      [[:db/add nil :name "Ivan"]]
      [[:db/add {} :name "Ivan"]]
      [[:db/add -1 :profile #"regexp"]]
      [{:db/id -1 :profile #"regexp"}])

    (is (thrown-with-msg? Throwable #"Unknown operation"
                          (d/db-with db [["aaa" :name "Ivan"]])))
    (is (thrown-with-msg? Throwable #"Bad entity type at"
                          (d/db-with db [:db/add "aaa" :name "Ivan"])))
    (is (thrown-with-msg? Throwable #"Tempids are allowed in :db/add only"
                          (d/db-with db [[:db/retract -1 :name "Ivan"]])))
    (is (thrown? Throwable (d/db-with db {:profile "aaa"})))
    (is (thrown? Throwable (d/db-with db 42)))
    (d/close-db db)
    (u/delete-files dir)))

(deftest test-unique
  (let [dir (u/tmp-dir (str "query-or-" (UUID/randomUUID)))
        db  (d/db-with
              (d/empty-db dir {:name { :db/unique :db.unique/value }})
              [[:db/add 1 :name "Ivan"]
               [:db/add 2 :name "Petr"]])]
    (are [tx] (thrown-with-msg? Throwable #"unique constraint"
                                (d/db-with db tx))
      [[:db/add 3 :name "Ivan"]]
      [{:db/add 3 :name "Petr"}])
    (d/db-with db [[:db/add 3 :name "Igor"]])
    (d/db-with db [[:db/add 3 :nick "Ivan"]])
    (d/close-db db)
    (u/delete-files dir)))

(deftest rule-call-arity-test
  (let [data  [[1 :color "red"] [1 :size 1] [1 :next 2]
               [2 :color "blue"] [2 :size 2] [2 :next 3]]
        rules '[[(item ?e ?color ?size) [?e :color ?color] [?e :size ?size]]
                [(reach ?a ?b) [?a :next ?b]]
                [(reach ?a ?b) [?a :next ?c] (reach ?c ?b)]
                [(larger [?min] ?e) [?e :size ?size] [(> ?size ?min)]]
                [(total ?color (sum ?size) :with ?e)
                 [?e :color ?color] [?e :size ?size]]]
        query (fn [clause]
                (d/q (conj '[:find ?e :in $ % :where [?e :size]] clause)
                     data rules))]
    (are [clause result] (= result (query clause))
      '(item ?e ?color ?size)                #{[1] [2]}
      '($ item ?e _ 1)                       #{[1]}
      '(not (item ?e "red" 1))               #{[2]}
      '(or (item ?e "red" 1) (larger 1 ?e))  #{[1] [2]}
      '(reach ?e 3)                          #{[1] [2]}
      '(total ?color ?e)                     #{[1] [2]})
    (are [clause message] (thrown-with-msg? Throwable message (query clause))
      '(item ?e)
      #"rule 'item': expected 3 arguments, got 1"
      '(item ?e ?color ?size ?extra)
      #"rule 'item': expected 3 arguments, got 4"
      '($ item ?e _)
      #"rule 'item': expected 3 arguments, got 2"
      '(not (item ?e "red"))
      #"rule 'item': expected 3 arguments, got 2"
      '(or (item ?e "red") [?e :size 2])
      #"rule 'item': expected 3 arguments, got 2"
      '(reach ?e ?b ?extra)
      #"rule 'reach': expected 2 arguments, got 3"
      '(larger ?e)
      #"rule 'larger': expected 2 arguments, got 1"
      '(total ?e)
      #"rule 'total': expected 2 arguments, got 1")
    (is (thrown-with-msg?
          Throwable #"rule 'item': expected 3 arguments, got 2"
          (d/q '[:find ?e :in $ % :where (red ?e)]
               data (conj rules '[(red ?e) (item ?e "red")]))))))

(deftest empty-homogeneous-tuple-error-test
  (let [dir  (u/tmp-dir (str "empty-homogeneous-tuple-" (UUID/randomUUID)))
        conn (d/create-conn
               dir
               {:sf/emails {:db/valueType :db.type/tuple
                            :db/tupleType :db.type/string}})]
    (try
      (let [error (try
                    (d/transact! conn [{:sf/foo "hi" :sf/emails []}])
                    nil
                    (catch clojure.lang.ExceptionInfo e e))]
        (is
          (= "Cannot store an empty homogeneous tuple for attribute :sf/emails"
             (.getMessage error)))
        (is (= {:error      :transact/syntax
                :attribute  :sf/emails
                :value      []
                :tuple-type :db.type/string}
               (ex-data error))))
      (finally
        (d/close conn)
        (u/delete-files dir)))))


(deftest coerce-inst-test
  (is (instance? Date (prepare/coerce-inst 1000)))
  (is (= 1000 (coerced-inst-ms 1000)))

  (is (instance? Date (prepare/coerce-inst (Date. 1000))))
  (is (= 1000 (coerced-inst-ms (Date. 1000))))

  (is (instance? Date (prepare/coerce-inst (java.sql.Date. 1000))))
  (is (= 1000 (coerced-inst-ms (java.sql.Date. 1000))))

  (is (instance? Date (prepare/coerce-inst (java.sql.Timestamp. 1000))))
  (is (= 1000 (coerced-inst-ms (java.sql.Timestamp. 1000))))

  (is (instance? Date (prepare/coerce-inst (java.time.Instant/ofEpochMilli
                                             1000))))
  (is (= 1000 (coerced-inst-ms (java.time.Instant/ofEpochMilli 1000))))

  (is (thrown-with-msg? Throwable #"Expect java.util.Date"
                        (prepare/coerce-inst "1970-01-01T00:00:01.000-00:00"))))

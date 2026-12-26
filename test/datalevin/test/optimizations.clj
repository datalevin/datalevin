(ns datalevin.test.optimizations
  "Smoke checks for writes, indexed joins and bounded rules."
  (:require
   [clojure.test :refer [deftest is use-fixtures]]
   [datalevin.core :as d]
   [datalevin.test.core :refer [db-fixture]]
   [datalevin.test.rounds :refer [regression]])
  (:import
   [java.io Closeable]))

(use-fixtures :each db-fixture)

(deftest insert-upsert-and-join
  (let [schema {:key   {:db/valueType :db.type/string
                        :db/unique :db.unique/identity}
                :value {:db/valueType :db.type/long}
                :owner {:db/valueType :db.type/ref}}
        query  '[:find ?name ?value
                 :where [?e :owner ?owner]
                        [?owner :key ?name]
                        [?e :value ?value]]]
    (with-open [^Closeable conn (d/create-conn nil schema)]
      (d/transact! conn [{:key "one" :value 1} {:key "two" :value 2}])
      (d/transact! conn [{:key "two" :owner [:key "one"]}])
      (is (= #{["one" 2]} (d/q query @conn)))
      (let [report (d/transact! conn [{:key "two" :value 3}])]
        (is (= [2 3] (mapv :v (:tx-data report))))
        (is (= #{["one" 3]} (d/q query @conn)))))))

(deftest mixed-read-transaction
  (with-open [^Closeable conn (d/create-conn nil)]
    (d/open-dbi (d/datalog-kv conn) "names")
    (d/with-transaction [tx conn]
      (d/transact! tx [{:db/id 1 :name "Ada" :age 37}])
      (d/transact-kv (d/datalog-kv tx) "names" [[:put 1 "Ada"]]))
    (d/with-read-transaction [db conn]
      (is (= "Ada" (d/get-value (d/datalog-kv db) "names" 1)
             (:name (d/entity db 1))
             (d/q '[:find ?name . :where [1 :name ?name]] db)))
      (is (= 1 (d/count-datoms db 1 :name nil))))))

(deftest bounded-rule-update
  (let [slope (d/q '[:find ?p . :in $ % :where (model 1 ?p)]
                   [[1 :time 1] [1 :mass 1]] regression)]
    (is (< (abs (- (double slope) 0.01198)) 1.0e-12))))

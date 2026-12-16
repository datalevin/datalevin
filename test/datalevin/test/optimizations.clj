(ns datalevin.test.optimizations
  "Smoke checks for writes, indexed joins and bounded rules."
  (:require
   [clojure.test :refer [deftest is use-fixtures]]
   [datalevin.core :as d]
   [datalevin.test.core :refer [db-fixture]]
   [datalevin.test.rounds :refer [regression]]))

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
    (with-open [conn (d/create-conn nil schema {:background-sampling? false})]
      (d/transact! conn [{:key "one" :value 1} {:key "two" :value 2}])
      (d/transact! conn [{:key "two" :owner [:key "one"]}])
      (is (= #{["one" 2]} (d/q query @conn)))
      (let [report (d/transact! conn [{:key "two" :value 3}])]
        (is (= [2 3] (mapv :v (:tx-data report))))
        (is (= #{["one" 3]} (d/q query @conn)))))))

(deftest bounded-rule-update
  (let [slope (d/q '[:find ?p . :in $ % :where (model 1 ?p)]
                   [[1 :time 1] [1 :mass 1]] regression)]
    (is (< (abs (- (double slope) 0.01198)) 1.0e-12))))

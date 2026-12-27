(ns datalevin.query.optimizer.value-lookup-test
  (:require
   [clojure.test :refer [deftest is use-fixtures]]
   [datalevin.core :as d]
   [datalevin.db :as db]
   [datalevin.query.optimizer.allowance :as allowance]
   [datalevin.query.optimizer.lookup :as lookup]
   [datalevin.test.core :refer [db-fixture]]
   [datalevin.timeout :as timeout])
  (:import
   [java.io Closeable]))

(use-fixtures :each db-fixture)

(def schema
  {:kind   {:db/valueType :db.type/ref}
   :link   {:db/valueType :db.type/ref :db/cardinality :db.cardinality/many}
   :n      {:db/valueType :db.type/long}
   :active {:db/valueType :db.type/boolean}
   :label  {:db/valueType :db.type/string}})

(defn- populate! [conn]
  (d/transact! conn
    (into [{:db/id 1 :kind 9 :link [7 8] :n 7 :active false}
           {:db/id 2 :kind 9 :link [7] :label "7"}
           {:db/id 3 :kind 8 :link [7]}]
          (for [e (range 10 200)] {:db/id e :kind 8 :n e}))))

(deftest variable-attribute-postings
  (with-open [^Closeable conn (d/create-conn nil schema {:cache-limit 0})]
    (d/transact! conn [{:db/id 1 :n 7}])
    (let [info (d/explain {:run? true :evidence? true}
                          '[:find ?e ?a :where [?e ?a 7]] @conn)]
      (is (= #{[1 :n]} (set (:result info))))
      (is (= :full (get-in info [:evidence :allowance :prices
                                 :value-lookup :winner]))))
    (populate! conn)
    (let [query    '[:find ?e ?a :where [?e ?a 7] [?e :kind 9]]
          expected #{[1 :link] [1 :n] [2 :link]}
          info     (d/explain {:run? true :evidence? true} query @conn)
          prices   (get-in info [:evidence :allowance :prices :value-lookup])]
      (is (= expected (set (:result info))))
      (is (= :probe (:winner prices)))
      (is (= expected (d/q '[:find ?e ?a :in $ ?v
                             :where [?e :kind 9] [?e ?a ?v]]
                           @conn (int 7))))
      (is (= #{[1 :active]} (d/q '[:find ?e ?a :where [?e ?a false]] @conn)))
      (is (= #{[1] [2] [3]} (d/q '[:find ?e :where [?e _ 7]] @conn)))
      (is (empty? (d/q '[:find ?e ?a :where [?e ?a 999]] @conn)))
      (binding [allowance/*limits* {:positions 0}]
        (let [info (d/explain {:run? true :evidence? true} query @conn)]
          (is (= expected (set (:result info))))
          (is (nil? (get-in info [:evidence :allowance :prices
                                  :value-lookup])))))
      (let [view (:db-after (d/with @conn [[:db/retract 1 :n 7]] {} true))]
        (is (= #{[1 :link] [2 :link]} (d/q query view)))))))

(deftest value-scan-fallback
  (doseq [[props value] [[{} 7]
                         [{:db/valueType :db.type/bigint} 7N]
                         [{:db/valueType :db.type/long :db/noindex true} 7]]]
    (with-open [^Closeable conn
                (d/create-conn nil (assoc schema :other props)
                               {:cache-limit 0})]
      (d/transact! conn [{:db/id 4 :other value}])
      (populate! conn)
      (is (nil? (lookup/value-attributes @conn [nil nil 7])))
      (is (= #{[1 :link] [1 :n] [2 :link] [3 :link] [4 :other]}
             (d/q '[:find ?e ?a :where [?e ?a 7]] @conn)))
      (is (= :query/timeout
             (binding [timeout/*deadline* 0]
               (try
                 (db/-search-tuples @conn [nil nil 999])
                 (catch clojure.lang.ExceptionInfo ex
                   (:type (ex-data ex))))))))))

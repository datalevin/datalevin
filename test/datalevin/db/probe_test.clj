(ns datalevin.db.probe-test
  (:require
   [clojure.test :refer [deftest is use-fixtures]]
   [datalevin.core :as d]
   [datalevin.datom :as datom]
   [datalevin.db :as db]
   [datalevin.db.read-cache :as cache]
   [datalevin.query.optimizer.lookup :as lookup]
   [datalevin.query.resolve.pattern :as pattern]
   [datalevin.test.core :refer [db-fixture]])
  (:import
   [datalevin.utl LRUCache]
   [java.io Closeable]))

(use-fixtures :each db-fixture)

(def ^:private schema
  {:n    {:db/valueType :db.type/long}
   :link {:db/valueType   :db.type/ref
          :db/cardinality :db.cardinality/many}})

(deftest executor-probes-preserve-statement-entries-and-access-order
  (with-open [^Closeable conn (d/create-conn nil schema {:cache-limit 4})]
    (let [ids (range 1 33)]
      (d/transact! conn (mapv (fn [i] {:db/id i :n i}) ids))
      (let [database        @conn
            ^LRUCache cache (cache/cache-for-store (:store database))]
        (db/with-read-view database
          (fn []
            (.clear cache)
            (is (= [[1]] (mapv vec (db/-search-tuples database [1 :n nil]))))
            (is (= 1 (db/-count database [nil :n 1])))
            (is (= 32 (db/-cardinality database :n)))
            (let [before (vec (.orderedKeys cache))
                  pairs  (mapv #(vector % %) ids)]
              (is (= [[:search-tuples 1 :n nil] [:count nil :n 1 nil]
                      [:cardinality :n]] before))
              (doseq [n [8 16 32]]
                (let [batch (subvec pairs 0 n)
                      rows  (pattern/lookup-pattern-multi-entity
                              database '[?e :n ?v] batch true)]
                  (is (= (frequencies batch) (frequencies (map vec rows))))))
              (is (= (lookup/probe-cost 32 32)
                     (lookup/bounded-side-cost
                       database (map #(vector nil :n %) ids)
                       32 Double/POSITIVE_INFINITY)))
              (let [point (datom/datom 2 :n 2)]
                (is (= [point] (vec (db/probe-search database [2 :n nil]))))
                (is (= point (db/probe-first database [2 :n nil])))
                (is (db/probe-populated? database :eav 2 :n 2))
                (is (= [point]
                       (vec (db/probe-range database :ave point point))))
                (is (= [point]
                       (vec (db/probe-datoms database :ave :n 2 nil 1)))))
              (is (= before (vec (.orderedKeys cache)))))))))))

(deftest probes-merge-simulated-writes
  (with-open [^Closeable conn (d/create-conn nil schema)]
    (d/transact! conn [[:db/add 1 :link 2] [:db/add 2 :link 3]])
    (let [base  @conn
          tx    [[:db/retract 1 :link 2] [:db/add 1 :link 4]
                 [:db/add 4 :link 5]]
          view  (:db-after (d/with base tx {} true))
          rules '[[(path ?x ?y) [?x :link ?z] [?z :link ?y]]]
          query '[:find ?y :in $ % ?x :where (path ?x ?y)]]
      (is (db/pending-tx-cache? view))
      (is (= 0 (db/probe-count view [nil :link 2])))
      (is (= 1 (db/probe-count view [nil :link 4] 1)))
      (is (= 4 (:v (db/probe-first view [1 :link nil]))))
      (is (db/probe-populated? view :eav 4 :link 5))
      (is (= [4] (mapv :v (db/probe-datoms view :eav 1 :link nil 1))))
      (is (= #{[5]} (d/q query view rules 1)))
      (is (= #{[3]} (d/q query base rules 1))))))

(deftest probes-see-the-active-writer
  (with-open [^Closeable conn (d/create-conn nil schema)]
    (d/transact! conn [[:db/add 1 :n 1]])
    (is (= [[1]] (mapv vec (db/-search-tuples @conn [1 :n nil]))))
    (d/with-transaction [tx conn]
      (d/transact! tx [[:db/add 1 :n 2]])
      (is (= [[2]] (mapv vec (db/probe-tuples @tx [1 :n nil]))))
      (is (= 0 (db/probe-count @tx [nil :n 1])))
      (is (= 1 (db/probe-count @tx [nil :n 2]))))
    (is (= [[2]] (mapv vec (db/-search-tuples @conn [1 :n nil]))))))

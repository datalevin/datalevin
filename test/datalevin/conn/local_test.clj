(ns datalevin.conn.local-test
  (:require
   [clojure.test :refer [deftest is use-fixtures]]
   [datalevin.conn.local :as local]
   [datalevin.core :as d]
   [datalevin.db :as db]
   [datalevin.db.tx.common :as common]
   [datalevin.interface :as i]
   [datalevin.test.core :refer [db-fixture]])
  (:import
   [java.io Closeable]))

(use-fixtures :each db-fixture)

(deftest ordered-scalar-commit-does-not-recheck-cardinality
  (let [reads  (atom 0)
        dir    (str (random-uuid))
        store  (reify i/IStore
                 (dir [_] dir)
                 (opts [_] {:cache-limit 0})
                 (last-modified [_] 1)
                 (schema [_] (swap! reads inc) {:v {}})
                 (load-datoms [_ _]))
        view   (db/map->DB {:store store :max-eid 1 :max-tx 1})
        datoms [(d/datom 1 :v 1) (d/datom 1 :v 1 2 false) (d/datom 1 :v 2)]
        report (db/->TxReport view view datoms {} nil)
        batch  (reify common/ScalarPendingIndex
                 (retain-pending-index? [_] false))]
    (try
      (binding [common/*batch-prepare* batch]
        ;; Repeated E/A transitions are scalar but not independent.
        (is (= report (local/commit-writing-report!
                        view report false :compiled-ordered false false nil)))
        (is (zero? @reads)))
      (finally (db/remove-cache store)))))

(deftest blind-inserts-preserve-many-values-across-batch-requests
  (let [schema {:v    {:db/valueType :db.type/long}
                :tags {:db/valueType :db.type/long
                       :db/cardinality :db.cardinality/many}}]
    (with-open [^Closeable conn (d/create-conn nil schema {:wal? true})]
      (d/transact! conn [{:db/id 1 :v 0}])
      (d/with-transaction [tx conn]
        (d/transact! tx [[:db/add 1 :v 1]])
        (d/transact! tx [{:v 2 :tags []}])
        (let [report (d/transact! tx [{:db/id "m" :v 3 :tags [4 5]}])
              eid    (get (:tempids report) "m")]
          (d/transact! tx [[:db/retract eid :tags 4]])
          (is (= #{5} (:tags (d/entity @tx eid))))
          (is (= 1 (:v (d/entity @tx 1)))))))))

(ns datalevin.query.view-test
  (:require
   [clojure.test :refer [deftest is use-fixtures]]
   [datalevin.core :as d]
   [datalevin.db.read-cache :as cache]
   [datalevin.lmdb :as lmdb]
   [datalevin.query.view :as view]
   [datalevin.test.core :refer [db-fixture]])
  (:import
   [datalevin.storage Store]
   [java.io Closeable]))

(use-fixtures :each db-fixture)

(def ^:private schema {:n {:db/valueType :db.type/long}})

(deftest evidence-requires-the-original-pinned-store
  (with-open [^Closeable a (d/create-conn nil schema)
              ^Closeable b (d/create-conn nil schema)]
    (is (nil? (view/capture @a)))
    (d/with-read-transaction [left a]
      (d/with-read-transaction [right b]
        (let [stamp (view/capture left)
              other (view/capture right)]
          (is (view/current? stamp left))
          (is (not (view/current? (assoc stamp :revision (:revision other))
                                  right)))
          (is (not (view/current? (update stamp :revision inc) left))))))
    (let [pending (:db-after (d/tx-data->simulated-report
                               @a [[:db/add 1 :n 1]]))]
      (d/with-read-transaction [db pending]
        (is (nil? (view/capture db)))))))

(deftest pinned-evidence-survives-a-concurrent-publication
  (with-open [^Closeable conn (d/create-conn nil schema)]
    (d/with-read-transaction [db conn]
      (let [store ^Store (:store db)
            lmdb  (.-lmdb store)
            stamp (view/capture db)]
        (lmdb/with-read-txn [rtx lmdb :reader]
          (let [exact (view/capture lmdb rtx)
                live  (view/publication store rtx)]
            @(future (d/transact! conn [[:db/add 1 :n 1]]))
            (is (view/current? stamp db))
            (is (view/current? exact lmdb rtx))
            (is (not (view/current? live store)))))))))

(deftest schema-reader-and-publication-have-different-lifetimes
  (with-open [^Closeable conn (d/create-conn nil schema {:cache-limit 32})
              ^Closeable other (d/create-conn nil schema)]
    (let [store   ^Store (:store @conn)
          lmdb    (.-lmdb store)
          stamp   (:stamp (view/schema-snapshot store))
          foreign (.-lmdb ^Store (:store @other))
          exact
          (lmdb/with-read-txn [rtx lmdb :reader]
            (let [reader (view/capture lmdb rtx)
                  live   (view/publication store rtx)]
              (is (view/current? reader lmdb rtx))
              (is (view/current? live store))
              (cache/refresh-cache store)
              (is (not (view/current? live store)))
              (is (view/current? reader lmdb rtx))
              reader))]
      (lmdb/with-read-txn [_ foreign :reader]
        (is (not (view/current? stamp foreign))))
      (d/transact! conn [[:db/add 1 :n 1]])
      (lmdb/with-read-txn [rtx lmdb :reader]
        (is (view/current? stamp lmdb))
        (is (not (view/current? exact lmdb rtx))))
      (d/update-schema conn {:added {:db/valueType :db.type/string}})
      (lmdb/with-read-txn [_ lmdb :reader]
        (is (not (view/current? stamp lmdb)))))))

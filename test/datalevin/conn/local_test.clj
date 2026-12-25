(ns datalevin.conn.local-test
  (:require
   [clojure.test :refer [deftest is use-fixtures]]
   [datalevin.conn.local :as local]
   [datalevin.core :as d]
   [datalevin.db :as db]
   [datalevin.db.read-cache :as rc]
   [datalevin.db.tx.common :as common]
   [datalevin.interface :as i]
   [datalevin.lmdb :as l]
   [datalevin.storage :as s]
   [datalevin.test.core :refer [db-fixture]]
   [datalevin.tx-group.batch.embedded :as embedded]
   [datalevin.tx-group.compat :as group]
   [datalevin.udf :as udf]
   [datalevin.util :as u])
  (:import
   [java.io Closeable]))

(use-fixtures :each db-fixture)

(deftest directory-aliases-share-a-store-and-retain-their-own-options
  (let [dir   (u/tmp-dir (str "shared-store-" (random-uuid)))
        alias (str dir u/+separator+ ".")
        left  (udf/create-registry)
        right (udf/create-registry)
        open  #(d/create-conn %1 nil {:runtime-opts {:udf-registry %2}})]
    (try
      (with-open [^Closeable a (open dir left)]
        (with-open [^Closeable b (open alias right)]
          (is (identical? (:store @a) (:store @b)))
          (is (identical? left (db/udf-registry @a)))
          (is (identical? right (db/udf-registry @b))))
        (is (not (d/closed? a))))
      (finally (u/delete-files dir)))))

(deftest independently-opened-db-keeps-its-own-store-reference
  (let [dir (u/tmp-dir (str "mixed-store-" (random-uuid)))]
    (try
      (with-open [^Closeable a (d/create-conn dir)]
        (let [shared (:store @a)
              db     (d/empty-db dir)
              direct (:store db)]
          (with-open [^Closeable b (d/create-conn dir)]
            (is (identical? shared (:store @b)))
            (is (not (identical? shared direct)))
            (with-open [^Closeable c (d/conn-from-db db)]
              (is (identical? direct (:store @c))))
            (is (i/closed? direct))
            (d/with-transaction [tx b]
              (d/transact! tx [{:db/id 1 :v "written"}])))
          (is (not (d/closed? a)))
          (is (= "written" (:v (d/entity @a 1))))))
      (finally (u/delete-files dir)))))

(deftest batch-readers-release-their-own-handles
  (let [dir (u/tmp-dir (str "batch-handles-" (random-uuid)))]
    (try
      (with-open [^Closeable direct (d/conn-from-db (d/empty-db dir))]
        (let [owner (:store @direct)]
          (with-open [^Closeable conn (d/create-conn dir)]
            (d/transact! conn [{:db/id 1 :v "committed"}])
            (let [committed (:store @conn)
                  reader    (s/batch-reader committed owner)]
              (is (identical? committed (s/batch-reader committed committed)))
              (reset! direct (db/transfer @conn reader))))
          (is (not (i/closed? owner)))
          (is (= "committed" (:v (d/entity @direct 1))))
          (d/close direct)
          (is (i/closed? owner))))
      (with-open [^Closeable reopened (d/create-conn dir)]
        (is (= "committed" (:v (d/entity @reopened 1)))))
      (finally (u/delete-files dir)))))

(deftest close-does-not-recreate-a-missing-directory
  (let [dir (u/tmp-dir (str "missing-store-" (random-uuid)))]
    (try
      (with-open [^Closeable conn (d/create-conn dir nil {:wal? false})]
        (is (not (d/closed? conn)))
        (u/delete-files dir))
      (is (not (u/file-exists dir)))
      (finally
        (when (u/file-exists dir)
          (u/delete-files dir))))))

(deftest direct-reports-retain-readable-views-and-runtime-options
  (binding [embedded/*defer-attachment?* true
            group/*enabled?*           false]
    (doseq [wal? [false true]]
      (let [registry (udf/create-registry)
            opts     {:wal? wal? :runtime-opts {:udf-registry registry}}
            schema   {:v {:db/valueType :db.type/long}}]
        (with-open [^Closeable conn (d/create-conn nil schema opts)]
          (doseq [forms [[{:v 1}] [[:db/add 1 :v 2]] [[:db/cas 1 :v 2 3]]]]
            (let [before @conn
                  report (d/transact! conn forms)]
              (is (identical? @conn (:db-after report)))
              (is (= (:max-tx before) (:max-tx (:db-before report))))
              (doseq [view [(:db-before report) (:db-after report)]]
                (is (identical? registry (db/udf-registry view)))
                (is (not (l/writing? (d/datalog-kv view))))
                (is (= (:v (d/entity @conn 1)) (:v (d/entity view 1)))))))
          (let [committed @conn
                db-name   (i/db-name (:store committed))]
            (d/with-transaction [tx conn]
              (let [report (d/transact! tx [[:db/add 1 :v 4]])]
                (is (identical? @tx (:db-after report)))
                (is (identical? registry (db/udf-registry @tx)))
                (is (l/writing? (d/datalog-kv @tx)))
                (is (identical? committed @conn))
                (is (identical? committed (@db/dbs db-name)))
                (d/with-transaction [nested tx]
                  (d/transact! nested [[:db/add 1 :v 5]]))
                (is (= 5 (:v (d/entity @tx 1))))
                (is (identical? committed (@db/dbs db-name)))
                (d/abort-transact tx)))
            (is (= 3 (:v (d/entity @conn 1))))
            (is (not (l/writing? (d/datalog-kv (@db/dbs db-name)))))))))))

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
      (finally (rc/remove-cache store)))))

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

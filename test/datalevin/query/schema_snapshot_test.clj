(ns datalevin.query.schema-snapshot-test
  (:require
   [clojure.test :refer [deftest is use-fixtures]]
   [datalevin.core :as d]
   [datalevin.test.core :refer [db-fixture]])
  (:import
   [java.io Closeable]))

(use-fixtures :each db-fixture)

(deftest schema-rename-during-query
  (with-open [^Closeable conn
              (d/create-conn nil {:balance {:db/valueType :db.type/long}}
                             {:wal? false :cache-limit 0})]
    (d/transact! conn [{:db/id 1 :balance 70} {:db/id 2 :balance 30}])
    (let [query   '[:find ?left ?right :in $ ?checkpoint
                    :where [1 :balance ?left]
                    [(?checkpoint ?left) ?entity]
                    [(get-else $ ?entity :balance -1) ?right]]
          db      (d/db conn)
          ready   (promise)
          renamed (promise)]
      (is (= #{[70 30]} (d/q query db (constantly 2))))
      (let [in-flight
            (future
              (d/q query db
                   (fn [_]
                     (deliver ready true)
                     (when-not (deref renamed 10000 false)
                       (throw (ex-info "Schema writer timed out" {})))
                     2)))]
        (try
          (is (true? (deref ready 10000 false)))
          (d/update-schema conn {} nil {:balance :renamed-balance})
          (is (= #{} (d/q query db (constantly 2))))
          (finally (deliver renamed true)))
        (is (= #{[70 30]} (deref in-flight 10000 ::timeout)))))))

(deftest inherited-reader-keeps-attribute-names-and-lookup-refs
  (with-open [^Closeable conn
              (d/create-conn nil
                             {:account {:db/unique :db.unique/identity}
                              :balance {:db/valueType :db.type/long}}
                             {:wal? false})]
    (d/transact! conn [{:db/id 2 :account "right" :balance 30}])
    (let [kv       (d/datalog-kv conn)
          db       (d/db conn)
          overlay  (:db-after
                     (d/tx-data->simulated-report db [{:db/id 2 :balance 32}]))
          query    '[:find ?attr ?value :in $ ?ref
                     :where [2 ?attr 30]
                     [(get-else $ ?ref :balance -1) ?value]]
          lookup   '[:find ?value . :in $ ?ref
                     :where [(get-else $ ?ref :balance -1) ?value]]
          prepared (d/prepare-q db query)]
      (d/open-dbi kv "probe")
      (d/transact-kv kv "probe" [[:put 1 1]] :long :long)
      (d/visit kv "probe"
        (fn [_ _]
          (let [rename (future
                         (d/update-schema conn {} nil
                           {:account :renamed-account
                            :balance :renamed-balance}))]
            (is (map? (deref rename 10000 ::timeout)))
            (is (= #{[:balance 30]} (d/q query db [:account "right"])))
            (is (= #{[:balance 30]} (prepared [[:account "right"]])))
            (is (= 32 (d/q lookup overlay [:account "right"])))))
        [:all] :long :long false)
      (is (= #{[:renamed-balance 30]}
             (d/q '[:find ?attr ?value :in $ ?ref
                    :where [2 ?attr 30]
                    [(get-else $ ?ref :renamed-balance -1) ?value]]
                  (d/db conn) [:renamed-account "right"]))))))

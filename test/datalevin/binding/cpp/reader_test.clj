(ns datalevin.binding.cpp.reader-test
  (:require
   [clojure.test :refer [deftest is testing]]
   [datalevin.core :as d]
   [datalevin.query :as q]
   [datalevin.util :as u])
  (:import
   [datalevin.db DB]
   [datalevin.storage Store]
   [java.util.concurrent Callable Executors Future TimeUnit]))

(defn- on-virtual-thread [f]
  (with-open [executor (Executors/newVirtualThreadPerTaskExecutor)]
    (.get ^Future (.submit executor ^Callable f) 10 TimeUnit/SECONDS)))

(defn- env-flags [conn]
  (d/get-env-flags (.-lmdb ^Store (.-store ^DB (d/db conn)))))

(defn- item-entities [conn]
  (binding [q/*cache?* false]
    (d/q '[:find [?e ...]
           :in $ [?id ...]
           :where (or [?e :relation/from-id ?id]
                      [?e :relation/to-id ?id]
                      [?e :item/id ?id])]
         (d/db conn) ["a" "b"])))

(deftest custom-flags-and-virtual-thread-readers
  (let [dir    (u/tmp-dir (str "virtual-reader-flags-" (random-uuid)))
        schema {:relation/from-id {:db/valueType :db.type/string}
                :relation/to-id   {:db/valueType :db.type/string}
                :item/id          {:db/valueType :db.type/string}}
        opts   {:wal? false :kv-opts {:flags #{:nordahead}}}]
    (try
      (testing "a platform-thread open preserves the explicit TLS flags"
        (with-open [^java.lang.AutoCloseable conn
                    (d/create-conn dir schema opts)]
          (d/transact! conn [{:relation/from-id "a" :relation/to-id "b"}
                             {:item/id "a"}])
          (is (not (contains? (env-flags conn) :notls)))
          (is (= #{1 2} (set (item-entities conn))))
          (let [error (on-virtual-thread
                        #(try (item-entities conn)
                              (catch clojure.lang.ExceptionInfo e e)))]
            (is (= :virtual-thread-requires-notls (:reason (ex-data error))))
            (is (re-find #"reopen the database with :notls"
                         (or (ex-message error) ""))))
          (is (= #{1 2} (set (item-entities conn))))))
      (testing "reopening on a virtual thread adds NOTLS and preserves the data"
        (with-open [^java.lang.AutoCloseable conn
                    (on-virtual-thread #(d/create-conn dir schema opts))]
          (is (every? (env-flags conn) [:notls :nordahead]))
          (is (= #{1 2} (set (on-virtual-thread #(item-entities conn)))))))
      (finally (u/delete-files dir)))))

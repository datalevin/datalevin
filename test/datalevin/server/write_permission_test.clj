(ns datalevin.server.write-permission-test
  (:require
   [clojure.test :refer [deftest is testing]]
   [datalevin.client :as client]
   [datalevin.core :as d]
   [datalevin.ha.client-cache :as ha-client]
   [datalevin.server.auth :as auth]
   [datalevin.server.handlers :as handlers]
   [datalevin.server.store-open :as open]
   [datalevin.test.core :refer [server-fixture]]
   [datalevin.util :as u])
  (:import
   [java.nio.channels SelectionKey]))

(deftest write-handlers-authorize-before-processing-input
  (with-open [catalog (d/create-conn
                        nil {:database/name {:db/unique :db.unique/identity}})]
    (d/transact! catalog [{:database/name "fixture"} {:database/name "other"}])
    (let [target (auth/db-eid catalog "fixture")
          other  (auth/db-eid catalog "other")
          key    (doto (proxy [SelectionKey] [])
                   (.attach (volatile! {:client-id ::reader})))
          deps   {:sys-conn (constantly catalog)
                  :get-client (constantly
                                {:permissions [{:permission/act auth/view-act
                                                :permission/obj
                                                  auth/database-obj
                                                :permission/tgt {:db/id target}}
                                               {:permission/act auth/alter-act
                                                :permission/obj
                                                  auth/database-obj
                                                :permission/tgt
                                                  {:db/id other}}]})}]
      (testing "database alter permission cannot change server options"
        (let [deps (assoc deps :store (constantly nil))]
          (doseq [[op args] [[:assoc-opt ["other" :ha-mode nil]]
                             [:assoc-opts ["other" {:cache-limit 8
                                                   :ha-mode nil}]]]
                  writing? [false true]]
            (is (thrown-with-msg? Exception #"Server control permission"
                  ((handlers/handler-map op) deps nil key
                   {:args args :writing? writing?}))))))
      ;; No storage callbacks or operation payloads: denial must precede either.
      (doseq [op [:clear-dbi :drop-dbi :del-attr :rename-attr :swap-attr
                  :set-env-flags]
              writing? [false true]]
        (testing (str op ", writing? " writing?)
          (is (thrown-with-msg? Exception #"permission to alter"
                ((handlers/handler-map op) deps nil key
                 {:args ["fixture"] :writing? writing?}))))))))

(deftest read-only-database-opens
  (server-fixture
    (fn []
      (let [admin-uri  "dtlv://datalevin:datalevin@localhost"
            reader-uri "dtlv://reader:reader-pass@localhost"
            admin      (client/new-client admin-uri)
            schema     {:book/title {:db/valueType :db.type/string}}
            writer     (d/open-kv (str admin-uri "/books-kv"))]
        (try
          (with-open [conn (d/create-conn (str admin-uri "/books") schema)]
            (d/open-dbi writer "titles" {:key-size 64})
            (d/transact-kv writer "titles" [[:put 1 "One"]] :long :string)
            (client/create-user admin "reader" "reader-pass")
            (doseq [db-name ["books" "books-kv"]]
              (client/grant-permission admin (auth/user-role-key "reader")
                                       auth/view-act auth/database-obj db-name))
            (let [reader (d/open-kv (str reader-uri "/books-kv"))]
              (try
                (doseq [opts [nil {:key-size 64}]]
                  (d/open-dbi reader "titles" opts)
                  (is (= "One" (d/get-value reader "titles" 1 :long :string))))
                (is (thrown-with-msg? Exception #"permission to alter"
                      (d/open-dbi reader "titles" {:key-size 128})))
                (is (thrown-with-msg? Exception #"permission to alter"
                      (d/open-dbi reader "missing")))
                (is (not (some #{"missing"} (d/list-dbis writer))))
                (client/grant-permission admin (auth/user-role-key "reader")
                                         auth/alter-act auth/database-obj
                                         "books-kv")
                (d/open-dbi reader "scratch")
                (d/transact-kv reader "scratch" [[:put 1 "test"]] :long :string)
                (d/clear-dbi reader "scratch")
                (is (zero? (d/entries writer "scratch")))
                (d/drop-dbi reader "scratch")
                (is (not (some #{"scratch"} (d/list-dbis writer))))
                (finally (d/close-kv reader))))
            (with-open [reader (d/create-conn (str reader-uri "/books") schema)]
              (is (= :db.type/string (get-in (d/schema reader)
                                             [:book/title :db/valueType]))))
            (is (thrown-with-msg? Exception #"permission to alter"
                  (d/create-conn (str reader-uri "/books") {:book/author {}})))
            (is (nil? (:book/author (d/schema conn)))))
          (client/close-database admin "books")
          (testing "a cold open also preserves the stored schema"
            (is (thrown-with-msg? Exception #"permission to alter"
                  (d/create-conn (str reader-uri "/books") {:book/author {}})))
            (with-open [reader (d/create-conn (str reader-uri "/books") schema)]
              (is (nil? (:book/author (d/schema reader))))))
          (finally
            (d/close-kv writer)
            (client/disconnect admin)))))))

(deftest session-restore-opens-only-persisted-dbis
  (let [root (u/tmp-dir (str "restore-dbis-" (random-uuid)))]
    (try
      (let [kv (open/open-store root "books" #{} false)]
        (try
          (d/open-dbi kv "titles")
          (finally (d/close-kv kv))))
      (let [kv (open/open-store root "books" #{"titles" "stale"} false)]
        (try
          (is (some #{"titles"} (d/list-dbis kv)))
          (is (not (some #{"stale"} (d/list-dbis kv))))
          (finally (d/close-kv kv))))
      (finally (u/delete-files root)))))

(deftest ha-peer-open-requires-a-provisioned-database
  (server-fixture
    (fn []
      (let [name  "joining"
            uri   (str "dtlv://datalevin:datalevin@localhost/" name)
            error (try
                    (ha-client/close-ha-client! (ha-client/open-ha-client
                                                  uri name nil))
                    nil
                    (catch clojure.lang.ExceptionInfo e e))]
        (is (= :ha/peer-database-not-found (:error (ex-data error))))
        (let [admin (client/new-client uri)]
          (try
            (is (not (some #{name} (client/list-databases admin))))
            (finally (client/disconnect admin))))
        (with-open [^java.io.Closeable conn
                    (d/create-conn
                      uri {:book/title {:db/valueType :db.type/string}})]
          (let [peer (ha-client/open-ha-client uri name nil)]
            (try
              (d/transact! conn [{:book/title "Example"}])
              (is (= #{["Example"]}
                     (d/q '[:find ?title :where [_ :book/title ?title]]
                            (d/db conn))))
              (finally (ha-client/close-ha-client! peer)))))))))

(deftest datalog-open-rejects-an-existing-key-value-database
  (server-fixture
    (fn []
      (let [uri "dtlv://datalevin:datalevin@localhost/existing-kv"
            kv  (d/open-kv uri)]
        (try
          (is (thrown-with-msg? Exception
                                #"Datalog open requires a Datalog database"
                (d/close (d/create-conn uri))))
          (finally (d/close-kv kv)))))))

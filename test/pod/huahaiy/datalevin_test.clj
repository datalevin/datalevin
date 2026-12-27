(ns ^:no-doc pod.huahaiy.datalevin-test
  (:require
   [datalevin.util :as u]
   [babashka.pods :as pods]
   [datalevin.test.core :refer [db-fixture]]
   [clojure.test :refer [deftest testing is use-fixtures]])
  (:import
   [java.util UUID]))

(use-fixtures :each db-fixture)

(pods/load-pod ["lein" "run" "-m" "pod.huahaiy.datalevin"])
;; This doesn't work on Java 17.
;; (pods/load-pod ["clj" "-Xpod"])

(require '[pod.huahaiy.datalevin :as pd])

(deftest with-transaction-kv-test
  (let [dir  (u/tmp-dir (str "pod-with-tx-kv-test-" (UUID/randomUUID)))
        lmdb (pd/open-kv dir)]
    (pd/open-dbi lmdb "a")

    (testing "new value is invisible to outside readers"
      (pd/with-transaction-kv [db lmdb]
        (is (nil? (pd/get-value db "a" 1 :data :data false)))
        (pd/transact-kv db [[:put "a" 1 2]
                            [:put "a" :counter 0]])
        (is (= [1 2] (pd/get-value db "a" 1 :data :data false)))
        (is (nil? (pd/get-value lmdb "a" 1 :data :data false)))))
    (is (= [1 2] (pd/get-value lmdb "a" 1 :data :data false)))

    (testing "abort"
      (pd/with-transaction-kv [db lmdb]
        (pd/transact-kv db [[:put "a" 1 3]])
        (is (= [1 3] (pd/get-value db "a" 1 :data :data false)))
        (pd/abort-transact-kv db))
      (is (= [1 2] (pd/get-value lmdb "a" 1 :data :data false))))

    (testing "explicit abort alias cleans up"
      (let [db (pd/begin-kv-transaction lmdb)]
        (pd/transact-kv db [[:put "a" 1 4]])
        (pd/abort-kv-transaction db))
      (is (= [1 2] (pd/get-value lmdb "a" 1 :data :data false)))
      (let [db (pd/begin-kv-transaction lmdb)]
        (pd/transact-kv db [[:put "a" 1 5]])
        (pd/commit-kv-transaction db))
      (is (= [1 5] (pd/get-value lmdb "a" 1 :data :data false))))

    (pd/close-kv lmdb)
    (u/delete-files dir)))

(deftest with-resource-helper-test
  (let [dir1 (u/tmp-dir (str "pod-with-conn-test-" (UUID/randomUUID)))
        dir2 (u/tmp-dir (str "pod-with-kv-test-" (UUID/randomUUID)))]
    (try
      #_{:clj-kondo/ignore [:unresolved-symbol]}
      (pd/with-conn [conn dir1]
        (pd/transact! conn [{:db/id 1 :name "Ada"}])
        (is (= "Ada" (pd/q '[:find ?name .
                             :in $
                             :where [1 :name ?name]]
                           (pd/db conn)))))
      #_{:clj-kondo/ignore [:unresolved-symbol]}
      (pd/with-kv [kv dir2]
        (pd/open-dbi kv "a")
        (pd/with-transaction-kv-fn
          kv
          (fn [tx-kv]
            (pd/transact-kv tx-kv "a" [[:put "x" "y"]] :string :string)))
        (is (= "y" (pd/get-value kv "a" "x" :string :string true))))
      (finally
        (u/delete-files dir1)
        (u/delete-files dir2)))))

(deftest datalog-readme-test
  (let [dir  (u/tmp-dir (str "datalevin-pod-test-" (UUID/randomUUID)))
        conn (pd/get-conn dir {:aka  {:db/cardinality :db.cardinality/many}
                               :name {:db/valueType :db.type/string
                                      :db/unique    :db.unique/identity}})
        rp   (pd/transact! conn
                           [{:name "Frege", :db/id -1, :nation "France",
                             :aka  ["foo" "fred"]}
                            {:name "Peirce", :db/id -2, :nation "france"}
                            {:name "De Morgan", :db/id -3, :nation "English"}])]
    (is (= 8 (count (:tx-data rp))))
    (is (= 3 (pd/max-eid (pd/db conn))))
    (is (pd/analyze (pd/db conn)))
    (is (= #{["France"]}
           (pd/q '[:find ?nation
                   :in $ ?alias
                   :where
                   [?e :aka ?alias]
                   [?e :nation ?nation]]
                 (pd/db conn)
                 "fred")))
    (pd/transact! conn [[:db/retract 1 :name "Frege"]])
    (is (= [[{:db/id 1, :aka ["foo" "fred"], :nation "France"}]]
           (pd/q '[:find (pull ?e [*])
                   :in $ ?alias
                   :where
                   [?e :aka ?alias]]
                 (pd/db conn)
                 "fred")))
    (is (= #{} (pd/q '[:find ?dummy
                       :in $
                       :where
                       [?e :dummy ?dummy]] ;; non-existent attr
                     (pd/db conn))))
    (pd/close conn)
    (u/delete-files dir)))

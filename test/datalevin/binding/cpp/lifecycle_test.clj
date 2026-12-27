(ns datalevin.binding.cpp.lifecycle-test
  (:require
   [clojure.test :refer [deftest is testing use-fixtures]]
   [datalevin.binding.cpp.lifecycle :as lifecycle]
   [datalevin.core :as d]
   [datalevin.interface :as i]
   [datalevin.kv :as kv]
   [datalevin.storage.access :as access]
   [datalevin.test.core :refer [await-condition! await-result! db-fixture]]
   [datalevin.tx-state.lifetime :as lifetime]
   [datalevin.util :as u]))

(use-fixtures :each db-fixture)

(defn- check-shutdown! [raw guard]
  (let [reader (i/get-rtx raw)
        closer (future
                 (lifecycle/run-shutdown-close! (i/env-dir raw) raw))]
    (try
      (await-condition! "Shutdown did not fence the environment"
                        #(not= :open (:phase (lifetime/state guard))))
      (is (= :fenced (:phase (lifetime/state guard))))
      (is (pos? (:native-users (lifetime/state guard))))
      (is (not (i/closed-kv? raw)))
      (is (not (realized? closer)))
      (finally
        (i/return-rtx raw reader)))
    (await-result! 5000 "Shutdown did not finish after reader release" closer)
    (is (i/closed-kv? raw))
    (is (= {:phase :closed :native-users 0} (lifetime/state guard)))))

(deftest shutdown-waits-for-embedded-readers
  (doseq [wal? [false true]]
    (testing (str "wal? " wal?)
      (let [dir  (u/tmp-dir (str "shutdown-reader-" (random-uuid)))
            conn (d/create-conn dir {} {:wal? wal? :cache-limit 0})]
        (try
          (d/transact! conn [{:db/id 1 :x 1}])
          (let [raw   (kv/raw-lmdb (access/store-lmdb (:store @conn)))
                guard (:native-lifetime @(i/kv-info raw))]
            (is (some? guard))
            (is (not (contains? (i/env-opts raw) :native-lifetime)))
            (when guard (check-shutdown! raw guard)))
          (finally
            (d/close conn)
            (u/delete-files dir)))))))

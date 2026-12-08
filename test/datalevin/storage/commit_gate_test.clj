;; Copyright (c) Huahai Yang. All rights reserved.
;; Distributed under the Eclipse Public License 2.0.
(ns datalevin.storage.commit-gate-test
  (:require [clojure.test :refer [deftest is]]
            [datalevin.core :as d]
            [datalevin.tx-group.phase :as phase]
            [datalevin.util :as u]))

(deftest strict-writer-waits-for-durability-before-publication
  (doseq [reject? [false true]]
    (let [dir (u/tmp-dir (str "commit-gate-" (random-uuid)))
          opts {:wal? true :wal-durability-profile :strict
                :snapshot-scheduler? false :background-sampling? false}
          conn (d/create-conn dir {:value {:db/valueType :db.type/long}} opts)]
      (try
        (d/transact! conn [{:db/id 1 :value 10}])
        (let [at-gate (promise)
              release-wal (promise)
              stop (phase/observe!
                    (fn [event _]
                      (case event
                        :wal-appended
                        (when-not (deref release-wal 10000 false)
                          (throw (ex-info "Timed out waiting for reader" {})))
                        :native-pre-publication (deliver at-gate true)
                        :before-commit-ready
                        (when reject? (throw (ex-info "Injected publication failure" {})))
                        nil)))
              writer (future
                       (try (d/transact! conn [[:db/add 1 :value 20]])
                            (catch Exception e e)))]
          (try
            (is (true? (deref at-gate 10000 false)))
            (is (= 10 (:value (d/entity @conn 1))))
            (is (not (realized? writer)))
            (deliver release-wal true)
            (let [result (deref writer 10000 ::timeout)]
              (if reject?
                (do (is (= :committed (:outcome (ex-data result))))
                    (is (= 10 (:value (d/entity @conn 1)))))
                (do (is (map? result))
                    (is (= 20 (:value (d/entity @conn 1)))))))
            (finally
              (deliver release-wal true)
              (deref writer 10000 nil)
              (stop))))
        (d/close conn)
        (let [reopened (d/create-conn dir)]
          (try (is (= 20 (:value (d/entity @reopened 1))))
               (finally (d/close reopened))))
        (finally
          (when-not (d/closed? conn) (d/close conn))
          (u/delete-files dir))))))

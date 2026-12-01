(ns datalevin.storage.sampling-test
  (:require [clojure.test :refer [deftest is]]
            [datalevin.constants :as c]
            [datalevin.core :as d]
            [datalevin.interface :as i]
            [datalevin.storage :as storage]
            [datalevin.txlog :as wal]
            [datalevin.util :as u])
  (:import [datalevin.storage Store]))

(deftest writer-contention-does-not-fence-sampling-writes
  (let [dir (u/tmp-dir (str "sampling-writer-contention-" (random-uuid)))]
    (try
      (with-open [^java.lang.AutoCloseable conn
                  (d/create-conn dir {:value {:db/valueType :db.type/long}}
                                 {:wal? true
                                  :wal-segment-prealloc? false
                                  :snapshot-scheduler? false
                                  :background-sampling? false})]
        (d/transact! conn [{:value 1}])
        (let [^Store store (:store (d/db conn))
              kv       (.-lmdb store)
              aid      (get-in (i/schema store) [:value :db/aid])
              next-lsn (:next-lsn (wal/state kv))
              before   @next-lsn]
          ;; The explicit begin/abort API can hold a native writer without
          ;; holding its JVM monitor between calls.
          (d/begin-kv-transaction kv)
          (try
            (is (= 1.0 (deref (future (storage/default-ratio* store :value aid))
                              10000 ::timeout)))
            (let [attempt
                  (future
                    (try
                      (i/transact-kv kv
                        [[:put c/meta [aid :ratio] 99.0 :data :double]])
                      (catch clojure.lang.ExceptionInfo e e)))
                  result (deref attempt 10000 ::timeout)]
              (is (= {:error :txlog/application-writer-in-use
                      :applied? false :outcome :not-committed :retryable? true}
                     (select-keys (ex-data result)
                                  [:error :applied? :outcome :retryable?]))))
            (is (= before @next-lsn))
            (finally (d/abort-kv-transaction kv)))
          (is (= 1 (count (:tx-data (d/transact! conn [{:value 2}])))))
          (is (= 1.0 (storage/default-ratio* store :value aid)))
          (is (= 1.0 (i/get-value kv c/meta [aid :ratio] :data :double)))))
      (finally (u/delete-files dir)))))

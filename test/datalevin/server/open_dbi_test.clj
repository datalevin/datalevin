(ns datalevin.server.open-dbi-test
  (:require
   [clojure.test :refer [deftest is use-fixtures]]
   [datalevin.client :as client]
   [datalevin.core :as d]
   [datalevin.test.core :refer [server-fixture]])
  (:import
   [datalevin.remote KVStore]))

(use-fixtures :once server-fixture)

(def ^:private uri "dtlv://datalevin:datalevin@localhost/")
(def ^:private opts {:client-opts {:pool-size 1 :time-out 5000}})
(def ^:private rejection {:error :dbi/write-transaction-open :retryable? false})

(deftest remote-dbi-opens-are-rejected-before-sending
  (d/with-kv [kv (str uri "dbi-client") opts]
    (d/open-dbi kv "data")
    (d/with-transaction-kv [tx kv]
      (d/transact-kv tx "data" [[:put 1 10]] :long :long)
      (doseq [handle [tx kv]
              open!  [#(d/open-dbi handle "data")
                      #(d/open-dbi handle "new" {:key-size 64})
                      #(d/open-list-dbi handle "list")]]
        (is (= rejection
               (try (open!) nil
                    (catch clojure.lang.ExceptionInfo e (ex-data e))))))
      (d/transact-kv tx "data" [[:put 2 20]] :long :long))
    (is (= [[1 10] [2 20]] (d/get-range kv "data" [:all] :long :long)))
    (is (= ["data"] (d/list-dbis kv)))
    (d/open-list-dbi kv "list")
    (is (thrown-with-msg? clojure.lang.ExceptionInfo #"Open DBIs before"
          (d/with-transaction-kv [tx kv]
            (d/transact-kv tx "data" [[:put 3 30]] :long :long)
            (d/open-dbi tx "new"))))
    (is (nil? (d/get-value kv "data" 3 :long :long)))
    (d/open-dbi kv "new")
    (is (= #{"data" "list" "new"} (set (d/list-dbis kv))))))

(deftest transaction-owner-cannot-open-a-dbi-over-the-wire
  (d/with-kv [kv (str uri "dbi-wire") opts]
    (d/open-dbi kv "data")
    (d/with-transaction-kv [tx kv]
      (d/transact-kv tx "data" [[:put 1 10]] :long :long)
      ;; Bypass the JVM guard on the socket that owns this transaction.
      (doseq [flags [{:writing? true} {}]
              dbi   ["data" "new"]]
        (let [reply (client/request (.-client ^KVStore tx)
                                    (assoc flags :type :open-dbi
                                           :args ["dbi-wire" dbi nil]))]
          (is (= :error-response (:type reply)))
          (is (= rejection (:err-data reply)))))
      (d/transact-kv tx "data" [[:put 2 20]] :long :long))
    (is (= [[1 10] [2 20]] (d/get-range kv "data" [:all] :long :long)))
    (is (= ["data"] (d/list-dbis kv)))))

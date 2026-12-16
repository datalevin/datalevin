(ns datalevin.server.write-retry-test
  (:require
   [clojure.test :refer [deftest is use-fixtures]]
   [datalevin.client :as client]
   [datalevin.client-op :as op]
   [datalevin.core :as d]
   [datalevin.test.core :refer [server-fixture]]))

(use-fixtures :once server-fixture)

(defn- request-once [c req]
  ;; Observe the admission failure before the client's automatic retry.
  (client/call-with-request c req
    (fn []
      (let [pool (client/get-pool c)
            conn (client/get-connection pool)]
        (try
          (client/send-n-receive conn req)
          (finally (client/release-connection pool conn)))))))

(deftest standalone-write-retries-same-operation-after-writer-releases
  (let [uri  "dtlv://datalevin:datalevin@localhost"
        db   "write-retry"
        txs  [{:item/n 2}]
        kind op/tx-data+db-info-response-kind
        req  {:type kind :mode :request :writing? false
              :args [db txs false]
              :client-op-id (op/new-client-op-id)
              :client-op-hash (op/request-hash
                                (op/tx-request-payload kind db txs false))
              :client-op-response-kind kind}]
    (with-open [a (d/create-conn (str uri "/" db))]
      (let [b (client/new-client uri {:pool-size 1 :time-out 5000})]
        (try
          (client/open-database b db "datalog")
          (d/with-transaction [tx a]
            (d/transact! tx [{:item/n 1}])
            (let [reply (request-once b req)]
              (is (= :error-response (:type reply)))
              (is (= :server/busy (get-in reply [:err-data :error])))
              (is (true? (get-in reply [:err-data :retryable?])))))
          (let [reply  (request-once b req)
                replay (request-once b req)]
            (is (= :command-complete (:type reply)))
            (is (= :command-complete (:type replay)))
            (is (= (client/decode-tx-response reply)
                   (client/decode-tx-response replay))))
          (is (= [1 2] (mapv :v (d/datoms @a :ave :item/n))))
          (finally (client/disconnect b)))))))

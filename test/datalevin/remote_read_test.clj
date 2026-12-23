(ns datalevin.remote-read-test
  (:require
   [clojure.test :refer [deftest is use-fixtures]]
   [datalevin.client :as cl]
   [datalevin.client.snapshot :as snapshot]
   [datalevin.core :as d]
   [datalevin.interpret :refer [inter-fn]]
   [datalevin.server :as server]
   [datalevin.test.core :refer [server-fixture server-port]]
   [datalevin.util :as u])
  (:import
   [java.lang AutoCloseable]))

(use-fixtures :once server-fixture)

(defn- uri []
  (str "dtlv://datalevin:datalevin@localhost/" (random-uuid)))

(defn- error-code [f]
  (try (f) nil
       (catch clojure.lang.ExceptionInfo e (:error (ex-data e)))))

(deftest concurrent-readers-and-lazy-pages
  (d/with-kv [kv (uri) {:client-opts {:pool-size 3 :time-out 5000}}]
    (d/open-dbi kv "items")
    (d/transact-kv kv "items" [[:put 1 1] [:put 2 2] [:put 3 3]])
    (let [lookup (d/prepare-get-value kv "items")
          open   #(d/range-seq kv "items" [:all] :data :data false
                               {:batch-size 1})
          range  (d/with-read-transaction [view kv]
                   (let [rows   (seq (open))
                         writer (future
                                  (d/transact-kv kv "items" [[:put 3 30]])
                                  (d/with-read-transaction [_ kv]
                                    (lookup 3)))]
                     (is (= 30 (deref writer 10000 ::timeout)))
                     (is (= 3 (lookup 3) (d/get-value view "items" 3)))
                     (is (= [[1 1] [2 2] [3 3]] (vec rows)))
                     (open)))]
      (is (= :transaction/snapshot-lost (error-code #(seq range))))
      (is (= 30 (lookup 3)))
      (d/with-transaction-kv [tx kv]
        (d/transact-kv tx "items" [[:put 3 31]])
        (d/with-read-transaction [view tx]
          (is (= 31 (d/get-value view "items" 3)))
          (is (= :transaction/read-only
                 (error-code #(d/transact-kv tx "items" [[:put 3 32]]))))))
      (is (= 31 (lookup 3))))))

(deftest remote-ranges-respect-close-and-nested-scopes
  (d/with-kv [kv (uri) {:client-opts {:pool-size 1}}]
    (d/open-list-dbi kv "items")
    (d/put-list-items kv "items" 1 [1 2 3 4] :long :long)
    (let [open #(d/range-seq kv "items" [:all] :long :ignore false
                             {:batch-size 1})]
      (d/with-read-transaction [_ kv]
        (let [outer (seq (open))
              inner (d/with-read-transaction [_ kv]
                      (is (= 1 (first (second outer))))
                      (open))]
          (is (= :transaction/snapshot-lost (error-code #(seq inner))))
          (is (= 4 (count outer))))
        (with-open [^AutoCloseable rows (open)]
          (let [items (seq rows)]
            (is (= 1 (ffirst items)))
            (.close rows)
            (is (thrown? IllegalStateException (second items)))
            (is (thrown? IllegalStateException (seq rows)))
            (is (thrown? IllegalStateException (reduce into [] rows))))))
      ;; Pages of repeated keys are generated locally without a new request.
      (let [items (d/with-read-transaction [_ kv] (seq (open)))]
        (is (= :transaction/snapshot-lost (error-code #(second items))))))))

(deftest remote-reader-protects-the-catalog
  (d/with-kv [kv (uri) {:client-opts {:pool-size 2 :time-out 5000}}]
    (d/open-dbi kv "items")
    (d/transact-kv kv "items" [[:put 1 10]])
    (d/with-read-transaction [view kv]
      (let [before  (d/stat view)
            dropper (future (error-code #(d/drop-dbi kv "items")))]
        (is (= :transaction/active-readers (deref dropper 10000 ::timeout)))
        (is (= 10 (d/get-value view "items" 1)))
        (is (= :done
               (deref (future
                        (d/open-dbi kv "later")
                        (d/transact-kv kv "later" [[:put 1 20]])
                        :done)
                      10000 ::timeout)))
        (is (= before (d/stat view)))
        (is (= #{"items"} (set (d/list-dbis view))))))
    (is (= 20 (d/get-value kv "later" 1)))
    (d/drop-dbi kv "items")))

(deftest reader-cleanup-and-transport-loss
  (d/with-kv [kv (uri) {:client-opts {:pool-size 1 :time-out 5000}}]
    (d/open-dbi kv "items")
    (d/transact-kv kv "items" [[:put 1 1]])
    (is (thrown-with-msg? Exception #"callback error"
          (d/with-read-transaction [_ kv]
            (throw (ex-info "callback error" {})))))
    (d/with-read-transaction [_ kv]
      (let [{:keys [connection db-name]} (snapshot/read-scope kv)
            reply (cl/send-n-receive connection
                    {:type :clear-dbi :args [db-name "items"]})]
        (is (= :transaction/read-only (get-in reply [:err-data :error])))
        (is (= 1 (d/get-value kv "items" 1)))))
    (let [runs (atom 0)]
      (is (= :transaction/snapshot-lost
             (error-code
               #(d/with-read-transaction [_ kv]
                  (swap! runs inc)
                  (cl/close (:connection (snapshot/read-scope kv)))
                  (d/get-value kv "items" 1)))))
      (is (= 1 @runs)))
    (is (= 1 (d/with-read-transaction [_ kv] (d/get-value kv "items" 1))))
    (is (= :transaction/snapshot-lost
           (error-code
             #(d/with-read-transaction [_ kv]
                (cl/close (:connection (snapshot/read-scope kv)))
                :unconfirmed))))
    (d/transact-kv kv "items" [[:put 1 2]])
    (is (= 2 (d/get-value kv "items" 1)))))

(defn- with-single-slot-server [timeout-ms f]
  (let [dir (u/tmp-dir (str "read-timeout-" (random-uuid)))
        srv (server/create {:root dir :port 0 :transaction-threads 1
                            :read-transaction-timeout-ms timeout-ms})]
    (try
      (server/start srv)
      (binding [cl/*default-port* (server-port srv)]
        (f))
      (finally
        (server/stop srv)
        (u/delete-files dir)))))

(deftest remote-read-expiration-releases-capacity
  (with-single-slot-server 500
    (fn []
      (d/with-kv [kv (uri) {:client-opts {:pool-size 1}}]
        (d/open-dbi kv "items")
        (is (= :transaction/snapshot-lost
               (error-code
                 #(d/with-read-transaction [_ kv]
                    (Thread/sleep 1000)
                    (d/get-value kv "items" 1)))))
        (is (= :ok (d/with-read-transaction [_ kv] :ok)))))))

(deftest remote-read-capacity-rejection-preserves-the-reader
  (with-single-slot-server 30000
    (fn []
      (d/with-kv [kv (uri) {:client-opts {:pool-size 2 :time-out 2000}}]
        (d/open-dbi kv "items")
        (d/transact-kv kv "items" [[:put 1 10]])
        (d/with-read-transaction [view kv]
          (let [other (future
                        (try
                          (d/with-read-transaction [_ kv] :entered)
                          (catch clojure.lang.ExceptionInfo e
                            (:err-data (ex-data e)))))]
            (is (= {:error :server/busy :reason :transaction-capacity
                    :retryable? true}
                   (deref other 10000 ::timeout)))
            (is (= 10 (d/get-value view "items" 1)))))
        (is (= :ok (d/with-read-transaction [_ kv] :ok)))))))

(deftest recover-expired-session-before-pinning
  (let [address (uri)
        admin   (cl/new-client address {:pool-size 1})
        runs    (atom 0)]
    (try
      (d/with-kv [kv address {:client-opts {:pool-size 1 :time-out 10000}}]
        (d/open-dbi kv "items")
        (d/transact-kv kv "items" [[:put 1 10]])
        (let [client (.-client ^datalevin.remote.KVStore kv)]
          (cl/disconnect-client admin (cl/get-id client))
          (is (= 10 (d/with-read-transaction [view kv]
                      (swap! runs inc)
                      (d/get-value view "items" 1))))
          (is (= 1 @runs))
          (is (= 10 (d/with-read-transaction [view kv]
                      (d/get-value view "items" 1))))))
      (finally (cl/disconnect admin)))))

(deftest visit-with-explicit-types-defaults-to-raw-pairs
  (let [uri     (str "dtlv://datalevin:datalevin@localhost/" (random-uuid))
        visitor (inter-fn [_pair] :datalevin/terminate-visit)]
    (d/with-kv [kv uri]
      (d/open-dbi kv "items")
      (d/transact-kv kv "items" [[:put 1 "one"]] :long :string)
      (is (nil? (d/visit kv "items" visitor [:all] :long :string))))))

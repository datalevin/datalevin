(ns datalevin.remote-read-test
  (:require
   [clojure.test :refer [deftest is use-fixtures]]
   [datalevin.client :as cl]
   [datalevin.client.request :as cr]
   [datalevin.client.session :as session]
   [datalevin.client.snapshot :as snapshot]
   [datalevin.core :as d]
   [datalevin.interpret :refer [inter-fn]]
   [datalevin.server :as server]
   [datalevin.test.core :refer [server-fixture server-port]]
   [datalevin.util :as u])
  (:import
   [java.lang AutoCloseable]))

(use-fixtures :once server-fixture)

(defn- uri
  ([] (uri (random-uuid)))
  ([db-name] (str "dtlv://datalevin:datalevin@localhost/" db-name)))

(defn- error-code [f]
  (try (f) nil
       (catch clojure.lang.ExceptionInfo e (:error (ex-data e)))))

(defn- check-concurrent-open [reader write! read!]
  (let [job (d/with-read-transaction [view reader]
              (let [writer (future (write!))]
                (is (= :committed (deref writer 5000 ::blocked)))
                (is (= 10 (read! view)))
                writer))]
    ;; Join even when opening the second client waited for the first reader.
    (is (= :committed (deref job 10000 ::timeout)))
    (is (= 20 (d/with-read-transaction [view reader] (read! view))))))

(defn- check-concurrent-kv-open [address reader]
  (d/open-dbi reader "items")
  (d/transact-kv reader "items" [[:put 1 10]])
  (check-concurrent-open
    reader
    #(d/with-kv [writer address]
       (d/open-dbi writer "items")
       (d/transact-kv writer "items" [[:put 1 20]])
       :committed)
    #(d/get-value % "items" 1)))

(deftest new-clients-can-attach-during-a-read
  (let [address (uri)]
    (with-open [^java.io.Closeable reader (d/create-conn address)]
      (d/transact! reader [{:db/id 1 :balance 10}])
      (check-concurrent-open
        reader
        #(with-open [^java.io.Closeable writer (d/create-conn address)]
           (d/transact! writer [{:db/id 1 :balance 20}])
           :committed)
        #(:balance (d/pull % [:balance] 1)))
      (check-concurrent-kv-open address (d/datalog-kv reader))))
  (let [address (uri)]
    (d/with-kv [reader address]
      (check-concurrent-kv-open address reader))))

(deftest kv-reader-before-datalog-runtime-starts
  (let [db-name (str (random-uuid))
        address (uri db-name)
        admin   (cl/new-client address {:pool-size 1})]
    (try
      (with-open [^java.io.Closeable conn (d/create-conn address)]
        (d/transact! conn [{:db/id 1 :balance 10}]))
      (cl/close-database admin db-name)
      (d/with-kv [reader address]
        (check-concurrent-kv-open address reader))
      (with-open [^java.io.Closeable conn (d/create-conn address)]
        (is (= {:balance 10} (d/pull @conn [:balance] 1))))
      (finally (cl/disconnect admin)))))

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

(deftest failed-reader-open-releases-the-connection
  (doseq [reply [(java.io.IOException. "lost reply")
                 (AssertionError. "failed to decode reply")
                 {:type :copy-out-response}
                 {:type :unexpected}
                 {:type :command-complete}
                 {:type :command-complete :result {:ha-snapshot-lsn 3}}
                 nil]]
    (let [events (atom [])
          req    {:type :open-read-transaction :args ["items"] :ha-min-lsn 4}
          send!  (fn [_ _] (if (instance? Throwable reply) (throw reply) reply))
          ops    {:reserve-reader?    true
                  :get-pool           (constantly :pool)
                  :checkout           (constantly :socket)
                  :send-n-receive     send!
                  :close              #(swap! events conj [:close %])
                  :release-connection #(swap! events conj [:release %1 %2])}
          result
          (try
            (cr/with-budget (cr/budget 5000 0 nil req)
              (session/request-bound! nil req "localhost" 0 ops))
            (catch Throwable t t))]
      (cond
        (instance? Throwable reply) (is (identical? reply result))
        (= :command-complete (:type reply))
        (is (= :ha/read-unsupported (:error (ex-data result))))
        :else (is (= :transaction/invalid-open (:error (ex-data result)))))
      (is (= [[:close :socket] [:release :pool :socket]] @events)))))

(deftest only-reserved-requests-can-open-a-reader
  (d/with-kv [kv (uri) {:client-opts {:pool-size 1 :time-out 5000}}]
    (let [client (.-client ^datalevin.remote.KVStore kv)
          db     (.-db-name ^datalevin.remote.KVStore kv)
          req    {:type :open-read-transaction :args [db]}]
      (is (= :transaction/invalid-open (error-code #(cl/request client req))))
      (is (= :transaction/invalid-open
             (error-code #(cl/copy-in client req [] 1))))
      (is (= :ok (d/with-read-transaction [_ kv] :ok))))))

(deftest explicit-ha-floor-cannot-be-ignored
  (d/with-kv [kv (uri) {:client-opts {:pool-size 1 :time-out 5000}}]
    (doseq [invalid [0 -1 1.2 nil]]
      (is (= :transaction/invalid-read-options
             (error-code
               #(d/with-read-transaction [_ kv {:ha-min-lsn invalid}]
                  (is false))))))
    (is (= :ha/read-unsupported
           (error-code #(d/with-read-transaction [_ kv {:ha-min-lsn 1}]
                          (is false)))))
    (is (= :ok (d/with-read-transaction [_ kv] :ok)))))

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
    (let [primary (ex-info "callback failed" {})
          result
          (try
            (d/with-read-transaction [_ kv]
              (cl/close (:connection (snapshot/read-scope kv)))
              (throw primary))
            (catch Throwable t t))]
      (is (identical? primary result))
      (is (= [:transaction/snapshot-lost]
             (mapv #(-> % ex-data :error) (.getSuppressed ^Throwable primary))))
      (is (nil? (snapshot/read-scope kv))))
    (d/transact-kv kv "items" [[:put 1 2]])
    (is (= 2 (d/with-read-transaction [view kv]
               (d/get-value view "items" 1))))))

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

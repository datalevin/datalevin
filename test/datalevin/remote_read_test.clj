(ns datalevin.remote-read-test
  (:require
   [clojure.test :refer [deftest is use-fixtures]]
   [datalevin.client :as cl]
   [datalevin.client.request :as cr]
   [datalevin.client.session :as session]
   [datalevin.client.snapshot :as snapshot]
   [datalevin.command :as cmd]
   [datalevin.core :as d]
   [datalevin.interface :as i]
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

(deftest remote-metadata-follows-the-pinned-reader
  (with-open [^java.io.Closeable conn (d/create-conn (uri))]
    (let [old   @conn
          _     (d/transact! conn [{:db/id 1 :balance 10}])
          store (:store @conn)
          tx    (i/max-tx store)
          check (fn [limit expected-tx]
                  (let [info (i/db-info store)]
                    (is (= limit (:cache-limit (d/opts conn))
                           (get-in info [:opts :cache-limit])))
                    (is (= expected-tx (i/max-tx store) (:max-tx info)))))]
      (i/assoc-opt store :cache-limit 64)
      (d/with-read-transaction [view old]
        (is (= tx (:max-tx view)))
        (is (= 1 (:max-eid view)))
        (is (= {:max-tx tx :max-eid 1}
               (:db-counters (snapshot/read-scope store))))
        (let [writer (future
                       (i/assoc-opt store :cache-limit 5)
                       (d/transact! conn [{:db/id 2 :balance 20}])
                       :done)]
          (is (= :done (deref writer 10000 ::timeout))))
        (d/with-read-transaction [nested conn]
          (is (= tx (:max-tx nested)))
          (is (= 1 (:max-eid nested))))
        ;; Older servers leave counters out of the open response.
        (snapshot/with-scope (dissoc (snapshot/read-scope store) :db-counters)
          #(d/with-read-transaction [nested conn]
             (is (= tx (:max-tx nested)))
             (is (= 1 (:max-eid nested)))))
        (check 64 tx))
      (d/with-read-transaction [view old]
        (is (= 2 (:max-eid view)))
        (check 5 (inc (long tx)))))))

(deftest range-batches-match-embedded-and-remote
  (doseq [address [nil (uri)]]
    (d/with-kv [kv address]
      (d/open-dbi kv "flags")
      (d/transact-kv kv "flags" [[:put 1 false] [:put 2 true] [:put 3 false]])
      (d/with-read-transaction [view kv]
        (let [open #(d/range-seq view "flags" [:all] :data :data true
                                 {:batch-size 2})]
          (is (false? (d/get-first view "flags" [:all] :data :data true)))
          (is (true? (d/get-first view "flags" [:all] :data :ignore true)))
          (with-open [^AutoCloseable rows (open)]
            (is (= [false true false] (vec (seq rows)))))
          (with-open [^AutoCloseable rows (open)]
            (is (= [[false true] [false]] (reduce conj [] rows))))
          (with-open [^AutoCloseable rows (open)]
            (is (= [false true] (reduce (fn [_ page] (reduced page))
                                        nil rows)))))))))

(deftest range-callbacks-preserve-false-values
  (doseq [address [nil (uri)]]
    (d/with-kv [kv address]
      (d/open-dbi kv "flags")
      (d/transact-kv kv "flags" [[:put 1 false] [:put 2 true]])
      (d/with-read-transaction [view kv]
        (let [keep-false (inter-fn [_ v] (when-not v false))
              match-all  (inter-fn [_k _v] true)]
          (is (= [false] (vec (d/range-keep view "flags" keep-false
                                            [:all] :data :data false))))
          (is (= [false false]
                 (vec (d/range-keep view "flags" (inter-fn [_] false)
                                    [:all]))))
          (is (false? (d/get-some view "flags" match-all [:all]
                                  :data :data true false)))
          (is (= [[1 nil] [2 nil]]
                 (vec (d/range-filter view "flags" (inter-fn [_ v] (nil? v))
                                      [:all] :data :ignore false false))))
          (is (= [false true]
                 (vec (d/range-filter view "flags" match-all [:all]
                                      :data :data true false)))))))))

(defn- check-list-keep [view dbi kt]
  (is (= [true]
         (vec (d/list-range-keep view dbi (inter-fn [_ v] v)
                                 [:all] kt [:all] :boolean false)))))

(deftest false-list-keys-and-values
  (doseq [address [nil (uri)]]
    (d/with-kv [kv address]
      (d/open-list-dbi kv "flags")
      (d/put-list-items kv "flags" false [false true] :boolean :boolean)
      (d/with-read-transaction [view kv]
        (check-list-keep view "flags" :boolean)
        (is (= 2 (d/list-count view "flags" false :boolean)))
        (is (d/in-list? view "flags" false false :boolean :boolean))
        (is (= [false true]
               (vec (d/get-list view "flags" false :boolean :boolean))))
        (with-open [^AutoCloseable rows
                    (d/range-seq view "flags" [:at-most false]
                                 :boolean :boolean true {:batch-size 1})]
          (is (= [false true] (vec (seq rows)))))))))

(deftest custom-range-reads-match-embedded-and-remote
  (doseq [address [nil (uri)]]
    (d/with-kv [kv address]
      (d/register-type kv :app/task
                       {:index {:type :long
                                :order-fn (inter-fn [v] (:rank v))}})
      (d/open-dbi kv "tasks" {:key-type :app/task})
      (d/open-list-dbi kv "states" {:key-type :app/task})
      (d/put-list-items kv "states" {:rank 1} [false true] :app/task :boolean)
      (d/transact-kv kv "tasks" [[:put {:rank 1 :id 1} false]
                                 [:put {:rank 1 :id 2} false]
                                 [:put {:rank 2 :id 3} true]])
      (d/with-read-transaction [view kv]
        (check-list-keep view "states" :app/task)
        (is (true? (d/get-first view "tasks" [:all] :data :ignore true)))
        (is (nil? (d/get-first view "tasks" [:greater-than {:rank 2}]
                               :data :ignore true)))
        (is (false? (d/get-first view "tasks" [:all] :data :data true)))
        (let [bounds [:closed-back {:rank 2} {:rank 1}]]
          (with-open [^AutoCloseable rows
                      (d/range-seq view "tasks" bounds :data :data false
                                   {:batch-size 1})]
            (is (= (d/get-range view "tasks" bounds) (vec (seq rows))))))))))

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

(deftest live-operational-reads-stay-outside-remote-snapshots
  (d/with-kv [kv (uri) {:wal? true :client-opts {:pool-size 1}}]
    (d/open-dbi kv "items")
    (d/transact-kv kv "items" [[:put 1 10]])
    (is (:wal? (d/txlog-watermarks kv)))
    (d/with-read-transaction [view kv]
      (is (= :transaction/read-only (error-code #(d/txlog-watermarks view))))
      (is (= :transaction/read-only (error-code #(d/open-tx-log kv 1))))
      (let [{:keys [connection db-name]} (snapshot/read-scope view)]
        ;; Send directly on the reserved socket to exercise server admission.
        (doseq [[op & params] [[:open-tx-log 1 nil] [:open-tx-log-rows 1 nil]
                              [:open-tx-log-batch 1 nil] [:txlog-watermarks]
                              [:ha-watermark] [:read-commit-marker]
                              [:verify-commit-marker!] [:replica-status]
                              [:list-snapshots] [:txlog-retention-state]
                              [:snapshot-scheduler-state]]]
          (is (cmd/read-only? op) op)
          (let [args  (into [db-name] params)
                reply (cl/send-n-receive connection {:type op :args args})]
            (is (= :transaction/read-only (get-in reply [:err-data :error]))
                op))))
      (is (= 10 (d/get-value view "items" 1))))
    (is (seq (d/open-tx-log kv 1)))))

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

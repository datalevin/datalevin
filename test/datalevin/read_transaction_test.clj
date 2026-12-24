(ns datalevin.read-transaction-test
  (:require
   [clojure.test :refer [deftest is testing use-fixtures]]
   [datalevin.core :as d]
   [datalevin.db :as db]
   [datalevin.db.read-cache :as cache]
   [datalevin.interface :as i]
   [datalevin.lmdb :as l]
   [datalevin.protocol :as protocol]
   [datalevin.pull-api :as pull]
   [datalevin.query.optimizer.evidence :as evidence]
   [datalevin.query.snapshot :as snapshot]
   [datalevin.test.core :refer [db-fixture]]
   [datalevin.util :as u])
  (:import
   [java.io Closeable]
   [java.lang AutoCloseable]
   [java.lang.management ManagementFactory]
   [java.nio ByteBuffer]))

(use-fixtures :each db-fixture)

(def schema
  {:balance {:db/valueType :db.type/long}
   :friend  {:db/valueType :db.type/ref}
   :name    {:db/unique :db.unique/identity}})

(def balance '[:find ?v . :where [1 :balance ?v]])

(defn- error-code [f]
  (try (f) nil
       (catch clojure.lang.ExceptionInfo e (:error (ex-data e)))))

(deftest scoped-reader-ownership
  (let [events  (atom [])
        writer? (atom false)
        db      (reify
                  l/IWriting
                  (writing? [_] @writer?)
                  (write-txn [_]
                    (swap! events conj :writer)
                    (delay :write))
                  i/ILMDB
                  (get-rtx [_]
                    (swap! events conj :borrow)
                    :read)
                  (return-rtx [_ txn] (swap! events conj [:return txn])))]
    (testing "nested borrows are balanced even when the body throws"
      (is (thrown-with-msg? Exception #"read failed"
            (l/with-read-txn [outer (do (swap! events conj :open) db)]
              (l/with-read-txn [inner db :snapshot]
                (is (= :read outer inner))
                (throw (Exception. "read failed"))))))
      (is (= [:open :borrow :borrow [:return :read] [:return :read]]
             @events)))
    (reset! events [])
    (reset! writer? true)
    (testing "a writer stays caller-owned and snapshots defer writer lookup"
      (is (= :write (l/with-read-txn [txn db] txn)))
      (is (nil? (l/with-read-txn [txn db :snapshot] txn)))
      (is (= [:writer] @events)))
    (testing "an explicit reader borrows independently of the writer"
      (is (= :read (l/with-read-txn [txn db :reader] txn)))
      (is (= [:writer :borrow [:return :read]] @events)))))

(deftest read-callback-validates-the-source-before-entry
  (doseq [source [nil :invalid {} (atom nil)]]
    (is (= :transaction/unsupported-read-source
           (error-code #(d/with-read-transaction-fn source identity)))))
  (let [kv (d/open-kv nil)]
    (d/close-kv kv)
    (is (thrown? Exception (d/with-read-transaction [_ kv] ::entered)))))

(deftest read-scopes-are-local-to-the-thread-and-environment
  (d/with-kv [a nil]
    (d/with-kv [b nil]
      (let [put! #(d/transact-kv %1 "t" [[:put :v %2]])
            read #(d/get-value % "t" :v)]
        (doseq [kv [a b]]
          (d/open-dbi kv "t")
          (put! kv 1))
        (let [returned
              (d/with-read-transaction-fn
                a
                (fn [outer]
                  (put! b 2)
                  (is (thrown-with-msg? Exception #"inner"
                        (d/with-read-transaction [inner b]
                          (is (= :transacted
                                 (deref (future (put! a 3) (put! b 4))
                                        10000 ::timeout)))
                          (is (= [1 2] [(read outer) (read inner)]))
                          (d/with-read-transaction [_ a]
                            (is (= 1 (read a)))
                            (throw (ex-info "inner" {}))))))
                  (is (= 4 (read b)))
                  (put! b 5)
                  (is (= :transaction/read-only (error-code #(put! a 6))))
                  (is (= 1 (read a)))
                  outer))]
          (is (= [3 5] [(read returned) (read b)])))))))

(deftest connection-aliases-share-both-the-snapshot-and-write-guard
  (let [dir (u/tmp-dir (str "read-alias-" (random-uuid)))]
    (try
      (let [kv
            (with-open [^Closeable a (d/create-conn dir schema)
                        ^Closeable b (d/create-conn dir)]
              (d/transact! a [{:db/id 1 :balance 70}])
              (d/with-read-transaction [_ a]
                (let [writer (future
                               (d/transact! b [{:db/id 1 :balance 60}])
                               (d/q balance @b))]
                  (is (= 60 (deref writer 10000 ::timeout))))
                (is (= 70 (d/q balance @b)))
                (is (= :transaction/read-only
                       (error-code #(d/transact! b [{:db/id 1 :balance 0}]))))
                (is (= :transaction/read-only
                       (error-code #(d/create-conn dir {:new {}})))))
              (is (= 60 (d/q balance @a)))
              (is (not (contains? (d/schema b) :new)))
              (d/datalog-kv a))]
        ;; A failed schema-bearing open must not retain a third reference.
        (is (d/closed-kv? kv)))
      (finally (u/delete-files dir)))))

(deftest rejected-option-changes-leave-the-live-store-unchanged
  (doseq [wal? [false true]]
    (with-open [^Closeable conn
                (d/create-conn nil schema {:wal? wal? :cache-limit 64})]
      (d/with-read-transaction [db conn]
        (doseq [limit [64 5]]
          (is (= :transaction/read-only
                 (error-code #(d/datalog-index-cache-limit db limit)))))
        (is (= 64 (d/datalog-index-cache-limit db))))
      (is (= 64 (:cache-limit (d/opts conn))))
      (d/datalog-index-cache-limit @conn 5)
      (is (= 5 (d/datalog-index-cache-limit @conn))))))

(deftest bound-db-counters-follow-the-reader
  (doseq [wal? [false true]]
    (with-open [^Closeable conn (d/create-conn nil schema {:wal? wal?})]
      ;; Commit after capturing the connection value but before the pin.
      (let [source (delay
                     (let [old @conn]
                       (d/transact! conn [{:db/id 1 :balance 10}])
                       old))]
        (d/with-read-transaction [view source]
          (let [tx (i/max-tx (:store view))]
            (is (= tx (:max-tx view)))
            (is (= 1 (d/max-eid view) (:max-eid view)))
            (is (= 10 (d/q balance view)))
            (let [writer (future
                           (d/transact! conn [{:db/id 2 :balance 20}])
                           :done)]
              (is (= :done (deref writer 10000 ::timeout))))
            ;; A fresh deref can also be ahead of the inherited reader.
            (d/with-read-transaction [nested conn]
              (is (= tx (:max-tx nested)))
              (is (= 1 (d/max-eid nested) (:max-eid nested)))
              (is (nil? (d/pull nested [:balance] 2))))))
        (is (= 2 (:max-eid @conn)))))))

(deftest metadata-and-pending-datoms-follow-the-pinned-reader
  (doseq [wal? [false true]]
    (with-open [^Closeable conn
                (d/create-conn nil schema {:wal? wal? :cache-limit 64})]
      (d/transact! conn [{:db/id 1 :balance 10}])
      (let [store   (:store @conn)
            before  (i/max-tx store)
            opts    (i/opts store)
            pending (:db-after (d/tx-data->simulated-report
                                 @conn [[:db/add 1 :balance 20]]))]
        (d/with-read-transaction [view pending]
          (is (db/pending-tx-cache? view))
          (is (= {:balance 20} (d/pull view [:balance] 1)))
          ;; Load through the same Store so its live allocator advances.
          (let [writer (future
                         (i/assoc-opt store :cache-limit 5)
                         (i/load-datoms store [(d/datom 2 :balance 30)])
                         (i/max-tx store))]
            (is (= (inc (long before)) (deref writer 10000 ::timeout))))
          (is (= before (i/max-tx store)))
          (is (= opts (d/opts conn)))
          (is (db/pending-tx-cache? view))
          (is (= {:balance 20} (d/pull view [:balance] 1)))
          (is (nil? (d/pull view [:balance] 2))))
        (is (= 5 (:cache-limit (d/opts conn))))
        (is (= (inc (long before)) (i/max-tx store)))
        (is (not (db/pending-tx-cache? pending)))))))

(deftest kv-first-metadata-and-writer-local-metadata
  (with-open [^Closeable conn (d/create-conn nil schema {:cache-limit 64})]
    (let [store (:store @conn)
          tx    (i/max-tx store)]
      (d/with-read-transaction [_ (d/datalog-kv conn)]
        (let [writer (future
                       (i/assoc-opt store :cache-limit 5)
                       (d/transact! conn [{:db/id 1 :balance 10}])
                       :done)]
          (is (= :done (deref writer 10000 ::timeout))))
        (is (= 64 (:cache-limit (d/opts conn))))
        (is (= tx (i/max-tx (:store @conn))))
        (d/with-read-transaction [view conn]
          (is (= 64 (d/datalog-index-cache-limit view)))
          (is (= tx (i/max-tx (:store view)))))))
    (d/with-transaction [writer conn]
      (i/assoc-opt (:store @writer) :cache-limit 7)
      (d/transact! writer [{:db/id 1 :balance 20}])
      (d/with-read-transaction [view writer]
        (is (= 7 (d/datalog-index-cache-limit view)))
        (is (= (:max-tx view) (i/max-tx (:store view)))))
      (d/abort-transact writer))
    (is (= 5 (:cache-limit (d/opts conn))))))

(deftest direct-index-reads-follow-the-pinned-revision
  (doseq [wal? [false true]]
    (with-open [^Closeable conn (d/create-conn nil schema {:wal? wal?})]
      (d/transact! conn [{:db/id 1 :name "a" :balance 70 :friend 2}
                         {:db/id 2 :balance 30}])
      (let [read-ids
            (fn [db]
              [(d/max-eid db)
               (d/entid db [:name "a"])
               (d/cardinality db :balance)
               (d/count-datoms db 1 :balance 70)
               (mapv :e (d/search-datoms db nil :balance 70))
               (mapv :v (d/index-range db :balance 0 100))
               (mapv :e (d/seek-datoms db :ave :balance 50 nil 1))
               (mapv :e (d/rseek-datoms db :ave :balance 50 nil 1))
               (set (map :db/id (:_friend (d/entity db 2))))])
            before [2 1 2 1 [1] [30 70] [1] [2] #{1}]
            after  [3 3 3 0 [3] [30 40 70] [3] [1] #{3}]
            writer (fn []
                     (d/transact! conn [[:db/retract 1 :name "a"]
                                        [:db/retract 1 :friend 2]
                                        {:db/id 1 :balance 40}
                                        {:db/id 3 :name "a" :balance 70
                                         :friend 2}])
                     (read-ids @conn))]
        (d/with-read-transaction [view conn]
          (is (= after (deref (future (writer)) 10000 ::timeout)))
          (is (= before (read-ids view) (read-ids @conn))))
        (is (= after (read-ids @conn)))))))

(deftest rank-list-and-prepared-reads-use-the-same-snapshot
  (doseq [wal? [false true]]
    (d/with-kv [kv nil {:wal? wal?}]
      (d/open-dbi kv "t")
      (d/open-list-dbi kv "l")
      (d/transact-kv kv "t" [[:put 2 20] [:put 3 30]] :long :long)
      (d/put-list-items kv "l" 1 [2 3] :long :long)
      (let [lookup (d/prepare-get-value kv "t" :long :long)
            read-all
            (fn [view]
              [(lookup 2)
               (d/execute-prepared lookup view 2)
               (d/get-rank view "t" 2 :long)
               (d/get-by-rank view "t" 0 :long :long false)
               (d/range-count view "t" [:all] :long)
               (vec (d/key-range view "t" [:all] :long))
               (d/list-count view "l" 1 :long)
               (vec (d/get-list view "l" 1 :long :long))
               (boolean (d/in-list? view "l" 1 2 :long :long))
               (d/list-range-first view "l" [:all] :long [:all] :long)])
            before [20 20 0 [2 20] 2 [2 3] 2 [2 3] true [1 2]]
            after  [25 25 1 [1 10] 3 [1 2 3] 1 [3] false [1 3]]]
        (d/with-read-transaction [view kv]
          (is (= :transacted
                 (deref (future
                          (d/transact-kv kv "t" [[:put 1 10] [:put 2 25]]
                                         :long :long)
                          (d/del-list-items kv "l" 1 [2] :long :long))
                        10000 ::timeout)))
          (is (= before (read-all view))))
        (is (= after (read-all kv)))))))

(deftest rejected-bulk-writes-cannot-leak-into-a-later-commit
  (d/with-kv [kv nil]
    (let [writer (d/search-index-writer kv)]
      (d/write writer :before "blue")
      (d/with-read-transaction [_ kv]
        (is (= :transaction/read-only
               (error-code #(d/search-index-writer kv))))
        (is (= :transaction/read-only
               (error-code #(d/write writer :rejected "blue"))))
        (is (= :transaction/read-only (error-code #(d/commit writer)))))
      (d/commit writer)
      (is (= [:before] (vec (d/search (d/new-search-engine kv) "blue")))))))

(deftest read-only-checks-precede-administration-and-write-submission
  (doseq [wal? [false true]]
    (with-open [^Closeable conn (d/create-conn nil schema {:wal? wal?})]
      (let [kv     (d/datalog-kv conn)
            tx     (d/prepare-tx conn [[:db/add 1 :balance (d/tx-param :n)]])
            called (atom false)]
        (d/open-dbi kv "app")
        (d/transact! conn [{:db/id 1 :balance 70}])
        (d/transact-kv kv "app" [[:put :balance 70]])
        (let [update! (d/prepare-update-kv
                        kv "app" (fn [v] (reset! called true) v))]
          (d/with-read-transaction [view kv]
            (doseq [[op run]
                    [[:reset #(d/reset-conn! conn @conn)]
                     [:fill #(d/fill-db @conn [(d/datom 1 :balance 0)])]
                     [:re-index #(d/re-index conn {})]
                     [:re-index-kv #(d/re-index view {})]
                     [:schema #(d/update-schema conn {:other {}})]
                     [:jobs #(d/process-secondary-index-jobs! conn)]
                     [:wait #(d/wait-for-secondary-index conn {:process? true})]
                     [:snapshot #(d/create-snapshot! view)]
                     [:gc #(d/gc-txlog-segments! view)]
                     [:prepared #(tx {:n 0})]
                     [:prepared-kv #(update! :balance)]
                     [:async #(d/transact-async conn [{:db/id 1 :balance 0}])]
                     [:async-kv #(d/transact-kv-async
                                   view [[:put "app" :balance 0]])]]]
              (testing (name op)
                (is (= :transaction/read-only (error-code run)))))
            (is (false? @called))
            (let [report (d/gc-txlog-segments! view {:dry-run? true})]
              (is (true? (:dry-run? report))))))
        (is (= 70 (d/q balance @conn) (d/get-value kv "app" :balance)))))))

(deftest read-only-checks-preserve-staged-writes
  (doseq [wal? [false true]]
    (with-open [^Closeable conn (d/create-conn nil schema {:wal? wal?})]
      (d/with-transaction [tx conn]
        (d/transact! tx [{:db/id 1 :balance 70}])
        (d/transact! tx [{:db/id 1 :balance 60}])
        (d/with-read-transaction [db tx]
          (is (= 60 (d/q balance db)))
          (is (= :transaction/read-only
                 (error-code #(d/transact! tx [{:db/id 1 :balance 0}]))))
          (is (= 60 (d/q balance db))))
        (d/transact! tx [{:db/id 1 :balance 50}]))
      (is (= 50 (d/q balance @conn))))))

(defn- while-blocked
  "Run check while work is waiting for this exact monitor. Release the
  monitor before joining the worker, including on a failed assertion."
  [monitor work check]
  (let [started (promise)
        bean    (ManagementFactory/getThreadMXBean)
        job     (locking monitor
                  (let [job (future
                              (deliver started (.getId (Thread/currentThread)))
                              (work))
                        tid (long (deref started 10000 -1))]
                    (loop [n 0]
                      (let [info (.getThreadInfo bean tid)
                            lock (some-> info .getLockInfo)]
                        (cond
                          (and lock
                               (= (.getIdentityHashCode lock)
                                  (System/identityHashCode monitor)))
                          (check)
                          (or (realized? job) (> n 5000))
                          (is false "Worker did not reach the monitor")
                          :else (do (Thread/sleep 1) (recur (inc n))))))
                    job))]
    (deref job 10000 ::timeout)))

(deftest schema-publication-and-result-cache-agree
  (doseq [wal? [false true]]
    (with-open [^Closeable conn
                (d/create-conn nil schema {:wal? wal? :cache-limit 64})]
      (d/transact! conn [{:db/id 1 :balance 70}])
      (let [db     @conn
            lookup (d/prepare-q db balance)
            lock   (.publicationLock (cache/cache-for-store (:store db)))
            check  (fn []
                     (d/with-read-transaction [view conn]
                       (is (contains? (d/schema conn) :balance))
                       (let [plan (d/explain {:run? true} balance view)]
                         (is (= 70 (lookup []) (d/q balance view)
                                (:balance (d/pull view [:balance] 1))
                                (:result plan))))))]
        (is (= 70 (lookup [])))
        (is (map? (while-blocked
                    lock #(d/update-schema conn {} nil {:balance :renamed})
                    check)))
        (is (nil? (lookup [])))
        (is (= {:renamed 70} (d/pull db [:renamed] 1)))))))

(deftest first-read-after-reopening-the-kv-catalog
  (doseq [wal? [false true]]
    (let [dir (u/tmp-dir (str "read-catalog-" (random-uuid)))]
      (try
        (d/with-kv [kv dir {:wal? wal?}]
          (doseq [table ["a" "b" "c"]] (d/open-dbi kv table))
          (d/transact-kv kv [[:put "a" 1 10] [:put "b" 1 20] [:put "c" 1 30]]))
        (doseq [flags [#{:notls} #{:rdonly-env}]]
          (d/with-kv [kv dir {:wal? wal? :flags flags}]
            (d/with-read-transaction [view kv]
              (is (= 10 (d/get-value view "a" 1)))
              (is (= 1 (d/entries view "b")))
              (is (= [[1 30]] (d/get-range view "c" [:all]))))))
        (finally (u/delete-files dir))))))

(deftest synchronous-search-shares-the-domain-across-handles
  (doseq [wal? [false true]]
    (d/with-kv [kv nil {:wal? wal?}]
      (let [a    (d/new-search-engine kv)
            b    (d/new-search-engine kv)
            hits #(vec (d/search % "blue"))]
        (d/add-doc a :one "blue")
        (d/with-read-transaction [_ kv]
          (is (= [:one] (hits a) (hits b)))
          (is (= :doc-added
                 (deref (future (d/add-doc b :two "blue")) 10000 ::timeout)))
          (is (= 1 (d/doc-count a) (d/doc-count b)))
          (is (= [:one] (hits a) (hits b))))
        (is (= #{:one :two} (set (hits a)) (set (hits b))))
        (d/remove-doc a :one)
        (is (= [:two] (hits b)))))))

(deftest first-search-handle-does-not-publish-an-old-snapshot
  (doseq [wal? [false true]]
    (d/with-kv [kv nil {:wal? wal?}]
      (let [writer (d/search-index-writer kv)
            add!   (fn [ref]
                     (d/write writer ref "blue")
                     (d/commit writer))]
        (add! :one)
        (let [engine (d/with-read-transaction [_ kv]
                       (is (= :transacted
                              (deref (future (add! :two)) 10000 ::timeout)))
                       (let [e (d/new-search-engine kv)]
                         (is (= [:one] (vec (d/search e "blue"))))
                         e))]
          (is (= #{:one :two} (set (d/search engine "blue")))))))))

(deftest standalone-sample-uses-one-reader
  (doseq [wal? [false true]]
    (d/with-kv [kv nil {:wal? wal?}]
      (d/open-dbi kv "a")
      (d/transact-kv kv "a" [[:put 1 :a] [:put 2 :b] [:put 3 :c]])
      ;; Rank selection starts after counting, before reading any values.
      (is (= [:a :b :c]
             (while-blocked
               u/sample-cache
               #(d/sample-kv kv "a" 3)
               #(d/transact-kv kv "a" [[:del 1] [:del 2] [:del 3]
                                        [:put 4 :new]]))))
      (is (nil? (d/sample-kv kv "a" 3))))))

(defn- commit! [conn ^long n]
  (d/with-transaction [tx conn]
    (d/transact! tx [{:db/id 1 :balance n :friend 2}
                     {:db/id 2 :balance (- 100 n)}])
    (d/transact-kv (d/datalog-kv tx) "app" [[:put :balance n]])))

(defn- concurrent-commit! [conn n]
  ;; Fill the newer revision's query and index caches on the writer thread.
  (let [writer (future
                 (commit! conn n)
                 (d/pull @conn [:balance] 2)
                 (d/q balance @conn))]
    (is (= n (deref writer 10000 ::timeout)))))

(deftest kv-scope-reuses-datalog-metadata-until-reader-release
  (doseq [wal? [false true]]
    (with-open [^Closeable conn
                (d/create-conn nil schema {:wal? wal? :cache-limit 64})]
      (let [kv    (d/datalog-kv conn)
            db    @conn
            store (:store db)
            query (d/prepare-q db balance)]
        (d/open-dbi kv "app")
        (commit! conn 70)
        (d/with-read-transaction [_ kv]
          (is (nil? (snapshot/schema-view kv)))
          (is (snapshot/cache-current? kv (cache/cache-for-store store)))
          (is (= {:balance 70} (d/pull db [:balance] 1)))
          (let [view (snapshot/schema-view kv)]
            (is (some? view))
            (d/with-read-transaction [_ db]
              (is (identical? view (snapshot/schema-view kv)))
              (is (= 70 (query []))))
            (concurrent-commit! conn 60)
            (is (not (snapshot/cache-current?
                       kv (cache/cache-for-store store))))
            (is (= 70 (query [])))
            (is (identical? view (snapshot/schema-view kv)))))
        (is (nil? (snapshot/schema-view kv)))
        (is (= 60 (query [])))))))

(deftest shared-read-transaction
  (doseq [wal? [false true]
          source [identity deref d/datalog-kv]]
    (with-open [^Closeable conn (d/create-conn nil schema {:wal? wal?})]
      (d/open-dbi (d/datalog-kv conn) "app")
      (commit! conn 70)
      (let [db     @conn
            query  (d/prepare-q db balance)
            lookup (d/prepare-pull db [:balance])]
        (is (= :done
               (d/with-read-transaction [view (source conn)]
                 ;; Pin on entry, even before the first user read.
                 (concurrent-commit! conn 60)
                 (let [kv (if (d/db? view) (d/datalog-kv view) view)]
                   (is (= 70 (d/get-value kv "app" :balance)))
                   (is (= 70 (d/q balance db) (query [])))
                   (is (= {:balance 30} (lookup 2)))
                   (d/with-read-transaction [nested kv]
                     (is (= [[:balance 70]]
                            (d/get-range nested "app" [:all])))
                     (is (= [{:balance 70} {:balance 30}]
                            (d/pull-many db [:balance] [1 2]))))
                   (is (= 70 (d/get-value kv "app" :balance))))
                 :done)))
        (is (= 60 (query [])))
        (is (= {:balance 40} (lookup 2)))
        (is (= 60 (d/get-value (d/datalog-kv conn) "app" :balance)))))))

(deftest read-transaction-pins-aggregate-planning-and-execution
  (let [many  {:db/valueType   :db.type/long
               :db/cardinality :db.cardinality/many}
        query '[:find (count ?e) . :with ?b
                :where [?e :a ?a] [?e :b ?b]]]
    (with-open [^Closeable conn (d/create-conn nil {:a many :b many})]
      (d/transact! conn [{:db/id 1 :a [1 2 3] :b [1 2 3 4]}
                         {:db/id 2 :a [1 2]}
                         {:db/id 3 :b [1 2]}])
      (d/with-read-transaction [db conn]
        (let [revision (evidence/revision db)
              writer   (future
                         (d/transact! conn [{:db/id 1 :b [5 6 7]}])
                         (d/q query @conn))]
          (is (= 7 (deref writer 10000 ::timeout)))
          (let [plan   (d/explain {:run? true :evidence? true} query db)
                facts  (get-in plan [:evidence :observations])
                winner (:selected-plan-alternative plan)]
            (is (int? revision))
            (is (= #{revision} (set (map :revision facts))))
            (is (= '#{?b} (get-in plan [:consumer-requirements :with])))
            (is (= #{:conventional :factored-aggregate}
                   (set (map :kind (:physical-plan-alternatives plan)))))
            (is (= [:b] (get-in winner [:physical-ir :sink :weights])))
            (is (= winner (:executed-plan-alternative plan)))
            (is (= 4 (:result plan) (d/q query db))))))
      (is (= 7 (d/q query @conn))))))

(deftest pull-pins-the-whole-traversal
  (doseq [mode [:pull :prepared :many]]
    (testing (name mode)
      (with-open [^Closeable conn (d/create-conn nil schema)]
        (d/open-dbi (d/datalog-kv conn) "app")
        (commit! conn 70)
        (let [fired   (atom false)
              opts    {:visitor
                       (fn [_ e _ _]
                         (when (and (= e 1)
                                    (compare-and-set! fired false true))
                           (concurrent-commit! conn 60)))}
              pattern [:balance {:friend [:balance]}]
              db      @conn
              result  (case mode
                        :pull     (d/pull db pattern 1 opts)
                        :prepared ((d/prepare-pull db pattern opts) 1)
                        :many     (d/pull-many db [:balance] [1 2] opts))]
          (is @fired)
          (is (= (if (= mode :many)
                   [{:balance 70} {:balance 30}]
                   {:balance 70 :friend {:balance 30}})
                 result))
          (is (= {:balance 60 :friend {:balance 40}}
                 (d/pull db pattern 1))))))))

(deftest private-index-cleanup-preserves-the-read-error
  (d/with-kv [kv nil]
    (let [primary  (Exception. "read")
          released (atom #{})
          failure  (try
                     (d/with-read-transaction [_ kv]
                       (doseq [id [:a :b]]
                         (l/read-index (l/read-context kv) id (constantly id)
                           (fn [index]
                             (swap! released conj index)
                             (throw (Exception. (name index))))))
                       (throw primary))
                     (catch Throwable t t))]
      (is (identical? primary failure))
      (is (= #{:a :b} @released))
      (is (= #{"a" "b"} (set (map ex-message (.getSuppressed primary))))))))

(deftest read-only-and-exception-cleanup
  (with-open [^Closeable conn (d/create-conn nil schema)]
    (d/open-dbi (d/datalog-kv conn) "app")
    (commit! conn 70)
    (is (thrown-with-msg? Exception #"stop"
          (d/with-read-transaction [db conn]
            (let [kv (d/datalog-kv db)]
              (is (thrown-with-msg? Exception #"read transaction"
                    (d/transact! conn [{:db/id 1 :balance 0}])))
              (is (thrown-with-msg? Exception #"read transaction"
                    (d/transact-kv kv "app" [[:put :balance 0]])))
              (is (thrown-with-msg? Exception #"read transaction"
                    (d/with-transaction [tx conn] @tx)))
              (is (thrown-with-msg? Exception #"read transaction"
                    (d/with-transaction-kv [tx kv] tx)))
              (is (thrown-with-msg? Exception #"read transaction"
                    (d/close-db db)))
              (is (not (d/closed? conn)))
              (is (= 70 (d/q balance db)))
              (throw (ex-info "stop" {}))))))
    (commit! conn 55)
    (is (= 55 (d/q balance @conn)))
    (d/with-transaction [tx conn]
      (d/transact! tx [{:db/id 1 :balance 10}])
      (d/with-read-transaction [db tx]
        (is (thrown-with-msg? Exception #"read transaction"
              (d/abort-transact tx)))
        (is (= 10 (d/q balance db)))
        (is (= {:balance 10} (d/pull db [:balance] 1)))))
    (is (= 10 (d/q balance @conn)))
    (d/with-transaction [tx conn]
      (d/transact! tx [{:db/id 1 :balance 20}])
      (d/with-read-transaction [db tx]
        (is (= 20 (d/q balance db))))
      (d/abort-transact tx))
    (is (= 10 (d/q balance @conn)))))

(deftest standalone-kv-read-transaction
  (d/with-kv [kv nil]
    (d/open-dbi kv "a")
    (d/open-dbi kv "b")
    (d/transact-kv kv [[:put "a" 1 10] [:put "b" 1 20]])
    (d/with-read-transaction [view kv]
      (is (= 10 (d/get-value view "a" 1)))
      (is (thrown-with-msg? Exception #"read transaction"
            (d/entries view "missing")))
      (let [flags (d/get-env-flags view)]
        (is (thrown-with-msg? Exception #"read transaction"
              (d/set-env-flags view [:nosync] (not (contains? flags :nosync)))))
        (is (= flags (d/get-env-flags kv))))
      (let [dropper (future
                      (try (d/drop-dbi kv "a")
                           (catch Exception e (:error (ex-data e)))))]
        (is (= :transaction/active-readers (deref dropper 10000 ::timeout)))
        (is (= 10 (d/get-value view "a" 1))))
      (let [before (d/stat view)
            writer (future
                     (d/open-dbi kv "new")
                     (d/transact-kv kv [[:put "a" 1 11] [:put "b" 1 21]]))]
        (is (= :transacted (deref writer 10000 ::timeout)))
        (is (= before (d/stat view)))
        (is (thrown? Exception (d/entries view "new")))
        (is (= #{"a" "b"} (set (d/list-dbis view)))))
      (is (= 20 (d/get-value view "b" 1)))
      (is (thrown-with-msg? Exception #"read transaction"
            (d/update-kv view "a" 1 inc))))
    (is (= #{"a" "b" "new"} (set (d/list-dbis kv))))
    (is (= 21 (d/get-value kv "b" 1)))
    (d/drop-dbi kv "a")
    (is (= #{"b" "new"} (set (d/list-dbis kv))))))

(deftest range-counts-respect-direction-and-multiplicity
  (d/with-kv [kv nil]
    (d/open-list-dbi kv "items")
    (doseq [k [1 2 3]]
      (d/put-list-items kv "items" k (vec (range k)) :long :long))
    (d/with-read-transaction [view kv]
      (doseq [[bounds keys values] [[[:all] 3 6]
                                    [[:closed-open 1 3] 2 3]
                                    [[:open-closed-back 3 1] 2 3]
                                    [[:open-closed 1 3] 2 5]
                                    [[:closed-open-back 3 1] 2 5]
                                    [[:greater-than 3] 0 0]]]
        (testing (str bounds)
          (is (= keys (d/key-range-count view "items" bounds :long)))
          (is (= values (d/key-range-list-count view "items" bounds :long)))
          (is (= values (d/list-range-count view "items" bounds :long))))))))

(deftest closing-a-range-twice-releases-only-its-own-reader
  (d/with-kv [kv nil]
    (d/open-dbi kv "data")
    (d/transact-kv kv "data" [[:put :v 1]])
    (d/with-read-transaction [view kv]
      (with-open [^AutoCloseable rows (d/range-seq view "data" [:all])]
        (let [attempt (future
                        (try (.close rows) false
                             (catch IllegalStateException _ true)))]
          (is (deref attempt 10000 false)))
        (is (= [[:v 1]] (vec (seq rows))))
        (.close rows)
        (is (thrown? IllegalStateException (seq rows)))
        (is (thrown? IllegalStateException (reduce into [] rows))))
      (is (= :transacted
             (deref (future (d/transact-kv kv "data" [[:put :v 2]]))
                    10000 ::timeout)))
      (is (= 1 (d/get-value view "data" :v))))
    (is (= 2 (d/get-value kv "data" :v)))))

(deftest unfinished-ranges-release-the-reader-on-return-and-exception
  (d/with-kv [kv nil]
    (d/open-dbi kv "data")
    (d/transact-kv kv "data" [[:put :v 1]])
    (let [open #(d/range-seq kv "data" [:all])
          read #(d/get-value kv "data" :v)
          rows (d/with-read-transaction [_ kv]
                 (let [outer (open)]
                   (is (thrown-with-msg? Exception #"interrupted"
                         (d/with-read-transaction [_ kv]
                           (open)
                           (throw (ex-info "interrupted" {})))))
                   (is (= :transacted
                          (deref (future
                                   (d/transact-kv kv "data" [[:put :v 2]]))
                                 10000 ::timeout)))
                   (is (= [[:v 1]] (vec (seq outer))))
                   (is (= 1 (read)))
                   outer))]
      (is (= 2 (read)))
      (is (thrown? IllegalStateException (seq rows)))
      (.close ^AutoCloseable rows))))

(deftest nested-scans-retain-their-bounds
  (d/with-kv [kv nil]
    (d/open-dbi kv "a")
    (d/open-list-dbi kv "b")
    (d/transact-kv kv (mapv #(vector :put "a" % % :long :long) (range 10)))
    (d/put-list-items kv "b" 1 (vec (range 10)) :long :long)
    (d/with-read-transaction [view kv]
      (let [scan #(d/get-range view "a" [:closed 4 9] :long :long)
            seen (atom [])]
        (with-open [^AutoCloseable rows
                    (d/range-seq view "a" [:closed 1 5] :long :long)]
          (scan)
          (is (= (mapv #(vector % %) (range 1 6)) (vec (seq rows)))))
        (d/visit view "a"
                 (fn [k _]
                   (swap! seen conj k)
                   (when (= 1 k) (scan)))
                 [:closed 1 5] :long :long false)
        (is (= [1 2 3 4 5] @seen))
        (reset! seen [])
        (d/visit view "a"
                 (fn [row]
                   (d/get-value view "a" 9 :long :long)
                   (swap! seen conj [(d/read-buffer (d/k row) :long)
                                     (d/read-buffer (d/v row) :long)]))
                 [:closed 1 2] :long :long true)
        (is (= [[1 1] [2 2]] @seen))
        (reset! seen [])
        (d/visit-list-range
          view "b"
          (fn [_ v]
            (swap! seen conj v)
            (when (= 1 v)
              (d/list-range view "b" [:all] :long [:closed 4 9] :long)))
          [:all] :long [:closed 1 5] :long false)
        (is (= [1 2 3 4 5] @seen))))))

(deftest copy-requires-an-independent-snapshot
  (d/with-kv [kv nil]
    (let [dest (u/tmp-dir (str "read-copy-" (random-uuid)))]
      (try
        (d/with-read-transaction [view kv]
          (doseq [compact? [false true]]
            (is (= :transaction/unsupported-copy
                   (try (d/copy view dest compact?)
                        (catch Exception e (:error (ex-data e)))))))
          (is (not (u/file-exists dest))))
        (finally (when (u/file-exists dest) (u/delete-files dest)))))))

(deftest read-transaction-includes-the-schema
  (with-open [^Closeable conn (d/create-conn nil schema)]
    (d/transact! conn [{:db/id 1 :name "a" :balance 70}])
    (d/with-read-transaction [kv (d/datalog-kv conn)]
      (let [before (d/schema-snapshot conn)
            rename (future
                     (d/update-schema conn {} nil {:balance :renamed})
                     (d/schema-snapshot conn))
            after  (deref rename 10000 ::timeout)]
        (is (contains? (:schema after) :renamed))
        (is (not= (:revision before) (:revision after)))
        (is (= before (d/schema-snapshot conn))))
      (is (contains? (d/schema conn) :balance))
      (d/with-read-transaction [db conn]
        (is (identical? kv (d/datalog-kv db)))
        (is (= 70 (d/q balance db)))
        (is (= {:balance 70} (d/pull db [:balance] [:name "a"])))
        (is (= 70 (:balance (d/touch (d/entity db 1)))))
        (is (= [:balance] (mapv :a (d/datoms db :ave :balance))))))
    (is (= {:renamed 70} (d/pull @conn [:renamed] 1)))))

(deftest encoded-pulls-resolve-lookup-refs-at-encoding
  (with-open [^Closeable conn (d/create-conn nil schema)]
    (d/transact! conn [{:db/id 1 :name "a" :balance 70}
                       {:db/id 2 :name "b" :balance 30}])
    (let [db      @conn
          pattern [:db/id :balance]
          ref     [:name "a"]
          reader  (pull/pull-reader pattern nil)
          results [(pull/read-result db pattern ref nil) (reader db ref true)]]
      (d/transact! conn [[:db/retract 1 :name "a"]
                         [:db/add 1 :balance 60]
                         [:db/add 2 :name "a"]])
      (doseq [result results]
        (let [buffer (ByteBuffer/allocate 4096)]
          (protocol/write-message-bf buffer {:result result})
          (is (= {:db/id 2 :balance 30}
                 (:result (first (protocol/receive-one-message buffer))))))))))

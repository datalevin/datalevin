(ns datalevin.remote-datoms-cache-test
  (:require
   [clojure.test :refer [deftest is testing use-fixtures]]
   [datalevin.constants :as c]
   [datalevin.core :as d]
   [datalevin.db :as db]
   [datalevin.db.read-cache :as rc]
   [datalevin.interface :as i]
   [datalevin.test.core :refer [server-fixture]]
   [datalevin.util :as u]))

(use-fixtures :once server-fixture)

(defn- with-connections [f]
  (let [db-name (str "datoms-cache-" (random-uuid))
        uri     #(str "dtlv://datalevin:datalevin@" % "/" db-name)
        opts    {:background-sampling? false
                 :client-opts {:pool-size 1 :time-out 5000}}]
    ;; Separate URIs prevent the writer from invalidating the reader's cache
    ;; in this JVM, as when the writer runs in another process.
    (with-open [^java.io.Closeable reader
                (d/create-conn (uri "localhost")
                               {:name {:db/valueType :db.type/string}} opts)
                ^java.io.Closeable writer
                (d/create-conn (uri "127.0.0.1") nil opts)]
      (is (not= (i/dir (:store @reader)) (i/dir (:store @writer))))
      (f reader writer))))

(defn- write-version! [conn value]
  (d/with-transaction [tx conn]
    (d/transact! tx [{:db/id 1 :name value}])
    (d/transact-kv (d/datalog-kv tx) "app" [[:put :version value]])))

(defn- error-code [f]
  (try (f) nil
       (catch clojure.lang.ExceptionInfo e (:error (ex-data e)))))

(deftest remote-reads-pin-pulls-queries-and-kv-on-one-connection
  (with-connections
    (fn [reader writer]
      (let [db     @reader
            kv     (d/datalog-kv reader)
            query  '[:find ?v . :where [1 :name ?v]]
            lookup (d/prepare-pull db [:name])
            plan   (d/prepare-q db query)]
        (d/open-dbi kv "app")
        (d/open-dbi (d/datalog-kv writer) "app")
        (doseq [source [reader db kv]]
          (write-version! writer "old")
          (d/with-read-transaction [_ source]
            ;; Even the first read must predate the commit.
            (write-version! writer "new")
            (is (= "old" (d/q query db) (plan [])))
            (is (= {:name "old"} (d/pull db [:name] 1) (lookup 1)))
            (is (= "old" (d/get-value kv "app" :version)))
            (d/with-read-transaction [view reader]
              (is (= [{:name "old"}] (d/pull-many view [:name] [1])))
              (is (= [[:version "old"]]
                     (d/get-range (d/datalog-kv view) "app" [:all]))))
            (doseq [write [#(d/transact! reader [{:db/id 1 :name "x"}])
                           #(d/transact-kv kv "app" [[:put :version "x"]])
                           #(d/with-transaction-kv [_ kv] :entered)
                           #(d/close reader)
                           #(d/close-kv kv)]]
              (is (= :transaction/read-only (error-code write))))
            (is (= "old" (d/q query db))))
          (is (= "new" (plan []) (d/get-value kv "app" :version)))
          (is (= {:name "new"} (lookup 1))))))))

(deftest remote-snapshot-is-independent-of-the-live-client-cache
  (with-connections
    (fn [reader writer]
      (let [db    @reader
            kv    (d/datalog-kv reader)
            query '[:find ?v . :where [1 :name ?v]]
            read  (fn []
                    [(d/q query db)
                     (:name (d/pull db [:name] 1))
                     (:v (first (d/datoms db :eav 1 :name)))
                     (d/get-value kv "app" :version)])]
        (d/open-dbi kv "app")
        (d/open-dbi (d/datalog-kv writer) "app")
        (write-version! writer "first")
        (binding [c/*remote-db-last-modified-check-interval-ms* 60000]
          (is (= (repeat 4 "first") (read)))
          (write-version! writer "second")
          (d/with-read-transaction [_ kv]
            (let [schema (d/schema-snapshot reader)]
              (write-version! writer "third")
              (is (= (repeat 4 "second") (read)))
              (d/update-schema writer {} nil {:name :renamed})
              (is (= schema (d/schema-snapshot reader)))
              (is (contains? (d/schema reader) :name))
              (is (= (repeat 4 "second") (read))))))
        (is (= {:renamed "third"} (d/pull db [:renamed] 1)))
        (is (= "third" (d/get-value kv "app" :version)))))))

(deftest rejected-remote-writes-preserve-live-state
  (with-connections
    (fn [reader _]
      (d/transact! reader [{:db/id 1 :name "old"}])
      (let [store    (:store @reader)
            db-name  (i/db-name store)
            prepared (d/prepare-tx reader [[:db/add 1 :name (d/tx-param :v)]])
            datoms   (lazy-seq [(d/datom 1 :name "new")])]
        (d/with-read-transaction [view reader]
          (doseq [[op write]
                  [[:ack #(d/transact-ack! reader [[:db/add 1 :name "new"]])]
                   [:prepared #(prepared {:v "new"})]
                   [:db-with #(d/db-with view [[:db/add 1 :name "new"]])]
                   [:fill #(d/fill-db view datoms)]
                   [:empty-fill #(d/fill-db view [])]
                   [:close #(d/close-db view)]]]
            (testing (str op)
              (let [token      (rc/cache-token store)
                    registered (get @db/dbs db-name)]
                (is (= :transaction/read-only (error-code write)))
                (is (= token (rc/cache-token store)))
                (is (identical? registered (get @db/dbs db-name))))))
          (is (not (realized? datoms)))
          (is (= {:name "old"} (d/pull view [:name] 1))))
        (is (= {:name "old"} (d/pull @reader [:name] 1)))))))

(deftest remote-read-rejects-submissions-before-waiting-for-the-writer
  (with-connections
    (fn [conn _]
      (let [prepared (d/prepare-tx conn [[:db/add 1 :name (d/tx-param :v)]])
            ;; The writer owns the connection lock until its body returns.
            reader
            (d/with-transaction [_ conn]
              (let [job (future
                          (d/with-read-transaction [_ conn]
                            [(error-code #(prepared {:v "new"}))
                             (error-code #(d/transact-ack! conn []))]))]
                (is (= [:transaction/read-only :transaction/read-only]
                       (deref job 5000 ::timeout)))
                job))]
        ;; Also join the reader if it was waiting on the writer.
        (is (not= ::timeout (deref reader 5000 ::timeout)))))))

(deftest remote-datalog-copy-requires-an-independent-snapshot
  (with-connections
    (fn [reader _]
      (let [dest (u/tmp-dir (str "remote-copy-" (random-uuid)))]
        (try
          (d/transact! reader [{:db/id 1 :name "saved"}])
          (d/with-read-transaction [view reader]
            (doseq [compact? [false true]]
              (is (= :transaction/unsupported-copy
                     (error-code #(d/copy view dest compact?)))))
            (is (not (u/file-exists dest))))
          (d/copy @reader dest)
          (with-open [^java.io.Closeable restored (d/create-conn dest)]
            (is (= {:name "saved"} (d/pull @restored [:name] 1))))
          (finally (when (u/file-exists dest) (u/delete-files dest))))))))

(deftest remote-snapshot-inside-a-write-sees-staged-data
  (with-connections
    (fn [conn _]
      (d/open-dbi (d/datalog-kv conn) "app")
      (d/with-transaction [tx conn]
        (d/transact! tx [{:db/id 1 :name "staged"}])
        (let [writer (:store @tx)
              current (get @db/dbs (i/db-name writer))]
          (is (not (identical? writer (:store current)))))
        (d/transact-kv (d/datalog-kv tx) "app" [[:put :version "staged"]])
        (d/with-read-transaction [view tx]
          (is (= {:name "staged"} (d/pull view [:name] 1)))
          (is (= "staged" (d/get-value (d/datalog-kv view) "app" :version)))
          (is (= :transaction/read-only
                 (error-code #(d/transact! tx [{:db/id 1 :name "x"}])))))
        (d/abort-transact tx))
      (is (nil? (d/get-value (d/datalog-kv conn) "app" :version))))))

(deftest remote-snapshot-counters-and-multiple-query-sources
  (with-connections
    (fn [reader writer]
      (let [store (:store @reader)
            query '[:find ?e ?name
                    :in $ $other
                    :where [?e :name ?name]
                           [$other ?e :name ?name]]]
        (d/transact! writer [{:db/id 1 :name "one"}
                             {:db/id 2 :name "two"}])
        (d/with-read-transaction [db reader]
          (let [before (i/db-info store)]
            (d/transact! writer [{:db/id 1 :name "changed"}
                                 {:db/id 3 :name "three"}])
            (is (= (:max-tx before) (i/max-tx store)))
            (is (= before (i/db-info store)))
            (is (= #{[1 "one"] [2 "two"]} (d/q query db db)))
            ;; A separate client still reads its own revision.
            (is (= #{[2 "two"]} (d/q query db @writer)))))
        (is (= #{[1 "changed"] [2 "two"] [3 "three"]}
               (d/q query @reader @reader)))))))

(deftest limited-index-reads-on-a-remote-store
  (with-connections
    (fn [reader writer]
      (d/transact! writer [{:db/id 10 :name "A"} {:db/id 100 :name "A"}
                           {:db/id 500 :name "A"} {:db/id 800 :name "B"}])
      ;; A separate reader has no pending datoms to satisfy the limit locally.
      (let [db @reader]
        (doseq [[op read expected]
                [[:datoms #(d/datoms db :ave :name nil nil %) [10 100 500 800]]
                 [:seek #(d/seek-datoms db :eav 50 nil nil %) [100 500 800]]
                 [:rseek #(d/rseek-datoms db :eav 501 nil nil %) [500 100 10]]]
                limit [2 1 0 10]]
          (testing (str op " with limit " limit)
            (is (= (vec (take limit expected)) (mapv :e (read limit))))))))))

(def ^:private index-reads
  [[:eav-all #(d/datoms % :eav) ["old"] ["new"]]
   [:eav-entity #(d/datoms % :eav 1) ["old"] ["new"]]
   [:eav-attribute #(d/datoms % :eav 1 :name) ["old"] ["new"]]
   [:eav-value #(d/datoms % :eav 1 :name "old") ["old"] []]
   [:eav-missing #(d/datoms % :eav 1 :name "new") [] ["new"]]
   [:ave-all #(d/datoms % :ave) ["old"] ["new"]]
   [:ave-attribute #(d/datoms % :ave :name) ["old"] ["new"]]
   [:ave-value #(d/datoms % :ave :name "old") ["old"] []]
   [:ave-entity #(d/datoms % :ave :name "old" 1) ["old"] []]
   [:ave-missing #(d/datoms % :ave :name "new" 1) [] ["new"]]
   [:seek #(d/seek-datoms % :eav 1 :name) ["old"] ["new"]]
   [:rseek #(d/rseek-datoms % :eav 1 :name) ["old"] ["new"]]
   [:range #(d/index-range % :name nil nil) ["old"] ["new"]]
   [:search #(d/search-datoms % 1 :name nil) ["old"] ["new"]]])

(deftest cached-index-reads-observe-external-commits
  (with-connections
    (fn [reader writer]
      ;; Keep one DB view throughout; dereferencing a new view or calling db?
      ;; must not be necessary to validate a direct index read.
      (let [view @reader]
        (doseq [[label read before after] index-reads]
          (testing (name label)
            (d/transact! writer [{:db/id 1 :name "old"}])
            (dotimes [_ 2] (is (= before (mapv :v (read view)))))
            (d/transact! writer [[:db/add 1 :name "new"]])
            (dotimes [_ 2] (is (= after (mapv :v (read view)))))))))))

(deftest cached-datoms-honor-the-freshness-interval
  (with-connections
    (fn [reader writer]
      (d/transact! writer [{:db/id 1 :name "old"}])
      (let [view @reader
            read #(d/datoms view :eav 1 :name)
            old  (read)]
        (binding [c/*remote-db-last-modified-check-interval-ms* 60000]
          (is (identical? old (read)))
          (d/transact! writer [[:db/add 1 :name "new"]])
          (is (identical? old (read)))
          (is (= ["old"] (mapv :v (read)))))
        (binding [c/*remote-db-last-modified-check-interval-ms* 0]
          (is (= ["new"] (mapv :v (read)))))))))

(deftest local-writes-do-not-hide-unobserved-external-commits
  (doseq [interval [0 60000]
          tx [[{:db/id 2 :name "unrelated"}] [] [[:db/add 1 :name "new"]]]]
    (testing (str "interval=" interval ", local transaction=" tx)
      (with-connections
        (fn [reader writer]
          (d/transact! reader [{:db/id 1 :name "old"}])
          (binding [c/*remote-db-last-modified-check-interval-ms* interval]
            (let [view  @reader
                  query '[:find ?name . :where [1 :name ?name]]
                  prepared
                  (d/prepare-q view query)
                  reads [[#(mapv :v (d/datoms view :eav 1 :name)) ["old"]
                          ["new"]]
                         [#(d/pull view [:name] 1) {:name "old"} {:name "new"}]
                         [#(d/q query view) "old" "new"]
                         [#(prepared []) "old" "new"]]]
              (doseq [[read before] reads]
                (is (= before (read))))
              ;; A reader that already captured the old generation must also
              ;; be prevented from publishing after a no-op write completes.
              (let [token (rc/cache-token (:store view))]
                (d/transact! writer [[:db/add 1 :name "new"]])
                (d/transact! reader tx)
                (is (false? (rc/cache-put-if-current
                              (:store view) token ::old-read ["old"]))))
              (is (= {:name "new"} (i/pull (:store view) [:name] 1 {})))
              (dotimes [_ 2]
                (doseq [[read _ after] reads]
                  (is (= after (read))))))))))))

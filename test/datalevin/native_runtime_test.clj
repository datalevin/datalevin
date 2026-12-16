(ns datalevin.native-runtime-test
  "Smoke tests for runtime boundaries in the native release image."
  (:require
   [clojure.string :as str]
   [clojure.test :refer [deftest is testing use-fixtures]]
   [datalevin.async :as async]
   [datalevin.core :as d]
   [datalevin.json-api :as json]
   [datalevin.json-api.shared :as shared]
   [datalevin.json-convert :as jc]
   [datalevin.main :as main]
   [datalevin.mcp :as mcp]
   [datalevin.query.source :as source]
   [datalevin.test.core :refer [db-fixture server-fixture]]
   [datalevin.util :as u])
  (:import
   [java.io Closeable]
   [java.util.concurrent Callable Executors TimeUnit]))

(use-fixtures :each db-fixture)

(deftest recursive-queries-and-input-constraints
  (let [schema {:next {:db/valueType :db.type/ref}
                :name {:db/valueType :db.type/string}}
        rules  '[[(path ?a ?b) [?a :next ?b]]
                 [(path ?a ?b) [?a :next ?c] (path ?c ?b)]]
        query  '[:find ?name :in $ % [?id ...]
                 :where (path 1 ?id) [?id :name ?name]]]
    (with-open [^Closeable conn (d/create-conn nil schema)]
      (d/transact! conn [{:db/id 1 :name "A" :next 2}
                         {:db/id 2 :name "B" :next 3}
                         {:db/id 3 :name "C"}])
      (let [db @conn]
        (is (= #{["B"] ["C"]} (d/q query db rules [1 2 3])))
        (is (= #{["C"]} (into #{} (d/q-reducible query db rules [3]))))
        (is (= 2 (d/q '[:find (count ?id) . :in $ %
                         :where (path 1 ?id)] db rules)))
        (is (= #{["C"]}
               (d/q '[:find ?name
                      :where (or [?id :name "B"] [?id :name "C"])
                      (not [?id :next _]) [?id :name ?name]] db)))
        (is (= {:name "A" :next {:name "B"}}
               (d/pull db [:name {:next [:name]}] 1)))))))

(deftest virtual-reader-keeps-its-snapshot-across-a-commit
  (with-open [^Closeable conn
              (d/create-conn nil {:balance {:db/valueType :db.type/long}})
              pool (Executors/newVirtualThreadPerTaskExecutor)]
    (d/transact! conn [{:db/id 1 :balance 70} {:db/id 2 :balance 30}])
    (let [db      @conn
          query   '[:find [?left ?right] :in $ ?checkpoint
                    :where [1 :balance ?left]
                    [(?checkpoint ?left) ?id]
                    [?id :balance ?right]]
          commit! (fn [_]
                    (let [writer (future
                                   (d/transact! conn [{:db/id 1 :balance 60}
                                                      {:db/id 2 :balance 40}])
                                   (d/q '[:find ?b . :where [2 :balance ?b]]
                                        @conn))]
                      (when-not (= 40 (deref writer 10000 ::timeout))
                        (throw (ex-info "Concurrent update failed" {})))
                      2))
          reader  (.submit pool ^Callable #(d/q query db commit!))]
      (is (= [70 30] (.get reader 15 TimeUnit/SECONDS)))
      (is (= [60 40] (d/q query @conn (constantly 2)))))))

(deftest native-image-rejects-external-sources-before-dispatch
  (when (u/graal?)
    (let [calls (atom [])
          store (reify source/IQuerySource
                  (-source-info [_] (swap! calls conj :info))
                  (-open-session [_ _] (swap! calls conj :open))
                  (-plan-source [_ _ _] (swap! calls conj :plan)))
          query '[:find ?id :in $s :where [$s ?id :name _]]]
      (doseq [run [#(d/q query store)
                   #(d/explain {} query store)
                   #(into [] (d/q-reducible query store))]]
        (let [data (try (run) nil
                        (catch clojure.lang.ExceptionInfo e (ex-data e)))]
          (is (= :query-source/unsupported (:error data)))
          (is (= :execution-mode (:phase data)))))
      (is (empty? @calls))
      (is (nil? (find-ns 'datalevin.query.source.driver))))))

(deftest async-writes-and-executor-restart
  (doseq [wal? [false true]]
    (testing (str "WAL=" wal?)
      (let [dir  (u/tmp-dir (str "native-async-" (random-uuid)))
            opts {:wal? wal?}]
        (try
          (d/with-kv [kv (str dir "/kv") opts]
            (d/open-dbi kv "counts")
            (let [done (promise)
                  tx   (d/transact-kv-async kv "counts" [[:put 1 42]]
                                            :long :long #(deliver done %))]
              (is (= :transacted (deref tx 10000 ::timeout)))
              (is (= :transacted (deref done 10000 ::timeout)))
              (is (= 42 (d/get-value kv "counts" 1 :long :long)))))
          (with-open [^Closeable conn (d/create-conn (str dir "/db") {} opts)]
            (let [done   (promise)
                  tx     (d/transact-async conn [{:db/id 1 :n 42}] nil
                                           #(deliver done %))
                  report (deref tx 10000 ::timeout)]
              (is (map? report))
              (is (= report (deref done 10000 ::timeout)))
              (is (= 42 (d/q '[:find ?n . :where [1 :n ?n]] @conn)))))
          (finally
            (async/shutdown-executor)
            (u/delete-files dir)))))))

(deftest remote-datalog-roundtrip
  (server-fixture
    (fn []
      (with-open [^Closeable conn
                  (d/create-conn
                    "dtlv://datalevin:datalevin@localhost/native-query"
                    {:name {:db/valueType :db.type/string}})]
        (d/transact! conn [{:db/id 1 :name "remote"}])
        (is (= "remote" (d/q '[:find ?v . :where [1 :name ?v]] @conn)))
        (is (= {:name "remote"} (d/pull @conn [:name] 1)))))))

(defn- json-result [op args]
  (let [request (jc/write-json-string {"op" op "args" args})
        reply   (jc/read-json-string (json/exec request))]
    (is (true? (get reply "ok")) (pr-str reply))
    (get reply "result")))

(deftest json-handle-lifecycle
  (let [dir     (u/tmp-dir (str "native-json-" (random-uuid)))
        session (json/new-session-state)]
    (binding [shared/*session-state* session]
      (try
        (let [conn (json-result "create-conn" {"dir" dir})]
          (json-result "transact!" {"conn" conn
                                    "tx-data" [{:db/id 1 :name "JSON"}]})
          (is (= "JSON" (json-result
                          "q" {"conn" conn
                               "query" "[:find ?v . :where [1 :name ?v]]"})))
          (json-result "close" {"conn" conn})
          (is (empty? (:handles session))))
        (finally
          (json/clear-handles! session)
          (u/delete-files dir))))))

(deftest cli-exec
  (let [{:keys [command arguments]} (main/validate-args ["exec" "(+ 20 22)"])]
    (is (= "exec" command))
    (is (= "42" (str/trim (with-out-str (main/exec arguments)))))))

(deftest mcp-initialize-and-call-tool
  (let [session (json/new-session-state)
        state   (atom {:phase :new :initialized? false :allow-writes? false
                       :session-state session})
        send!   #(mcp/handle-message state (assoc % "jsonrpc" "2.0"))]
    (try
      (let [reply (send! {"id" 1 "method" "initialize"
                          "params" {"protocolVersion" "2025-06-18"
                                    "capabilities" {}
                                    "clientInfo" {"name" "test0"
                                                  "version" "1"}}})]
        (is (= "datalevin" (get-in reply ["result" "serverInfo" "name"]))))
      (send! {"method" "notifications/initialized"})
      (let [reply (send! {"id" 2 "method" "tools/call"
                          "params" {"name" "datalevin_api_info"
                                    "arguments" {}}})]
        (is (= json/json-api-version
               (get-in reply ["result" "structuredContent" "datalevin"
                              "json-api-version"]))))
      (finally (json/clear-handles! session)))))

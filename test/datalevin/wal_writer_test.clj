(ns datalevin.wal-writer-test
  (:require
   [clojure.edn :as edn]
   [clojure.java.io :as io]
   [clojure.test :refer [deftest is testing]]
   [datalevin.core :as d]
   [datalevin.interface :as i]
   [datalevin.tx-group.phase :as phase]
   [datalevin.txlog :as wal]
   [datalevin.util :as u])
  (:import
   [java.io File RandomAccessFile]
   [java.lang ProcessBuilder$Redirect]
   [java.util.concurrent TimeUnit]))

(defn- options [profile]
  {:wal? true
   :wal-durability-profile profile
   :wal-segment-max-bytes 512
   :wal-segment-prealloc? false
   :snapshot-scheduler? false})

(defn- shared-options [profile]
  (assoc (options profile) :multi-process-writes? true))

(defn- increment! [db]
  (d/with-transaction-kv [tx db]
    (let [value (or (d/get-value tx "counter" :n) 0)]
      (d/transact-kv tx "counter" [[:put :n (inc value)]]))))

(defn- await-file! [file]
  (let [deadline (+ (System/nanoTime) 60000000000)]
    (loop []
      (when-not (.isFile ^java.io.File file)
        (when (> (System/nanoTime) deadline)
          (throw (ex-info "Timed out waiting for WAL peer" {:file file})))
        (Thread/sleep 10)
        (recur)))))

(defn- open-error [dir opts]
  (try
    (d/with-kv [_db dir opts] nil)
    (catch clojure.lang.ExceptionInfo e (:error (ex-data e)))))

(defn -main [root profile]
  (let [dir (.getPath (io/file root "db"))]
    (case profile
      "exclusive"
      (do
        (spit (io/file root "result")
              (pr-str [(open-error dir {:wal? true})
                       (open-error dir {:multi-process-writes? true})
                       (open-error dir {:wal? false})]))
        (shutdown-agents))
      "upgrade"
      (do
        (d/with-kv [db dir (shared-options :strict)]
          (d/open-dbi db "counter")
          (spit (io/file root "result")
                (pr-str [(d/get-value db "counter" :n)
                         (try (increment! db) nil
                              (catch clojure.lang.ExceptionInfo e
                                (:error (ex-data e))))])))
        (shutdown-agents))

      (let [opts (shared-options (keyword profile))]
        (spit (io/file root "exclusive-error")
              (pr-str [(open-error dir {:wal? true}) (open-error dir {})]))
        (d/with-kv [db dir opts]
          (d/open-dbi db "counter")
          (d/with-transaction-kv [_ db]
            (spit (io/file root "ready") "")
            (await-file! (io/file root "start")))
          (d/open-dbi db "scratch")
          (d/transact-kv db "scratch" [[:put :value 1]])
          (d/clear-dbi db "scratch")
          (d/drop-dbi db "scratch")
          (d/open-dbi db "peer" {:key-size 32})
          (d/transact-kv db "peer" [[:put :value 2]])
          (dotimes [_ 20] (increment! db))
          (await-file! (io/file root "crash"))
          ;; Leave a complete WAL record before the native commit.
          (phase/observe!
            (fn [event _]
              (when (= event :wal-complete)
                (.halt (Runtime/getRuntime) 83))))
          (increment! db))))))

(defn- start-peer ^Process [root profile]
  (let [args [(str (System/getProperty "java.home") "/bin/java")
              "--enable-native-access=ALL-UNNAMED"
              "--add-opens=java.base/java.nio=ALL-UNNAMED"
              "--add-opens=java.base/sun.nio.ch=ALL-UNNAMED"
              "--add-opens=java.base/java.util=ALL-UNNAMED"
              "-Dclojure.compiler.direct-linking=true"
              "-cp" (System/getProperty "java.class.path")
              "clojure.main" "-m" "datalevin.wal-writer-test"
              root (name profile)]]
    (.start (doto (ProcessBuilder. ^java.util.List args)
              (.redirectError ProcessBuilder$Redirect/INHERIT)))))

(deftest concurrent-writers-and-crash-handoff
  (doseq [profile [:strict :relaxed]]
    (testing (name profile)
      (let [root (u/tmp-dir (str "wal-handoff-" (random-uuid)))
            dir  (.getPath (io/file root "db"))
            opts (assoc (shared-options profile)
                        :wal-writer-lock-timeout-ms 250)]
        (try
          (d/with-kv [db dir opts]
            (d/open-dbi db "counter")
            (let [peer (start-peer root profile)]
              (try
                (await-file! (io/file root "ready"))
                (is (= (repeat 2 :txlog/write-protocol-in-use)
                       (edn/read-string (slurp (io/file root
                                                       "exclusive-error")))))
                (is (= :txlog/writer-lock-timeout
                       (try (increment! db) nil
                            (catch clojure.lang.ExceptionInfo e
                              (:error (ex-data e))))))
                (spit (io/file root "start") "")
                (dotimes [_ 20] (increment! db))
                (spit (io/file root "crash") "")
                (is (.waitFor peer 60 TimeUnit/SECONDS))
                (is (= 83 (.exitValue peer)))
                (let [a (:last-applied-lsn (d/txlog-watermarks db))]
                  (is (= 40 (d/get-value db "counter" :n)))
                  (is (= a (:lsn (last (d/open-tx-log db 1)))))
                  (when (= :strict profile)
                    (is (= (inc (long a)) (:last-durable-lsn
                                     (d/txlog-watermarks db))))))
                (let [dir  (:dir (wal/state db))
                      file (:file (last (wal/segment-files dir)))]
                  (with-open [tail (RandomAccessFile. ^File file "rw")]
                    (.seek tail (.length tail))
                    (.write tail (byte-array [1 2 3]))))
                (increment! db)
                (is (= 42 (d/get-value db "counter" :n)))
                (let [lsns (mapv :lsn (d/open-tx-log db 1))]
                  (is (<= 42 (count lsns)))
                  (is (= lsns (range 1 (inc (count lsns))))))
                (d/open-dbi db "peer")
                (is (= 32 (:key-size (i/dbi-opts db "peer"))))
                (is (= 2 (d/get-value db "peer" :value)))
                (finally
                  (.destroyForcibly peer)
                  (.waitFor peer 10 TimeUnit/SECONDS)))))
          (finally (u/delete-files root)))))))

(deftest default-wal-lease-excludes-embedded-readers-and-writers
  (let [root (u/tmp-dir (str "wal-exclusive-" (random-uuid)))
        dir  (.getPath (io/file root "db"))
        opts (options :strict)]
    (try
      (d/with-kv [db dir opts]
        (is (nil? (:writer-lock (wal/state db))))
        (is (not (.exists (io/file dir "wal-writer.lock"))))
        (let [peer (start-peer root :exclusive)]
          (try
            (is (.waitFor peer 60 TimeUnit/SECONDS))
            (is (zero? (.exitValue peer)))
            (is (= (repeat 3 :txlog/write-protocol-in-use)
                   (edn/read-string (slurp (io/file root "result")))))
            (finally (.destroyForcibly peer)))))
      (finally (u/delete-files root)))))

(deftest datalog-sharing-is-selected-on-each-native-open
  (let [dir  (u/tmp-dir (str "wal-mode-" (random-uuid)))
        opts {:wal? true :multi-process-writes? true}]
    (try
      (d/with-conn [conn dir {} opts]
        (is (some? (:writer-lock (wal/state (d/datalog-kv conn)))))
        (d/transact! conn [{:item/name "shared"}]))
      (d/with-conn [conn dir]
        (is (nil? (:writer-lock (wal/state (d/datalog-kv conn)))))
        (is (= "shared" (d/q '[:find ?n . :where [_ :item/name ?n]] @conn))))
      (d/with-conn [conn dir {} {:kv-opts {:multi-process-writes? true}}]
        (is (some? (:writer-lock (wal/state (d/datalog-kv conn))))))
      (finally (u/delete-files dir)))))

(deftest upgrade-requires-sole-open
  (let [root (u/tmp-dir (str "wal-upgrade-" (random-uuid)))
        dir  (.getPath (io/file root "db"))]
    (try
      (d/with-kv [db dir {:wal? false}]
        (d/open-dbi db "counter")
        (increment! db)
        (let [peer (start-peer root :upgrade)]
          (try
            (is (.waitFor peer 60 TimeUnit/SECONDS))
            (is (zero? (.exitValue peer)))
            (is (= [1 :txlog/upgrade-pending]
                   (edn/read-string (slurp (io/file root "result")))))
            (finally (.destroyForcibly peer)))))
      (d/with-kv [db dir (options :strict)]
        (d/open-dbi db "counter")
        (increment! db)
        (is (= 2 (d/get-value db "counter" :n))))
      (d/with-kv [db dir {:wal? false}]
        (d/open-dbi db "counter")
        (is (= 2 (d/get-value db "counter" :n)))
        (is (= :txlog/wal-required
               (try (increment! db) nil
                    (catch clojure.lang.ExceptionInfo e
                      (:error (ex-data e)))))))
      (finally (u/delete-files root)))))

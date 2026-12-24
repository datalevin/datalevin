(ns datalevin.util-test
  (:require
   [clojure.test :refer [deftest is]]
   [datalevin.util :as u])
  (:import
   [java.io File]
   [java.nio.charset StandardCharsets]
   [java.nio.file Path]
   [java.util.concurrent.atomic AtomicLong]
   [java.util.concurrent.locks ReentrantLock ReentrantReadWriteLock]))

(deftest saturating-add-test
  (doseq [x [0 1 42 (dec Long/MAX_VALUE) Long/MAX_VALUE]
          y [0 1 42 (dec Long/MAX_VALUE) Long/MAX_VALUE]]
    (is (= (min Long/MAX_VALUE (+' x y)) (u/saturating-add x y)))))

(deftest with-lock-evaluates-once-and-releases-on-exit
  (let [lock  (ReentrantLock.)
        calls (atom 0)
        rw    (ReentrantReadWriteLock.)]
    (is (= :result
           (u/with-lock (do (swap! calls inc) lock)
             (is (.isHeldByCurrentThread lock))
             :result)))
    (is (= 1 @calls))
    (is (not (.isLocked lock)))
    (is (thrown-with-msg? IllegalStateException #"reader failed"
          (u/with-lock (.readLock rw)
            (is (= 1 (.getReadHoldCount rw)))
            (throw (IllegalStateException. "reader failed")))))
    (is (zero? (.getReadHoldCount rw)))))

(deftest daemon-thread-factory-preserves-names-and-shared-numbering
  (let [counter (AtomicLong.)
        fixed   (u/daemon-thread-factory "worker")
        named   (u/daemon-thread-factory "probe" "orders" counter)
        unnamed (u/daemon-thread-factory "probe" nil counter)
        task    (fn [])
        threads [(.newThread fixed task)
                 (.newThread fixed task)
                 (.newThread named task)
                 (.newThread unnamed task)
                 (.newThread named task)]]
    (is (every? #(.isDaemon ^Thread %) threads))
    (is (= ["worker" "worker" "probe-orders-1" "probe-2" "probe-orders-3"]
           (mapv #(.getName ^Thread %) threads)))))

(deftest lisp-case-preserves-name-normalization-test
  (doseq [[input expected]
          [["db" "db"] ["db123" "db123"] ["123-db" "123-db"]
           ["a-b-c" "a-b-c"] ["SimpleName" "simple-name"]
           ["HTTPServer" "http-server"] ["simple_name" "simple-name"]
           ["--simple--name--" "simple-name"] ["aB" "a-b"]
           ["User42" "user42"] ["UPPER_CASE" "upper-case"]
           ["résumé" "r-sum"] ["" ""] [" -_ / " ""]]]
    (is (= expected (u/lisp-case input)) input)))

(deftest empty-parallel-map-preserves-worker-pool-test
  (let [pool @u/worker-thread-pool-atom]
    (doseq [input [nil [] '()]]
      (is
        (= []
           (u/map+ (fn [_] (throw (AssertionError.
                                    "Empty map invoked its function"))) input)))
      (is (identical? pool @u/worker-thread-pool-atom)))))

(deftest durable-file-replacement-keeps-the-old-file-on-move-failure
  (let [^File dir (u/file (u/tmp-dir (str "durable-file-" (random-uuid))))
        target    (File. dir "target")
        data      (.getBytes "new" StandardCharsets/UTF_8)]
    (try
      (.mkdirs dir)
      (spit target "old")
      (is (thrown-with-msg? Exception #"move failed"
            (u/durably-replace-file!
              target data
              (fn [^Path staged ^Path dest]
                (is (= "new" (slurp (.toFile staged))))
                (is (= "old" (slurp (.toFile dest))))
                (throw (ex-info "move failed" {}))))))
      (is (= ["target"] (vec (.list dir))))
      (is (= "old" (slurp target)))
      (u/durably-replace-file! target data)
      (is (= "new" (slurp target)))
      (is (= ["target"] (vec (.list dir))))
      (finally (u/delete-files dir)))))

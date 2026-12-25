(ns datalevin.util-test
  (:require
   [clojure.test :refer [deftest is]]
   [datalevin.util :as u])
  (:import
   [java.io File]
   [java.lang AutoCloseable]
   [java.net URI]
   [java.nio ByteBuffer]
   [java.nio.charset StandardCharsets]
   [java.nio.file AccessDeniedException AtomicMoveNotSupportedException
    FileAlreadyExistsException FileSystem FileSystems Files Path]
   [java.util.concurrent.atomic AtomicLong]
   [java.util.concurrent.locks ReentrantLock ReentrantReadWriteLock]))

(deftest raise-distinguishes-message-text-from-values
  (let [field "text"
        error (try
                (u/raise (str field " must be ")
                         (format "%s" "a string") ", got " field
                         {:field field})
                (catch clojure.lang.ExceptionInfo e e))]
    (is (= "text must be a string, got \"text\"" (ex-message error)))
    (is (= {:field field} (ex-data error)))))

(deftest sha256-hex-test
  (let [data     (.getBytes "abc" StandardCharsets/UTF_8)
        buffer   (ByteBuffer/wrap (.getBytes "-abc-" StandardCharsets/UTF_8)
                                  1 3)
        expected
        "BA7816BF8F01CFEA414140DE5DAE2223B00361A396177A9CB410FF61F20015AD"]
    (is (= expected (u/sha256-hex data)))
    (is (= (.toLowerCase expected) (u/sha256-hex data :lower)))
    (is (= expected (u/sha256-hex buffer)))
    (is (= (.limit buffer) (.position buffer))))
  (let [file (File/createTempFile "datalevin-sha256-" ".bin")
        data (byte-array 65537)]
    (try
      (aset-byte data 65536 (byte 1))
      (u/dump-bytes (.getPath file) data)
      (is (= (u/sha256-hex data)
             (u/sha256-hex file)
             (u/sha256-hex (.toPath file))
             (u/sha256-hex (.getPath file))))
      (finally (u/delete-files file)))))

(deftest saturating-add-test
  (let [values [Long/MIN_VALUE (inc Long/MIN_VALUE) -42 -1 0 1 42
                (dec Long/MAX_VALUE) Long/MAX_VALUE]]
    (doseq [x values
            y values]
      (is (= (max Long/MIN_VALUE (min Long/MAX_VALUE (+' x y)))
             (u/saturating-add x y))))))

(deftest close-quietly-test
  (is (nil? (u/close-quietly! nil)))
  (doseq [failure [nil (IllegalStateException.) (AssertionError.)]]
    (let [calls    (atom 0)
          resource (reify AutoCloseable
                     (close [_]
                       (swap! calls inc)
                       (when failure (throw failure))))]
      (is (nil? (u/close-quietly! resource)))
      (is (= 1 @calls)))))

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

(deftest moves-across-filesystems-respect-replacement-and-fallback
  (let [^File dir (u/file (u/tmp-dir (str "move-" (random-uuid))))
        src       (File. dir "source")
        archive   (.toPath (File. dir "archive.zip"))
        uri       (URI/create (str "jar:" (.toUri archive)))]
    (try
      (spit src "new")
      ;; An atomic move between the default and ZIP providers cannot succeed.
      (with-open [^FileSystem zip
                  (FileSystems/newFileSystem uri {"create" "true"})]
        (let [from (.toPath src)
              to   (.getPath zip "/target" (make-array String 0))]
          (is (thrown? AtomicMoveNotSupportedException
                (u/atomic-move-or-fallback! from to {:fallback? false})))
          (is (.exists src))
          (u/atomic-move-or-fallback! from to)
          (is (not (.exists src)))
          (is (= "new" (Files/readString to)))
          (spit src "replacement")
          (is (thrown? AtomicMoveNotSupportedException
                (u/atomic-replace-path! from to)))
          (is (thrown? FileAlreadyExistsException
                (u/atomic-move-or-fallback! from to)))
          (is (= "new" (Files/readString to)))
          (u/atomic-move-or-fallback! from to {:replace-existing? true})
          (is (= "replacement" (Files/readString to)))
          (is (not (.exists src)))))
      (finally (u/delete-files dir)))))

(deftest denied-moves-are-never-retried
  (let [attempts (atom 0)
        source   (reify Path
                   (getFileSystem [_]
                     (swap! attempts inc)
                     (throw (AccessDeniedException. "source"))))
        target   (.toPath (File. "unused"))]
    (is (thrown? AccessDeniedException
          (u/atomic-move-or-fallback! source target {:replace-existing? true})))
    (is (= 1 @attempts))))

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

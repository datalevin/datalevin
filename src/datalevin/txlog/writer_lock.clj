(ns ^:no-doc datalevin.txlog.writer-lock
  "Cross-process ownership of an embedded WAL operation. The canonical native
  handle owns one channel until close. Nested operations reuse its file lock."
  (:require
   [clojure.java.io :as io])
  (:import
   [java.io Closeable]
   [java.nio.channels FileChannel FileLock]
   [java.nio.file OpenOption StandardOpenOption]
   [java.util.concurrent TimeUnit]
   [java.util.concurrent.locks LockSupport ReentrantLock]))

(defrecord WriterLock [dir ^FileChannel channel ^ReentrantLock monitor held
                       ^long timeout-ms]
  Closeable
  (close [_] (.close channel)))

(defn open!
  [dir timeout-ms]
  (let [file    (io/file dir "wal-writer.lock")
        options (into-array OpenOption [StandardOpenOption/CREATE
                                        StandardOpenOption/WRITE])
        timeout (long (or timeout-ms 30000))]
    (when-not (pos? timeout)
      (throw (ex-info "WAL writer lock timeout must be positive"
                      {:wal-writer-lock-timeout-ms timeout})))
    (->WriterLock dir (FileChannel/open (.toPath file) options)
                  (ReentrantLock.) (volatile! nil) timeout)))

(defn- timeout! [writer]
  (throw (ex-info "Timed out waiting for WAL writer"
                  {:error :txlog/writer-lock-timeout :dir (:dir writer)
                   :outcome :not-committed :retryable? true})))

(defn enter!
  "Return true on the outermost acquire. Pair each acquire with leave!."
  [^WriterLock writer]
  (let [^ReentrantLock monitor (:monitor writer)
        timeout                (long (:timeout-ms writer))
        deadline               (+ (System/nanoTime)
                                  (.toNanos TimeUnit/MILLISECONDS timeout))]
    (when-not (.tryLock monitor timeout TimeUnit/MILLISECONDS)
      (timeout! writer))
    (try
      (when (= 1 (.getHoldCount monitor))
        (loop [pause 1000]
          (if-let [lock (.tryLock ^FileChannel (:channel writer))]
            (do (vreset! (:held writer) lock) true)
            (let [left (- deadline (System/nanoTime))]
              (when (.isInterrupted (Thread/currentThread))
                (throw (InterruptedException. "Interrupted waiting for WAL")))
              (when-not (pos? left) (timeout! writer))
              (LockSupport/parkNanos (min left pause))
              (recur (min 1000000 (* 2 pause)))))))
      (catch Throwable t (.unlock monitor) (throw t)))))

(defn owned-by-caller? [^WriterLock writer]
  (.isHeldByCurrentThread ^ReentrantLock (:monitor writer)))

(defn check-held! [^WriterLock writer]
  (let [^FileLock held @(:held writer)]
    (when-not (and held
                   (.isValid held))
      (throw (ex-info "WAL writer ownership was lost before commit"
                      {:error :txlog/writer-lock-lost :dir (:dir writer)})))))

(defn leave!
  [^WriterLock writer]
  (let [^ReentrantLock monitor (:monitor writer)]
    (try
      (when (= 1 (.getHoldCount monitor))
        (.release ^FileLock @(:held writer))
        (vreset! (:held writer) nil))
      (finally (.unlock monitor)))))

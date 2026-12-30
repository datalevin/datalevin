;;
;; Copyright (c) Huahai Yang. All rights reserved.
;; The use and distribution terms for this software are covered by the
;; Eclipse Public License 2.0 (https://opensource.org/license/epl-2-0)
;; which can be found in the file LICENSE at the root of this distribution.
;; By using this software in any fashion, you are agreeing to be bound by
;; the terms of this license.
;; You must not remove this notice, or any other, from this software.
;;
(ns ^:no-doc datalevin.util
  "Utility functions"
  (:refer-clojure :exclude [seqable? merge-with find])
  (:require
   [clojure.walk :as walk]
   [clojure.string :as s]
   [clojure.java.io :as io])
  (:import
   [datalevin.io PosixFsync]
   [datalevin.utl LRUCache]
   [clojure.lang IEditableCollection IPersistentSet ITransientSet
    IFn$OOL]
   [org.eclipse.collections.impl.list.mutable FastList]
   [org.eclipse.collections.impl.set.mutable.primitive LongHashSet]
   [java.util Random Arrays HexFormat Iterator UUID]
   [java.util.concurrent Executors ExecutorService Future TimeUnit
    ThreadPoolExecutor ThreadPoolExecutor$CallerRunsPolicy ArrayBlockingQueue
    ThreadFactory]
   [java.util.concurrent.atomic AtomicLong]
   [java.util.concurrent.locks Lock]
   [java.io File OutputStream]
   [java.lang AutoCloseable]
   [java.nio ByteBuffer]
   [java.nio.channels ClosedChannelException FileChannel]
   [java.nio.file Files Path Paths LinkOption AccessDeniedException
    AtomicMoveNotSupportedException CopyOption OpenOption StandardCopyOption
    StandardOpenOption]
   [java.nio.file.attribute PosixFilePermissions FileAttribute]
   [java.security DigestOutputStream MessageDigest]))

;; for when we need to use datalevin specific print method
(def ^:dynamic *datalevin-print* false)

(defn bounded-executor
  "Create a fixed pool with four queue slots per worker. When the queue
  fills, the submitting thread runs the task."
  ^ThreadPoolExecutor [^long threads]
  (ThreadPoolExecutor.
    threads threads 0 TimeUnit/MILLISECONDS
    (ArrayBlockingQueue. (* 4 threads))
    (ThreadPoolExecutor$CallerRunsPolicy.)))

(defonce worker-thread-pool-atom (atom nil))

(defn get-worker-thread-pool
  "access the thread pool for parallel query processing"
  []
  (locking worker-thread-pool-atom
    (let [pool @worker-thread-pool-atom]
      (if (or (nil? pool) (.isShutdown ^ExecutorService pool))
        (let [threads (* 4 (.availableProcessors (Runtime/getRuntime)))]
          (reset! worker-thread-pool-atom (bounded-executor threads)))
        pool))))

(defn shutdown-worker-thread-pool
  []
  (locking worker-thread-pool-atom
    (when-let [^ExecutorService pool @worker-thread-pool-atom]
      (.shutdownNow pool)
      (.awaitTermination pool 100 TimeUnit/MILLISECONDS))))

(defn daemon-thread-factory
  "Create daemon threads with a fixed name or a numbered prefix. Numbered
  pools can share a counter and optionally include a label before the number."
  (^ThreadFactory [thread-name]
   (daemon-thread-factory thread-name nil nil))
  (^ThreadFactory [prefix label ^AtomicLong counter]
   (let [^String base (if label (str prefix "-" label) prefix)
         ^ThreadFactory delegate
         (when counter (Executors/defaultThreadFactory))]
     (reify ThreadFactory
       (newThread [_ task]
         (let [thread (if delegate
                        (.newThread delegate task)
                        (Thread. ^Runnable task base))]
           (when counter
             (.setName thread (str base "-" (.incrementAndGet counter))))
           (.setDaemon thread true)
           thread))))))

(defonce udf-callback-thread-pool-atom (atom nil))

(defn get-udf-callback-thread-pool
  "Access the cached daemon pool for asynchronous bridge UDF callbacks."
  []
  (locking udf-callback-thread-pool-atom
    (let [^ExecutorService pool @udf-callback-thread-pool-atom]
      (if (or (nil? pool) (.isShutdown pool))
        (reset! udf-callback-thread-pool-atom
                (Executors/newCachedThreadPool
                  (daemon-thread-factory "datalevin-js-udf")))
        pool))))

(defn shutdown-udf-callback-thread-pool
  "Stop bridge UDF callback workers when the last LMDB closes."
  []
  (locking udf-callback-thread-pool-atom
    (when-let [^ExecutorService pool @udf-callback-thread-pool-atom]
      (.shutdownNow pool)
      (.awaitTermination pool 100 TimeUnit/MILLISECONDS)
      (reset! udf-callback-thread-pool-atom nil))))

(defonce scheduler-atom (atom nil))

(defn get-scheduler
  "access the scheduler"
  []
  (locking scheduler-atom
    (let [pool @scheduler-atom]
      (if (or (nil? pool) (.isShutdown ^ExecutorService pool))
        (reset! scheduler-atom (Executors/newSingleThreadScheduledExecutor))
        pool))))

(defn shutdown-scheduler
  []
  (locking scheduler-atom
    (when-let [^ExecutorService pool @scheduler-atom]
      (.shutdownNow pool)
      (.awaitTermination pool 100 TimeUnit/MILLISECONDS))))

(defn seqable?
  ^Boolean [x]
  (and (not (string? x))
       (or (seq? x)
           (instance? clojure.lang.Seqable x)
           (nil? x)
           (instance? Iterable x)
           (instance? java.util.Map x))))

(defn instant?
  "Recognize direct Inst implementations and current protocol extensions
  without walking the class hierarchy of every value."
  [value]
  (or (instance? clojure.core.Inst value)
      (let [impls (:impls Inst)]
        (cond
          (and (= 2 (count impls))
               (contains? impls java.util.Date)
               (contains? impls java.time.Instant))
          (or (instance? java.util.Date value)
              (instance? java.time.Instant value))

          (nil? value) (boolean (get impls nil))

          ;; Any matching class or interface suffices for membership.
          ;; Only inst-ms needs to resolve the most specific implementation.
          :else
          (reduce-kv (fn [_ ^Class cls impl]
                       (if (and cls
                                impl
                                (.isInstance cls value))
                         (reduced true)
                         false))
                     false impls)))))

(defn close-quietly!
  "Close a nullable resource during best-effort cleanup. Suppress any
  Throwable so cleanup can continue without masking an earlier failure."
  [^AutoCloseable resource]
  (when resource
    (try
      (.close resource)
      (catch Throwable _ nil))))

(defmacro with-lock
  "Evaluate lock once, acquire it, and release it when body returns or throws."
  [lock & body]
  `(let [^Lock lock# ~lock]
     (.lock lock#)
     (try
       ~@body
       (finally (.unlock lock#)))))

(defmacro get-or-put!
  "Return the truthy value at k, or evaluate init, store it and return it.
  Evaluates m and k once. Callers provide any required synchronization."
  [m k init]
  `(let [m# ~m
         k# ~k]
     (or (.get m# k#)
         (let [v# ~init]
           (.put m# k# v#)
           v#))))

(defmacro some-of
  ([] nil)
  ([x] x)
  ([x & more]
   `(let [x# ~x] (if (nil? x#) (some-of ~@more) x#))))

(defn- message-fragment
  [form]
  (if (or (string? form)
          (and (seq? form)
               (contains? '#{str format clojure.core/str clojure.core/format}
                          (first form))))
    form
    `(pr-str ~form)))

(defmacro raise
  "Throw ex-info with the final argument as data. Use literal strings and
  str or format calls as text, and print other fragments with pr-str."
  [& fragments]
  (let [msgs (map message-fragment (butlast fragments))
        data (last fragments)]
    `(throw (ex-info (str ~@msgs) ~data))))

(defn interrupted?
  "Read the current thread's interrupt flag without clearing it."
  []
  (.isInterrupted (Thread/currentThread)))

(defn check-interrupted!
  "Throw InterruptedException with the given message and leave the flag set."
  [^String message]
  (when (interrupted?)
    (throw (InterruptedException. message))))

(defn cause-chain
  "Return `e` followed by its causes, outermost first."
  [e]
  (take-while some? (iterate ex-cause e)))

(defn suppress!
  "Attach a secondary failure unless cleanup threw the primary itself."
  [^Throwable primary ^Throwable secondary]
  (when-not (identical? primary secondary)
    (.addSuppressed primary secondary)))

(defn record-failure!
  "Keep the first failure in a caller-owned volatile and suppress later ones."
  [failure t]
  (if-let [primary @failure]
    (suppress! primary t)
    (vreset! failure t)))

(defn close-suppressing!
  "Attempt cleanup without replacing the original failure."
  [^Throwable primary close]
  (try
    (close)
    (catch Throwable secondary
      (suppress! primary secondary))))

(defn close-on-failure
  "Run close once, suppress any cleanup failure and rethrow the primary."
  [^Throwable primary close]
  (close-suppressing! primary close)
  (throw primary))

(defn- first-close-error [first-error t]
  (try
    (let [chosen (first-error t)]
      (if (instance? Throwable chosen) chosen t))
    (catch Throwable e
      (suppress! t e)
      t)))

(defn close-all!
  "Run every cleanup in order. Suppress failures on an existing primary.
  Otherwise throw the first failure with later failures suppressed. The
  optional first-error function chooses that primary before cleanup continues."
  ([cleanups] (close-all! nil cleanups))
  ([primary cleanups] (close-all! primary cleanups identity))
  ([primary cleanups first-error]
   (let [failure (volatile! primary)]
     (doseq [close cleanups]
       (try
         (close)
         (catch Throwable t
           (record-failure! failure
                            (if @failure t (first-close-error first-error t))))))
     (when-not primary
       (when-let [error @failure] (throw error))))))

(def ^:dynamic *acquisition-observer*
  "Optional observer of named initialization steps. Receives event, site
  and resource. Inject failures at :before, before ownership changes."
  nil)

(defn with-acquired
  "Call f with (own! resource close!) or (own! site acquire! close!).
  Named steps with no cleanup may pass nil for close!. On failure, close
  resources in reverse order. On success, ownership transfers to the caller."
  [f]
  (let [cleanups (volatile! ())
        own!
        (fn own!
          ([resource close!]
           (vswap! cleanups conj #(close! resource))
           resource)
          ([site acquire! close!]
           (let [observe *acquisition-observer*]
             (when observe (observe :before site nil))
             (let [resource (acquire!)]
               (when close!
                 (if observe
                   (do (own! resource (fn [r]
                                        (close! r)
                                        (observe :released site r)))
                       (observe :acquired site resource))
                   (own! resource close!)))
               resource))))]
    (try
      (f own!)
      (catch Throwable t
        (close-all! t @cleanups)
        (throw t)))))

(defn connection-lost?
  "Whether `cause` itself, not one of its causes, reports a closed or broken
  socket."
  [cause]
  (let [message (ex-message cause)]
    (or (instance? ClosedChannelException cause)
        (and (string? message)
             (or (s/includes? message "Socket channel is closed.")
                 (s/includes? message "Connection reset by peer")
                 (s/includes? message "Broken pipe"))))))

(defmacro cond+ [& clauses]
  (when-some [[test expr & rest] clauses]
    (case test
      :do   `(do ~expr (cond+ ~@rest))
      :let  `(let ~expr (cond+ ~@rest))
      :some `(or ~expr (cond+ ~@rest))
      `(if ~test ~expr (cond+ ~@rest)))))

;; environment

(def ^:dynamic *env-overrides*
  "When bound to a map of name -> value, shadows the process environment for
  `env` and `env-enabled?`. Intended for tests that exercise
  environment-driven behavior without mutating the JVM environment."
  nil)

(defn env
  "Return the value of environment variable `name`, honoring
  `*env-overrides*` when it is bound."
  [name]
  (if (contains? *env-overrides* name)
    (get *env-overrides* name)
    (System/getenv name)))

(defn env-enabled?
  "True when environment variable `name` is set to \"1\", honoring
  `*env-overrides*`."
  [name]
  (= "1" (env name)))

(defn dtlv-uri?
  "Return true if the given string is a Datalevin connection string."
  [s]
  (when s (s/starts-with? s "dtlv://")))

;; files

(defn windows? [] (s/starts-with? (System/getProperty "os.name") "Windows"))

(defn apple-silicon?
  []
  (and (= (System/getProperty "os.name") "Mac OS X")
       (= (System/getProperty "os.arch") "aarch64")))

(defn concatv [& xs] (into [] cat xs))

(defn list-files [f] (.listFiles (io/file f)))

(defn delete-files
  "Recursively delete file"
  [& fs]
  (when-let [f (first fs)]
    (if-let [cs (seq (list-files f))]
      (recur (concatv cs fs))
      (do (io/delete-file f)
          (recur (rest fs))))))

(defn delete-on-exit
  "Recursively register file to be deleted. NB. new files in
  a directory will prevent it from deletion."
  [^File dir]
  (.deleteOnExit dir)
  (doseq [^File f (.listFiles dir)]
    (if (.isDirectory f)
      (delete-on-exit f)
      (.deleteOnExit f))))

(defn file-exists
  "check if a file exists"
  [fname]
  (.exists (io/file fname)))

(defn create-dirs
  "create all parent directories"
  [^String path]
  (if (windows?)
    (.mkdirs ^File (io/file path))
    (Files/createDirectories
      (Paths/get path (into-array String []))
      (into-array FileAttribute
                  [(PosixFilePermissions/asFileAttribute
                     (PosixFilePermissions/fromString "rwxr-x---"))]))))

(defn file
  "Return directory path as File, create it if missing"
  [^String path]
  (try
    (let [path' (Paths/get path (into-array String []))]
      (when-not (Files/exists path' (into-array LinkOption []))
        (create-dirs path))
      (io/file path))
    (catch AccessDeniedException e
      (raise "Access denied " e {:path path}))
    (catch Exception e
      (raise "Error openning file " e {:path path}))))

(defn empty-dir?
  "test if the given File is an empty directory"
  [^File file]
  (and (.isDirectory file)
       (-> file .list empty?)))

(defn copy-file
  "copy a file src to dst"
  [^String src ^String dst]
  (let [src-path (Paths/get src (make-array String 0))
        dst-path (Paths/get dst (make-array String 0))]
    (Files/copy src-path dst-path
                ^"[Ljava.nio.file.StandardCopyOption;"
                (into-array java.nio.file.CopyOption
                            [StandardCopyOption/REPLACE_EXISTING]))))

(def +separator+ java.io.File/separator)

(defn dir-size
  "get the size of a directory or file, in bytes"
  ([^File file]
   (dir-size 0 file))
  ([^long total ^File file]
   (if (.isDirectory file)
     (if-let [lst (seq (.listFiles file))]
       (reduce dir-size total lst)
       total)
     (+ total (.length file)))))

(def +tmp+
  (s/escape (let [path (System/getProperty "java.io.tmpdir")]
              (if-not (s/ends-with? path +separator+)
                (str path +separator+)
                path))
            char-escape-string))

(defn tmp-dir
  "Given a directory name as a string, returns an platform
   neutral temporary directory path."
  ([] +tmp+)
  ([dir] (str +tmp+ (s/escape dir char-escape-string))))

(defn dump-bytes
  [^String path ^bytes bs]
  (Files/write (Paths/get path (make-array String 0)) bs
               ^"[Ljava.nio.file.StandardOpenOption;"
               (into-array java.nio.file.OpenOption
                           [StandardOpenOption/CREATE
                            StandardOpenOption/WRITE])))

(defn force-path!
  "Sync a file or directory, skipping directory channels on Windows."
  [path]
  (let [^File f (io/file path)]
    (when-not (and (windows?)
                   (.isDirectory f))
      (with-open [ch (FileChannel/open
                       (.toPath f)
                       (into-array OpenOption [StandardOpenOption/READ]))]
        (PosixFsync/fsync ch)))))

(defn force-parent-directory!
  "Sync the directory entry for path where directory channels are supported."
  [path]
  (when-let [parent (some-> path io/file .getParentFile)]
    (force-path! parent)))

(defn atomic-move-or-fallback!
  "Request an atomic move. Only an unsupported atomic move may fall back.
  Pass :fallback? false to require atomicity. :replace-existing? requests
  replacement on both attempts. Atomic target handling is provider-specific."
  ([from to] (atomic-move-or-fallback! from to {}))
  ([^Path from ^Path to {:keys [replace-existing? fallback?]
                         :or   {fallback? true}}]
   (let [options (if replace-existing?
                   [StandardCopyOption/REPLACE_EXISTING]
                   [])
         atomic  (conj options StandardCopyOption/ATOMIC_MOVE)]
     (try
       (Files/move from to (into-array CopyOption atomic))
       (catch AtomicMoveNotSupportedException e
         (if fallback?
           (Files/move from to (into-array CopyOption options))
           (throw e)))))))

(defn atomic-replace-path!
  "Replace the target atomically or propagate the filesystem error."
  [^Path from ^Path to]
  (atomic-move-or-fallback! from to {:replace-existing? true :fallback? false}))

(defn- file-step! [site]
  (when-let [observe *acquisition-observer*] (observe :before site nil)))

(defn- with-file-resource
  "File replacement owns both resources even on success. Preserve the
  original I/O failure if closing a channel or deleting a temp file fails."
  [site acquire! close! f]
  (file-step! site)
  (let [observe  *acquisition-observer*
        resource (acquire!)
        release! (fn []
                   (close! resource)
                   (when observe (observe :released site resource)))
        result   (try
                   (when observe (observe :acquired site resource))
                   (f resource)
                   (catch Throwable t (close-on-failure t release!)))]
    (release!)
    result))

(defn durably-replace-file!
  "Force the new file before atomic replacement and sync the containing
  directory."
  ([target data] (durably-replace-file! target data atomic-replace-path!))
  ([target ^bytes data move!]
   (let [^Path target (.toPath (.getAbsoluteFile ^File (io/file target)))]
     (with-file-resource
       :file/temp
       #(Files/createTempFile (.getParent target) "datalevin-" ".tmp"
                              (make-array FileAttribute 0))
       #(Files/deleteIfExists ^Path %)
       (fn [^Path tmp]
         (with-file-resource
           :file/channel
           #(FileChannel/open tmp (into-array OpenOption
                                              [StandardOpenOption/WRITE]))
           #(.close ^FileChannel %)
           (fn [^FileChannel ch]
             (file-step! :file/write)
             (let [buffer (ByteBuffer/wrap data)]
               (while (.hasRemaining buffer) (.write ch buffer)))
             (file-step! :file/force)
             (.force ch true)))
         (file-step! :file/move)
         (move! tmp target)
         (file-step! :file/sync)
         (force-parent-directory! (str target)))))))

;; This namespace can load during native-image generation.
(def ^:private native-image-kind
  (delay (System/getProperty "org.graalvm.nativeimage.kind")))

(defn graal? [] @native-image-kind)

;; ----------------------------------------------------------------------------
;; macros and funcs to support writing defrecords and updating
;; (replacing) builtins, i.e., Object/hashCode, IHashEq hasheq, etc.
;; code taken from prismatic:
;;  https://github.com/Prismatic/schema
;;  Commit e31c419c56555c83ef9ee834801e13ef3c112597
;;

(defn- get-sig
  [method]
  ;; expects something like '(method-symbol [arg arg arg] ...)
  ;; if the thing matches, returns [fully-qualified-symbol arity], otherwise nil
  (and (sequential? method)
       (symbol? (first method))
       (vector? (second method))
       (let [sym (first method)
             ns  (or (some->> sym resolve meta :ns str) "clojure.core")]
         [(symbol ns (name sym)) (-> method second count)])))

(defn- dedupe-interfaces
  [deftype-form]
  ;; get the interfaces list, remove any duplicates, similar to
  ;; remove-nil-implements in potemkin, verified w/ deftype impl in compiler:
  ;; (deftype* tagname classname [fields]
  ;;   :implements [interfaces] :tag tagname methods*)
  (let [[deftype* tagname classname fields implements interfaces & rest]
        deftype-form]
    (when (or (not= deftype* 'deftype*) (not= implements :implements))
      (throw (IllegalArgumentException. "deftype-form mismatch")))
    (list* deftype* tagname classname fields implements
           (vec (distinct interfaces)) rest)))

(defn- make-record-updatable-clj [name fields & impls]
  (let [impl-map (->> impls (map (juxt get-sig identity))
                      (filter first) (into {}))
        body     (macroexpand-1 (list* 'defrecord name fields impls))]
    (walk/postwalk
      (fn [form]
        (if (and (sequential? form)
                 (= 'deftype* (first form)))
          (->> form
               dedupe-interfaces
               (remove (fn [method]
                         (when-some [impl (-> method get-sig impl-map)]
                           (not= method impl)))))
          form))
      body)))

(def ^Class object-array-class (Class/forName "[Ljava.lang.Object;"))

(defn array? [^Object x] (some-> x .getClass .isArray))

(defmacro defrecord-updatable [name fields & impls]
  (apply make-record-updatable-clj  name fields impls))

(defmacro deftype+
  "Like `deftype`, but any body form that macroexpands to a `(do ...)` is
  spliced into the method list, so method-generating macros such as
  `defremote-forward` and `def-read-kv-forwarders` can stand in for
  individual methods."
  [name fields & body]
  `(deftype ~name ~fields
     ~@(mapcat (fn [form]
                 (let [expanded (macroexpand-1 form)]
                   (if (and (seq? expanded)
                            (= 'do (first expanded)))
                     (rest expanded)
                     [form])))
               body)))

;; ----------------------------------------------------------------------------

(defmacro repeat-try-catch
  "Keeps executing body up to n times when an exception is caught and
  the repeat condition function that takes the exception is true,
  otherwise throw."
  [n condition-fn & body]
  (let [helper-fn (gensym "helper")]
    `(letfn [(~helper-fn [^long attempts#]
              (if (pos? attempts#)
                (try
                  ~@body
                  (catch Exception e#
                    (if (and (> attempts# 1)
                             (~condition-fn e#))
                      (~helper-fn (dec attempts#))
                      (throw e#))))
                (raise "Invalid number of attempts" {:num ~n})))]
       (~helper-fn ~n))))

(defmacro combine-cmp
  "Combine multiple comparisons"
  [& comps]
  (loop [comps (reverse comps)
         res   (num 0)]
    (if (not-empty comps)
      (recur
        (next comps)
        `(let [c# ~(first comps)]
           (if (= 0 c#)
             ~res
             c#)))
      res)))

(defmacro defcomp
  [sym [arg1 arg2] & body]
  (let [a1 (with-meta arg1 {})
        a2 (with-meta arg2 {})]
    `(def ~sym
       (reify
         java.util.Comparator
         (compare [_# ~a1 ~a2]
           (let [~arg1 ~arg1
                 ~arg2 ~arg2]
             ~@body))
         clojure.lang.IFn
         (invoke [this# ~a1 ~a2]
           (.compare this# ~a1 ~a2))
         IFn$OOL
         (invokePrim [this# ~a1 ~a2]
           (.compare this# ~a1 ~a2))))))

(defn combine-hashes [x y] (clojure.lang.Util/hashCombine x y))

(defn- -case-tree [queries variants]
  (if queries
    (let [n  (/ (count variants) 2)
          v1 (take n variants)
          v2 (drop n variants)]
      (list 'if (first queries)
             (-case-tree (next queries) v1)
             (-case-tree (next queries) v2)))
    (first variants)))

(defmacro case-tree [qs vs] (-case-tree qs vs))

(defn sym-name-eqs [sym str]
  (and (symbol? sym)
       (= (name sym) str)))

(defn ensure-vec [x]
  (cond
    (vector? x)     x
    (nil? x)        []
    (sequential? x) (vec x)
    :else           [x]))

(defn vec-remove
  "Remove the ith element from a vector"
  [v ^long i]
  (into (subvec v 0 i) (subvec v (inc i) (count v))))

(defn memoize-1
  "Like clojure.core/memoize but only caches the last invocation.
  Effectively dedupes invocations with same args."
  [f]
  (let [cache (atom {})]
    (fn [& args]
      (or (get @cache args)
          (let [ret (apply f args)]
            (reset! cache {args ret})
            ret)))))

(defn- split-words [s]
  (remove
    empty?
    (-> s
        (s/replace #"_|-" " ")
        (s/replace
          #"(\p{javaUpperCase})((\p{javaUpperCase})[(\p{javaLowerCase})0-9])"
          "$1 $2")
        (s/replace #"(\p{javaLowerCase})(\p{javaUpperCase})" "$1 $2")
        (s/split #"[^\w0-9]+"))))

(defn non-blank-string? [x] (and (string? x)
                                 (not (s/blank? x))))

(defn parse-endpoint
  "Split an endpoint at the last colon, preserving the host as supplied.
  Return {:host ... :port ...} or nil. Validators can supply an error handler
  that receives the failure reason and offending port, if available."
  ([endpoint] (parse-endpoint endpoint (constantly nil)))
  ([endpoint invalid]
   (let [[_ host digits] (when (string? endpoint)
                           (re-matches #"^(.+):([0-9]+)$" endpoint))]
     (if (s/blank? host)
       (invalid :format nil)
       (if-some [port (parse-long digits)]
         (if (<= 1 (long port) 65535)
           {:host host :port port}
           (invalid :range port))
         (invalid :overflow digits))))))

(defn positive-int? [x] (and (integer? x)
                             (pos? ^long x)))

(defn non-negative-int? [x] (and (integer? x)
                                 (not (neg? ^long x))))

(defn- canonical-lisp-case?
  [^String s]
  (let [n (.length s)]
    (loop [i             0
           after-hyphen? true]
      (if (= i n)
        (not after-hyphen?)
        (let [ch (int (.charAt s i))]
          (cond
            (or (<= 97 ch 122) (<= 48 ch 57))
            (recur (inc i) false)

            (= ch 45)
            (and (not after-hyphen?)
                 (recur (inc i) true))

            :else false))))))

(defn lisp-case
  ^String [^String s]
  {:pre  [(string? s)]
   :post [(string? %)]}
  (if (canonical-lisp-case? s)
    s
    (s/join "-" (map s/lower-case (split-words s)))))

(defn keyword->string [k] (subs (str k) 1))

;;

(defn walk-collect
  [form pred]
  (let [res (volatile! (transient []))]
    (walk/postwalk
      #(do (when (pred %) (vswap! res conj! %)) %)
      form)
    (persistent! @res)))

(defn lazy-concat
  [colls]
  (lazy-seq
    (when-first [c colls]
      (lazy-cat c (lazy-concat (rest colls))))))

(defn reduce-indexed
  "Same as reduce, but `f` takes [acc el idx]"
  [f init xs]
  (first
    (unreduced
      (reduce
        (fn [[acc ^long idx] x]
          (let [res (f acc x idx)]
            (if (reduced? res)
              (reduced [res idx])
              [res (inc idx)])))
        [init 0] xs))))

(defn map-fl
  [f coll]
  (let [res (FastList. (count coll))]
    (doseq [e coll] (.add res (f e)))
    res))

(defn long-inc ^long [^long x] (unchecked-inc x))
(defn long-dec ^long [^long x] (unchecked-dec x))

(defn nonneg-long
  "Coerce a value to a long, treating nil and negative values as zero."
  ^long [x]
  (max 0 (long (or x 0))))

(defn saturating-add
  "Add two signed longs, clamping overflow to Long/MIN_VALUE or Long/MAX_VALUE."
  ^long [^long x ^long y]
  (try
    (Math/addExact x y)
    (catch ArithmeticException _
      (if (neg? x) Long/MIN_VALUE Long/MAX_VALUE))))

(def conjv (fnil conj []))
(def conjs (fnil conj #{}))

(defn find [pred xs]
  (reduce
    (fn [_ x]
      (when (pred x)
        (reduced x)))
    nil xs))

(defn removem [key-pred m]
  (persistent!
    (reduce-kv
      (fn [m k v]
        (if (key-pred k)
          m
          (assoc! m k v)))
      (transient (empty m)) m)))

(defn bit-count
  ^long [^long v]
  (let [v (- v (bit-and (bit-shift-right v 1) 0x55555555))
        v (+ (bit-and v 0x33333333)
             (bit-and (bit-shift-right v 2) 0x33333333))]
    (bit-shift-right
      (* (bit-and (+ v (bit-shift-right v 4)) 0xF0F0F0F) 0x1010101)
      24)))

(defn combinations
  [coll ^long n]
  (let [arr    (object-array coll)
        len    (count coll)
        result (volatile! [])]
    (when (<= n len)
      (dotimes [i (bit-shift-left 1 len)] ;; max-index
        (when (== n (bit-count i))
          (vswap! result conj
                  (for [^long j (range 0 len)
                        :when   (not (zero? (bit-and (bit-shift-left 1 j)
                                                     i)))]
                    (aget arr j))))))
    @result))

(defn index-of
  [pred xs]
  (loop [i  0
         xs xs]
    (when (seq xs)
      (if (pred (first xs))
        i
        (recur (inc i) (rest xs))))))

(defn merge-with
  [f & maps]
  (if (empty? maps)
    {}
    (persistent!
      (reduce
        (fn [acc m]
          (reduce-kv
            (fn [acc k v]
              (if (contains? acc k)
                (assoc! acc k (f (acc k) v))
                (assoc! acc k v)))
            acc m))
        (transient (first maps))
        (rest maps)))))

(defn idxs-of
  [pred coll]
  (sequence (comp (map #(when (pred %1) %2))
               (remove nil?))
            coll (range)))

(defn keep-idxs
  "take a set of idxs to keep"
  [kp-idxs-set coll]
  (loop [i      0,
         xs     (seq coll),
         result (transient [])]
    (if xs
      (recur (unchecked-inc-int i)
             (next xs)
             (if (kp-idxs-set i)
               (conj! result (first xs))
               result))
      (persistent! result))))

(defn remove-idxs
  "take a set of idxs to remove"
  [rm-idxs-set coll]
  (loop [i      0,
         xs     (seq coll),
         result (transient [])]
    (if xs
      (recur (unchecked-inc-int i)
             (next xs)
             (if (rm-idxs-set i)
               result
               (conj! result (first xs))))
      (persistent! result))))

(defn intersection
  [^IEditableCollection s1 ^IPersistentSet s2]
  (if (< (count s2) (count s1))
    (recur s2 s1)
    (let [^Iterator items (.iterator ^Iterable s1)]
      (if (instance? IEditableCollection s1)
        (loop [^ITransientSet out (.asTransient s1)]
          (if (.hasNext items)
            (let [item (.next items)]
              (if (.contains s2 item)
                (recur out)
                (recur (.disjoin out item))))
            (.persistent out)))
        (loop [^IPersistentSet out s1]
          (if (.hasNext items)
            (let [item (.next items)]
              (if (.contains s2 item)
                (recur out)
                (recur (.disjoin out item))))
            out))))))

(defn same-sign?
  [^long x ^long y]
  (or (= x y 0)
      (and (< x 0)
           (< y 0))
      (and (> x 0)
           (> y 0))))

(def hex [\0 \1 \2 \3 \4 \5 \6 \7 \8 \9 \A \B \C \D \E \F])

(defn hexify-byte
  "Convert a byte to a hex pair"
  [b]
  (let [v (bit-and ^byte b 0xFF)]
    [(hex (bit-shift-right v 4)) (hex (bit-and v 0x0F))]))

(defn hexify
  "Convert bytes to hex string"
  [bs]
  (apply str (mapcat hexify-byte bs)))

(def ^:private ^HexFormat upper-hex (.withUpperCase (HexFormat/of)))

(defn sha256-hex
  "Hash a byte array, the remaining bytes of a ByteBuffer, or a file path.
  Buffers advance to their limit. Files are streamed. Hex is uppercase by
  default. Use :lower for lowercase hex."
  ([source] (sha256-hex source :upper))
  ([source letter-case]
   (let [^HexFormat fmt (case letter-case
                          :upper upper-hex
                          :lower (HexFormat/of))
         md             (MessageDigest/getInstance "SHA-256")]
     (cond
       (bytes? source) (.update md ^bytes source)
       (instance? ByteBuffer source) (.update md ^ByteBuffer source)
       :else
       (let [^Path path (if (instance? Path source)
                          source
                          (.toPath (io/file source)))]
         (with-open [out (DigestOutputStream. (OutputStream/nullOutputStream)
                                              md)]
           (Files/copy path out))))
     (.formatHex fmt (.digest md)))))

(defn unhexify-2c
  "Convert two hex characters to a byte"
  [c1 c2]
  (unchecked-byte
    (+ (bit-shift-left (Character/digit ^char c1 16) 4)
       (Character/digit ^char c2 16))))

(defn unhexify
  "Convert hex string to byte sequence"
  [s]
  (map #(apply unhexify-2c %) (partition 2 s)))

(defn hexify-string [^String s] (hexify (.getBytes s)))

(defn unhexify-string [s] (String. (byte-array (unhexify s))))

(defn link-vars
  "Makes sure that all changes to `src` are reflected in `dst`."
  [src dst]
  (add-watch src dst
             (fn [_ src _ _]
               (alter-var-root dst (constantly @src))
               (alter-meta! dst merge (dissoc (meta src) :name)))))

;; lifted from https://github.com/clj-commons/potemkin
(defmacro import-macro
  "Given a macro in another namespace, defines a macro with the same
   name in the current namespace.  Argument lists, doc-strings, and
   original line-numbers are preserved."
  ([sym]
   `(import-macro ~sym nil))
  ([sym name]
   (let [vr (resolve sym)
         m  (meta vr)
         n  (or name (with-meta (:name m) {}))]
     (when-not vr
       (throw (IllegalArgumentException. (str "Don't recognize " sym))))
     (when-not (:macro m)
       (throw (IllegalArgumentException.
                (str "Calling import-macro on a non-macro: " sym))))
     `(do
        (def ~n ~(resolve sym))
        (alter-meta! (var ~n) merge (dissoc (meta ~vr) :name))
        (.setMacro (var ~n))
        (link-vars ~vr (var ~n))
        ~vr))))

(defonce sample-cache (LRUCache. 128))

(def ^:dynamic *reservoir-sampling-seed*
  "When non-nil, makes reservoir sampling deterministic. The seed is part of
  the sample-cache key, so callers can obtain several replayable samples for
  the same population and sample sizes."
  nil)

(defn- mix-sampling-seed
  ^long [^long seed ^long m ^long n]
  (let [z (bit-xor seed
                   (unchecked-multiply m -7046029254386353131)
                   (Long/rotateLeft n 32))
        z (unchecked-multiply
            (bit-xor z (unsigned-bit-shift-right z 30))
            -4658895280553007687)
        z (unchecked-multiply
            (bit-xor z (unsigned-bit-shift-right z 27))
            -7723592293110705685)]
    (bit-xor z (unsigned-bit-shift-right z 31))))

(defn reservoir-sampling
  "Uniform sample without replacement of n ranks from [0,m), sorted.
  Uses Floyd sampling in O(n) expected work before sorting; returns nil if
  n > m. Samples are cached by population, size, and optional seed."
  ^longs [^long m ^long n]
  (when (or (neg? m) (neg? n) (> n Integer/MAX_VALUE))
    (throw (IllegalArgumentException. "Invalid population or sample size")))
  (let [seed      *reservoir-sampling-seed*
        cache-key [::uniform-sample m n seed]]
    (get-or-put! ^LRUCache sample-cache cache-key
      (cond
        (< n m)
        (let [chosen (LongHashSet. (int n))
              r      (if (some? seed)
                        (Random.
                          (mix-sampling-seed
                            (long seed) m n))
                        (Random.))]
          (loop [i (- m n)]
            (when (< i m)
              (when-not (.add chosen (.nextLong r (inc i)))
                (.add chosen i))
              (recur (inc i))))
          (doto (.toArray chosen) Arrays/sort))
        (= n m) (long-array (range n))
        :else   nil))))

(defn map+
  "parallel map using worker-thread-pool"
  ([f coll]
   (let [n (count coll)]
     (cond
       (zero? n) []
       (= 1 n) [(f (first coll))]
       (= 2 n) [(f (first coll)) (f (last coll))]
       :else   (let [bindings (get-thread-bindings)
                     pool     ^ExecutorService (get-worker-thread-pool)
                     futs     (.invokeAll
                                pool
                                (mapv (fn [e]
                                        ^Callable
                                        #(with-bindings bindings
                                           (f e)))
                                      coll))]
                 (mapv #(.get ^Future %) futs)))))
  ([f c1 c2]
   (let [bindings (get-thread-bindings)
         pool     ^ExecutorService (get-worker-thread-pool)
         futs     (.invokeAll
                    pool
                    (mapv (fn [e1 e2]
                            ^Callable
                            #(with-bindings bindings
                               (f e1 e2)))
                          c1 c2))]
     (mapv #(.get ^Future %) futs))))

(defn supports-virtual-threads?
  "Returns true when the running JVM is 21+ (Loom / virtual threads)."
  []
  (>= (.feature (Runtime/version)) 21))

(def ^:private last-tempid (atom -1000000))

(defn tempid
  "Allocates and returns an unique temporary id (a negative integer). Ignores
  `part`. Returns `x` if it is specified.

   Exists for Datomic API compatibility. Prefer using negative integers directly
   if possible."
  ([part]
   (if (= part :db.part/tx)
     :db/current-tx
     (swap! last-tempid dec)))
  ([part x]
   (if (= part :db.part/tx)
     :db/current-tx
     x)))

(defn resolve-tempid
  "Does a lookup in tempids map, returning an entity id that tempid was resolved
  to.

   Exists for Datomic API compatibility. Prefer using map lookup directly if
   possible."
  [_db tempids tempid]
  (get tempids tempid))

(defn squuid
  "Generates a UUID that grow with time."
  ([]
   (squuid (System/currentTimeMillis)))
  ([^long msec]
   (let [uuid     (UUID/randomUUID)
         time     (int (/ msec 1000))
         high     (.getMostSignificantBits uuid)
         low      (.getLeastSignificantBits uuid)
         new-high (bit-or (bit-and high 0x00000000FFFFFFFF)
                          (bit-shift-left time 32)) ]
     (UUID. new-high low))))

(defn squuid-time-millis
  "Returns time that was used in [[squuid]] call, in milliseconds,
  rounded to the closest second."
  [uuid]
  (-> (.getMostSignificantBits ^UUID uuid)
      (bit-shift-right 32)
      (* 1000)))

(def ^:private characters
  (char-array "ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789"))

(def ^:private chars-len (alength ^chars characters))

(defn random-string
  ^String [n]
  (let [rng (Random.)
        sb  (StringBuilder. (int n))]
    (dotimes [_ n]
      (.append sb (aget ^chars characters (.nextInt ^Random rng chars-len))))
    (.toString sb)))

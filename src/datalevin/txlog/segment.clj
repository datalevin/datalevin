;;
;; Copyright (c) Huahai Yang. All rights reserved.
;; The use and distribution terms for this software are covered by the
;; Eclipse Public License 2.0 (https://opensource.org/license/epl-2-0)
;; which can be found in the file LICENSE at the root of this distribution.
;; By using this software in any fashion, you are agreeing to be bound by
;; the terms of this license.
;; You must not remove this notice, or any other, from this software.
;;
(ns ^:no-doc datalevin.txlog.segment
  "Txn-log segment and local file I/O helpers."
  (:require
   [clojure.java.io :as io]
   [datalevin.buffer :as bf]
   [datalevin.txlog.codec :as codec]
   [datalevin.util :as u :refer [raise]])
  (:import
   [datalevin.io PosixFsync]
   [datalevin.utl WalPosition]
   [java.io File IOException]
   [java.nio ByteBuffer]
   [java.nio.channels FileChannel FileLock OverlappingFileLockException]
   [java.nio.file Files Path StandardCopyOption StandardOpenOption LinkOption
    AtomicMoveNotSupportedException]
   [java.nio.file.attribute BasicFileAttributes]))

(def ^:private segment-pattern #"^segment-(\d{16})\.wal$")
(def ^:private prepared-segment-pattern #"^segment-(\d{16})\.wal\.tmp$")

(def ^:private ^"[Ljava.nio.file.StandardOpenOption;"
  open-segment-read-options
  (into-array StandardOpenOption [StandardOpenOption/READ]))

(def ^:private ^"[Ljava.nio.file.StandardOpenOption;"
  open-segment-create-read-write-options
  (into-array StandardOpenOption
              [StandardOpenOption/CREATE
               StandardOpenOption/READ
               StandardOpenOption/WRITE]))
(def ^:private ^"[Ljava.nio.file.StandardOpenOption;"
  open-segment-create-read-write-dsync-options
  (into-array StandardOpenOption
              [StandardOpenOption/CREATE
               StandardOpenOption/READ
               StandardOpenOption/WRITE
               StandardOpenOption/DSYNC]))

(def ^:private ^"[Ljava.nio.file.StandardOpenOption;"
  open-lock-create-write-options
  (into-array StandardOpenOption
              [StandardOpenOption/CREATE
               StandardOpenOption/WRITE]))

(def ^:private sync-mode-values #{:fsync :fdatasync :extra :none})

(defn ^:redef phase!
  "Fault seam for record I/O. Existing buffers/channels are passed through so
  the disabled observer creates no per-write event payload."
  [_event _context]
  nil)

(def ^:private ^ThreadLocal tl-record-header-buffer
  (ThreadLocal/withInitial
   (reify java.util.function.Supplier
     (get [_]
       (codec/big-endian-buffer!
        (ByteBuffer/allocate codec/record-header-size))))))

(def ^:private ^ThreadLocal tl-record-write-buffers
  (ThreadLocal/withInitial
   (reify java.util.function.Supplier
     (get [_]
       (make-array ByteBuffer 2)))))

(def ^:private ^:const record-buffer-initial-cap 8192)
(def ^:private ^:const record-buffer-max-cap 65536)

(def ^:private ^ThreadLocal tl-record-buffer
  (ThreadLocal/withInitial
    (reify java.util.function.Supplier
      (get [_] (ByteBuffer/allocateDirect record-buffer-initial-cap)))))

(defn- record-buffer
  ^ByteBuffer [^long size]
  (let [^ByteBuffer buffer (.get tl-record-buffer)]
    (if (<= size (.capacity buffer))
      buffer
      (let [capacity (loop [capacity (.capacity buffer)]
                       (if (< capacity size) (recur (* 2 capacity)) capacity))
            buffer   (ByteBuffer/allocateDirect capacity)]
        (.set tl-record-buffer buffer)
        buffer))))

(def ^:private scan-segment-concurrent-shrink-retries 4)

(defn segment-file-name [segment-id] (format "segment-%016d.wal" segment-id))

(defn segment-path
  [dir segment-id]
  (str dir u/+separator+ (segment-file-name segment-id)))

(defn prepared-segment-file-name
  [segment-id]
  (str (segment-file-name segment-id) ".tmp"))

(defn prepared-segment-path
  [dir segment-id]
  (str dir u/+separator+ (prepared-segment-file-name segment-id)))

(defn open-lock-channel
  "Open or create a lock file for writing. The caller closes the channel."
  ^FileChannel [^String path]
  (FileChannel/open
   (.toPath (io/file path))
   open-lock-create-write-options))

(defn release-file-lock!
  [{:keys [lock channel]}]
  (when lock
    (try
      (.release ^FileLock lock)
      (catch Exception _)))
  (when channel
    (try
      (.close ^FileChannel channel)
      (catch Exception _))))

(defn try-acquire-file-lock!
  [^String path]
  (let [^FileChannel ch (open-lock-channel path)]
    (try
      (if-let [lock (try
                      (.tryLock ch)
                      (catch OverlappingFileLockException _
                        nil))]
        {:channel ch
         :lock lock
         :path path}
        (do
          (.close ch)
          nil))
      (catch Exception e
        (try
          (.close ch)
          (catch Exception _))
        (throw e)))))

(defn with-file-lock
  [^String path f]
  (loop []
    (if-let [lock-state (try-acquire-file-lock! path)]
      (try
        (f)
        (finally
          (release-file-lock! lock-state)))
      (do
        (Thread/sleep 2)
        (recur)))))

(defn parse-segment-id
  [file-name]
  (when-let [[_ sid] (re-matches segment-pattern file-name)]
    (Long/parseLong sid)))

(defn parse-prepared-segment-id
  [file-name]
  (when-let [[_ sid] (re-matches prepared-segment-pattern file-name)]
    (Long/parseLong sid)))

(defn segment-files
  [dir]
  (->> (or (u/list-files dir) [])
       (keep (fn [^File f]
               (when-let [sid (parse-segment-id (.getName f))]
                 {:id sid :file f})))
       (sort-by :id)
       vec))

(defn prepared-segment-files
  [dir]
  (->> (or (u/list-files dir) [])
       (keep (fn [^File f]
               (when-let [sid (parse-prepared-segment-id (.getName f))]
                 {:id sid :file f})))
       (sort-by :id)
       vec))

(defn write-fully!
  [^FileChannel ch ^ByteBuffer bf]
  (while (.hasRemaining bf)
    (let [n (.write ch bf)]
      (when-not (pos? n)
        (raise "Unable to progress while writing txn-log data"
               {:remaining (.remaining bf)}))
      (when (.hasRemaining bf)
        (phase! :record-bytes-partly-written bf)))))

(defn- buffers-remaining?
  [^"[Ljava.nio.ByteBuffer;" bufs]
  (let [n (alength bufs)]
    (loop [i (int 0)]
      (cond
        (>= i n) false
        (.hasRemaining ^ByteBuffer (aget bufs i)) true
        :else (recur (unchecked-inc-int i))))))

(defn- total-buffers-remaining
  ^long [^"[Ljava.nio.ByteBuffer;" bufs]
  (reduce (fn [^long acc ^ByteBuffer bf]
            (+ acc (long (.remaining bf))))
          0
          bufs))

(defn- write-fully-buffers!
  [^FileChannel ch ^"[Ljava.nio.ByteBuffer;" bufs]
  (while (buffers-remaining? bufs)
    (let [n (.write ch bufs)]
      (when-not (pos? n)
        (raise "Unable to progress while writing txn-log data"
               {:remaining (total-buffers-remaining bufs)}))
      (when (buffers-remaining? bufs)
        (phase! :record-bytes-partly-written bufs)))))

(defn- write-fully-record!
  [^FileChannel ch ^ByteBuffer header-bf body]
  (let [^"[Ljava.nio.ByteBuffer;" bufs (.get tl-record-write-buffers)]
    (aset bufs 0 header-bf)
    (aset bufs 1 (if (instance? ByteBuffer body)
                   body
                   (ByteBuffer/wrap ^bytes body)))
    (try
      (write-fully-buffers! ch bufs)
      (finally
        (aset bufs 0 nil)
        (aset bufs 1 nil)))))

(defn force-channel!
  "Force channel to disk according to sync mode:
  - `:fsync` -> fsync (data + metadata)
  - `:fdatasync` -> fdatasync-like (macOS uses fsync path; others use
    force(false))
  - `:extra` -> extra durable full sync (e.g. F_FULLFSYNC on macOS)
  - `:none` -> no force"
  ([^FileChannel ch] (force-channel! ch :fdatasync))
  ([^FileChannel ch sync-mode]
   (when-not (sync-mode-values sync-mode)
     (raise "Unsupported txn-log sync mode"
            {:sync-mode sync-mode :allowed sync-mode-values}))
   (case sync-mode
     :none      nil
     :fdatasync (PosixFsync/fdatasync ch)
     :fsync     (PosixFsync/fsync ch)
     :extra     (PosixFsync/fullsync ch))
   sync-mode))

(def force-parent-directory! u/force-parent-directory!)

(defn read-fully-at!
  ^ByteBuffer [^FileChannel ch ^long pos ^ByteBuffer bf]
  (loop [p pos]
    (if (.hasRemaining bf)
      (let [n (.read ch bf p)]
        (when (neg? n)
          (raise "Unexpected EOF reading txn-log segment"
                 {:type :txlog/unexpected-eof
                  :position p
                  :remaining (.remaining bf)}))
        (when (zero? n)
          (raise "Unable to progress while reading txn-log segment"
                 {:type :txlog/read-stalled
                  :position p
                  :remaining (.remaining bf)}))
        (recur (+ p n)))
      bf)))

(defn- txlog-unexpected-eof?
  [^Throwable e]
  (loop [t e]
    (cond
      (nil? t) false
      (= :txlog/unexpected-eof (:type (ex-data t))) true
      :else (recur (.getCause t)))))

(defn read-fully-at
  [^FileChannel ch ^long pos ^long len]
  (let [out (byte-array (int len))
        bf  (ByteBuffer/wrap out)]
    (read-fully-at! ch pos bf)
    out))

(defn- buffer-all-zero?
  [^ByteBuffer bf]
  (let [start (.position bf)
        end   (.limit bf)]
    (loop [i start]
      (if (< i end)
        (if (zero? (int (.get bf i)))
          (recur (unchecked-inc-int i))
          false)
        true))))

(defn- tail-all-zero?
  ([^FileChannel ch ^long offset ^long size]
   (let [^ByteBuffer read-bf (bf/get-array-buffer 8192)]
     (try
       (tail-all-zero? ch offset size read-bf)
       (finally
         (bf/return-array-buffer read-bf)))))
  ([^FileChannel ch ^long offset ^long size ^ByteBuffer read-bf]
   (loop [pos offset]
     (if (>= pos size)
       true
       (let [len (int (min 8192 (- size pos)))]
         (.clear read-bf)
         (.limit read-bf len)
         (read-fully-at! ch pos read-bf)
         (.flip read-bf)
         (if (buffer-all-zero? read-bf)
           (recur (+ pos len))
           false))))))

(defn- partial-tail
  ([records ^long offset ^long size]
   (partial-tail records offset size false))
  ([records ^long offset ^long size preallocated-tail?]
   (cond-> {:records       records
            :valid-end     offset
            :size          size
            :partial-tail? true}
     preallocated-tail? (assoc :preallocated-tail? true))))

(defn- checksum-mismatch-tail?
  [^FileChannel ch ^long next-offset ^long size ^ByteBuffer read-bf]
  (tail-all-zero? ch next-offset size read-bf))

(defn- scan-segment-once
  [^String path
   ^FileChannel ch
   size
   start-offset
   allow-preallocated-tail?
   collect-records?
   on-record
   max-record-bytes]
  (let [size                (long size)
        start-offset        (long (min size (max 0 (long start-offset))))
        ^ByteBuffer read-bf (codec/big-endian-buffer!
                              (bf/get-array-buffer 8192))]
    (try
      (loop [offset  start-offset
             records (when collect-records? [])]
        (let [remaining (- size offset)]
          (cond
            (zero? remaining)
            {:records       records
             :valid-end     offset
             :size          size
             :partial-tail? false}

            (< remaining codec/record-header-size)
            (if (and allow-preallocated-tail?
                     (tail-all-zero? ch offset size read-bf))
              (partial-tail records offset size true)
              (partial-tail records offset size))

            :else
            (let [_         (doto read-bf
                              (.clear)
                              (.limit codec/record-header-size))
                  _         (read-fully-at! ch offset read-bf)
                  _         (.flip read-bf)
                  header-map
                  (try
                    (codec/decode-header-buffer read-bf offset)
                    (catch Exception e
                      (if (and allow-preallocated-tail?
                               (tail-all-zero? ch offset size read-bf))
                        :txlog/preallocated-tail
                        (throw (ex-info "Txn-log segment corruption"
                                        {:type   :txlog/corrupt
                                         :path   path
                                         :offset offset}
                                        e)))))
                  body-len  (when (map? header-map)
                              (:body-len header-map))
                  total-len (when body-len
                              (+ ^long codec/record-header-size
                                 ^long body-len))]
              (cond
                (identical? header-map :txlog/preallocated-tail)
                (partial-tail records offset size true)

                (and max-record-bytes
                     (> (long body-len) (long max-record-bytes)))
                (throw (ex-info "WAL record exceeds the recovery workspace"
                                {:type :txlog/recovery-record-too-large
                                 :path path :offset offset :body-len body-len
                                 :max-record-bytes max-record-bytes}))

                (> ^long total-len ^long remaining)
                (partial-tail records offset size)

                :else
                (let [{:keys [major flags body-len checksum]}
                      header-map
                      body        (read-fully-at
                                   ch
                                   (+ offset codec/record-header-size)
                                   body-len)
                      next-offset (long (+ offset (long total-len)))
                      actual-checksum
                      (long (codec/record-checksum-for-major
                             major flags body-len body))]
                  (if-not (= checksum actual-checksum)
                    (if (and allow-preallocated-tail?
                             (checksum-mismatch-tail? ch
                                                       next-offset
                                                       size
                                                       read-bf))
                      (assoc (partial-tail records offset size)
                             :checksum-mismatch-tail? true)
                      (throw (ex-info "Txn-log segment corruption"
                                      {:type            :txlog/corrupt
                                       :path            path
                                       :offset          offset
                                       :expected        checksum
                                       :actual-checksum actual-checksum}
                                      (ex-info
                                       "Txn-log record checksum mismatch"
                                       {:offset          offset
                                        :expected        checksum
                                        :actual-checksum actual-checksum}))))
                    (let [record  {:major major
                                   :flags flags
                                   :compressed?
                                   (pos?
                                     (long
                                       (bit-and
                                         (long flags)
                                         codec/compressed-flag)))

                                   :body-len body-len
                                   :checksum checksum
                                   :body body}
                          record* (assoc record
                                         :offset offset
                                         :next-offset next-offset)
                          result  (when on-record (on-record record*))
                          records (if collect-records?
                                    (conj records record*)
                                    records)]
                      (if (reduced? result)
                        {:records records
                         :valid-end next-offset
                         :size size
                         :partial-tail? false
                         :stopped? true}
                        (recur next-offset records))))))))))
      (finally
        (bf/return-array-buffer read-bf)))))

(defn scan-segment
  "Scan a txn-log segment. An :on-record callback may return a reduced value
  to stop after that record; :stopped? distinguishes this from reaching EOF."
  ([^String path] (scan-segment path {}))
  ([^String path {:keys [allow-preallocated-tail? collect-records?
                         max-offset start-offset on-record max-record-bytes]
                  :or   {allow-preallocated-tail? false
                         collect-records?         true
                         start-offset             0}}]
   (let [f (io/file path)]
     (loop [attempt 0]
       (let [{:keys [value error retry?]}
             (with-open [^FileChannel ch (FileChannel/open
                                          (.toPath f)
                                          open-segment-read-options)]
               (let [file-size (.size ch)
                     size      (if (some? max-offset)
                                 (long (min ^long file-size
                                            (long (max 0
                                                       (long max-offset)))))
                                 (long file-size))]
                 (try
                   {:value (scan-segment-once
                            path ch size start-offset allow-preallocated-tail?
                            collect-records? on-record max-record-bytes)}
                   (catch Exception e
                     (let [current-size (long (.length f))
                           size-limit   (long size)]
                       (if (and (neg?
                                  (Long/compare
                                    (long attempt)
                                    (long
                                      scan-segment-concurrent-shrink-retries)))
                                (txlog-unexpected-eof? e)
                                (neg? (Long/compare current-size
                                                    size-limit)))
                         {:retry? true}
                         {:error e}))))))]
         (cond
           retry? (recur (unchecked-inc (long attempt)))
           error (throw error)
           :else value))))))

(defn truncate-partial-tail!
  ([^String path] (truncate-partial-tail! path {}))
  ([^String path scan-opts]
   (let [{:keys [valid-end size partial-tail?] :as scan}
         (scan-segment path scan-opts)]
     (if partial-tail?
       (with-open [^FileChannel ch (FileChannel/open
                                    (.toPath (io/file path))
                                    (into-array StandardOpenOption
                                                [StandardOpenOption/WRITE]))]
         (.truncate ch (long valid-end))
         (assoc scan
                :size valid-end
                :valid-end valid-end
                :partial-tail? false
                :preallocated-tail? false
                :truncated? true
                :old-size size
                :new-size valid-end
                :dropped-bytes (long (- (long size)
                                        (long valid-end)))))
       (assoc scan
              :truncated? false
              :old-size size
              :new-size valid-end
              :dropped-bytes 0)))))

(defn segment-end-offset
  [scan]
  (long
   (if (:truncated? scan)
     (or (:new-size scan) 0)
     (or (:valid-end scan) 0))))

(defn open-segment-channel
  ([^String path]
   (open-segment-channel path false))
  ([^String path sync-on-write?]
   (let [f        (io/file path)
         created? (not (.exists f))
         ch       (FileChannel/open
                   (.toPath f)
                   (if sync-on-write?
                     open-segment-create-read-write-dsync-options
                     open-segment-create-read-write-options))]
     (try
       (when created?
         (force-parent-directory! path))
       ch
       (catch Exception e
         (try
           (.close ^FileChannel ch)
           (catch Exception _))
         (throw e))))))

(defn append-record-at!
  ([^FileChannel ch ^long offset body]
   (append-record-at! ch offset body {}))
  ([^FileChannel ch ^long offset body
    {:keys [compressed?] :or {compressed? false}}]
   (let [body-len        (codec/checked-record-body-len body)
         checksum        (codec/current-record-checksum
                          body-len (boolean compressed?) body)
         total-size      (+ codec/record-header-size (long body-len))
         ^ByteBuffer hdr (codec/write-record-header!
                          (.get tl-record-header-buffer)
                          body-len
                          (boolean compressed?)
                          checksum)]
     (.position ch offset)
     (if (pos? (long body-len))
       (write-fully-record! ch hdr body)
       (write-fully! ch hdr))
     (phase! :record-bytes-completely-written ch)
     {:offset offset :size total-size :checksum checksum})))

(defn append-record!
  ([^FileChannel ch body]
   (append-record! ch body {}))
  ([^FileChannel ch body opts]
   (let [offset (.size ch)]
     (append-record-at! ch offset body opts))))

(defn- write-buffer-at!
  [^FileChannel ch ^long offset ^ByteBuffer buffer]
  (loop [position offset]
    (when (.hasRemaining buffer)
      (let [n (.write ch buffer position)]
        (when-not (pos? n)
          (raise "Unable to progress while writing txn-log data"
                 {:offset position :remaining (.remaining buffer)}))
        (when (.hasRemaining buffer)
          (phase! :record-bytes-partly-written buffer))
        (recur (+ position n)))))
  (phase! :record-bytes-completely-written ch))

(defn write-record-at!
  "Write a record using the WAL's tracked offset. The caller serializes appends
  and tracks the end offset independently of the channel position. Records up
  to 64 KiB use a reusable direct buffer and positioned writes, avoiding a seek
  and gathering-I/O heap-buffer adapters. Larger records use the gathered path
  so a large transaction does not grow the retained direct buffer. A ByteBuffer
  body is consumed from its position to its limit before returning."
  ([^FileChannel ch ^long offset body]
   (write-record-at! ch offset body {}))
  ([^FileChannel ch ^long offset body
    {:keys [compressed?] :or {compressed? false} :as opts}]
   (let [body-len   (codec/checked-record-body-len body)
         total-size (+ codec/record-header-size (long body-len))]
     (if (<= total-size record-buffer-max-cap)
       (let [checksum (codec/current-record-checksum body-len
                                                     (boolean compressed?) body)
             ^ByteBuffer buffer
             (codec/write-record-header!
               (record-buffer total-size) body-len
               (boolean compressed?) checksum)]
         (.limit buffer (int total-size))
         (.position buffer codec/record-header-size)
         (if (instance? ByteBuffer body)
           (.put buffer ^ByteBuffer body)
           (.put buffer ^bytes body))
         (.flip buffer)
         (write-buffer-at! ch offset buffer)
         {:offset offset :size total-size :checksum checksum})
       (append-record-at! ch offset body opts)))))

(defn write-prepared-record-at!
  "Frame a validated commit-row group directly from its owned row regions.
  Small records assemble once in the bounded direct buffer. Large records
  gather a stamped header and slices of the original payloads without joining
  them. The caller serializes append ownership; inputs remain unchanged."
  ([ch offset group lsn tx-time]
   (write-prepared-record-at! ch offset group lsn tx-time nil 0))
  ([^FileChannel ch offset group lsn tx-time ^WalPosition position segment]
   (let [offset     (long offset)
         body-size  (long (:body-size group))
         total-size (+ codec/record-header-size body-size)]
     (if (<= total-size record-buffer-max-cap)
       (let [^ByteBuffer buffer (record-buffer total-size)]
         (.clear buffer)
         (.position buffer codec/record-header-size)
         (codec/write-commit-row-group! buffer group)
         (.limit buffer (int total-size))
         (.position buffer codec/record-header-size)
         (codec/patch-commit-row-payload-buffer-header! buffer lsn tx-time)
         (let [checksum (codec/current-record-checksum body-size false buffer)]
           ;; Header writing resets the limit; the already assembled body stays
           ;; in place and becomes visible again when the record limit is set.
           (codec/write-record-header! buffer body-size false checksum)
           (.limit buffer (int total-size))
           (when position (.publish position (long segment) offset total-size
                                    checksum))
           (write-buffer-at! ch offset buffer)
           {:offset offset :size total-size :checksum checksum}))
       (let [bodies                     (:bodies group)
             header-size                (int (:header-size group))
             ^ByteBuffer payload-header (ByteBuffer/allocate header-size)
             ^"[Ljava.nio.ByteBuffer;" buffers
             (make-array ByteBuffer (+ 2 (count bodies)))]
         (codec/write-commit-row-group-header! payload-header group)
         (.flip payload-header)
         (codec/patch-commit-row-payload-buffer-header! payload-header lsn
                                                        tx-time)
         (aset buffers 1 payload-header)
         (dotimes [idx (count bodies)]
           (let [^bytes body (nth bodies idx)]
             (aset buffers (+ idx 2)
                   (ByteBuffer/wrap body header-size
                                    (- (alength body) header-size)))))
         (let [checksum (codec/current-record-parts-checksum
                          body-size (next (seq buffers)))]
           (aset buffers 0 (codec/write-record-header!
                            (.get tl-record-header-buffer) body-size false
                             checksum))
           (when position (.publish position (long segment) offset total-size
                                    checksum))
           (.position ch offset)
           (write-fully-buffers! ch buffers)
           (phase! :record-bytes-completely-written ch)
           {:offset offset :size total-size :checksum checksum}))))))

(defn- write-records-gathered-at!
  [^FileChannel ch ^long offset bodies]
  (let [^"[Ljava.nio.ByteBuffer;" buffers (make-array ByteBuffer
                                                      (* 2 (count bodies)))
        results
        (loop [remaining (seq bodies)
               position  offset
               i         0
               out       []]
          (if-let [body (first remaining)]
            (let [body-len (codec/checked-record-body-len body)
                  checksum (codec/current-record-checksum body-len false body)
                  size     (+ codec/record-header-size (long body-len))
                  ^ByteBuffer header
                  (codec/write-record-header!
        (ByteBuffer/allocate codec/record-header-size)
        body-len false checksum)]
              (aset buffers i header)
              (aset buffers (inc i) (if (instance? ByteBuffer body)
                                     body
                                     (ByteBuffer/wrap ^bytes body)))
              (recur (next remaining) (+ position size) (+ i 2)
                     (conj out {:offset position :size size
                                :checksum checksum})))
            out))]
    (when (seq results)
      (.position ch offset)
      (write-fully-buffers! ch buffers)
      (phase! :record-bytes-completely-written ch))
    results))

(defn write-records-at!
  "Write independently framed records at the tracked offset. Batches up to
  64 KiB share the single-record path's reusable direct buffer and positioned
  write; larger batches use gathering I/O without growing retained buffers.
  The caller serializes appends. ByteBuffer bodies are consumed; short writes
  are retried in both paths. Each record retains its own checksum and offset."
  [^FileChannel ch ^long offset bodies]
  (let [size (reduce (fn [^long n body]
                       (+ n codec/record-header-size
                          (long (codec/checked-record-body-len body))))
                     0 bodies)]
    (if (> (long size) record-buffer-max-cap)
      (write-records-gathered-at! ch offset bodies)
      (let [^ByteBuffer buffer (record-buffer size)
            _                  (.clear buffer)
            results
            (mapv (fn [body]
                    (let [body-len (codec/checked-record-body-len body)
                          checksum (codec/current-record-checksum
                                     body-len false body)
                          position (+ offset (.position buffer))
                          ^ByteBuffer header
                          (codec/write-record-header!
                           (.get tl-record-header-buffer)
                           body-len false checksum)]
                      (.put buffer header)
                      (if (instance? ByteBuffer body)
                        (.put buffer ^ByteBuffer body)
                        (.put buffer ^bytes body))
                      {:offset position :size (+ codec/record-header-size
                                                 (long body-len))
                       :checksum checksum})) bodies)]
        (.flip buffer)
        (loop [position offset]
          (when (.hasRemaining buffer)
            (let [n (.write ch buffer position)]
              (when-not (pos? n)
                (raise "Unable to progress while writing txn-log data"
                       {:offset position :remaining (.remaining buffer)}))
              (when (.hasRemaining buffer)
                (phase! :record-bytes-partly-written buffer))
              (recur (+ position n)))))
        (phase! :record-bytes-completely-written ch)
        results))))

(defn force-segment!
  [_state ^FileChannel ch sync-mode]
  (phase! :force-started ch)
  (force-channel! ch sync-mode)
  (phase! :force-completed ch))

(defn prepare-segment!
  "Create and preallocate a segment at `tmp-path`."
  [^String tmp-path ^long bytes]
  (let [f        (io/file tmp-path)
        created? (not (.exists f))
        p        (.toPath f)]
    (with-open [^FileChannel ch
                (FileChannel/open
                 p
                 (into-array StandardOpenOption
                             [StandardOpenOption/CREATE
                              StandardOpenOption/TRUNCATE_EXISTING
                              StandardOpenOption/READ
                              StandardOpenOption/WRITE]))]
      (when (pos? bytes)
        (.position ch (dec bytes))
        (.write ch (ByteBuffer/wrap (byte-array [(byte 0x00)]))))
      (.force ch true))
    (when created?
      (force-parent-directory! tmp-path))
    tmp-path))

(defn activate-prepared-segment!
  "Atomically (when possible) move `tmp-path` into final segment path."
  [^String tmp-path ^String final-path]
  (let [^Path src (.toPath (io/file tmp-path))
        ^Path dst (.toPath (io/file final-path))]
    (try
      (Files/move src dst
                  (into-array StandardCopyOption
                              [StandardCopyOption/REPLACE_EXISTING
                               StandardCopyOption/ATOMIC_MOVE]))
      (catch AtomicMoveNotSupportedException _
        (Files/move src dst
                    (into-array StandardCopyOption
                                [StandardCopyOption/REPLACE_EXISTING]))))
    (force-parent-directory! final-path)
    final-path))

(defn prepare-next-segment!
  [^String dir ^long segment-id ^long bytes]
  (prepare-segment! (prepared-segment-path dir segment-id) bytes))

(defn activate-next-segment!
  "Activate preallocated next segment if present, else create empty segment."
  [^String dir ^long segment-id]
  (let [tmp-path   (prepared-segment-path dir segment-id)
        final-path (segment-path dir segment-id)
        tmp-file   (io/file tmp-path)
        final-file (io/file final-path)]
    (cond
      (.exists final-file) final-path
      (.exists tmp-file)   (activate-prepared-segment! tmp-path final-path)
      :else
      (do
        (with-open [^FileChannel _ (open-segment-channel final-path)])
        final-path))))

(defn preallocation-enabled-state?
  [state]
  (and (:segment-prealloc? state)
       (contains? #{:native} (:segment-prealloc-mode state))
       (pos? (long (or (:segment-prealloc-bytes state) 0)))))

(defn inc-volatile-long!
  [v]
  (when (some? v)
    (vswap! v u/long-inc)
    #_(vreset! v (u/long-inc @v))))

(defn add-volatile-long!
  [v delta]
  (when (some? v)
    (vreset! v (+ ^long @v ^long (long (or delta 0))))))

(defn- prepared-file-attributes
  "Bind a completed preparation to its regular file. Without filesystem
  identity support, activation keeps the ordinary validating scan."
  ^BasicFileAttributes [^String path]
  (try
    (let [^"[Ljava.nio.file.LinkOption;" options
          (into-array LinkOption [LinkOption/NOFOLLOW_LINKS])
          ^BasicFileAttributes attrs
          (Files/readAttributes (.toPath (io/file path)) BasicFileAttributes
                                options)]
      (when (and (.isRegularFile attrs)
                 (some? (.fileKey attrs))) attrs))
    (catch IOException _ nil)
    (catch SecurityException _ nil)
    (catch UnsupportedOperationException _ nil)))

(defn take-prepared-segment-proof!
  "Consume one live owner's preparation proof before attempting activation.
  Failed activations and retries conservatively revert to scanning."
  [state segment-id]
  (when-let [prepared (:prepared-next-segment state)]
    (let [proof @prepared]
      (vreset! prepared nil)
      (when (= segment-id (:segment-id proof)) (:attributes proof)))))

(defn ensure-next-segment-prepared!
  [state]
  (when (preallocation-enabled-state? state)
    (let [next-id    (inc ^long @(:segment-id state))
          dir        (:dir state)
          tmp-file   (io/file (prepared-segment-path dir next-id))
          final-file (io/file (segment-path dir next-id))]
      (cond
        (.exists final-file) false
        (.exists tmp-file)   true
        :else
        (try
          (when-let [prepared (:prepared-next-segment state)]
            (vreset! prepared nil))
          (let [path (prepare-next-segment! dir next-id
                                           (long (:segment-prealloc-bytes
                                                   state)))]
            ;; This is a one-file ownership proof, not recovered metadata.
            ;; Existing temporary files never acquire it merely by inspection.
            (when-let [prepared (:prepared-next-segment state)]
              (when-let [attributes (prepared-file-attributes path)]
                (vreset! prepared {:segment-id next-id
                                   :attributes attributes}))))
          (inc-volatile-long! (:segment-prealloc-success-count state))
          true
          (catch Exception _
            (inc-volatile-long! (:segment-prealloc-failure-count state))
            false))))))

(defn activated-segment-offset
  "Skip the zero-tail scan only for an unchanged file prepared by this owner.
  Recovery, existing segments and stale/changed files retain full validation."
  ([path preserve-preallocated-tail?]
   (activated-segment-offset path preserve-preallocated-tail? nil))
  ([^String path preserve-preallocated-tail? ^BasicFileAttributes prepared]
   (if (and preserve-preallocated-tail?
            prepared
            (when-let [current (prepared-file-attributes path)]
              (and (= (.fileKey prepared) (.fileKey current))
                   (= (.size prepared) (.size current))
                   (= (.lastModifiedTime prepared) (.lastModifiedTime current))
                   (= (.creationTime prepared) (.creationTime current)))))
     0
     (let [scan (scan-segment path {:allow-preallocated-tail? true
                                  :collect-records?         false})]
       (cond
         (and preserve-preallocated-tail?
              (:preallocated-tail? scan))
         (:valid-end scan)

         (:partial-tail? scan)
         (segment-end-offset
          (truncate-partial-tail! path {:allow-preallocated-tail? true}))

         :else
         (:valid-end scan))))))

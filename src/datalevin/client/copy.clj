;;
;; Copyright (c) Huahai Yang. All rights reserved.
;; The use and distribution terms for this software are covered by the
;; Eclipse Public License 2.0 (https://opensource.org/license/epl-2-0)
;; which can be found in the file LICENSE at the root of this distribution.
;; By using this software in any fashion, you are agreeing to be bound by
;; the terms of this license.
;; You must not remove this notice, or any other, from this software.
;;
(ns ^:no-doc datalevin.client.copy
  "Assemble copy-out responses and stream database copies to disk."
  (:require
   [clojure.string :as str]
   [datalevin.constants :as c]
   [datalevin.client.request :as cr]
   [datalevin.client.response :as response]
   [datalevin.native-value :as nv]
   [datalevin.util :as u :refer [raise]])
  (:import
   [java.io File IOException Closeable]
   [java.nio ByteBuffer]
   [java.nio.channels FileChannel SeekableByteChannel]
   [java.nio.file Files LinkOption OpenOption Path Paths StandardOpenOption]
   [java.security MessageDigest]
   [java.util Base64]
   [java.util.concurrent.atomic AtomicBoolean]))

(def ^:dynamic *receiver*
  "Caller-owned file sink, local to one synchronous copy request. Never sent on
  wire."
  nil)

(defmacro with-local-io
  "Identify failures from local file operations; keep network reads outside this
  scope. Preserve original causes and any existing error code."
  [& body]
  `(try
     ~@body
     (catch Exception failure#
       (if (some #(instance? IOException %)
                 (take-while some? (iterate ex-cause failure#)))
         (throw (ex-info (ex-message failure#)
                         (merge {:error :copy/local-io} (ex-data failure#)
                                {:copy/local-io? true})
                         failure#))
         (throw failure#)))))

(defn path ^Path [file]
  (cond
    (instance? Path file) file
    (instance? File file) (.toPath ^File file)
    :else (Paths/get ^String file (make-array String 0))))

(defn file-sink
  "Open an owned, seekable sink. The destination is an incomplete file."
  ^SeekableByteChannel [^Path file]
  (Files/newByteChannel file (into-array
                               OpenOption
                               [StandardOpenOption/CREATE
                                StandardOpenOption/WRITE
                                LinkOption/NOFOLLOW_LINKS])))

(defrecord Receiver [^SeekableByteChannel sink ^MessageDigest digest
                     ^AtomicBoolean closed state require-binary?])

(defn receiver
  [file {:keys [sink-factory require-binary?] :or {sink-factory file-sink}}]
  (let [digest (MessageDigest/getInstance "SHA-256")
        sink   (with-local-io (sink-factory (path file)))]
    (when-not (instance? SeekableByteChannel sink)
      (when (instance? Closeable sink) (.close ^Closeable sink))
      (throw (ex-info "Copy sink must be a SeekableByteChannel"
                      {:error :copy/invalid-sink})))
    (->Receiver sink digest (AtomicBoolean.)
                (volatile! {:phase   :new :bytes 0 :chunks 0 :tail ""
                            :padded? false})
                (boolean require-binary?))))

(defn close!
  [^Receiver receiver]
  (when (.compareAndSet ^AtomicBoolean (:closed receiver) false true)
    (let [^SeekableByteChannel sink (:sink receiver)]
      (try (with-local-io (.close sink))
           (catch Throwable t
             ;; A failing close that leaves the resource open can be retried by
             ;; the enclosing owner without replacing the original failure.
             (.set ^AtomicBoolean (:closed receiver) (not (.isOpen sink)))
             (throw t))))))

(defn reset-before-request!
  "A pre-header retry starts at byte zero. A header forbids replay, including
  when a custom transport tries to resend after the receiver has failed."
  [^Receiver receiver]
  (when-not (#{:new :waiting-header} (:phase @(:state receiver)))
    (throw (ex-info "A copy cannot be replayed after its response header"
                    {:error :copy/retry-after-header})))
  (cr/check! :copy-sink-reset)
  (let [^SeekableByteChannel sink (:sink receiver)]
    (with-local-io
      (.truncate sink 0)
      (.position sink 0))
    (.reset ^MessageDigest (:digest receiver))
    (vreset! (:state receiver) {:phase :waiting-header :bytes   0 :chunks 0
                                :tail  ""              :padded? false})))

(defn completed? [^Receiver receiver] (= :complete (:phase @(:state receiver))))

(defn- fail! [code message data]
  (throw (ex-info message (assoc data :error code))))

(defn storage-version
  "Return the producing server's storage version from a copy response.
  VERSION-producing callers require valid metadata before publishing files."
  [response]
  (let [version (get-in response [:copy-meta :storage-version])]
    (when (nil? version)
      (fail! :copy/missing-storage-version
             "Copy server did not report a storage version" {}))
    (when-not (and (string? version)
                   (re-matches c/version-regex version)
                   (every? some? (map parse-long (str/split version #"\."))))
      (fail! :copy/invalid-storage-version
             "Copy server reported an invalid storage version"
             {:storage-version version}))
    version))

(defn- write-bytes!
  [^Receiver receiver ^bytes bytes]
  (let [buffer                    (ByteBuffer/wrap bytes)
        ^SeekableByteChannel sink (:sink receiver)
        ^MessageDigest digest     (:digest receiver)]
    (loop []
      (when (.hasRemaining buffer)
        (cr/check! :copy-sink-write)
        (let [offset  (.position buffer)
              written (int (with-local-io (.write sink buffer)))]
          (when-not (and (pos? written)
                         (= written (- (.position buffer) offset)))
            (fail! :copy/sink-stalled "Copy sink made no progress"
                   {:written written}))
          (.update digest bytes offset written)
          (vswap! (:state receiver) update
                  :bytes #(Math/addExact (long %) (long written)))
          (recur))))))

(defn- decode-base64!
  [^Receiver receiver ^String text]
  (when (seq text)
    (let [decoded (try (.decode (Base64/getDecoder) text)
                       (catch IllegalArgumentException e
                         (throw (ex-info "Invalid legacy base64 copy data"
                                         {:error :copy/invalid-base64} e))))]
      (write-bytes! receiver decoded))))

(defn- legacy-chunk!
  [^Receiver receiver chunk]
  (when-not (string? chunk)
    (fail! :copy/invalid-chunk "Expected a base64 string in legacy copy" {}))
  (let [{:keys [tail padded?]} @(:state receiver)]
    (when (and padded?
               (seq chunk))
      (fail! :copy/invalid-base64 "Data follows base64 padding" {}))
    (let [combined (str tail chunk)
          length   (* 4 (quot (count combined) 4))
          prefix   (subs combined 0 length)
          tail     (subs combined length)
          padded?  (or padded? (str/includes? prefix "="))]
      (when (and padded?
                 (seq tail))
        (fail! :copy/invalid-base64 "Data follows base64 padding" {}))
      (decode-base64! receiver prefix)
      (vswap! (:state receiver) assoc :tail tail :padded? padded?))))

(defn- valid-count? [n]
  (and (integer? n)
       (<= 0 n Long/MAX_VALUE)))

(defn- finish!
  [^Receiver receiver header done binary?]
  (cr/check! :copy-finish)
  (when-not binary?
    (decode-base64! receiver (:tail @(:state receiver)))
    (vswap! (:state receiver) assoc :tail ""))
  (let [{written :bytes chunks :chunks}
        @(:state receiver)

        checksum       (u/hexify (.digest ^MessageDigest (:digest receiver)))
        expected       (:checksum done)
        expected-bytes (:bytes done)
        algorithm      (or (:checksum-algo done) (:checksum-algo header))]
    (when (and algorithm
               (not= :sha-256 algorithm))
      (fail! :copy/unsupported-checksum "Unsupported copy checksum algorithm"
             {:checksum-algo algorithm}))
    (when (and binary?
               (not (and (= :sha-256 algorithm)
                         (valid-count? expected-bytes)
                         (string? expected)
                         (re-matches #"(?i)[0-9a-f]{64}" expected))))
      (fail! :copy/missing-integrity
             "Binary copy requires SHA-256 and byte-count metadata" {}))
    (when (and (some? expected-bytes)
               (or (not (valid-count? expected-bytes))
                   (not= expected-bytes written)))
      (fail! :copy/size-mismatch "Copy size mismatch"
             {:expected-bytes expected-bytes :actual-bytes written}))
    (when (and expected
               (or (not (string? expected))
                   (not (.equalsIgnoreCase ^String checksum expected))))
      (fail! :copy/checksum-mismatch "Copy checksum mismatch"
             {:expected-checksum expected :actual-checksum checksum}))
    (when (and binary?
               (contains? done :chunks)
               (or (not (valid-count? (:chunks done)))
                   (not= chunks (:chunks done))))
      (fail! :copy/chunk-count-mismatch "Copy chunk count mismatch"
             {:expected-chunks (:chunks done) :actual-chunks chunks}))
    (when (and (some? (:copy-format done))
               (not= (:copy-format done) (:copy-format header)))
      (fail! :copy/format-mismatch "Copy format changed during reception" {}))
    ;; Validate before forcing/closing the destination. A sink failure remains
    ;; inside the borrowed connection's transfer scope and cannot trigger
    ;; replay.
    (when (instance? FileChannel (:sink receiver))
      (with-local-io (.force ^FileChannel (:sink receiver) true)))
    (close! receiver)
    (cr/check! :copy-close)
    (vswap! (:state receiver) assoc :phase :complete)
    (merge (dissoc header :type :copy-result-type :result)
           (dissoc done :type :result)
           {:type          :command-complete :result   nil
            :bytes         written           :chunks   chunks
            :checksum-algo :sha-256          :checksum checksum
            :verified?     (boolean (and expected
                                         (some? expected-bytes)))})))

(defn receive!
  "Write one decoded frame at a time. No chunk collection is retained. Legacy
  base64 keeps at most three undecoded characters between frames."
  [^Receiver receiver receive-message header]
  (when-not (= :waiting-header (:phase @(:state receiver)))
    (fail! :copy/invalid-state "Copy sink was not prepared for reception" {}))
  (vswap! (:state receiver) assoc :phase :receiving)
  (try
    (cr/check! :copy-header)
    (let [binary? (= :binary-chunks (:copy-format header))]
      (when (and (:copy-format header)
                 (not binary?))
        (fail! :copy/unsupported-format "Unsupported copy format"
               {:copy-format (:copy-format header)}))
      (when (and (:require-binary? receiver)
                 (or (not binary?) (not= :sha-256 (:checksum-algo header))))
        (fail! :copy/unsupported-format
               "Copy requires binary chunks with SHA-256"
               {}))
      (when (and (:checksum-algo header)
                 (not= :sha-256 (:checksum-algo header)))
        (fail! :copy/unsupported-checksum "Unsupported copy checksum algorithm"
               {:checksum-algo (:checksum-algo header)}))
      (loop []
        (cr/check! :copy-receive)
        (let [message (receive-message)]
          (if (map? message)
            (if (= :copy-done (:type message))
              (finish! receiver header message binary?)
              (fail! :copy/server-error "Server error during copy"
                     {:response message}))
            (do
              (when-not (sequential? message)
                (fail! :copy/invalid-chunk "Expected a batch of copy chunks"
                       {}))
              (doseq [chunk message]
                (if binary?
                  (do
                    (when-not (bytes? chunk)
                      (fail! :copy/invalid-chunk "Expected a binary copy chunk"
                             {}))
                    (write-bytes! receiver chunk))
                  (legacy-chunk! receiver chunk))
                (vswap! (:state receiver) update :chunks inc))
              (recur))))))
    (catch Throwable failure
      (cr/cleanup-after-failure! failure #(close! receiver))
      (throw failure))))

(defn receive-result!
  "Assemble a copy-out result or stream payloads to the bound file receiver."
  [req copy-out-response receive-message close-connection!]
  (if (and *receiver*
           (= :copy (:type req)))
    (try
      (receive! *receiver* receive-message copy-out-response)
      (catch Throwable failure
        (cr/cleanup-after-failure! failure close-connection!)
        (throw failure)))
    (try
      (let [data (transient [])]
        (loop []
          (let [msg (receive-message)]
            (if (map? msg)
              (let [{:keys [type]} msg]
                (case type
                  ;; A read can lose HA admission between result batches.
                  ;; Discard the partial result and use normal request routing.
                  :error-response msg
                  :copy-done
                  (merge
                    {:type   :command-complete
                     :result (let [items (persistent! data)]
                               (case (:copy-result-type copy-out-response)
                                 :map (into {} items)
                                 :set (set items)
                                 items))}
                    (when (map? copy-out-response)
                      (dissoc copy-out-response :type :copy-result-type))
                    (dissoc msg :type))
                  (raise "Server error while copying out data" {:msg msg})))
              (do (doseq [d msg] (conj! data d))
                  (recur))))))
      (catch Exception e
        (close-connection!)
        (when (nv/decoding-error? e) (throw e))
        (raise "Unable to receive copy:" e {:req req})))))

(defn receive-file-response!
  "Own the destination sink for one copy request and validate completion."
  [req file version-file opts send!]
  (cr/check! :copy-open-sink)
  (let [receiver (receiver
                   file (cond-> opts
                          (:standalone? req) (assoc :require-binary? true)))]
    (try
      (let [response (binding [*receiver* receiver]
                       (send! req))]
        (when (= :error-response (:type response))
          (response/raise-request-error
            req (:message response) (:err-data response) nil))
        (when-not (and (= :command-complete (:type response))
                       (completed? receiver))
          (throw (ex-info "Client did not complete file reception"
                          {:error :copy/incomplete})))
        (when version-file
          (cr/check! :copy-version)
          (let [version (storage-version response)]
            (with-local-io
              (if (:standalone? req)
                (Files/writeString
                  (path version-file) version
                  (into-array OpenOption
                              [StandardOpenOption/CREATE
                               StandardOpenOption/WRITE
                               StandardOpenOption/TRUNCATE_EXISTING
                               LinkOption/NOFOLLOW_LINKS]))
                (spit (.toFile (path version-file)) version)))))
        response)
      (catch Throwable failure
        (cr/cleanup-after-failure! failure #(close! receiver))
        (if (:standalone? req)
          (throw
            (ex-info (ex-message failure)
                     (assoc (ex-data failure)
                            :admin/maintenance-sent? (cr/exchanged?))
                     failure))
          (throw failure))))))

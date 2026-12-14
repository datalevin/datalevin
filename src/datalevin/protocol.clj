;;
;; Copyright (c) Huahai Yang. All rights reserved.
;; The use and distribution terms for this software are covered by the
;; Eclipse Public License 2.0 (https://opensource.org/license/epl-2-0)
;; which can be found in the file LICENSE at the root of this distribution.
;; By using this software in any fashion, you are agreeing to be bound by
;; the terms of this license.
;; You must not remove this notice, or any other, from this software.
;;
(ns ^:no-doc datalevin.protocol
  "Shared code of client/server"
  (:require
   [datalevin.bits :as b]
   [datalevin.buffer :as bf]
   [datalevin.constants :as c]
   [datalevin.client.request :as cr]
   [datalevin.datom :as d]
   [datalevin.native-value :as nv]
   [datalevin.protocol.context :as context]
   [datalevin.pull-wire]
   [datalevin.read-encode]
   [datalevin.util :refer [raise]]
   [datalevin.spill :as sp]
   [taoensso.nippy :as nippy]
   [taoensso.nippy.impl :as nippy-impl]
   [cognitect.transit :as transit])
  (:import
   [java.io ByteArrayInputStream ByteArrayOutputStream EOFException]
   [java.nio ByteBuffer BufferOverflowException]
   [java.util UUID]
   [java.nio.channels ClosedSelectorException SocketChannel Selector
    SelectionKey]
   [datalevin.io ByteBufferInputStream ByteBufferOutputStream WireCompression]
   [datalevin.spill SpillableVector]
   [datalevin.datom Datom]
   [com.github.luben.zstd Zstd]))

;; en/decode

(def transit-read-handlers
  {"datalevin/Datom"           (transit/read-handler d/datom-from-reader)
   "datalevin/SpillableVector" (transit/read-handler sp/new-spillable-vector)})

(def transit-write-handlers
  {Datom           (transit/write-handler
                     "datalevin/Datom"
                     (fn [^Datom d] [(.-e d) (.-a d) (.-v d) (.-tx d)]))
   SpillableVector (transit/write-handler
                     "datalevin/SpillableVector"
                     (fn [v] (into [] v)))})

(defn ^:no-doc message-size-limit
  "Local receive limit in payload bytes, excluding the five-byte frame header."
  ^long [opts]
  (long (get opts :max-message-size WireCompression/DEFAULT_MAX_MESSAGE_SIZE)))

(defmacro ^:private get-wire-option
  [opts key default]
  `(let [opts# ~opts
         key#  ~key]
     (if-some [value# (get opts# key#)]
       value#
       (when-not (contains? opts# key#) ~default))))

(defn ^:no-doc client-wire-opts
  "Validate and capture connection policy before opening any sockets."
  [opts]
  (let [compression (get opts :wire-compression :none)
        threshold
        (get-wire-option opts :wire-compression-threshold
                         c/*wire-compression-threshold*)
        level
        (get-wire-option opts :wire-compression-level
                         c/*wire-compression-level*)
        maximum
        (get opts :max-message-size WireCompression/DEFAULT_MAX_MESSAGE_SIZE)]
    (when-not (#{:none :zstd} compression)
      (raise "Expected :wire-compression to be :none or :zstd"
             {:value compression}))
    (when-not (and (integer? threshold)
                   (<= 0 threshold Integer/MAX_VALUE))
      (raise "Invalid wire compression threshold" {:value threshold}))
    (when-not (and (integer? level)
                   (<= (Zstd/minCompressionLevel)
                       level
                       (Zstd/maxCompressionLevel)))
      (raise "Invalid wire compression level" {:value level}))
    (when-not (and (integer? maximum)
                   (<= 1 maximum (- Integer/MAX_VALUE c/message-header-size)))
      (raise "Invalid maximum wire message size" {:value maximum}))
    {:compression           (when (= compression :zstd) :zstd)
     :compression-threshold (long threshold)
     :compression-level     (int level)
     :max-message-size      (long maximum)}))

(defn ^:no-doc local-wire-capabilities
  ([] (local-wire-capabilities (client-wire-opts nil)))
  ([opts]
   {:compression           (if (= (:compression opts) :zstd) [:zstd] [])
    :compression-settings? true
    :storage-read?         true
    :prepared-read?        true
    :prepared-update?      true
    :prepared-write?       true
    :prepared-query?       true
    :prepared-pull?        true
    :compression-threshold (:compression-threshold opts)
    :compression-level     (:compression-level opts)}))

(defn ^:no-doc default-wire-opts
  ([] (default-wire-opts nil))
  ([opts] (client-wire-opts (assoc opts :wire-compression :none))))

(defn- peer-supports-zstd?
  [peer-capabilities]
  (when (map? peer-capabilities)
    (contains? (set (:compression peer-capabilities)) :zstd)))

(defn ^:no-doc negotiate-wire-opts
  ([peer-capabilities]
   ;; Older peers advertised a threshold without negotiating it. Only the new
   ;; settings capability requests a symmetric, per-connection policy.
   (negotiate-wire-opts
     peer-capabilities
     (if (:compression-settings? peer-capabilities)
       (client-wire-opts
         {:wire-compression           :zstd
          :wire-compression-threshold (:compression-threshold peer-capabilities)
          :wire-compression-level     (:compression-level peer-capabilities)})
       ;; Accept a legacy peer's Zstd advertisement independently of the
       ;; default policy for newly created clients.
       (client-wire-opts {:wire-compression :zstd}))))
  ([peer-capabilities local-opts]
   ;; Validate the peer's advertisement even when local compression is off.
   (let [peer-zstd? (peer-supports-zstd? peer-capabilities)]
     (cond-> (assoc local-opts :compression
                    (when (and (= (:compression local-opts) :zstd)
                               peer-zstd?)
                      :zstd))
       (true? (:storage-read? peer-capabilities))
       (assoc :storage-read? true)
       (true? (:prepared-read? peer-capabilities))
       (assoc :prepared-read? true)
       (true? (:prepared-update? peer-capabilities))
       (assoc :prepared-update? true)
       (true? (:prepared-write? peer-capabilities))
       (assoc :prepared-write? true)
       (true? (:prepared-query? peer-capabilities))
       (assoc :prepared-query? true)
       (and (true? (:prepared-pull? peer-capabilities))
            (true? (:prepared-read? peer-capabilities))
            (true? (:storage-read? peer-capabilities)))
       (assoc :prepared-pull? true)))))

(defn- fmt-int ^long [fmt] (bit-and (long fmt) 0xFF))

(defn- fmt-code ^long [fmt] (bit-and (fmt-int fmt) c/message-format-mask))

(defn- zstd-compressed?
  [fmt]
  (pos? (bit-and (fmt-int fmt) c/message-flag-zstd)))

(defn read-transit-string
  "Read a transit+json encoded string into a Clojure value"
  [^String s]
  (try
    (transit/read
      (transit/reader
        (ByteArrayInputStream. (.getBytes s "utf-8")) :json
        {:handlers transit-read-handlers}))
    (catch Exception e
      (raise "Unable to read transit:" e {:string s}))))

(defn write-transit-string
  "Write a Clojure value as a transit+json encoded string"
  [v]
  (try
    (let [baos (ByteArrayOutputStream.)]
      (transit/write
        (transit/writer baos :json {:handlers transit-write-handlers}) v)
      (.toString baos "utf-8"))
    (catch Exception e
      (raise "Unable to write transit:" e {:value v}))))

(defn- thaw-nippy-bf
  [^ByteBuffer bf]
  (let [pos (.position bf)]
    (try
      ;; Use the same read cache as fast-thaw. The general with-cache eagerly
      ;; allocates writer maps that a decoder does not need (Nippy 3.9).
      (context/with-cache (nippy-impl/new-thaw-cache-state)
        (nippy/thaw-from-bb! bf))
      (catch Exception e
        ;; Native reader failures must not be mistaken for legacy headers.
        (when (nv/decoding-error e) (throw e))
        (.position bf pos)
        (nippy/thaw (b/get-bytes bf))))))

(defn read-nippy-bf
  "Read one Nippy value from the buffer, with legacy header fallback."
  [^ByteBuffer bf]
  (let [allowlist (b/serialization-allowlist)]
    (try
      (if (and nv/*wire-native-value*
               (identical? allowlist nippy/*thaw-serializable-allowlist*))
        (thaw-nippy-bf bf)
        (context/with-wire-bindings :thaw allowlist
          (thaw-nippy-bf bf)))
      (catch Exception e
        (throw (or (nv/decoding-error e) e))))))

(defn read-transit-bf
  "Read from a ByteBuffer containing transit+json encoded bytes,
  return a Clojure value. Consumes the entire buffer"
  [^ByteBuffer bf]
  (transit/read (transit/reader (ByteBufferInputStream. bf)
                                :json
                                {:handlers transit-read-handlers})))

(defn- freeze-nippy-bf
  [^ByteBuffer bf v]
  (try
    (context/with-cache (nippy-impl/new-cache-state)
      (nippy/freeze-to-bb! bf v))
    (catch EOFException e
      ;; Nippy 3.9 translates buffer overflow to EOFException without a cause.
      ;; Only translate that specific error; custom serializers can throw EOF.
      (if (some-> (.getMessage e)
                  (.startsWith "ByteBuffer overflow while freezing:"))
        (throw (doto (BufferOverflowException.) (.initCause e)))
        (throw e)))))

(defn write-nippy-bf
  "Write a Clojure value as nippy encoded bytes into a ByteBuffer"
  [^ByteBuffer bf v]
  (when (instance? java.lang.Class v)
    (raise "Unfreezable type: java.lang.Class" {}))
  (let [allowlist (b/serialization-allowlist)]
    (if (and nv/*wire-native-value*
             (identical? allowlist nippy/*freeze-serializable-allowlist*))
      (freeze-nippy-bf bf v)
      (context/with-wire-bindings :freeze allowlist
        (freeze-nippy-bf bf v)))))

(defn write-transit-bf
  "Write a Clojure value as transit+json encoded bytes into a ByteBuffer"
  [^ByteBuffer bf v]
  (try
    (transit/write (transit/writer (ByteBufferOutputStream. bf)
                                   :json
                                   {:handlers transit-write-handlers})
                   v)
    (catch RuntimeException e
      ;; Transit wraps stream failures; expose overflow to the frame grow loop.
      (if (instance? BufferOverflowException (.getCause e))
        (throw (.getCause e))
        (throw e)))))

(defn- write-value-bf
  [^ByteBuffer bf msg fmt]
  (case (short fmt)
    1 (write-transit-bf bf msg)
    2 (write-nippy-bf bf msg)
    (raise "Unknown wire message format"
           {:format fmt :format-code (fmt-code fmt)})))

(defn- compressible?
  [wire-opts ^long size]
  (and (= (:compression wire-opts) :zstd)
       (<= (long (get-wire-option wire-opts :compression-threshold
                                  c/*wire-compression-threshold*)) size)))

(defn- compress-payload
  ^ByteBuffer [^WireCompression codec ^ByteBuffer bf start size wire-opts]
  (.compress codec bf (int start) (int size)
             (int (get-wire-option wire-opts :compression-level
                                   c/*wire-compression-level*))))

(defn- write-overflow-message-bf
  "A compressed frame can fit even when its raw encoding overflows. Grow a
  reusable scratch buffer; never materialize the payload as a byte array."
  [^ByteBuffer bf msg fmt wire-opts]
  (context/with-compression [codec]
    (let [^ByteBuffer raw
          (loop [size (max 8192 (* 2 (long (.remaining bf))))]
            (when (> size Integer/MAX_VALUE)
              (throw (BufferOverflowException.)))
            (let [raw      (.encodingBuffer ^WireCompression codec (int size))
                  encoded? (try (write-value-bf raw msg fmt) true
                                (catch BufferOverflowException _ false))]
              (if encoded? (doto raw (.flip))
                  (recur (* 2 (long (.capacity raw)))))))
          size             (.remaining raw)
          packed           (when (compressible? wire-opts size)
                             (compress-payload codec raw 0 size wire-opts))
          ^ByteBuffer body (or packed raw)]
      (.put bf (unchecked-byte (if packed
                                 (bit-or (fmt-int fmt) c/message-flag-zstd)
                                 fmt)))
      (.putInt bf (int (+ c/message-header-size (.remaining body))))
      (.put bf body))))

(defn- compress-message-bf!
  [^ByteBuffer bf ^long start fmt wire-opts]
  (let [payload-start (+ start c/message-header-size)
        size          (- (.position bf) payload-start)]
    (when (compressible? wire-opts size)
      (context/with-compression [codec]
        (when-let [packed (compress-payload
                            codec bf payload-start size wire-opts)]
          (.put bf (int start)
                (unchecked-byte (bit-or (fmt-int fmt) c/message-flag-zstd)))
          (.position bf payload-start)
          (.put bf ^ByteBuffer packed))))))

(defn write-message-bf
  "Write a message to a ByteBuffer. First byte is format, then four bytes
  length of the whole message (include header), followed by message value"
  ([bf msg]
   (write-message-bf bf msg c/message-format-nippy nil))
  ([bf msg fmt]
   (write-message-bf bf msg fmt nil))
  ([^ByteBuffer bf msg fmt wire-opts]
   (let [start (.position bf)]
     (try
       (try
         (.put bf (unchecked-byte fmt))
         (.putInt bf 0)
         (write-value-bf bf msg fmt)
         (compress-message-bf! bf start fmt wire-opts)
         (.putInt bf (int (inc start)) (int (- (.position bf) start)))
         (catch BufferOverflowException e
           (.position bf start)
           (if (= (:compression wire-opts) :zstd)
             (write-overflow-message-bf bf msg fmt wire-opts)
             (throw e))))
       (catch Throwable t
         (.position bf start)
         (throw t))))))

(defn read-transit-bytes
  "Read transit+json encoded bytes into a Clojure value"
  [^bytes bs]
  (transit/read (transit/reader (ByteArrayInputStream. bs)
                                :json
                                {:handlers transit-read-handlers})))

(defn write-transit-bytes
  "Write a Clojure value as transit+json encoded bytes"
  [v]
  (let [baos (ByteArrayOutputStream.)]
    (transit/write (transit/writer baos :json
                                   {:handlers transit-write-handlers})
                   v)
    (.toByteArray baos)))

(defn- read-payload
  [fmt ^ByteBuffer payload]
  (case (short (fmt-code fmt))
    1 (read-transit-bf payload)
    2 (read-nippy-bf payload)
    (raise "Unknown wire message format"
           {:format fmt :format-code (fmt-code fmt)})))

(defn- check-message-size!
  [^long size wire-opts]
  (when (> size (message-size-limit wire-opts))
    (raise "Wire message exceeds receive size limit"
           {:error            :protocol/message-too-large :size size
            :max-message-size (message-size-limit wire-opts)})))

(defn- check-frame-size!
  [^long length wire-opts]
  (when (< length c/message-header-size)
    (raise "Message corruption: length is less than header size"
           {:length length}))
  (check-message-size! (- length c/message-header-size) wire-opts))

(defn- check-compression!
  [fmt wire-opts]
  (when (and (zstd-compressed? fmt)
             (not= (:compression wire-opts) :zstd))
    (raise "Received compressed wire message without negotiated support"
           {:compression-flag :zstd :wire-opts wire-opts})))

(defn read-value
  ([fmt bs] (read-value fmt bs nil))
  ([fmt bs wire-opts]
   (let [^ByteBuffer payload (if (instance? ByteBuffer bs)
                               bs
                               (ByteBuffer/wrap bs))]
     (check-message-size! (.remaining payload) wire-opts)
     (if (zstd-compressed? fmt)
       (do
         (check-compression! fmt wire-opts)
         ;; Keep the lease through thaw: a custom reader may recursively decode
         ;; another message, whose scratch buffer must not overwrite this one.
         (context/with-compression [codec]
           (read-payload
             fmt (.decompress ^WireCompression codec payload
                              (int (message-size-limit wire-opts))))))
       (read-payload fmt payload)))))

(deftype ^:no-doc RequestDecoder [native? bindings])

(defn ^:no-doc request-decoder
  "Create native-value detection state owned by one connection's read loop.
  It retains no request payloads and must not be used concurrently."
  []
  (let [native? (volatile! false)
        reader  (fn [_ _]
                  (vreset! native? true)
                  (UUID/randomUUID))]
    (RequestDecoder. native? (context/cached-bindings
                               {#'nv/*wire-reader*       reader
                                #'nv/*wire-native-value* true}))))

(defn read-request
  "Read request routing fields without running native deserializers. Requests
  containing native values retain their bytes until authorized dispatch."
  ([fmt bs wire-opts]
   (read-request fmt bs wire-opts (request-decoder)))
  ([fmt bs wire-opts ^RequestDecoder decoder]
   (let [native? (.-native? decoder)
         pos     (when (instance? ByteBuffer bs)
                   (.position ^ByteBuffer bs))]
     (vreset! native? false)
     (let [message
           (do
             (clojure.lang.Var/pushThreadBindings (.-bindings decoder))
             (try (read-value fmt bs wire-opts)
                  (finally (clojure.lang.Var/popThreadBindings))))]
       (when-not (map? message)
         (raise "Expected a request map" {}))
       ;; Only metadata supplied by this decoder can defer native decoding.
       (let [message (if (contains? (meta message) ::native-request)
                       (vary-meta message dissoc ::native-request)
                       message)]
         (if @native?
           ;; The connection will compact/reuse its buffer before dispatch.
           ;; Only deferred native requests need an owned copy of the frame.
           (let [payload
                 (if (instance? ByteBuffer bs)
                   (b/get-bytes (doto ^ByteBuffer bs (.position (int pos))))
                   bs)]
             (vary-meta message assoc ::native-request
                        [fmt payload wire-opts]))
           message))))))

(defn native-request?
  "True when read-request retained native values for authorized decoding."
  [message]
  (boolean (::native-request (meta message))))

(defn resolve-native-request
  "Rebuild native requests with the bound receiver before constructing keys,
  sets, or query inputs. Ordinary requests require no second decode."
  [message]
  (if-let [[fmt bs opts] (::native-request (meta message))]
    (with-meta (merge message (read-value fmt bs opts))
      (dissoc (meta message) ::native-request))
    message))

(defn send-ch
  "Send to socket channel, return the number of bytes sent. return -1 if
  something is wrong"
  [^SocketChannel ch ^ByteBuffer bf]
  (try
    (.write ch bf)
    (catch Exception _
      ;; (st/print-stack-trace e)
      -1)))

(defn- open-selector
  ^Selector [^SocketChannel ch ^long ops]
  (let [selector (Selector/open)]
    (try
      (.register ch selector (int ops))
      (cr/track-transport! selector)
      (catch Throwable t
        (try (.close selector)
             (catch Throwable close-error
               (when-not (identical? t close-error)
                 (.addSuppressed t close-error))))
        (throw t)))))

(defn send-all
  "Send all data in buffer to channel, will block if channel is busy.
  An optional timeout bounds the entire send, including slow progress. Close
  the channel on timeout or interruption: a partial frame cannot be reused."
  ([ch bf] (send-all ch bf nil))
  ([^SocketChannel ch ^ByteBuffer bf timeout-ms]
   (let [timed?     (some? timeout-ms)
         timeout-ms (if timed? (max 1 (long timeout-ms)) 0)
         deadline-ns
         (if timed?
           (let [local (+ (System/nanoTime) (* 1000000 timeout-ms))]
             (if (cr/current) (min local (cr/deadline)) local))
           0)
         blocking?  (.isBlocking ch)
         selector   (volatile! nil)]
     (try
       (when (and timed?
                  blocking?) (.configureBlocking ch false))
       (loop []
         (when (.hasRemaining bf)
           (cr/check! :send)
           (when (.isInterrupted (Thread/currentThread))
             (.close ch)
             (throw (InterruptedException.
                      "Interrupted while sending a socket message")))
           (when (and timed?
                      (>= (System/nanoTime) deadline-ns))
             (.close ch)
             (raise "Socket channel send timed out."
                    {:error      :socket/timeout
                     :phase      :send
                     :timeout-ms timeout-ms}))
           (let [n (long (send-ch ch bf))]
             (when-not (zero? n) (cr/sending!))
             (cond
               (== n -1)
               (do (.close ch)
                   (raise "Socket channel is closed." {}))

               (> n 0)
               (recur)

               (or timed? (not blocking?))
               (let [^Selector sel
                     (or @selector
                         (let [s (open-selector ch SelectionKey/OP_WRITE)]
                           (vreset! selector s)
                           s))]
                 ;; Always use a positive wait; select(0) waits indefinitely.
                 (if timed?
                   (.select sel (max 1
                                     (quot (- deadline-ns (System/nanoTime))
                                           1000000)))
                   (.select sel))
                 (.clear (.selectedKeys sel))
                 (recur))

               :else
               (do (Thread/yield) (recur))))))
       (catch ClosedSelectorException e
         (cr/check! :send)
         (throw e))
       (finally
         (when-let [^Selector sel @selector]
           (try (.close sel)
                (finally (cr/untrack-transport! sel))))
         (when (and timed?
                    blocking?
                    (.isOpen ch))
           (.configureBlocking ch true)))))))

(defn- minimal-error-response
  "Keep the original message and error tags if exception data cannot be
  encoded. Nippy reports the offending Java Class in :type."
  [{:keys [message err-data]}]
  (let [{:keys [error type]} err-data]
    {:type     :error-response
     :message  message
     :err-data (cond-> {}
                 (keyword? error) (assoc :error error)
                 (keyword? type) (assoc :type type)
                 (class? type) (assoc :type (.getName ^Class type)))}))

(defn write-message-owned
  "Write using an exclusively owned buffer. The caller supplies
  synchronization."
  ([ch bf msg wire-opts] (write-message-owned ch bf msg wire-opts nil))
  ([ch bf msg wire-opts timeout-ms]
   (write-message-owned ch bf msg wire-opts timeout-ms nil))
  ([^SocketChannel ch ^ByteBuffer bf msg wire-opts timeout-ms before-send!]
   (.clear bf)
   ;; Only retry encoding. Admission and socket writes must run at most once.
   (try
     (write-message-bf bf msg c/message-format-nippy wire-opts)
     (catch BufferOverflowException e (throw e))
     (catch Exception e
       (if (= :error-response (:type msg))
         (write-message-bf bf (minimal-error-response msg)
                           c/message-format-nippy wire-opts)
         (throw e))))
   (when before-send! (before-send!))
   ;; Encoding and custom codecs are synchronous. Their elapsed time consumes
   ;; the budget, and an overrun must never be followed by a socket write.
   (cr/check! :send)
   (.flip bf)
   (send-all ch bf timeout-ms)))

(defn write-message-blocking
  "Write a message in blocking mode"
  ([^SocketChannel ch ^ByteBuffer bf msg]
   (write-message-blocking ch bf msg nil))
  ([^SocketChannel ch ^ByteBuffer bf msg wire-opts]
   (locking bf
     (write-message-owned ch bf msg wire-opts))))

(defn write-message-growing!
  "Send with an exclusively owned buffer holder. Grow before sending and
  release oversized scratch even when serialization or transport fails."
  ([ch buffer-v msg wire-opts]
   (write-message-growing! ch buffer-v msg wire-opts nil))
  ([ch buffer-v msg wire-opts timeout-ms]
   (write-message-growing! ch buffer-v msg wire-opts timeout-ms nil))
  ([ch buffer-v msg wire-opts timeout-ms before-send!]
   (try
     (loop []
       (let [^ByteBuffer buffer @buffer-v]
         (when-not (try
                     (write-message-owned ch buffer msg wire-opts timeout-ms before-send!)
                     true
                     (catch BufferOverflowException e
                       (when (= Integer/MAX_VALUE (.capacity buffer))
                         (throw e))
                       false))
           (.clear buffer)
           (vreset! buffer-v
                    (bf/resize-buffer!
                      buffer
                      (bf/grown-capacity
                        (.capacity buffer) (inc (.capacity buffer)))))
           (recur))))
     (finally
       (let [^ByteBuffer buffer @buffer-v]
         (.clear buffer)
         (vreset! buffer-v (bf/trim-buffer! buffer c/+buffer-size+)))))))

(defn grow-read-buffer
  "Validate a frame header before growing its owned write-mode buffer."
  (^ByteBuffer [buffer] (grow-read-buffer buffer nil))
  (^ByteBuffer [^ByteBuffer buffer wire-opts]
   (if (>= (.position buffer) c/message-header-size)
     (let [length (.getInt buffer 1)]
       (check-frame-size! length wire-opts)
       (check-compression! (.get buffer 0) wire-opts)
       (if (> length (.capacity buffer))
         (bf/resize-buffer!
           buffer (min (+ (message-size-limit wire-opts) c/message-header-size)
                       (bf/grown-capacity (.capacity buffer) length))
           (+ (message-size-limit wire-opts) c/message-header-size))
         buffer))
     buffer)))

(defn receive-one-message!
  "Consume a frame using a connection-owned buffer volatile. Return the message
  or nil for an incomplete frame, and publish any buffer growth to buffer-v."
  [buffer-v wire-opts]
  (let [^ByteBuffer read-bf (grow-read-buffer @buffer-v wire-opts)
        _                   (vreset! buffer-v read-bf)
        pos                 (.position read-bf)]
    (when (>= pos c/message-header-size)
      (.flip read-bf)
      (let [available (.limit read-bf)
            fmt       (.get read-bf)
            length    ^int (.getInt read-bf)]
        (if (< available length)
          (do (doto read-bf
                (.limit (.capacity read-bf))
                (.position pos))
              nil)
          (try
            ;; The decoder cannot read into a following frame.
            (.limit read-bf length)
            (read-value fmt read-bf wire-opts)
            (finally
              (.limit read-bf available)
              (.position read-bf length)
              (if (= available length)
                (.clear read-bf)
                (.compact read-bf)))))))))

(defn receive-one-message
  "Consume a frame and return [message buffer], with nil for an incomplete
  frame.
  Connections use receive-one-message! to reuse the buffer holder."
  ([read-bf] (receive-one-message read-bf nil))
  ([read-bf wire-opts]
   (let [buffer-v (volatile! read-bf)
         message  (receive-one-message! buffer-v wire-opts)]
     [message @buffer-v])))

(defn read-ch
  "Read from the socket channel, return the number of bytes read. Return -1
  if something is wrong"
  [^SocketChannel ch ^ByteBuffer bf]
  (try
    (.read ch bf)
    (catch Exception _
      ;; (st/print-stack-trace e)
      -1)))

(defn- await-read-ready!
  [^SocketChannel ch selector-v ^long deadline-ns ^long timeout-ms]
  (let [^Selector sel
        (or @selector-v
            (locking selector-v
              (or @selector-v
                  (let [s (open-selector ch SelectionKey/OP_READ)]
                    (vreset! selector-v s)
                    s))))]
    (loop []
      (cr/check! :receive)
      (when (.isInterrupted (Thread/currentThread))
        (throw (InterruptedException.
                 "Interrupted while receiving a socket message")))
      (let [remaining-ns (- deadline-ns (System/nanoTime))]
        (when-not (pos? remaining-ns)
          (raise "Socket channel receive timed out."
                 {:error      :socket/timeout
                  :timeout-ms timeout-ms}))
        (if (pos? (.select sel (max 1
                                    (quot (+ remaining-ns 999999) 1000000))))
          (.clear (.selectedKeys sel))
          (recur))))))

(defn receive-ch!
  "Receive one message from channel and put it in buffer, will block
  until one full message is received. When buffer is too small for a
  message, a new buffer is published to buffer-v. Return the message. The
  selector
  volatile belongs to the caller, which must keep the channel nonblocking and
  close the selector under the volatile's lock when closing the connection."
  [^SocketChannel ch buffer-v wire-opts timeout-ms read-selector]
  (let [timed?      (some? timeout-ms)
        timeout-ms  (if timed? (long (max 1 (long timeout-ms))) 0)
        deadline-ns (if timed?
                      (long (+ (System/nanoTime) (* 1000000 timeout-ms)))
                      0)
        blocking?   (and timed?
                         (.isBlocking ch))
        selector-v  (or read-selector (volatile! nil))]
    (when (and read-selector
               (.isBlocking ch))
      (raise "A reusable receive selector requires a nonblocking channel" {}))
    (try
      (when blocking? (.configureBlocking ch false))
      (loop []
        (cr/check! :receive)
        (when (and timed?
                   (>= (System/nanoTime) deadline-ns))
          (raise
            "Socket channel receive timed out."
            {:error :socket/timeout :phase :receive :timeout-ms timeout-ms}))
        (if-let [msg (receive-one-message! buffer-v wire-opts)]
          msg
          (let [^int readn (read-ch ch @buffer-v)]
            (cond
              (> readn 0)  (recur)
              (= readn 0)  (do
                             (when timed?
                               (await-read-ready! ch selector-v
                                                  deadline-ns timeout-ms))
                             (recur))
              (= readn -1) (do (.close ch)
                               (cr/check! :receive)
                               (raise "Socket channel is closed." {}))))))
      (catch ClosedSelectorException e
        (cr/check! :receive)
        (throw e))
      (finally
        (vreset! buffer-v (bf/trim-buffer! @buffer-v c/+buffer-size+))
        (when-not read-selector
          (when-let [^Selector sel @selector-v]
            (try (.close sel)
                 (finally (cr/untrack-transport! sel)))))
        (when (and blocking?
                   (.isOpen ch))
          (.configureBlocking ch true))))))

(defn receive-ch
  "Receive a message and return [message buffer]. For repeated reads, use a
  connection-owned buffer holder with receive-ch! instead."
  ([ch bf] (receive-ch ch bf nil))
  ([ch bf wire-opts] (receive-ch ch bf wire-opts nil))
  ([ch bf wire-opts timeout-ms] (receive-ch ch bf wire-opts timeout-ms nil))
  ([ch bf wire-opts timeout-ms read-selector]
   (let [buffer-v (volatile! bf)
         message  (receive-ch! ch buffer-v wire-opts timeout-ms read-selector)]
     [message @buffer-v])))

(defn extract-message
  "Extract a complete frame. The optional msg-reader decodes (fmt, buffer)
  while the buffer is limited to the payload. It must not retain buffer views.
  Compact before calling msg-handler with (fmt, decoded message), so handlers
  can reuse the read buffer for bulk transfers. Without a reader, deliver an
  owned byte array. Return true when a complete frame was extracted."
  ([read-bf msg-handler]
   (extract-message read-bf (fn [_ buffer] (b/get-bytes buffer)) msg-handler))
  ([read-bf msg-reader msg-handler]
   (extract-message read-bf msg-reader msg-handler nil))
  ([^ByteBuffer read-bf msg-reader msg-handler wire-opts]
   (let [pos (.position read-bf)]
     (when (>= pos c/message-header-size)
       (.flip read-bf)
       (let [available (.limit read-bf)
             fmt       (.get read-bf)
             length    (.getInt read-bf)]
         (check-frame-size! length wire-opts)
         ;; The legacy extractor also serves raw readers without wire policy.
         (when wire-opts (check-compression! fmt wire-opts))
         (if (< available length)
           (do
             (doto read-bf
               (.limit (.capacity read-bf))
               (.position pos))
             false)
           (let [message (try
                           (.limit read-bf length)
                           (msg-reader fmt read-bf)
                           (finally
                             (.limit read-bf available)
                             (.position read-bf length)
                             (.compact read-bf)))]
             (msg-handler fmt message)
             true)))))))

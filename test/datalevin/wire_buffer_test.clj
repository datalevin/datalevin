(ns datalevin.wire-buffer-test
  (:require
   [clojure.test :refer [deftest is testing]]
   [datalevin.bits :as b]
   [datalevin.buffer :as bf]
   [datalevin.constants :as c]
   [datalevin.protocol :as p]
   [datalevin.protocol.context :as context]
   [datalevin.test-adapter.protocol :as tp]
   [taoensso.nippy :as nippy])
  (:import
   [datalevin.io WireCompression]
   [java.io EOFException]
   [java.nio ByteBuffer BufferOverflowException]
   [java.util Arrays]
   [java.nio.channels SocketChannel]
   [java.nio.channels.spi SelectorProvider]))

(defn- buffer ^ByteBuffer [direct? size]
  (if direct? (ByteBuffer/allocateDirect size) (ByteBuffer/allocate size)))

(defn- raw-frame! [^ByteBuffer bf ^bytes payload]
  (.put bf (unchecked-byte c/message-format-nippy))
  (.putInt bf (+ c/message-header-size (alength payload)))
  (.put bf payload))

(deftest nippy-buffer-wire-compatibility
  ;; Routed through the selected-backend shim: frame bytes, lengths,
  ;; cache independence and metadata survival are properties of the
  ;; wire format, asserted identically on both backends. (The
  ;; direct-vs-heap buffer dimension of the original test is a JVM
  ;; ByteBuffer concern with no counterpart in the peer.)
  (let [cached (apply str (repeat 100 "cached"))
        values [{:type :pull :args ["db" [:name :age] [:id 42]]}
                {:type :command-complete :result {:name "東京 👋" :age 42}}
                (with-meta [{:same :same} {:same :same} #{:same :other}]
                  {:same :same :metadata true})
                [(nippy/cache cached) (nippy/cache cached)]]]
    ;; Byte-for-byte wire compatibility for ordinary values.
    (doseq [value (butlast values)]
      (let [bytes    (nippy/fast-freeze value)
            expected (nippy/fast-thaw bytes)
            r1       (tp/write-message value c/message-format-nippy nil)
            r2       (tp/write-message value c/message-format-nippy nil)]
        ;; Lengths exclude any preceding bytes; payload is exactly
        ;; the canonical nippy encoding (byte-for-byte wire compat).
        (is (= c/message-format-nippy (:format r1)))
        (is (= (+ c/message-header-size (alength ^bytes bytes)) (:length r1)))
        (is (= (seq bytes) (seq ^bytes (:payload r1))))
        ;; Successive frames have independent caches.
        (is (= (seq ^bytes (:payload r1)) (seq ^bytes (:payload r2))))
        (is (= expected (b/deserialize (:payload r1))))
        (is (= (meta expected)
               (meta (tp/read-value (:format r1) (:payload r1) nil))))))
    ;; Cache-identity value: object identity cannot cross the
    ;; value-copying adapter transport, so byte equality with the
    ;; JVM cache-ref encoding does not apply; semantic round-trip
    ;; through the shim must hold instead.
    (let [value    (last values)
          expected (nippy/fast-thaw (nippy/fast-freeze value))
          r1       (tp/write-message value c/message-format-nippy nil)]
      (is (= expected
             (tp/read-value (:format r1) (:payload r1) nil))))))

(deftest nippy-buffer-reads-legacy-frames
  ;; Raw-assembled frames (fast-freeze payload, as production wire
  ;; frames use; the legacy cache-session freeze format is not
  ;; decoded by the Rust codec) followed by a modern frame decode
  ;; sequentially through the shim on both backends.
  (doseq [value [{:data [1 2 "three"]}
                 {:data (apply str (repeat 12000 "legacy"))}]]
    (let [bf (buffer false 100000)]
      (raw-frame! bf (nippy/fast-freeze value))
      (p/write-message-bf bf {:next true})
      (.flip bf)
      (is (= [value {:next true}]
             (tp/receive-messages (b/get-bytes bf)))))))

(deftest nippy-buffer-fragmentation-and-growth
  ;; Fragment tolerance through the shim: incomplete prefixes are
  ;; retained unconsumed; complete frames decode in order and the
  ;; trailing buffer drains to empty. (Buffer-growth capacity is a
  ;; JVM ByteBuffer internal with no shim counterpart.)
  (let [first-message {:data (apply str (repeat 200 "界"))}
        next-message  {:next [:ready :ready]}
        r1            (tp/write-message first-message
                                        c/message-format-nippy nil)
        r2            (tp/write-message next-message
                                        c/message-format-nippy nil)
        frame1len     (int (:length r1))
        bytes         (byte-array (+ frame1len (int (:length r2))))]
    (aset bytes 0 (byte (:format r1)))
    (.putInt (ByteBuffer/wrap bytes) 1 frame1len)
    (System/arraycopy (:payload r1) 0 bytes c/message-header-size
                      (alength ^bytes (:payload r1)))
    (aset bytes frame1len (byte (:format r2)))
    (.putInt (ByteBuffer/wrap bytes) (inc frame1len) (int (:length r2)))
    (System/arraycopy (:payload r2) 0 bytes (+ frame1len c/message-header-size)
                      (alength ^bytes (:payload r2)))
    (doseq [split [0 1 4 5 6 15]]
      (let [prefix (Arrays/copyOf bytes (int split))
            t1     (tp/try-receive prefix)]
        (is (nil? (:message t1)))
        (is (= (seq prefix) (seq ^bytes (:buffer t1))))
        (let [t2 (tp/try-receive (Arrays/copyOf bytes 16))]
          (is (nil? (:message t2)))
          (is (= 16 (alength ^bytes (:buffer t2))))
          (let [t3 (tp/try-receive (Arrays/copyOf bytes frame1len))]
            (is (= first-message (:message t3)))
            (is (zero? (alength ^bytes (:buffer t3))))
            (let [t4 (tp/try-receive bytes)]
              (is (= first-message (:message t4)))
              (is (= [next-message]
                     (tp/receive-messages ^bytes (:buffer t4)))))))))))

(deftest nippy-buffer-frame-boundaries-and-handler-ownership
  (doseq [direct? [false true]]
    (let [bf            (buffer direct? 4096)
          first-message {:first "boundary"}
          next-message  {:next true}]
      (p/write-message-bf bf first-message)
      (p/write-message-bf bf next-message)
      (is (true?
            (p/extract-message
              bf p/read-value
              (fn [_ message]
                (is (= first-message message))
                (is (= (.capacity bf) (.limit bf)))
                ;; The handler may immediately consume buffered copy-in frames.
                (is (= next-message (first (p/receive-one-message bf))))))))
      (is (zero? (.position bf)))
      (doseq [extract? [false true]]
        (let [payload (nippy/fast-freeze first-message)]
          (raw-frame! bf (byte-array (butlast payload)))
          (p/write-message-bf bf next-message)
          ;; A truncated value cannot borrow bytes from the next frame.
          (is (thrown? Exception
                       (if extract?
                         (p/extract-message bf p/read-value (fn [& _]))
                         (p/receive-one-message bf))))
          (is (= next-message (first (p/receive-one-message bf))))))
      (doseq [length [-1 0 4]]
        (.put bf (unchecked-byte c/message-format-nippy))
        (.putInt bf length)
        (is (thrown? Exception (p/receive-one-message bf)))
        (.clear bf)))))

(deftype BrokenWireValue [])

(nippy/extend-freeze BrokenWireValue ::broken-wire-value
  [_value _out] (throw (EOFException. "custom serializer failure")))

(deftest nippy-buffer-overflow-retry-and-compression
  (doseq [direct? [false true]]
    (let [value {:data (apply str (repeat 1000 "overflow")) :same :same}
          bytes (nippy/fast-freeze value)]
      (doseq [capacity [4 8 100 (alength bytes)]]
        (let [bf (doto (buffer direct? capacity) (.putInt 1234))]
          (is (thrown? BufferOverflowException (p/write-message-bf bf value)))
          (is (= 4 (.position bf)))
          (is (= 1234 (.getInt bf 0)))))
      (let [bf (buffer direct? 65536)]
        (p/write-message-bf bf value)
        (is (= value (first (p/receive-one-message bf))))
        (is (thrown-with-msg? EOFException #"custom serializer failure"
                             (p/write-message-bf bf (BrokenWireValue.))))
        (is (zero? (.position bf)))
        (is (thrown? Exception (p/write-message-bf bf String))))
      (testing "compressed frame fits even when the raw value does not"
        (let [bf   (buffer direct? 256)
              opts {:compression :zstd :compression-threshold 0}]
          (p/write-message-bf bf value c/message-format-nippy opts)
          (is (pos? (bit-and (.get bf 0) c/message-flag-zstd)))
          (is (= value (first (p/receive-one-message bf opts)))))))))

(deftest compression-options-fall-back-only-when-absent
  (let [value    (.repeat "wire" 512)
        fmt      c/message-format-nippy
        opts     {:compression :zstd}
        explicit (assoc opts :compression-threshold 0 :compression-level 1)]
    (doseq [capacity [128 4096]]
      (let [bf       (buffer true capacity)
            expected (buffer true capacity)]
        (binding [c/*wire-compression-threshold* 0
                  c/*wire-compression-level*     1]
          (p/write-message-bf bf value fmt opts))
        (binding [c/*wire-compression-threshold* Integer/MAX_VALUE
                  c/*wire-compression-level*     3]
          (p/write-message-bf expected value fmt explicit))
        (is (pos? (bit-and (.get bf 0) c/message-flag-zstd)))
        (is (= (.flip expected) (.flip bf)))
        (doseq [key [:compression-threshold :compression-level]]
          (.clear bf)
          (is (thrown? Exception
                       (p/write-message-bf bf value fmt
                                           (assoc explicit key nil))))
          (is (zero? (.position bf))))))))

(deftest compressed-frames-check-the-threshold-once
  (let [value   (.repeat "wire" 512)
        options {:compression :zstd :compression-threshold 0
                 :compression-level 1}]
    (doseq [capacity [128 4096]]
      (let [reads (volatile! 0)
            opts  (reify clojure.lang.ILookup
                    (valAt [this k]
                      (.valAt ^clojure.lang.ILookup this k nil))
                    (valAt [_ k default]
                      (when (= k :compression-threshold) (vswap! reads inc))
                      (get options k default)))
            bf    (buffer true capacity)]
        (p/write-message-bf bf value c/message-format-nippy opts)
        (is (pos? (bit-and (.get bf 0) c/message-flag-zstd)))
        (is (= 1 @reads))))))

(deftest owned-buffer-retention-and-capacity-bounds
  (is (= Integer/MAX_VALUE (bf/grown-capacity 1500000000 1500000001)))
  (is (thrown? clojure.lang.ExceptionInfo
               (bf/grown-capacity 16 (inc (long Integer/MAX_VALUE)))))
  (let [buffer  (doto (bf/allocate-buffer (* 2 bf/max-retained-buffer-capacity))
                  (.putInt 42))
        trimmed (bf/trim-buffer! buffer c/+buffer-size+)]
    (try
      (is (= c/+buffer-size+ (.capacity trimmed)))
      (is (= 4 (.position trimmed)))
      (is (= 42 (.getInt trimmed 0)))
      (finally (bf/release-buffer! trimmed))))
  (let [buffer (doto (bf/allocate-buffer (* 2 bf/max-retained-buffer-capacity))
                 (.position (inc bf/max-retained-buffer-capacity)))]
    (try
      (is (identical? buffer (bf/trim-buffer! buffer c/+buffer-size+)))
      (finally (bf/release-buffer! buffer)))))

(defn- sink-channel ^SocketChannel [sent]
  (proxy [SocketChannel] [(SelectorProvider/provider)]
    (write [^ByteBuffer src]
      (let [n (.remaining src)]
        (swap! sent + n)
        (.position src (.limit src))
        n))
    (implConfigureBlocking [_])
    (implCloseSelectableChannel [])))

(deftest unencodable-error-data-still-produces-one-reply
  (doseq [opts [nil {:compression :zstd :compression-threshold 0}]]
    (let [bf      (ByteBuffer/allocate 4096)
          sent    (atom 0)
          failure (try
                    (p/write-message-bf bf {:type :command-complete
                                            :result (fn [] nil)})
                    nil
                    (catch Exception e e))
          reply   {:type :error-response
                   :message (ex-message failure)
                   :err-data (ex-data failure)}]
      (is (class? (:type (ex-data failure))))
      (with-open [ch (sink-channel sent)]
        (p/write-message-owned ch bf reply opts)
        (is (= @sent (.position bf)))
        (is (= (assoc reply :err-data
                      {:type (.getName ^Class (:type (ex-data failure)))})
               (first (p/receive-one-message bf opts))))
        (let [normal {:type :error-response :message "busy"
                      :err-data {:error :server/busy :retryable? true}}]
          (p/write-message-owned ch bf normal opts)
          (is (= normal (first (p/receive-one-message bf opts)))))))))

(deftest oversized-wire-writes-release-on-success-and-serialization-error
  (let [value    (apply str (repeat (* 2 bf/max-retained-buffer-capacity) "x"))
        buffer-v (volatile! (bf/allocate-buffer c/+buffer-size+))
        sent     (atom 0)]
    (with-open [ch (sink-channel sent)]
      (try
        (p/write-message-growing! ch buffer-v {:value value} nil)
        (is (> @sent bf/max-retained-buffer-capacity))
        (is (= c/+buffer-size+ (.capacity ^ByteBuffer @buffer-v)))
        (reset! sent 0)
        (is (thrown-with-msg? EOFException #"custom serializer failure"
                             (p/write-message-growing!
                               ch buffer-v [value (BrokenWireValue.)] nil)))
        (is (zero? @sent))
        (is (= c/+buffer-size+ (.capacity ^ByteBuffer @buffer-v)))
        (p/write-message-growing! ch buffer-v {:small true} nil)
        (is (pos? @sent))
        (finally (bf/release-buffer! @buffer-v))))))

(deftest oversized-receive-preserves-following-frames
  (let [value {:value (apply str (repeat (* 2 bf/max-retained-buffer-capacity)
                                         "x"))}
        ;; Prebuffer two large frames and a small one: trimming must preserve
        ;; the second large frame, then compact the small one into idle scratch.
        buffer-v
        (volatile!
          (doto (bf/allocate-buffer
                  (* 5 bf/max-retained-buffer-capacity))
            (p/write-message-bf value)
            (p/write-message-bf value)
            (p/write-message-bf {:small true})))]
    (with-open [ch (sink-channel (atom 0))]
      (try
        (is (= value (p/receive-ch! ch buffer-v nil nil nil)))
        (is (> (.capacity ^ByteBuffer @buffer-v)
               bf/max-retained-buffer-capacity))
        (is (= value (p/receive-ch! ch buffer-v nil nil nil)))
        (is (= c/+buffer-size+ (.capacity ^ByteBuffer @buffer-v)))
        (is (= {:small true} (p/receive-ch! ch buffer-v nil nil nil)))
        (is (zero? (.position ^ByteBuffer @buffer-v)))
        (finally (bf/release-buffer! @buffer-v))))))

(deftest oversized-compression-leases-leave-the-connection-cache
  (with-open [^java.io.Closeable codec (context/create)]
    (let [^WireCompression state (context/acquire-compression! codec)]
      (.encodingBuffer state (* 2 bf/max-retained-buffer-capacity))
      (context/release-compression! codec state)
      (let [^WireCompression next-state (context/acquire-compression! codec)]
        ;; The shared cache may hand back the same codec. Each lease is still
        ;; exclusive; nested work must obtain a distinct compression context.
        (let [nested (context/acquire-compression! codec)]
          (is (not (identical? next-state nested)))
          (context/release-compression! codec nested))
        (.encodingBuffer next-state 8)
        (context/release-compression! codec next-state)
        (context/release-compression! codec (context/acquire-compression!
                                              codec))))))

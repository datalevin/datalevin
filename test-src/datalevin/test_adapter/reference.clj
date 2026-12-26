(ns ^:no-doc datalevin.test-adapter.reference
  (:require
   [clojure.edn :as edn]
   [datalevin.bits :as bits]
   [datalevin.compress :as compress]
   [datalevin.interface :as i]
   [datalevin.hu :as hu]
   [datalevin.core :as d]
   [datalevin.csv :as csv]
   [datalevin.buffer :as bf]
   [datalevin.client :as cl]
   [datalevin.constants :as c]
   [datalevin.protocol :as p]
   [datalevin.test-adapter :as adapter])
  (:import
   [java.nio ByteBuffer]
   [java.util Arrays]
   [java.util.concurrent LinkedBlockingQueue TimeUnit]))

(defn- try-receive* [^bytes bytes]
  (let [bb (ByteBuffer/wrap bytes)]
    (if (or (< (alength bytes) c/message-header-size)
            (< (alength bytes) (.getInt bb 1)))
      {:message nil :buffer bytes}
      (let [fmt (.get bb)
            length (.getInt bb)
            payload (byte-array (- length c/message-header-size))]
        (.get bb payload)
        {:message (p/read-value fmt payload nil)
         :buffer (Arrays/copyOfRange bytes length (alength bytes))}))))

(defn- receive-messages* [^bytes bytes]
  (loop [buffer bytes
         messages []]
    (let [{:keys [message ^bytes buffer]} (try-receive* buffer)]
      (if (nil? message)
        (do (when (seq buffer)
              (throw (ex-info "incomplete trailing frame"
                              {:remaining (alength buffer)})))
            messages)
        (recur buffer (conj messages message))))))

(defonce ^:private client-state
  (atom {:next 0 :conns {} :kvs {} :prepared {} :engines {} :clients {}
         :subscriptions {}}))

(defn- next-handle-id []
  (swap! client-state update :next inc))

(defn- conn-by-handle [handle]
  (get-in @client-state [:conns (:id handle)]))

(defn- kv-by-handle [handle]
  (get-in @client-state [:kvs (:id handle)]))

(defn- raw-handle [handle]
  (or (conn-by-handle handle) (kv-by-handle handle)))

(defn- prepared-by-handle [handle]
  (get-in @client-state [:prepared (:id handle)]))

(defn- execute-prepared! [handle inputs]
  (let [{:keys [reader pull?]} (prepared-by-handle handle)]
    (if pull? (apply reader inputs) (reader inputs))))

(defn- client-open! [[address name username password schema opts]]
  (let [uri  (str "dtlv://" username ":" password "@" address "/" name)
        conn (d/create-conn uri schema opts)
        id   (next-handle-id)]
    (swap! client-state assoc-in [:conns id] conn)
    {:kind :conn :id id :db id}))

(defn- client-close! [handle]
  (when-let [conn (conn-by-handle handle)]
    (d/close conn))
  (swap! client-state update :conns dissoc (:id handle))
  nil)

(defn- client-open-kv!
  [[address name username password opts]]
  (let [uri (str "dtlv://" username ":" password "@" address "/" name)
        kv  (d/open-kv uri opts)
        id  (next-handle-id)]
    (swap! client-state assoc-in [:kvs id] kv)
    {:kind :kv :id id}))

(defn- client-close-kv! [handle]
  (when-let [kv (kv-by-handle handle)]
    (d/close-kv kv))
  (swap! client-state update :kvs dissoc (:id handle))
  nil)

(defn- client-kv-open-dbi [[handle dbi opts]]
  (let [kv (kv-by-handle handle)]
    (if (nil? opts)
      (d/open-dbi kv dbi)
      (d/open-dbi kv dbi opts))))

(defn- client-kv-get [[handle dbi k k-type v-type ignore-key?]]
  (d/get-value (kv-by-handle handle) dbi k k-type v-type ignore-key?))

(defn- client-kv-transact [[handle dbi txs k-type v-type]]
  (d/transact-kv (kv-by-handle handle) dbi txs k-type v-type))

(defn- client-q [handle query inputs]
  (apply d/q (edn/read-string query) @(conn-by-handle handle) inputs))

(defn- client-pull [handle pattern entity]
  (d/pull @(conn-by-handle handle) pattern entity))

(defn- client-explain [handle opts query]
  (d/explain opts (edn/read-string query) @(conn-by-handle handle)))

(defn- client-read [f [handle & args]]
  (apply f @(conn-by-handle handle) args))

(defn- client-kv [f [handle & args]]
  (apply f (kv-by-handle handle) args))

(defn- client-kv-range-seq [[handle dbi k-range k-type v-type batch-size]]
  (with-open [^java.lang.AutoCloseable pairs
              (d/range-seq (kv-by-handle handle) dbi k-range k-type v-type false
                           {:batch-size batch-size})]
    (vec (seq pairs))))

(defn- client-new-search-engine [[handle opts]]
  (let [engine (d/new-search-engine (kv-by-handle handle) opts)
        id     (next-handle-id)]
    (swap! client-state assoc-in [:engines id] engine)
    {:kind :search-engine :id id}))

(defn- client-search [f [handle & args]]
  (apply f (get-in @client-state [:engines (:id handle)]) args))

(defn- client-listen-db! [handle]
  (let [id     (next-handle-id)
        conn   (conn-by-handle handle)
        events (LinkedBlockingQueue.)]
    (d/listen-db! conn id #(.offer events (select-keys % [:type :db-name])))
    (swap! client-state assoc-in [:subscriptions id] [conn events])
    id))

(defn- client-next-db-event [[id ms]]
  (let [[_ ^LinkedBlockingQueue events] (get-in @client-state
                                                [:subscriptions id])]
    (.poll events (long ms) TimeUnit/MILLISECONDS)))

(defn- client-unlisten-db! [id]
  (let [[conn _] (get-in @client-state [:subscriptions id])]
    (d/unlisten-db! conn id)
    (swap! client-state update :subscriptions dissoc id)
    nil))

(defn- client-new-client! [[address username password client-opts]]
  (let [id  (next-handle-id)
        uri (str "dtlv://" username ":" password "@" address)]
    (swap! client-state assoc-in [:clients id]
           (cl/new-client uri client-opts))
    id))

(defn- client-disconnect! [id]
  (cl/disconnect (get-in @client-state [:clients id]))
  (swap! client-state update :clients dissoc id)
  nil)

(defrecord ReferenceBackend []
  adapter/Backend
  (invoke! [_ operation arguments]
    (case operation
      :compression/open-compression (apply compress/open-compression arguments)
      :hu/codes->hu-tucker (apply hu/codes->hu-tucker arguments)
      :hu/encode (apply hu/encode arguments)
      :hu/decode (apply hu/decode arguments)
      :hu/dump-hu-tucker (apply hu/dump-hu-tucker arguments)
      :hu/load-hu-tucker (apply hu/load-hu-tucker arguments)
      :compression/key-compressor (apply compress/key-compressor arguments)
      :compression/load-key-compressor (apply compress/load-key-compressor
                                              arguments)
      :compression/val-compressor (apply compress/val-compressor arguments)
      :compression/load-val-compressor (apply compress/load-val-compressor
                                              arguments)
      :compression/zstd-compress
      (let [[dictionary source destination] arguments]
        (i/bf-compress (compress/val-compressor dictionary) source destination))
      :compression/zstd-decompress
      (let [[dictionary source destination] arguments]
        (i/bf-uncompress (compress/val-compressor dictionary) source
                         destination))
      :csv/read-csv (let [[input options] arguments]
                      (apply csv/read-csv input options))
      :csv/write-csv (let [[writer data options] arguments]
                       (apply csv/write-csv writer data options))
      :bits/serialize (apply bits/serialize arguments)
      :bits/deserialize (apply bits/deserialize arguments)
      :bits/encode-base64 (apply bits/encode-base64 arguments)
      :bits/decode-base64 (apply bits/decode-base64 arguments)
      :bits/encode-bigint (apply bits/encode-bigint arguments)
      :bits/decode-bigint (apply bits/decode-bigint arguments)
      :bits/bitmap (apply bits/bitmap arguments)
      :bits/bitmap-add (apply bits/bitmap-add arguments)
      :bits/bitmap-del (apply bits/bitmap-del arguments)
      :bits/bitmap-and (apply bits/bitmap-and arguments)
      :bits/bitmap-or (apply bits/bitmap-or arguments)
      :bits/bitmaps-and (apply bits/bitmaps-and arguments)
      :bits/bitmaps-or (apply bits/bitmaps-or arguments)
      :bits/bitmap-empty? (apply bits/bitmap-empty? arguments)
      :bits/bitmap64 (apply bits/bitmap64 arguments)
      :bits/bitmap64-add (apply bits/bitmap64-add arguments)
      :bits/bitmap64-contains? (apply bits/bitmap64-contains? arguments)
      :bits/bitmap64-cardinality (apply bits/bitmap64-cardinality arguments)
      :bits/bitmap64-min (apply bits/bitmap64-min arguments)
      :bits/bitmap64-max (apply bits/bitmap64-max arguments)
      :bits/bitmap64->longs (apply bits/bitmap64->longs arguments)
      :bits/serialize-bf (apply bits/serialize-bf arguments)
      :bits/deserialize-bf (apply bits/deserialize-bf arguments)
      :bits/put-buffer (apply bits/put-buffer arguments)
      :bits/read-buffer (apply bits/read-buffer arguments)
      :bits/type-size (apply bits/type-size arguments)
      :bits/valid-data? (apply bits/valid-data? arguments)
      :bits/indexable (apply bits/indexable arguments)
      :bits/giant? (apply bits/giant? arguments)
      :bits/indexable-bytes (apply bits/indexable-bytes arguments)
      :bits/avg->aid (apply bits/avg->aid arguments)
      :bits/avg->giant-id (apply bits/avg->giant-id arguments)
      :bits/avg->inline-value (apply bits/avg->inline-value arguments)
      :bits/avg->r (apply bits/avg->r arguments)
      :bits/acquire-serialized-bf (apply bits/acquire-serialized-bf arguments)
      :bits/measure-size (apply bits/measure-size arguments)
      :empty-db (apply d/empty-db arguments)
      :db-with (apply d/db-with arguments)
      :q (apply d/q arguments)
      :close-db (apply d/close-db arguments)
      :protocol/negotiate-wire-opts
      (apply p/negotiate-wire-opts arguments)
      :protocol/write-message
      (let [[value fmt opts] arguments
            buffer (bf/allocate-buffer (* 2 c/+buffer-size+))]
        (p/write-message-bf buffer value fmt opts)
        (.flip buffer)
        (let [format (.get buffer)
              length (.getInt buffer)
              payload (byte-array (- length c/message-header-size))]
          (.get buffer payload)
          {:format (long format) :length length :payload payload}))
      :protocol/read-value
      (let [[fmt payload opts] arguments]
        (p/read-value (byte fmt) payload opts))
      :protocol/receive-messages
      (let [[bytes] arguments]
        (receive-messages* bytes))
      :protocol/try-receive
      (let [[bytes] arguments]
        (try-receive* bytes))
      :client/open (client-open! arguments)
      :client/close (client-close! (first arguments))
      :client/db (first arguments)
      :client/transact
      (d/transact! (conn-by-handle (first arguments)) (second arguments))
      :client/simulated-report
      (client-read d/tx-data->simulated-report arguments)
      :client/q (apply client-q arguments)
      :client/pull (apply client-pull arguments)
      :client/prepare-q
      (let [[handle query] arguments
            reader (d/prepare-q @(conn-by-handle handle) (edn/read-string query))
            id     (next-handle-id)]
        (swap! client-state assoc-in [:prepared id]
               {:reader reader :pull? false})
        {:kind :prepared :id id})
      :client/prepare-pull
      (let [[handle pattern] arguments
            reader (d/prepare-pull @(conn-by-handle handle) pattern)
            id     (next-handle-id)]
        (swap! client-state assoc-in [:prepared id]
               {:reader reader :pull? true})
        {:kind :prepared-pull :id id})
      :client/execute-prepared
      (execute-prepared! (first arguments) (second arguments))
      :client/explain (apply client-explain arguments)
      :client/datoms (client-read d/datoms arguments)
      :client/seek-datoms (client-read d/seek-datoms arguments)
      :client/rseek-datoms (client-read d/rseek-datoms arguments)
      :client/index-range (client-read d/index-range arguments)
      :client/entid (client-read d/entid arguments)
      :client/pull-many (client-read d/pull-many arguments)
      :client/listen-db (client-listen-db! (first arguments))
      :client/next-db-event (client-next-db-event arguments)
      :client/unlisten-db (client-unlisten-db! (first arguments))
      :client/new-client (client-new-client! arguments)
      :client/normal-request
      (let [[id type args] arguments]
        (cl/normal-request (get-in @client-state [:clients id]) type args
                           false))
      :client/disconnect (client-disconnect! (first arguments))
      :client/kv-open-list-dbi (client-kv d/open-list-dbi arguments)
      :client/kv-put-list-items (client-kv d/put-list-items arguments)
      :client/kv-del-list-items (client-kv d/del-list-items arguments)
      :client/kv-get-range (client-kv d/get-range arguments)
      :client/kv-range-seq (client-kv-range-seq arguments)
      :client/kv-get-first-n (client-kv d/get-first-n arguments)
      :client/kv-key-range (client-kv d/key-range arguments)
      :client/kv-key-range-count (client-kv d/key-range-count arguments)
      :client/kv-range-count (client-kv d/range-count arguments)
      :client/kv-entries (client-kv d/entries arguments)
      :client/kv-get-list (client-kv d/get-list arguments)
      :client/kv-list-count (client-kv d/list-count arguments)
      :client/kv-in-list (client-kv d/in-list? arguments)
      :client/kv-list-range (client-kv d/list-range arguments)
      :client/kv-list-range-first-n (client-kv d/list-range-first-n arguments)
      :client/new-search-engine (client-new-search-engine arguments)
      :client/search-add-doc (client-search d/add-doc arguments)
      :client/search-remove-doc (client-search d/remove-doc arguments)
      :client/search-clear-docs (client-search d/clear-docs arguments)
      :client/search-doc-indexed (client-search d/doc-indexed? arguments)
      :client/search-doc-count (client-search d/doc-count arguments)
      :client/search (client-search d/search arguments)
      :client/raw-conn (raw-handle (first arguments))
      :client/open-kv (client-open-kv! arguments)
      :client/close-kv (client-close-kv! (first arguments))
      :client/kv-open-dbi (client-kv-open-dbi arguments)
      :client/kv-get (client-kv-get arguments)
      :client/kv-transact (client-kv-transact arguments)
      (adapter/unsupported! :adapter operation
                            (clojure.core/str
                              "Operation is not exposed by the reference "
                              "adapter"))))
  (stop! [_])
  (backend-info [_] {:backend :reference :runtime :clojure}))

(defn start [] (->ReferenceBackend))

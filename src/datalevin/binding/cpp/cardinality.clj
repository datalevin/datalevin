(ns ^:no-doc datalevin.binding.cpp.cardinality
  "Derived AVE statistics. Replay derives the same counts from physical writes
  in the destination transaction, without extra WAL records."
  (:require
   [datalevin.binding.cpp.buffer :as buffer]
   [datalevin.bits :as b]
   [datalevin.constants :as c]
   [datalevin.interface :as i])
  (:import
   [datalevin.binding.cpp.buffer DBI IEncodedInput IWriteCursor]
   [datalevin.cpp BufVal Cursor Dbi Txn Util]
   [datalevin.dtlvnative DTLV]
   [java.nio ByteBuffer]
   [java.util HashMap]
   [org.bytedeco.javacpp LongPointer]
   [org.eclipse.collections.api.block.procedure.primitive IntLongProcedure]
   [org.eclipse.collections.impl.map.mutable.primitive IntLongHashMap]))

(defn count-key [aid]
  ;; Old sample keys have a nonnegative attribute ID in the first word.
  [-1 aid])

(defn- found?
  "Look up the prepared key. The value pointer is borrowed until the next
  write and must be reset before reuse."
  [^DBI dbi ^Txn txn]
  (let [rc (DTLV/mdb_get (.get txn) (.get ^Dbi (.-db dbi))
                         (.ptr ^BufVal (.-kp dbi))
                         (.ptr ^BufVal (.valueBuffer dbi)))]
    (Util/checkRc rc)
    (== rc DTLV/MDB_SUCCESS)))

(defn record!
  "Datalog uses a counted AVE tree with an attribute prefix. A raw KV tree
  with the same name may lack range counts or have shorter keys."
  [^DBI ave ^Txn txn ^long delta]
  (let [key (.encodedKeyInput ^IEncodedInput ave)]
    (when (and (.-counted? ave)
               (>= (.limit key) Integer/BYTES))
      (.recordDistinctChange txn (b/avg->aid key) delta))))

(defn before-add!
  "Call once per nonempty run of identical AVE keys, before encoding the ID."
  [^DBI ave ^Txn txn]
  (let [exists? (found? ave txn)]
    (.reset ^BufVal (.valueBuffer ave))
    (record! ave txn (if exists? 0 1))))

(defn delete!
  "Only a successful deletion of the last duplicate removes an AVE key."
  [^DBI ave ^Txn txn all?]
  (let [^BufVal key (.-kp ave)
        ^BufVal val (.valueBuffer ave)
        rc (DTLV/mdb_del (.get txn) (.get ^Dbi (.-db ave))
                         (.ptr key) (when-not all? (.ptr val)))]
    ;; A failed duplicate search can replace the input key pointer.
    (.reset key)
    (Util/checkRc rc)
    (when (== rc DTLV/MDB_SUCCESS)
      (let [last? (or all? (not (found? ave txn)))]
        (.reset val)
        (record! ave txn (if last? -1 0))))))

(defn- count-key?
  [^DBI metadata]
  (let [raw (.outBuf ^BufVal (.-kp metadata))
        key (if-let [codec (.-key-codec metadata)]
              (let [dst (.clear ^ByteBuffer (.-k-comp-bf metadata))]
                (i/bf-uncompress codec raw dst)
                (.flip dst))
              raw)]
    (and (= 8 (.remaining key))
         (= -1 (.getInt key 0)))))

(defn clear-counts!
  "Clear only the counter prefix when clearing or dropping the AVE index."
  [lmdb ^Txn txn]
  (.takeDistinctChanges txn)
  (when (i/dbi-opts lmdb c/meta)
    (let [^DBI metadata (i/get-dbi lmdb c/meta false)]
      (with-open [^Cursor cur (.writeCursor ^IWriteCursor metadata txn)]
        (try
          (.put-key metadata (count-key 0) :int-int)
          (loop [op DTLV/MDB_SET_RANGE]
            (when (and (.seek cur op)
                       (count-key? metadata))
              (.delete cur 0)
              (recur DTLV/MDB_NEXT)))
          (finally
            (.reset ^BufVal (.key cur))
            (.reset ^BufVal (.val cur))))))))

(defn- initial-count
  "Older stores lack counts. Count the post-write keys once, on the writer."
  ^long [^DBI ave ^Txn txn ^long aid]
  (with-open [lo (BufVal. c/+max-key-size+)
              hi (BufVal. c/+max-key-size+)
              total (LongPointer. 1)]
    (buffer/put-bufval lo aid :int (.-key-codec ave) (.-k-comp-bf ave))
    ;; AVE compares unsigned bytes. The exclusive prefix after the last
    ;; legal attribute ID is 0x80000000, encoded as Integer/MIN_VALUE.
    (buffer/put-bufval hi (unchecked-inc-int aid) :int
                       (.-key-codec ave) (.-k-comp-bf ave))
    (Util/checkRc
      (DTLV/mdb_range_count_keys (.get txn) (.get ^Dbi (.-db ave))
                                 (.ptr lo) (.ptr hi) DTLV/MDB_COUNT_LOWER_INCL
                                 total))
    (.get total)))

(defn- stored-count
  ^long [^DBI metadata]
  (let [^BufVal vp (.valueBuffer metadata)
        bf         (.outBuf vp)]
    (if-let [codec (.-value-codec metadata)]
      (let [dst (.clear (.inBuf vp))]
        (i/bf-uncompress codec bf dst)
        (.getLong dst 0))
      (.getLong bf 0))))

(defn flush-counts!
  "Publish at most one counter per affected attribute in this native batch."
  [^HashMap dbis ^Txn txn]
  (when-let [^IntLongHashMap changes (.takeDistinctChanges txn)]
    (when-let [^DBI metadata (.get dbis c/meta)]
      (.forEachKeyValue changes
        (reify IntLongProcedure
          (value [_ aid delta]
            (.put-key metadata (count-key aid) :int-int)
            (let [exists? (found? metadata txn)]
              (when (or (not exists?) (not (zero? delta)))
                (let [n (if exists?
                          (+ (stored-count metadata) delta)
                          (initial-count (.get dbis c/ave) txn aid))]
                  (.putValId metadata n)
                  (.put metadata txn)))
              (.reset ^BufVal (.valueBuffer metadata)))))))))

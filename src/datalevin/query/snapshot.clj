(ns ^:no-doc datalevin.query.snapshot
  "Keep native Datalog reads on one LMDB revision per input environment."
  (:require
   [datalevin.binding.cpp :as cpp]
   [datalevin.binding.cpp.iter :as iter]
   [datalevin.interface :as i]
   [datalevin.kv :as kv]
   [datalevin.lmdb :as l]
   [datalevin.util :as u])
  (:import
   [datalevin.cpp Txn]
   [datalevin.lmdb ReadContext]
   [datalevin.utl LRUCache]))

;; Never convey a native handle through a future. Workers borrow their own
;; readers and compare transaction IDs before doing any work.
(deftype SchemaView [^long revision schema attrs rschema])

(defn current [] (l/read-contexts))

(defn scoped?
  "True when a public read transaction participates in the current read."
  []
  (boolean (some #(.-explicit? ^ReadContext %) (current))))

(defn schema-view ^SchemaView [lmdb]
  (when-let [^ReadContext view (l/read-context lmdb)]
    (.-schema-view view)))

(defn revision
  "The pinned reader's transaction ID for this environment, if any."
  [lmdb]
  (when-let [^ReadContext view (l/read-context lmdb)]
    (when-not (neg? (.-version view))
      (.-version view))))

(defn reader-current? [lmdb]
  (cpp/thread-reader-current? (kv/raw-lmdb lmdb)))

(defn committed-revision ^long [lmdb]
  (cpp/committed-txn-id (kv/raw-lmdb lmdb)))

(defn live-index?
  "Check under the index's read lock, before using shared mutable state."
  [lmdb]
  (and (nil? @(l/write-txn lmdb))
       (reader-current? lmdb)))

(defn initialize-live-index
  "The caller holds the writer monitor. Never publish an inherited older
  revision as shared state. Queries still read their own pinned revision."
  [lmdb load!]
  (if (or (l/writing? lmdb) (reader-current? lmdb))
    (load!)
    (cpp/with-fresh-reader (kv/raw-lmdb lmdb) load!)))

(defn cache-current?
  "Check after lookup and before publication. A cache can advance or be
  replaced while an older reader still holds a valid native snapshot."
  [lmdb ^LRUCache cache]
  (if-let [^ReadContext view (l/read-context lmdb)]
    (and (identical? cache (.-cache view))
         (== (.generation cache) (.-generation view)))
    ;; Result lookup precedes with-reader and publication follows it.
    ;; Both still run inside any enclosing KV reader.
    (reader-current? lmdb)))

(defn snapshot-id ^long [rtx]
  (.id ^Txn (iter/rtx-txn rtx)))

(defn- inherit-reader [^ReadContext ctx read-schema explicit? f]
  ;; A KV reader can acquire its schema on the first Datalog call. An
  ;; explicit body inside a query restricts writes only until it returns.
  (let [attach? (and read-schema
                     (nil? (.-schema-view ctx))
                     (not (neg? (.-version ctx))))
        guard?  (and explicit?
                     (not (.-explicit? ctx)))]
    (if (or attach? guard?)
      (let [lmdb (.-lmdb ctx)
            rtx  (when attach? (i/get-rtx lmdb))]
        (try
          (let [nested (cond-> ctx
                         attach? (assoc :schema-view (read-schema rtx))
                         guard?  (assoc :explicit? true))]
            (l/with-read-contexts
              (mapv #(if (identical? ctx %) nested %) (current)) f))
          (finally (when rtx (i/return-rtx lmdb rtx)))))
      (f))))

(defn with-reader
  "Bind one read context per environment. Ordinary reads and explicit
  transactions share the same revision, schema and private indexes."
  ([lmdb cache f]
   (with-reader lmdb cache nil false f))
  ([lmdb cache read-schema f]
   (with-reader lmdb cache read-schema false f))
  ([lmdb ^LRUCache cache read-schema explicit? f]
   (if-let [ctx (l/read-context lmdb)]
     (inherit-reader ctx read-schema explicit? f)
     (let [env (i/kv-info lmdb)]
       (l/with-read-resources env
         (fn [indexes]
           ;; Check an inherited native cursor before borrowing. A fresh
           ;; reader starts current. Generation guards a racing commit.
           (let [generation (if cache (.generation cache) 0)
                 writing?   (l/writing? lmdb)
                 eligible   (when (and cache
                                       (not writing?)
                                       (reader-current? lmdb))
                              cache)
                 rtx        (when-not writing? (i/get-rtx lmdb))]
             (try
               (let [version (if rtx (snapshot-id rtx) -1)
                     schema  (when (and rtx
                                        read-schema)
                               (read-schema rtx))
                     ctx     (l/->ReadContext env lmdb version eligible
                                              generation schema indexes
                                              explicit?)]
                 (l/with-read-contexts (cons ctx (current)) f))
               (finally (when rtx (i/return-rtx lmdb rtx)))))))))))

(defn with-index-reader
  "Standalone synchronous searches can inherit an enclosing KV cursor."
  [lmdb sync? f]
  (if (or (not sync?) (l/read-context lmdb))
    (f)
    (with-reader lmdb nil f)))

(defn- borrow-matching [remaining active f mismatch]
  (if-let [^ReadContext view (first remaining)]
    (if (neg? (.-version view))
      (mismatch)
      (let [lmdb (.-lmdb view)
            rtx  (i/get-rtx lmdb)]
        (try
          (if (== (snapshot-id rtx) (.-version view))
            (if (.-explicit? view)
              (l/with-read-cursors lmdb
                #(borrow-matching (next remaining) active f mismatch))
              (borrow-matching (next remaining) active f mismatch))
            (mismatch))
          (finally (i/return-rtx lmdb rtx)))))
    (l/with-read-contexts active f)))

(defn on-worker
  "Run f only if this thread can read every input at its original version."
  [active f mismatch]
  (if (or (nil? active)
          (identical? active (current)))
    (f)
    (borrow-matching active active f mismatch)))

(deftype Deferred [run])

(defn task
  "Leave a missed partition for its owner without replaying any work."
  [active f]
  (on-worker active f #(Deferred. f)))

(defn complete [result]
  (if (instance? Deferred result)
    ((.-run ^Deferred result))
    result))

(defn map-tasks
  "Evaluate independent tasks on matching readers or the original thread."
  [mapper f coll]
  (if-let [active (current)]
    (mapv complete (mapper (fn [x] (task active #(f x))) coll))
    (mapper f coll)))

(defn map+
  [f coll]
  ;; util/map+ already runs one or two tasks on the calling thread.
  (if (< 2 (count coll))
    (map-tasks u/map+ f coll)
    (u/map+ f coll)))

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
   [datalevin.utl LRUCache]))

;; Never convey a native handle through a future. Workers borrow their own
;; readers and compare transaction IDs before doing any work.
(deftype SchemaView [^long revision schema attrs rschema])

(deftype View [lmdb ^long version cache ^long generation schema-view scope])

(def ^:private ^ThreadLocal views (ThreadLocal.))

(defn current [] (.get views))

(defn scoped?
  "True when a public read transaction participates in the current read."
  []
  (boolean (some #(.-scope ^View %) (current))))

(defn- find-view [lmdb]
  (loop [remaining (current)]
    (when-let [^View view (first remaining)]
      (if (identical? lmdb (.-lmdb view))
        view
        (recur (next remaining))))))

(defn schema-view ^SchemaView [lmdb]
  (when-let [^View view (find-view lmdb)]
    (.-schema-view view)))

(defn revision
  "The pinned reader's transaction ID for this environment, if any."
  [lmdb]
  (when-let [^View view (find-view lmdb)]
    (when-not (neg? (.-version view))
      (.-version view))))

(defn- reader-current? [lmdb]
  (cpp/thread-reader-current? (kv/raw-lmdb lmdb)))

(defn cache-current?
  "Check after lookup and before publication. A cache can advance or be
  replaced while an older reader still holds a valid native snapshot."
  [lmdb ^LRUCache cache]
  (if-let [^View view (find-view lmdb)]
    (and (identical? cache (.-cache view))
         (== (.generation cache) (.-generation view)))
    ;; Result lookup precedes with-reader and publication follows it.
    ;; Both still run inside any enclosing KV reader.
    (reader-current? lmdb)))

(defn snapshot-id ^long [rtx]
  (.id ^Txn (iter/rtx-txn rtx)))

(defn- with-views [active f]
  (let [previous (current)]
    (.set views active)
    (try (f)
         (finally
           (if previous (.set views previous) (.remove views))))))

(defn with-read-only
  "Carry a public read scope into planning and execution, including when
  an enclosing query or pull has already acquired the native reader."
  [lmdb f]
  (l/with-read-only lmdb
    (fn []
      (let [scope      (l/read-scope lmdb)
            ^View view (find-view lmdb)]
        (cond
          (and view
               (identical? scope (.-scope view))) (f)

          ;; Staged rows have no committed revision a worker can borrow.
          (l/writing? lmdb)
          (with-views (cons (View. lmdb -1 nil 0 nil scope) (current)) f)

          view
          (let [scoped (View. lmdb (.-version view) (.-cache view)
                              (.-generation view) (.-schema-view view) scope)]
            (with-views (replace {view scoped} (current)) f))

          ;; A fresh borrow in with-reader will capture the scope.
          :else (f))))))

(defn with-reader
  "An outer borrow keeps the thread's reader active across nested scans.
  If supplied, read-schema detaches metadata from that reader for all workers.
  Only use the cache if an inherited reader sees the latest commit.
  Capture the generation first to detect a commit racing that check."
  ([lmdb cache f]
   (with-reader lmdb cache nil f))
  ([lmdb ^LRUCache cache read-schema f]
   (let [^View inherited (find-view lmdb)]
     (if (and inherited (or (.-schema-view inherited) (nil? read-schema)))
       (f)
       (let [generation (if inherited (.-generation inherited)
                            (if cache (.generation cache) 0))
             eligible   (if inherited (.-cache inherited)
                            (when (and cache (reader-current? lmdb)) cache))
             rtx        (i/get-rtx lmdb)]
         (try
           (let [schema (when read-schema (read-schema rtx))
                 view   (View. lmdb (snapshot-id rtx) eligible generation
                               schema (l/read-scope lmdb))
                 active (if inherited
                          (remove #(identical? inherited %) (current))
                          (current))]
             (with-views (cons view active) f))
           (finally (i/return-rtx lmdb rtx))))))))

(defn- borrow-matching [remaining active f mismatch]
  (if-let [^View view (first remaining)]
    (if (neg? (.-version view))
      (mismatch)
      (let [lmdb (.-lmdb view)
            rtx  (i/get-rtx lmdb)]
        (try
          (if (== (snapshot-id rtx) (.-version view))
            (if-let [scope (.-scope view)]
              (l/with-read-scope scope
                #(borrow-matching (next remaining) active f mismatch))
              (borrow-matching (next remaining) active f mismatch))
            (mismatch))
          (finally (i/return-rtx lmdb rtx)))))
    (with-views active f)))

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

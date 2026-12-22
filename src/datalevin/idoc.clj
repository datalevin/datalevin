;;
;; Copyright (c) Huahai Yang. All rights reserved.
;; The use and distribution terms for this software are covered by the
;; Eclipse Public License 2.0 (https://opensource.org/license/epl-2-0)
;; which can be found in the file LICENSE at the root of this distribution.
;; By using this software in any fashion, you are agreeing to be bound by
;; the terms of this license.
;; You must not remove this notice, or any other, from this software.
;;
(ns ^:no-doc datalevin.idoc
  "Indexed document writes and candidate retrieval."
  (:require
   [datalevin.inline :as inl]
   [datalevin.bits :as b]
   [datalevin.constants :as c]
   [datalevin.datom :as d]
   [datalevin.idoc.document :as document]
   [datalevin.idoc.patch :as patch]
   [datalevin.idoc.path :as path]
   [datalevin.idoc.predicate :as predicate]
   [datalevin.index :as idx]
   [datalevin.interface :as i
    :refer [open-dbi open-list-dbi get-value visit transact-kv]]
   [datalevin.lmdb :as l]
   [datalevin.query.snapshot :as snapshot :refer [map+]]
   [datalevin.spill :as sp]
   [datalevin.util :refer [raise]])
  (:import
   [java.util IdentityHashMap HashMap Collections List Map$Entry Set]
   [java.util.concurrent ConcurrentHashMap]
   [java.util.concurrent.atomic AtomicBoolean AtomicInteger AtomicLong]
   [java.util.concurrent.locks Lock ReentrantReadWriteLock]
   [datalevin.spill SpillableMap]
   [datalevin.utl LRUCache]
   [org.eclipse.collections.impl.list.mutable FastList]
   [org.roaringbitmap RoaringBitmap]))

(defn parse-value
  [attr props opts v]
  (document/parse-value attr props opts v))

(defn apply-patch
  [doc ops]
  (patch/apply-patch doc ops))

(defn encode-path
  [segments]
  (path/encode-path segments))

(defn decode-path
  [path]
  (path/decode-path path))

(defn compile-path-filter
  [format {:keys [indexed-paths excluded-paths]}]
  (path/compile-path-filter format indexed-paths excluded-paths))

(defn get-path
  [doc segments]
  (path/get-path doc segments))

;; Keep the path collector accessible to the sibling position tests.
#_{:clj-kondo/ignore [:unused-private-var]}
(def ^:private doc->path-values path/doc->path-values)

;; borrow triple index encoding for path + value
(defn- indexable-key
  [^long path-id v]
  (let [[vt v'] (document/value-type v)]
    (b/indexable 0 (int path-id) v' vt c/g0)))

(declare update-pattern-cache!)

;; Path ids are append-only and stored in the path-dict DBI.

(defn- init-paths
  [lmdb path-dict-dbi]
  (let [max-id (volatile! 0)]
    (visit lmdb path-dict-dbi
           (fn [kv]
             (let [pid (b/read-buffer (l/v kv) :int)]
               (when (< ^long @max-id ^int pid)
                 (vreset! max-id pid))))
           [:all])
    @max-id))

(defn- load-doc-refs!
  [lmdb doc-ref-dbi doc-refs all-doc-ids]
  (let [max-id (volatile! 0)
        load   (fn [kv]
                 (let [ref (b/read-buffer (l/k kv) :data)
                       did (b/read-buffer (l/v kv) :int)]
                   (when (< ^int @max-id ^int did)
                     (vreset! max-id did))
                   (.put ^SpillableMap doc-refs did ref)
                   (b/bitmap-add all-doc-ids (int did))))]
    (visit lmdb doc-ref-dbi load [:all-back])
    @max-id))

(defn- open-dbis
  [lmdb domain]
  (let [doc-ref-dbi   (str domain "/" c/idoc-doc-ref)
        doc-index-dbi (str domain "/" c/idoc-doc-index)
        path-dict-dbi (str domain "/" c/idoc-path-dict)]
    (open-dbi lmdb doc-ref-dbi {:key-size c/+max-key-size+
                                :val-size c/+short-id-bytes+})
    (open-list-dbi lmdb doc-index-dbi {:key-size c/+max-key-size+
                                       :val-size c/+short-id-bytes+})
    (open-dbi lmdb path-dict-dbi {:key-size c/+max-key-size+
                                  :val-size c/+short-id-bytes+})
    [doc-ref-dbi doc-index-dbi path-dict-dbi]))

(deftype PathTrieNode [^ConcurrentHashMap children
                       ^AtomicInteger pid])

(defn- new-path-trie
  []
  (->PathTrieNode (ConcurrentHashMap.) (AtomicInteger. 0)))

(deftype IdocIndex [lmdb
                    domain
                    format
                    path-filter
                    doc-ref-dbi
                    doc-index-dbi
                    path-dict-dbi
                    ^SpillableMap doc-refs
                    ^RoaringBitmap all-doc-ids
                    ^ReentrantReadWriteLock state-lock
                    ^AtomicInteger max-doc
                    ^AtomicInteger max-path
                    path-cache
                    path-seg-cache
                    ^LRUCache pattern-cache
                    path-trie
                    ^AtomicBoolean paths-loaded
                    paths-lock
                    ^LRUCache range-cache
                    ^AtomicLong index-version])

(defn- load-index
  [lmdb domain format path-filter doc-ref-dbi doc-index-dbi path-dict-dbi]
  (let [max-path       (init-paths lmdb path-dict-dbi)
        doc-refs       (sp/new-spillable-map)
        all-doc-ids    (RoaringBitmap.)
        max-doc        (load-doc-refs! lmdb doc-ref-dbi doc-refs all-doc-ids)
        path-cache     (ConcurrentHashMap.)
        path-seg-cache (ConcurrentHashMap.)
        pattern-cache  (LRUCache. (int c/idoc-pattern-cache-size))
        path-trie      (new-path-trie)
        paths-loaded   (AtomicBoolean. false)
        paths-lock     (Object.)
        range-cache    (LRUCache. (int c/idoc-range-cache-size))
        index-version  (AtomicLong. 0)]
    (->IdocIndex lmdb
                 domain
                 format
                 path-filter
                 doc-ref-dbi
                 doc-index-dbi
                 path-dict-dbi
                 doc-refs
                 all-doc-ids
                 (ReentrantReadWriteLock.)
                 (AtomicInteger. max-doc)
                 (AtomicInteger. max-path)
                 path-cache
                 path-seg-cache
                 pattern-cache
                 path-trie
                 paths-loaded
                 paths-lock
                 range-cache
                 index-version)))

(defn new-idoc-index
  [lmdb {:keys [domain format] :as opts}]
  (let [format (or format document/default-format)]
    (apply load-index lmdb domain format (compile-path-filter format opts)
           (open-dbis lmdb domain))))

(defn transfer
  [^IdocIndex old lmdb]
  (->IdocIndex lmdb
               (.-domain old)
               (.-format old)
               (.-path-filter old)
               (.-doc-ref-dbi old)
               (.-doc-index-dbi old)
               (.-path-dict-dbi old)
               (.-doc-refs old)
               (.-all-doc-ids old)
               (.-state-lock old)
               (.-max-doc old)
               (.-max-path old)
               (.-path-cache old)
               (.-path-seg-cache old)
               (.-pattern-cache old)
               (.-path-trie old)
               (.-paths-loaded old)
               (.-paths-lock old)
               (.-range-cache old)
               (.-index-version old)))

(defn ^:no-doc index-version
  "Generation of the applied document index, shared by transaction wrappers."
  ^long [^IdocIndex index]
  (.get ^AtomicLong (.-index-version index)))

(defn- invalidate-range-cache!
  [^IdocIndex index]
  (.incrementAndGet ^AtomicLong (.-index-version index))
  (.clear ^LRUCache (.-range-cache index)))

(defn- state-read-lock
  ^Lock [^IdocIndex index]
  (.readLock ^ReentrantReadWriteLock (.-state-lock index)))

(defn- state-write-lock
  ^Lock [^IdocIndex index]
  (.writeLock ^ReentrantReadWriteLock (.-state-lock index)))

(extend-type IdocIndex
  l/ITransactionState
  (restore-transaction-state! [index db]
    (let [^Lock lock (state-write-lock index)
          refs       (.-doc-refs index)
          ids        (.-all-doc-ids index)
          root       (.-path-trie index)]
      (.lock lock)
      (try
        (.empty ^SpillableMap refs)
        (.clear ^RoaringBitmap ids)
        (.set ^AtomicInteger (.-max-doc index)
              (int (load-doc-refs! db (.-doc-ref-dbi index) refs ids)))
        (.set ^AtomicInteger (.-max-path index)
              (int (init-paths db (.-path-dict-dbi index))))
        (.clear ^ConcurrentHashMap (.-path-cache index))
        (.clear ^ConcurrentHashMap (.-path-seg-cache index))
        (.clear ^ConcurrentHashMap (.-children ^PathTrieNode root))
        (.set ^AtomicInteger (.-pid ^PathTrieNode root) 0)
        (.set ^AtomicBoolean (.-paths-loaded index) false)
        (.clear ^LRUCache (.-pattern-cache index))
        (invalidate-range-cache! index)
        (finally (.unlock lock))))))

(defn- with-index-read
  "Check each batch independently. A writer can commit between candidate
  selection and reference lookup. Older readers own their metadata and caches."
  [^IdocIndex index f]
  (let [lmdb       (.-lmdb index)
        ctx        (l/read-context lmdb)
        ^Lock lock (state-read-lock index)]
    (.lock lock)
    (try
      (if (or (nil? ctx) (snapshot/live-index? lmdb))
        (f index)
        (f (l/read-index ctx (.-state-lock index)
             #(load-index lmdb (.-domain index) (.-format index)
                          (.-path-filter index) (.-doc-ref-dbi index)
                          (.-doc-index-dbi index) (.-path-dict-dbi index))
             (fn [^IdocIndex view]
               (.empty ^SpillableMap (.-doc-refs view))))))
      (finally (.unlock lock)))))

(defn doc-ref-by-id
  [index doc-id]
  (with-index-read index
    (fn [^IdocIndex view]
      (.get ^SpillableMap (.-doc-refs view) doc-id))))

(declare ids-iterate)

(def ^:private ^:const doc-ref-read-batch-size 512)

(defn doc-refs-by-ids
  "Return alternating document ids and document references for one bounded
  candidate batch."
  [index doc-ids]
  (with-index-read index
    (fn [^IdocIndex view]
      (let [refs (FastList. (* 2 (count doc-ids)))]
        (doseq [doc-id doc-ids]
          (when-let [ref (.get ^SpillableMap (.-doc-refs view) doc-id)]
            (.add refs doc-id)
            (.add refs ref)))
        refs))))

(defn ids-iterate-doc-refs
  [^IdocIndex index ids f]
  (let [batch-ids (FastList.)
        flush!
        (fn []
          (when-not (.isEmpty batch-ids)
            (let [^FastList batch-refs
                  (doc-refs-by-ids index batch-ids)]
              (loop [i 0
                     n (.size batch-refs)]
                (when (< i n)
                  (f (.get batch-refs i)
                     (.get batch-refs (unchecked-inc-int i)))
                  (recur (unchecked-add-int i 2) n)))
              (.clear batch-ids))))]
    (ids-iterate
      ids
      (fn [doc-id]
        (.add batch-ids doc-id)
        (when (<= (long doc-ref-read-batch-size) (long (.size batch-ids)))
          (flush!))))
    (flush!)))

(defn- cache-path!
  ([^IdocIndex index path ^long pid] (cache-path! index path pid nil))
  ([^IdocIndex index path ^long pid segs]
   (let [^ConcurrentHashMap path-cache (.-path-cache index)
         ^ConcurrentHashMap seg-cache  (.-path-seg-cache index)
         segs'                         (or segs
                                            (.get seg-cache pid)
                                            (let [s (path/decode-path path)]
                                              (.put seg-cache pid s)
                                              s))
         ^PathTrieNode root            (.-path-trie index)]
     (.put path-cache path pid)
     (when segs'
       (.put seg-cache pid segs')
       (when root
         (let [pid-int (int pid)]
           (loop [^PathTrieNode node root
                  segs               segs']
             (if (seq segs)
               (let [seg   (first segs)
                     ^ConcurrentHashMap children
                     (.-children node)
                     child (or (.get children seg)
                               (let [n (new-path-trie)]
                                 (or (.putIfAbsent children seg n) n)))]
                 (recur child (next segs)))
               (.set ^AtomicInteger (.-pid node) pid-int))))))
     pid)))

(defn- load-path-cache!
  [^IdocIndex index]
  (let [^AtomicBoolean loaded (.-paths-loaded index)]
    (when-not (.get loaded)
      (locking (.-paths-lock index)
        (when-not (.get loaded)
          (let [lmdb                         (.-lmdb index)
                path-dbi                     (.-path-dict-dbi index)
                ^ConcurrentHashMap seg-cache (.-path-seg-cache index)]
            (visit lmdb path-dbi
                   (fn [kv]
                     (let [p    (b/read-buffer (l/k kv) :string)
                           pid  (b/read-buffer (l/v kv) :int)
                           segs (or (.get seg-cache pid)
                                    (let [s (path/decode-path p)]
                                      (.put seg-cache pid s)
                                      s))]
                       ;; Retained legacy string paths can decode to the same
                       ;; segments as a new escaped path. Only canonical paths
                       ;; may populate the trie used by positional queries.
                       (when (= p (path/encode-path segs))
                         (cache-path! index p pid segs))))
                   [:all-back]))
          (.set loaded true))))))

(defn- get-path-id
  [^IdocIndex index path]
  (let [^ConcurrentHashMap path-cache (.-path-cache index)]
    (if-let [pid (.get path-cache path)]
      pid
      (let [lmdb     (.-lmdb index)
            path-dbi (.-path-dict-dbi index)
            pid      (get-value lmdb path-dbi path :string :int)]
        (when pid
          (cache-path! index path pid))
        pid))))

(defn- add-state-action!
  [^FastList state-actions action]
  (when state-actions
    (.add state-actions action)))

(defn apply-state-actions!
  [^FastList state-actions]
  (when (and state-actions
             (not (.isEmpty state-actions)))
    (let [^IdentityHashMap by-index (IdentityHashMap.)]
      (doseq [action state-actions]
        (let [^IdocIndex index  (nth action 0)
              ^FastList actions (or (.get by-index index)
                                     (let [actions (FastList.)]
                                       (.put by-index index actions)
                                       actions))]
          (.add actions action)))
      (doseq [^Map$Entry entry (.entrySet by-index)]
        (let [^IdocIndex index  (.getKey entry)
              ^FastList actions (.getValue entry)
              ^Lock lock        (state-write-lock index)]
          (when-let [writer @(l/write-txn (.-lmdb index))]
            (l/enlist-transaction-state! writer (.-state-lock index) index))
          (.lock lock)
          (try
            (doseq [action actions]
              (case (nth action 1)
                :add-doc
                (let [doc-id  (nth action 2)
                      doc-ref (nth action 3)]
                  (.put ^SpillableMap (.-doc-refs index) doc-id doc-ref)
                  (b/bitmap-add (.-all-doc-ids index) (int doc-id)))

                :update-doc-ref
                (let [doc-id  (nth action 2)
                      doc-ref (nth action 3)]
                  (.put ^SpillableMap (.-doc-refs index) doc-id doc-ref))

                :remove-doc
                (let [doc-id (nth action 2)]
                  (.remove ^SpillableMap (.-doc-refs index) (int doc-id))
                  (b/bitmap-del (.-all-doc-ids index) (int doc-id)))

                :cache-path
                (let [path (nth action 2)
                      pid  (long (nth action 3))
                      segs (nth action 4)]
                  (cache-path! index path pid segs)
                  (update-pattern-cache! index segs pid))

                :invalidate
                nil))
            (invalidate-range-cache! index)
            (finally (.unlock lock))))))))

(defn- ensure-path-id
  ([^IdocIndex index path ^FastList txs]
   (ensure-path-id index path txs nil))
  ([^IdocIndex index path ^FastList txs ^FastList state-actions]
   (ensure-path-id index path txs state-actions nil))
  ([^IdocIndex index path ^FastList txs ^FastList state-actions
    ^HashMap pending-paths]
   (let [^ConcurrentHashMap path-cache (.-path-cache index)
         cached                        (.get path-cache path)]
     (if cached
       cached
       (if-let [pid (or (when pending-paths
                          (.get pending-paths path))
                        (get-path-id index path))]
         pid
         (let [pid      (.incrementAndGet ^AtomicInteger (.-max-path index))
               path-dbi (.-path-dict-dbi index)]
           (when pending-paths
             (.put pending-paths path pid))
           (.add txs (l/kv-tx :put path-dbi path pid :string :int))
           (let [segs (path/decode-path path)]
             (if state-actions
               (add-state-action! state-actions
                                  [index :cache-path path pid segs])
               (do
                 (cache-path! index path pid segs)
                 (update-pattern-cache! index segs pid))))
           pid))))))

(defn- commit-idoc-plan!
  [^IdocIndex index res ^FastList txs ^FastList state-actions]
  (when-not (.isEmpty txs)
    (transact-kv (.-lmdb index) txs)
    (apply-state-actions! state-actions))
  res)

(defn- legacy-giant-doc-ref
  [doc-ref]
  (when (and (vector? doc-ref)
             (identical? :g (first doc-ref))
             (< 2 (count doc-ref)))
    [:g (second doc-ref)]))

(defn- doc-ref-lookups
  [doc-ref]
  (if-let [legacy-ref (legacy-giant-doc-ref doc-ref)]
    [doc-ref legacy-ref]
    [doc-ref]))

(defn- pending-doc-entry
  [^HashMap pending-doc-ids doc-ref]
  (when pending-doc-ids
    (if-let [doc-id (.get pending-doc-ids doc-ref)]
      [doc-id doc-ref]
      (when-let [legacy-ref (legacy-giant-doc-ref doc-ref)]
        (when-let [doc-id (.get pending-doc-ids legacy-ref)]
          [doc-id legacy-ref])))))

(defn- stored-doc-entry
  [^IdocIndex index doc-ref]
  (let [lmdb        (.-lmdb index)
        doc-ref-dbi (.-doc-ref-dbi index)]
    (if-let [doc-id (get-value lmdb doc-ref-dbi doc-ref :data :int)]
      [doc-id doc-ref]
      (when-let [legacy-ref (legacy-giant-doc-ref doc-ref)]
        (when-let [doc-id (get-value lmdb doc-ref-dbi legacy-ref :data :int)]
          [doc-id legacy-ref])))))

(defn- planned-doc-entry
  [^IdocIndex index doc-ref ^HashMap pending-doc-ids]
  (or (pending-doc-entry pending-doc-ids doc-ref)
      (stored-doc-entry index doc-ref)))

(defn- planned-doc-id
  [^IdocIndex index doc-ref ^HashMap pending-doc-ids]
  (some-> (planned-doc-entry index doc-ref pending-doc-ids) first))

(defn- planned-path-id
  [^IdocIndex index path ^HashMap pending-paths]
  (or (when pending-paths
        (.get pending-paths path))
      (get-path-id index path)))

(defn add-doc-plan!
  ([^IdocIndex index ^FastList txs ^FastList state-actions
    doc-ref doc check-exist?]
   (add-doc-plan! index txs state-actions (HashMap.) (HashMap.)
                  doc-ref doc check-exist?))
  ([^IdocIndex index ^FastList txs ^FastList state-actions
    ^HashMap pending-paths doc-ref doc check-exist?]
   (add-doc-plan! index txs state-actions pending-paths nil
                  doc-ref doc check-exist?))
  ([^IdocIndex index ^FastList txs ^FastList state-actions
    ^HashMap pending-paths ^HashMap pending-doc-ids
    doc-ref doc check-exist?]
   (if (and check-exist?
            (planned-doc-id index doc-ref pending-doc-ids))
     :doc-exists
     (let [doc-id      (.incrementAndGet ^AtomicInteger (.-max-doc index))
           index-dbi   (.-doc-index-dbi index)
           doc-ref-dbi (.-doc-ref-dbi index)]
       ;; TODO: if doc-ref ever exceeds LMDB key size, fall back to a :g ref.
       (.add txs (l/kv-tx :put doc-ref-dbi doc-ref doc-id :data :int))
       (when pending-doc-ids
         (.put pending-doc-ids doc-ref doc-id))
       (add-state-action! state-actions [index :add-doc doc-id doc-ref])
       (doseq [[path values] (path/doc->path-values-mutable doc []
                                                       (.-path-filter index))
               :let          [pid (ensure-path-id index path txs
                                                  state-actions
                                                  pending-paths)]]
         (doseq [v    values
                 :let [idx (indexable-key pid v)]]
           (.add txs (l/kv-tx :put index-dbi idx doc-id :avg :int))))
       :doc-added))))

(defn add-doc
  ([index doc-ref doc] (add-doc index doc-ref doc true))
  ([^IdocIndex index doc-ref doc check-exist?]
   (let [txs           (FastList.)
         state-actions (FastList.)
         res           (add-doc-plan! index txs state-actions
                                      doc-ref doc check-exist?)]
     (commit-idoc-plan! index res txs state-actions))))

(defn- remote-doc-ref-entries
  [lmdb doc-ref-dbi docs]
  (when (inl/implements-protocol? i/IRemoteKV lmdb)
    (let [doc-refs    (map first docs)
          lookup-refs (vec (distinct (mapcat doc-ref-lookups doc-refs)))
          ids         (i/remote-batch-get-values lmdb doc-ref-dbi lookup-refs
                                                 :data :int true)
          ref->id     (zipmap lookup-refs ids)]
      (into {}
            (keep (fn [doc-ref]
                    (some (fn [lookup-ref]
                            (when-let [doc-id (get ref->id lookup-ref)]
                              [doc-ref [doc-id lookup-ref]]))
                          (doc-ref-lookups doc-ref))))
            doc-refs))))

(defn add-docs-plan!
  ([^IdocIndex index ^FastList txs ^FastList state-actions docs check-exist?]
   (add-docs-plan! index txs state-actions (HashMap.) (HashMap.)
                   docs check-exist?))
  ([^IdocIndex index ^FastList txs ^FastList state-actions
    ^HashMap pending-paths docs check-exist?]
   (add-docs-plan! index txs state-actions pending-paths nil
                   docs check-exist?))
  ([^IdocIndex index ^FastList txs ^FastList state-actions
    ^HashMap pending-paths ^HashMap pending-doc-ids docs check-exist?]
   (when (seq docs)
     (let [lmdb            (.-lmdb index)
           index-dbi       (.-doc-index-dbi index)
           doc-ref-dbi     (.-doc-ref-dbi index)
           doc-ref-entries (when check-exist?
                             (remote-doc-ref-entries lmdb doc-ref-dbi docs))
           idx->ids        (HashMap.)]
       (doseq [[doc-ref doc] docs]
         (when-not (and check-exist?
                        (or (pending-doc-entry pending-doc-ids doc-ref)
                            (if doc-ref-entries
                              (get doc-ref-entries doc-ref)
                              (stored-doc-entry index doc-ref))))
           (let [doc-id (.incrementAndGet ^AtomicInteger (.-max-doc index))]
             (.add txs (l/kv-tx :put doc-ref-dbi doc-ref doc-id :data :int))
             (when pending-doc-ids
               (.put pending-doc-ids doc-ref doc-id))
             (add-state-action! state-actions [index :add-doc doc-id doc-ref])
             (doseq [[path values] (path/doc->path-values-mutable
                                     doc [] (.-path-filter index))
                     :let          [pid (ensure-path-id index path txs
                                                        state-actions
                                                        pending-paths)]]
               (doseq [v    values
                       :let [idx       (indexable-key pid v)
                             ^List ids (or (.get idx->ids idx)
                                           (let [ids (FastList.)]
                                             (.put idx->ids idx ids)
                                             ids))]]
                 (.add ids doc-id))))))
       (doseq [[idx ids] idx->ids]
         (.add txs (l/kv-tx :put-list index-dbi idx ids :avg :int)))
       :docs-added))))

(defn add-docs
  ([index docs] (add-docs index docs true))
  ([^IdocIndex index docs check-exist?]
   (let [txs           (FastList.)
         state-actions (FastList.)
         res           (add-docs-plan! index txs state-actions
                                       docs check-exist?)]
     (commit-idoc-plan! index res txs state-actions))))

(defn remove-doc-plan!
  ([^IdocIndex index ^FastList txs ^FastList state-actions doc-ref doc]
   (remove-doc-plan! index txs state-actions nil nil doc-ref doc))
  ([^IdocIndex index ^FastList txs ^FastList state-actions
   ^HashMap pending-paths ^HashMap pending-doc-ids doc-ref doc]
   (when-let [[doc-id stored-ref]
              (planned-doc-entry index doc-ref pending-doc-ids)]
     (let [index-dbi (.-doc-index-dbi index)
           doc-ids   [doc-id]]
       (doseq [[path values] (path/doc->path-values-mutable doc []
                                                       (.-path-filter index))
               :let          [pid (planned-path-id index path pending-paths)]]
         (when pid
           (doseq [v    values
                   :let [idx (indexable-key pid v)]]
             (.add txs (l/kv-tx :del-list index-dbi idx doc-ids :avg :int)))))
       (.add txs (l/kv-tx :del (.-doc-ref-dbi index) stored-ref :data))
       (when pending-doc-ids
         (.remove pending-doc-ids doc-ref)
         (.remove pending-doc-ids stored-ref))
       (add-state-action! state-actions [index :remove-doc doc-id])
       :doc-removed))))

(defn remove-doc
  [^IdocIndex index doc-ref doc]
  (let [txs           (FastList.)
        state-actions (FastList.)
        res           (remove-doc-plan! index txs state-actions doc-ref doc)]
    (commit-idoc-plan! index res txs state-actions)))

(defn remove-docs-plan!
  ([^IdocIndex index ^FastList txs ^FastList state-actions docs]
   (remove-docs-plan! index txs state-actions nil nil docs))
  ([^IdocIndex index ^FastList txs ^FastList state-actions
    ^HashMap pending-paths ^HashMap pending-doc-ids docs]
   (when (seq docs)
     (let [lmdb            (.-lmdb index)
           index-dbi       (.-doc-index-dbi index)
           doc-ref-dbi     (.-doc-ref-dbi index)
           doc-ref-entries (remote-doc-ref-entries lmdb doc-ref-dbi docs)
           idx->ids        (HashMap.)]
       (doseq [[doc-ref doc] docs]
         (when-let [[doc-id stored-ref]
                    (or (pending-doc-entry pending-doc-ids doc-ref)
                        (if doc-ref-entries
                          (get doc-ref-entries doc-ref)
                          (stored-doc-entry index doc-ref)))]
           (doseq [[path values] (path/doc->path-values-mutable doc []
                                                           (.-path-filter
                                                             index))
                   :let          [pid (planned-path-id index path
                                                       pending-paths)]]
             (when pid
               (doseq [v    values
                       :let [idx       (indexable-key pid v)
                             ^List ids (or (.get idx->ids idx)
                                           (let [ids (FastList.)]
                                             (.put idx->ids idx ids)
                                             ids))]]
                 (.add ids doc-id))))
           (.add txs (l/kv-tx :del doc-ref-dbi stored-ref :data))
           (when pending-doc-ids
             (.remove pending-doc-ids doc-ref)
             (.remove pending-doc-ids stored-ref))
           (add-state-action! state-actions [index :remove-doc doc-id])))
       (doseq [[idx ids] idx->ids]
         (.add txs (l/kv-tx :del-list index-dbi idx ids :avg :int)))
       :docs-removed))))

(defn remove-docs
  [^IdocIndex index docs]
  (let [txs           (FastList.)
        state-actions (FastList.)
        res           (remove-docs-plan! index txs state-actions docs)]
    (commit-idoc-plan! index res txs state-actions)))

(defn update-doc-plan!
  ([^IdocIndex index ^FastList txs ^FastList state-actions
    old-ref old-doc new-ref new-doc]
   (update-doc-plan! index txs state-actions (HashMap.) (HashMap.)
                     old-ref old-doc new-ref new-doc))
  ([^IdocIndex index ^FastList txs ^FastList state-actions
    ^HashMap pending-paths old-ref old-doc new-ref new-doc]
   (update-doc-plan! index txs state-actions pending-paths nil
                     old-ref old-doc new-ref new-doc))
  ([^IdocIndex index ^FastList txs ^FastList state-actions
    ^HashMap pending-paths ^HashMap pending-doc-ids
    old-ref old-doc new-ref new-doc]
   (if-let [[doc-id stored-old-ref]
            (planned-doc-entry index old-ref pending-doc-ids)]
     (if (and (= old-ref new-ref)
              (= old-doc new-doc))
       :doc-updated
       (let [tx-count          (.size txs)
             index-dbi         (.-doc-index-dbi index)
             doc-ref-dbi       (.-doc-ref-dbi index)
             doc-ids           [doc-id]
             ^Set empty-set    (Collections/emptySet)
             [old-map new-map] (path/diff-path-values old-doc new-doc []
                                                 (.-path-filter index))]
         (when-not (= old-ref new-ref)
           (.add txs (l/kv-tx :del doc-ref-dbi stored-old-ref :data))
           (.add txs (l/kv-tx :put doc-ref-dbi new-ref doc-id :data :int))
           (when pending-doc-ids
             (.remove pending-doc-ids old-ref)
             (.remove pending-doc-ids stored-old-ref)
             (.put pending-doc-ids new-ref doc-id))
           (add-state-action! state-actions
                              [index :update-doc-ref doc-id new-ref]))
         (doseq [[path old-vals] old-map
                 :let            [^Set new-vals (or (.get ^HashMap new-map path)
                                                    empty-set)]]
           (when-let [pid (planned-path-id index path pending-paths)]
             (doseq [v old-vals]
               (when-not (.contains new-vals v)
                 (let [idx (indexable-key pid v)]
                   (.add txs (l/kv-tx :del-list index-dbi idx doc-ids
                                      :avg :int)))))))
         (doseq [[path new-vals] new-map
                 :let            [^Set old-vals (or (.get ^HashMap old-map path)
                                                    empty-set)]]
           (let [pid (ensure-path-id index path txs state-actions
                                     pending-paths)]
             (doseq [v new-vals]
               (when-not (.contains old-vals v)
                 (let [idx (indexable-key pid v)]
                   (.add txs
                         (l/kv-tx :put index-dbi idx doc-id :avg :int)))))))
         (when (< tx-count (.size txs))
           (add-state-action! state-actions [index :invalidate]))
         :doc-updated))
     :doc-missing)))

(defn update-doc
  [^IdocIndex index old-ref old-doc new-ref new-doc]
  (let [txs           (FastList.)
        state-actions (FastList.)
        res           (update-doc-plan! index txs state-actions
                                        old-ref old-doc new-ref new-doc)]
    (commit-idoc-plan! index res txs state-actions)))

(defn patch-doc-plan!
  ([^IdocIndex index ^FastList txs ^FastList state-actions
    old-ref old-doc new-ref new-doc patch]
   (patch-doc-plan! index txs state-actions (HashMap.) (HashMap.)
                    old-ref old-doc new-ref new-doc patch))
  ([^IdocIndex index ^FastList txs ^FastList state-actions
    ^HashMap pending-paths old-ref old-doc new-ref new-doc {:keys [paths]}]
   (patch-doc-plan! index txs state-actions pending-paths nil
                    old-ref old-doc new-ref new-doc {:paths paths}))
  ([^IdocIndex index ^FastList txs ^FastList state-actions
    ^HashMap pending-paths ^HashMap pending-doc-ids
    old-ref old-doc new-ref new-doc {:keys [paths]}]
   (if-let [[doc-id stored-old-ref]
            (planned-doc-entry index old-ref pending-doc-ids)]
     (if (and (= old-ref new-ref)
              (= old-doc new-doc))
       :doc-updated
       (let [tx-count       (.size txs)
             index-dbi      (.-doc-index-dbi index)
             doc-ref-dbi    (.-doc-ref-dbi index)
             doc-ids        [doc-id]
             ^Set empty-set (Collections/emptySet)
             paths          (or paths [])
             old-map        (path/patch-path-values-mutable
                              old-doc paths (.-path-filter index))
             new-map        (path/patch-path-values-mutable
                              new-doc paths (.-path-filter index))]
         (when-not (= old-ref new-ref)
           (.add txs (l/kv-tx :del doc-ref-dbi stored-old-ref :data))
           (.add txs (l/kv-tx :put doc-ref-dbi new-ref doc-id :data :int))
           (when pending-doc-ids
             (.remove pending-doc-ids old-ref)
             (.remove pending-doc-ids stored-old-ref)
             (.put pending-doc-ids new-ref doc-id))
           (add-state-action! state-actions
                              [index :update-doc-ref doc-id new-ref]))
         (doseq [[path old-vals] old-map
                 :let            [^Set new-vals (or (.get ^HashMap new-map path)
                                                    empty-set)]]
           (when-let [pid (planned-path-id index path pending-paths)]
             (doseq [v old-vals]
               (when-not (.contains new-vals v)
                 (let [idx (indexable-key pid v)]
                   (.add txs (l/kv-tx :del-list index-dbi idx doc-ids
                                      :avg :int)))))))
         (doseq [[path new-vals] new-map
                 :let            [^Set old-vals (or (.get ^HashMap old-map path)
                                                    empty-set)]]
           (let [pid (ensure-path-id index path txs state-actions
                                     pending-paths)]
             (doseq [v new-vals]
               (when-not (.contains old-vals v)
                 (let [idx (indexable-key pid v)]
                   (.add txs (l/kv-tx :put index-dbi idx doc-id :avg :int)))))))
         (when (< tx-count (.size txs))
           (add-state-action! state-actions [index :invalidate]))
         :doc-updated))
     :doc-missing)))

(defn patch-doc
  [^IdocIndex index old-ref old-doc new-ref new-doc patch]
  (let [txs           (FastList.)
        state-actions (FastList.)
        res           (patch-doc-plan! index txs state-actions
                                       old-ref old-doc new-ref new-doc patch)]
    (commit-idoc-plan! index res txs state-actions)))

;; query evaluation

(def ^:dynamic *trace*
  "Optional tracing hook for idoc-match. When bound, it is called with a map
  of trace data after each domain scan."
  nil)

(defn- update-pattern-cache!
  [^IdocIndex index segs ^long pid]
  (let [^LRUCache pattern-cache (.-pattern-cache index)]
    (doseq [pattern (.keys pattern-cache)]
      (when (path/match-path? pattern segs)
        (when-let [cached (.get pattern-cache pattern)]
          (.put pattern-cache pattern (conj cached pid)))))))

(defn doc-ref->doc
  [lmdb doc-ref]
  (if (and (vector? doc-ref)
           (identical? :g (first doc-ref)))
    (let [datom (idx/gt->datom lmdb (second doc-ref))]
      (when datom (d/datom-v datom)))
    (peek doc-ref)))

(defn- indexable-key*
  [^long path-id vt v]
  (b/indexable 0 (int path-id) v vt c/g0))

(defn- ids-for-eq-path-id
  [^IdocIndex index ^long pid value]
  (let [idx (indexable-key pid value)
        bm  (RoaringBitmap.)]
    (i/visit-list (.-lmdb index) (.-doc-index-dbi index)
                  (fn [v] (.add bm (int v)))
                  idx :avg :int false)
    bm))

(defn- matching-path-ids
  [^IdocIndex index path]
  (let [^LRUCache pattern-cache (.-pattern-cache index)]
    (if-let [cached (.get pattern-cache path)]
      cached
      (do
        (load-path-cache! index)
        (let [^PathTrieNode root (.-path-trie index)
              res
              (if root
                (let [plen                  (count path)
                      ^IdentityHashMap seen (IdentityHashMap.)
                      acc                   (transient [])]
                  (letfn [(mark! [^PathTrieNode node ^long idx]
                            (let [^booleans visited
                                  (or (.get seen node)
                                      (let [arr (boolean-array
                                                  (int (inc plen)))]
                                        (.put seen node arr)
                                        arr))]
                              (if (aget visited idx)
                                false
                                (do (aset visited idx true) true))))
                          (step [^PathTrieNode node ^long idx]
                            (when (mark! node idx)
                              (when (or (== idx plen)
                                        (not (integer? (nth path idx))))
                                (doseq [^Map$Entry entry
                                        (.entrySet ^ConcurrentHashMap
                                                   (.-children node))]
                                  (when (integer? (.getKey entry))
                                    (step (.getValue entry) idx))))
                              (if (== idx plen)
                                (let [pid (.get ^AtomicInteger (.-pid node))]
                                  (when (pos? pid)
                                    (conj! acc pid)))
                                (let [seg (nth path idx)]
                                  (cond
                                    (= seg :*)
                                    (do
                                      (step node (inc idx))
                                      (doseq [child (.values
                                                      ^ConcurrentHashMap
                                                      (.-children node))]
                                        (step child idx)))

                                    (= seg :?)
                                    (doseq [child (.values
                                                    ^ConcurrentHashMap
                                                    (.-children node))]
                                      (step child (inc idx)))

                                    :else
                                    (when-let [child (.get
                                                       ^ConcurrentHashMap
                                                       (.-children node) seg)]
                                      (step child (inc idx))))))))]
                    (step root 0)
                    (persistent! acc)))
                (let [^ConcurrentHashMap seg-cache
                      (.-path-seg-cache index)
                      ids (transient [])]
                  (doseq [^Map$Entry entry (.entrySet seg-cache)]
                    (let [pid  (long (.getKey entry))
                          segs (.getValue entry)]
                      (when (path/match-path? path segs)
                        (conj! ids pid))))
                  (persistent! ids)))]
          (.put pattern-cache path res)
          res)))))

(defn- ids-for-eq
  [^IdocIndex index path value]
  (or (b/bitmaps-or
        (map+ #(ids-for-eq-path-id index % value)
              (matching-path-ids index path)))
      (RoaringBitmap.)))

(defn- ids-for-range-path-id
  [^IdocIndex index ^long pid lo hi]
  (let [[lo-t lo-v] (when lo (document/value-type lo))
        [hi-t hi-v] (when hi (document/value-type hi))
        vt          (or lo-t hi-t)]
    (when (and lo-t
               hi-t
               (not= lo-t hi-t))
      (raise "Range bounds must have the same type" {:lo lo :hi hi}))
    (when (identical? vt :data)
      (raise "Range predicates do not support :data values"
             {:value (or lo hi)}))
    (let [^LRUCache range-cache (.-range-cache index)
          ^AtomicLong index-version
          (.-index-version index)

          version               (.get index-version)
          min-key               (indexable-key* pid vt c/v0)
          max-key               (indexable-key* pid vt c/vmax)
          low                   (if lo (indexable-key* pid vt lo-v) min-key)
          high                  (if hi (indexable-key* pid vt hi-v) max-key)
          cache-key             [(b/pr-indexable low) (b/pr-indexable high)]]
      (letfn [(compute []
                (let [ids     (RoaringBitmap.)
                      visitor (fn [kv]
                                (.add ids ^int (b/read-buffer (l/v kv) :int)))]
                  (i/visit-list-key-range
                    (.-lmdb index) (.-doc-index-dbi index) visitor
                    [:closed low high] :avg :int)
                  (when (= version (.get index-version))
                    (.put range-cache cache-key [version ids]))
                  ids))]
        (if-let [cached (.get range-cache cache-key)]
          (let [[cached-version cached-ids] cached]
            (if (= cached-version version)
              cached-ids
              (compute)))
          (compute))))))

(defn- ids-for-range
  [^IdocIndex index path lo hi]
  (or (b/bitmaps-or
        (map+ #(ids-for-range-path-id index % lo hi)
              (matching-path-ids index path)))
      (RoaringBitmap.)))

(defn- ids-for-predicate
  [^IdocIndex index format expr ctx-path]
  (let [{:keys [op path args ^long pos]} (predicate/parse-predicate
                                           expr ctx-path)
        path                             (path/normalize-path format path)
        arg-count                        (count args)
        before                           (when (pos? pos) (nth args (dec pos)))
        after                            (when (< pos arg-count) (nth args pos))
        bounds                           (case op
                                           (:< :<=) {:lo before :hi after}
                                           (:> :>=) {:lo after :hi before}
                                           :nil?    {})
        {:keys [lo hi]}                  bounds]
    (case op
      :nil?           (ids-for-eq index path :json/null)
      (:> :>= :< :<=) (do (when (and (nil? lo)
                                     (nil? hi))
                            (raise "Predicate requires bounds" {:expr expr}))
                          (ids-for-range index path lo hi))
      (raise "Unknown idoc predicate" {:op op}))))

(defn- strict-predicate-verify-ids
  [^IdocIndex index format expr ctx-path]
  (let [{:keys [op path args ^long pos]} (predicate/parse-predicate
                                           expr ctx-path)
        path                             (path/normalize-path format path)
        arg-count                        (count args)
        before                           (when (pos? pos) (nth args (dec pos)))
        after                            (when (< pos arg-count) (nth args pos))
        bounds                           (case op
                                           :< {:lo before :hi after}
                                           :> {:lo after :hi before}
                                           nil)]
    (when bounds
      (let [{:keys [lo hi]} bounds
            lo-ids          (when (some? lo) (ids-for-eq index path lo))
            hi-ids          (when (some? hi) (ids-for-eq index path hi))]
        (cond
          (and lo-ids
               hi-ids)
          (do
            (.or ^RoaringBitmap lo-ids ^RoaringBitmap hi-ids)
            lo-ids)
          lo-ids lo-ids
          hi-ids hi-ids
          :else  (RoaringBitmap.))))))

(defn- all-doc-ids
  [^IdocIndex index]
  (let [^Lock lock (state-read-lock index)]
    (.lock lock)
    (try
      (.clone ^RoaringBitmap (.-all-doc-ids index))
      (finally
        (.unlock lock)))))

(defn- and-candidate-ids
  [candidates]
  (when-let [candidates (not-empty (filterv some? candidates))]
    (b/bitmaps-and candidates)))

(defn- or-candidate-ids
  [candidates]
  (let [candidates (vec candidates)]
    (when (and (seq candidates)
               (every? some? candidates))
      (b/bitmaps-or candidates))))

(defn- ids-for-expr
  [^IdocIndex index format expr ctx-path]
  (cond
    (map? expr)
    (when-not (empty? expr) ;; empty query matches all documents
      (and-candidate-ids
        (map+ (fn [[k v]]
                (let [k'   (document/normalize-seg format k)
                      path (conj (or ctx-path []) k')]
                  (ids-for-expr index format v path)))
              expr)))

    (vector? expr)
    (let [[op & rest] expr]
      (case op
        :and (when-not (empty? rest)
               (and-candidate-ids
                 (map+ #(ids-for-expr index format % ctx-path) rest)))
        :or  (when-not (empty? rest)
               (or-candidate-ids
                 (map+ #(ids-for-expr index format % ctx-path) rest)))
        :not nil
        (raise "Unknown idoc logical operator" {:op op})))

    (and (sequential? expr)
         (not (vector? expr)))
    (ids-for-predicate index format expr ctx-path)

    :else
    (do
      (when (nil? expr)
        (raise "Use (nil? :field) to match null values"
               {:path (or ctx-path [])}))
      (ids-for-eq index (path/normalize-path format (or ctx-path [])) expr))))

(defn- select-candidates
  [^IdocIndex index expr]
  (let [format  (.-format index)
        ids     (ids-for-expr index format expr nil)
        strict? (and (sequential? expr)
                     (not (vector? expr))
                     (#{:> :<} (keyword (first expr))))
        verify  (when strict?
                  (strict-predicate-verify-ids index format expr nil))
        exact?  (if strict?
                  (and (some? ids)
                       (b/bitmap-empty? verify))
                  (and (some? ids)
                       (predicate/exact-expr? expr)))]
    (if (nil? ids)
      {:ids (all-doc-ids index) :exact? false}
      {:ids ids :exact? exact? :verify verify})))

(defn candidate-ids* [index expr]
  (with-index-read index #(select-candidates % expr)))

(defn candidate-ids
  [^IdocIndex index expr]
  (:ids (candidate-ids* index expr)))

(defn matches-doc?
  [^IdocIndex index doc expr]
  (predicate/matches-doc? (.-format index) doc expr))

(defn ids-count
  [ids]
  (cond
    (nil? ids)      0
    (b/bitmap? ids) (.getCardinality ^RoaringBitmap ids)
    :else           (count ids)))

(defn doc-count
  "Return the current number of documents in an idoc domain without preparing
  query candidates."
  ^long [^IdocIndex index]
  (with-index-read index
    (fn [^IdocIndex view]
      (.getCardinality ^RoaringBitmap (.-all-doc-ids view)))))

(defn ids-empty?
  [ids]
  (cond
    (nil? ids)      true
    (b/bitmap? ids) (.isEmpty ^RoaringBitmap ids)
    :else           (empty? ids)))

(defn ids-contains?
  [ids v]
  (cond
    (nil? ids)      false
    (b/bitmap? ids) (.contains ^RoaringBitmap ids (int v))
    :else           (contains? ids v)))

(defn ids-iterate
  [ids f]
  (if (b/bitmap? ids)
    (let [iter (.getIntIterator ^RoaringBitmap ids)]
      (loop []
        (when (.hasNext iter)
          (f (.next iter))
          (recur))))
    (doseq [id ids]
      (f id))))

;;
;; Copyright (c) Huahai Yang. All rights reserved.
;; The use and distribution terms for this software are covered by the
;; Eclipse Public License 2.0 (https://opensource.org/license/epl-2-0)
;; which can be found in the file LICENSE at the root of this distribution.
;; By using this software in any fashion, you are agreeing to be bound by
;; the terms of this license.
;; You must not remove this notice, or any other, from this software.
;;
(ns ^:no-doc datalevin.storage
  "Datalog Store implementation, transaction coordination and lifecycle."
  (:refer-clojure :exclude [assoc])
  (:require
   [datalevin.binding.cpp :as cpp]
   [datalevin.binding.cpp.cardinality :as card]
   [datalevin.bits :as b]
   [datalevin.constants :as c]
   [datalevin.custom-datalog :as cd]
   [datalevin.datom :as d]
   [datalevin.embedding :as emb]
   [datalevin.idoc :as idoc]
   [datalevin.index :as idx
    :refer [value-type datom->indexable index->dbi index->ktype index->vtype
            index->k index->v]]
   [datalevin.inline :as inl :refer [assoc]]
   [datalevin.interface :as i
    :refer [transact-kv get-first get-value env-dir close-kv
            closed-kv? entries list-range list-range-first list-range-count
            list-count key-range-list-count key-range-count rschema
            list-range-first-n get-list list-range-filter-count max-aid
            list-range-some list-range-keep max-gt advance-max-gt max-tx
            open-list-dbi open-dbi opts
            close-vecs vec-closed? schema closed?]]
   [datalevin.kv :as kv]
   [datalevin.kv.encoding :as encoding]
   [datalevin.lmdb :as lmdb :refer [IWriting]]
   [datalevin.pipe :as p]
   [datalevin.query.plan-cache :as plan-cache]
   [datalevin.query.predicate :as qpred]
   [datalevin.query.snapshot :as snapshot]
   [datalevin.remote :as remote]
   [datalevin.scan :as scan]
   [datalevin.search :as search]
   [datalevin.secondary-index :as si]
   [datalevin.storage.access :as access]
   [datalevin.storage.columns :as columns]
   [datalevin.storage.counts :as counts]
   [datalevin.storage.domains
    :refer [init-embedding-indices init-embedding-providers init-engines
            init-idoc-domains init-idoc-indices init-indices
            init-store-domains transfer-engines transfer-idoc-indices
            transfer-indices]]
   [datalevin.storage.entity :as entity]
   [datalevin.storage.indexing :as indexing]
   [datalevin.storage.metadata :as metadata]
   [datalevin.storage.options :as options
    :refer [apply-option-mutations async-secondary-index-option-keys
            normalize-ha-open-opts raw-persist-open-opts-key
            resolve-store-opts store-visible-opts sync-wal-runtime-opts!
            transact-opts transact-opts-raw]]
   [datalevin.storage.projection :as projection]
   [datalevin.storage.read :as reads]
   [datalevin.storage.registry :as registry]
   [datalevin.storage.scan :as scans
    :refer [av-entities ave-filter-bound-id-chunk ave-filter-tuple-id-chunk
            ave-tuples-scan-need-v
            ave-tuples-scan-need-v-vpred ave-tuples-scan-no-v
            ave-tuples-scan-no-v-vpred ave-tuples-parallel
            datom-pred->kv-pred ea->avg-buffer
            eav-filter-presence-chunk eav-scan-v-list-chunk eav-scan-v-multi*
            eav-scan-v-single* group-counts group-starts kv->datom
            ordered-parallel-list-chunks parallel-scan-participant-count
            retrieved->datom single-attrs? sort-tuples-by-eid
            sort-tuples-by-val sorted-distinct-tuple-values val-eq-filter-e*
            val-eq-scan-e* val-eq-scan-e-bound*
            ;; Resolved here by query-not-test in the sibling test project.
            #_{:clj-kondo/ignore [:unused-referred-var]}
            parallel-scan-participant-capacity]]
   [datalevin.storage.schema :as schemas
    :refer [init-attrs init-max-aid init-schema load-schema
            populated-attr? prepare-schema-update
            schema-update-required? transact-schema update-schema]]
   [datalevin.storage.schema-update :as schema-update]
   [datalevin.storage.secondary :as secondary
    :refer [search-domain-config vector-domain-config
            idoc-domain-indexing-opts]]
   [datalevin.storage.staging :as staging]
   [datalevin.storage.tuples :as tuples]
   [datalevin.storage.worker :as worker]
   [datalevin.storage.write :as write]
   [datalevin.tx-state.protocol :as protocol]
   [datalevin.util :as u :refer [raise]]
   [datalevin.validate :as vld]
   [datalevin.vector :as v])
  (:import
   [java.util List IdentityHashMap UUID]
   [datalevin.utl QueryKey$KeyMap]
   [java.util.concurrent.atomic AtomicReference]
   [java.util.concurrent.locks ReentrantReadWriteLock]
   [java.nio ByteBuffer]
   [java.lang AutoCloseable]
   [org.eclipse.collections.impl.list.mutable FastList]
   [org.eclipse.collections.impl.map.mutable.primitive LongObjectHashMap]
   [datalevin.datom Datom]
   [datalevin.query.snapshot SchemaView]
   [datalevin.storage.scan EavScanDimensions]
   [datalevin.interface IStore]
   [datalevin.bits Indexable]))

(declare with-open-opts close-store-resources!
         load-datoms-with-plan! load-datoms-with-tuples! commit-datoms-kv-plan!
         migrate-attr-values transfer transfer-current)

;; Retain the existing entry points for storage callers.
(def schema->rschema schemas/schema->rschema)
(def fulltext-index indexing/fulltext-index)
(def vector-index indexing/vector-index)
(def embedding-index indexing/embedding-index)
(def idoc-index indexing/idoc-index)
(def vpred scans/vpred)
(def embedding-provider access/embedding-provider)
(def search-engine-lookup access/search-engine-lookup)
(def vector-index-lookup access/vector-index-lookup)
(def embedding-index-lookup access/embedding-index-lookup)
(def idoc-index-lookup access/idoc-index-lookup)
(def embedding-domain-config secondary/embedding-domain-config)
(def async-idoc-domain? secondary/async-idoc-domain?)
(def embedding-index-by-domain secondary/embedding-index-by-domain)
(def prepare-embedding-plan secondary/prepare-embedding-plan)
(def prepare-secondary-index-plan secondary/prepare-secondary-index-plan)
(def secondary-index-jobs worker/secondary-index-jobs)
(def secondary-index-status worker/secondary-index-status)
(def process-secondary-index-jobs! worker/process-secondary-index-jobs!)
(def wait-for-secondary-index worker/wait-for-secondary-index)
(def ->SecondaryIndexWork worker/->SecondaryIndexWork)
(def enqueue-secondary-index-work! worker/enqueue-secondary-index-work!)
(def enqueue-secondary-index-work-if-needed!
  worker/enqueue-secondary-index-work-if-needed!)
;; Retain interned helpers used by sibling tests.
(def ^:private existing-store? options/existing-store?)
(def ^:private load-opts options/load-opts)
(def ^:private propagate-top-level-txlog-opts-to-kv-opts
  options/propagate-top-level-txlog-opts-to-kv-opts)

(def ^:dynamic ^:no-doc *enforce-blind-unique-inserts?* false)

(defn ^:no-doc shared-local-store-key
  "Create the local directory if needed and return its canonical registry key.
  Remote URIs and non-string inputs have no shared local key."
  [dir]
  (when (and (string? dir)
             (not (remote/dtlv-uri? dir)))
    (.getCanonicalPath ^java.io.File (u/file dir))))

(defn- current-shared-local-store
  [dir]
  (registry/current (shared-local-store-key dir)))

(defn- init-max-gt
  [lmdb]
  (or (when-let [gt (-> (get-first lmdb c/giants [:all-back] :id :ignore)
                        first)]
        (inc ^long gt))
      c/g0))

(defn- init-max-tx
  [lmdb]
  (or (get-value lmdb c/meta :max-tx :attr :long)
      c/tx0))

(defn stored-cardinality
  "Read the maintained AVE counter. Missing counters never trigger a scan."
  [lmdb aid]
  (get-value lmdb c/meta (card/count-key aid) :int-int :id))

(defn- init-state-sync-ms
  [lmdb]
  (long (or (get-value lmdb c/meta :last-modified :attr :long) 0)))

(defn- ensure-open-last-modified!
  ([lmdb]
   (ensure-open-last-modified! lmdb false))
  ([lmdb raw?]
   (when-not (get-value lmdb c/meta :last-modified :attr :long)
     (let [tx-data [(lmdb/kv-tx :put c/meta :last-modified
                                 (System/currentTimeMillis) :attr :long)]]
       (if raw?
         (kv/transact-kv-without-txlog! lmdb tx-data)
         (transact-kv lmdb tx-data))))))

(def ^:dynamic *parallel-list-scan?*
  "Whether a list storage operation may create its own parallel scan chunks."
  true)

(defn- scan-list-in-chunks
  ([lmdb ^List in f]
   (scan-list-in-chunks lmdb in (.size in) f))
  ([lmdb ^List in work-count f]
   (let [participants (if (or (lmdb/writing? lmdb)
                              (not *parallel-list-scan?*))
                        1
                        (parallel-scan-participant-count work-count))]
     (if (== 1 participants)
       (f in)
       (ordered-parallel-list-chunks in participants f)))))

(defn- eav-filter-presence-list*
  [lmdb ^List in eid-idx aid]
  (scan-list-in-chunks
    lmdb in
    (fn [chunk]
      (eav-filter-presence-chunk lmdb chunk eid-idx aid))))

(defn- scan-attrs-known? [schema attrs-v]
  (every? #(some? (:db/aid (schema (first %)))) attrs-v))

(defn- prepare-eav-reader
  [schema attrs-v pool]
  (cond
    (empty? attrs-v) nil
    ;; Every requested attribute is required by this scan's conjunction. A
    ;; missing schema entry proves it empty, before compiling numeric aid
    ;; arrays.
    (not (scan-attrs-known? schema attrs-v))
    (fn [_ _ _] (FastList.))
    :else
    (let [attr->aid   #(:db/aid (schema %))
          get-aid     (comp attr->aid first)
          attrs-v     (sort-by get-aid attrs-v)
          aids        (mapv get-aid attrs-v)
          na          (count aids)
          maps        (mapv peek attrs-v)
          nvs         (count (remove :skip? maps))
          skips       (boolean-array (map :skip? maps))
          preds       (object-array (map :pred maps))
          parallel?   (every? qpred/forkable-predicate? preds)
          has-fidx?   (boolean (some :fidx maps))
          cache-eids? (and (not has-fidx?)
                           (not-any? #(false? (:cache-eids? %)) maps))
          fidxs       (object-array (map :fidx maps))
          aids        (int-array aids)
          presence-only?
          (and (== 1 na)
               (zero? nvs)
               (aget ^booleans skips 0)
               (nil? (aget ^objects preds 0))
               (nil? (aget ^objects fidxs 0)))
          single?     (and (not presence-only?)
                           (single-attrs? schema attrs-v))
          lookup      (when (and pool
                                 single?
                                 parallel?)
                        (mapv first attrs-v))
          gcounts     (when (and (not presence-only?)
                                 (not single?))
                        (int-array (group-counts aids)))
          gstarts     (when gcounts (group-starts gcounts))]
      (fn [lmdb in eid-idx]
        (let [in (sort-tuples-by-eid in eid-idx)]
          (if presence-only?
            (eav-filter-presence-list* lmdb in eid-idx
                                       (long (aget ^ints aids 0)))
            (let [dimensions (EavScanDimensions. (int na) (int nvs)
                                                 (int eid-idx))
                  read? (and lookup
                             (not (lmdb/writing? lmdb)))
                  hit?  (and read?
                             (seq (:entries @pool)))
                  watch (when read? columns/*observe-lookup*)
                  scan-chunk
                  (fn [^List chunk]
                    (or (when hit?
                          (columns/lookup pool lmdb chunk eid-idx lookup
                                          preds fidxs skips nvs))
                        (let [record! (when (and watch
                                                 (>= (.size chunk) 128))
                                        (watch pool))
                              start   (when record! (System/nanoTime))
                              rows    (eav-scan-v-list-chunk
                                        lmdb chunk dimensions attrs-v single?
                                        aids preds fidxs skips cache-eids?
                                        gstarts gcounts)]
                          (when record!
                            (record! lookup chunk eid-idx
                                     (- (System/nanoTime) (long start))))
                          rows)))]
              ;; Generated predicates create independent chunk-local instances.
              ;; Opaque predicates stay serial.
              (if parallel?
                (scan-list-in-chunks lmdb in scan-chunk)
                (scan-chunk in)))))))))

(defn prepare-eav-scan-v-list
  "Compile schema-dependent EAV scan metadata. The returned reader accepts
  [lmdb tuples entity-column]. Rebuild it when the schema changes."
  [schema attrs-v]
  (prepare-eav-reader schema attrs-v nil))

(defn- parallel-ave-tuples
  "Scan a large AVE range in parallel chunks, passing their tuples to emit in
  index order. Return nil when it stays serial: a string posting scan tests
  distinct values instead, and writes stay serial."
  [lmdb schema attr val-ranges vpred get-v? emit]
  (when-let [props (schema attr)]
    (let [vt (idx/storage-type lmdb props)]
      (when (and *parallel-list-scan?*
                 (not (lmdb/writing? lmdb))
                 ;; Matches the posting-scan dispatch in ave-tuples.
                 (not (and vpred
                           (= vt :db.type/string)
                           (::qpred/value-scan (meta vpred))
                           (= val-ranges
                              [[[:closed c/v0] [:closed c/vmax]]]))))
        (ave-tuples-parallel lmdb (props :db/aid) vt val-ranges vpred
                             get-v? emit)))))

(defn- ave-filter-bound-id-list*
  [lmdb ^List in value-idx aid value-type bound-id]
  (scan-list-in-chunks
    lmdb in (sorted-distinct-tuple-values in value-idx)
    (fn [chunk]
      (ave-filter-bound-id-chunk
        lmdb chunk value-idx aid value-type bound-id))))

(defn- ave-filter-tuple-id-list*
  [lmdb ^List in value-idx entity-idx aid value-type]
  (scan-list-in-chunks
    lmdb in
    (fn [chunk]
      (ave-filter-tuple-id-chunk
        lmdb chunk value-idx entity-idx aid value-type))))

(def IStateSync access/IStateSync)
(def mark-state-current! access/mark-state-current!)
(def observed-state-sync-ms access/observed-state-sync-ms)
(def ensure-current! access/ensure-current!)
(def sync-giant-id! access/sync-giant-id!)
(def giant-id-for-write! access/giant-id-for-write!)

(defn maybe-ensure-current!
  [this]
  (if (inl/implements-protocol? IStateSync this)
    (ensure-current! this)
    this))

(deftype ^:no-doc WriteGroup
  [lmdb owner ^longs metadata ^FastList datom-batches ^objects attr-cache
   ^objects storage-context ^LongObjectHashMap scalar-pending
   ^boolean retain-cache-datoms?])

(def ^:dynamic *write-group* nil)

(def ^:dynamic *validate-secondary-indexing!*
  "Collector isolation check invoked before synchronous secondary mutation."
  nil)

(defn ^:no-doc current-write-group
  "Return bookkeeping for this thread's private writing handle, if grouped."
  [lmdb]
  (when-let [^WriteGroup group *write-group*]
    (when (and (lmdb/writing? lmdb)
               (identical? (datalevin.interface/kv-info lmdb)
                           (datalevin.interface/kv-info (.-lmdb group)))
               (identical? (Thread/currentThread) (.-owner group)))
      group)))

(defn ^:no-doc transaction-max-tx
  "The counter visible to this handle, including metadata awaiting a group
  flush."
  ^long [lmdb]
  (let [^WriteGroup group (current-write-group lmdb)
        pending           (if group (aget ^longs (.-metadata group) 0) -1)]
    (if (neg? pending) (long (init-max-tx lmdb)) pending)))

(defn ^:no-doc write-group
  "Create bookkeeping scoped to one native writing transaction. Retain immutable
  request vectors for pending resolution and, when needed, cache invalidation."
  ([lmdb] (write-group lmdb true))
  ([lmdb retain-cache-datoms?]
   {:pre [(lmdb/writing? lmdb)]}
   (let [context (staging/new-context)]
     (WriteGroup. lmdb (Thread/currentThread) (long-array [-1 0 0]) (FastList.)
                  (object-array 2) context (LongObjectHashMap. 8)
                  (boolean retain-cache-datoms?)))))

(defn ^:no-doc write-group-metadata
  "Return the final metadata pair for a native writing group."
  [^WriteGroup group]
  (let [^longs metadata (.-metadata group)
        tx-id           (aget metadata 0)]
    (when-not (neg? tx-id)
      (metadata/transaction-rows tx-id (aget metadata 1)))))

(defn ^:no-doc flush-write-group!
  "Stage the final metadata pair in the group's existing native transaction."
  [^WriteGroup group]
  (when-let [rows (write-group-metadata group)]
    (transact-kv (.-lmdb group) rows)))

(defn- merge-missing-idoc-indices
  [lmdb idoc-indices schema opts]
  (let [missing (into {}
                      (remove (fn [[domain _]]
                                (contains? idoc-indices domain)))
                      (init-idoc-domains schema opts))]
    (if (seq missing)
      (merge idoc-indices (init-idoc-indices lmdb missing))
      idoc-indices)))

(defprotocol ^:no-doc IStoreIdocIndices
  (store-idoc-indices [store]))

(defn analyze-attributes
  "Warm planner statistics for one attribute or all indexed user attributes."
  [store a sample ratio]
  (let [attrs (schema store)]
    (doseq [attr (if a [a] (keys attrs))
            :let [props (attrs attr)]
            :when (and (:db/aid props)
                       (not (:db/noindex props))
                       (or a (not (contains? c/implicit-schema attr))))]
      (ratio store attr)
      (sample store attr)))
  :done)

(defprotocol ^:no-doc IReadSchema
  (capture-read-schema [store rtx]
    "Return immutable schema metadata for the given native reader.")
  (live-schema [store])
  (live-attrs [store])
  (live-rschema [store]))

(defmacro ^:private with-read-schema [fields & body]
  (let [view (with-meta (gensym "view") {:tag 'SchemaView})]
    `(let [~view (snapshot/schema-view ~'lmdb)
           ~@(mapcat (fn [field]
                       (let [accessor (symbol (str ".-" field))]
                         [field `(if ~view (~accessor ~view) ~field)]))
                     fields)]
       ~@body)))

(defn- filtered-datom-range
  "Scan inclusive bounds in traversal order against one schema snapshot."
  [lmdb schema attrs index pred direction start end scan-range]
  (with-read-schema [schema attrs]
    (let [back? (identical? direction :closed-back)]
      (scan-range
        lmdb (index->dbi index)
        (datom-pred->kv-pred lmdb attrs index pred)
        [direction (index->k index lmdb schema start back?)
         (index->k index lmdb schema end (not back?))]
        (index->ktype index)
        [direction (index->v index lmdb schema start back?)
         (index->v index lmdb schema end (not back?))]
        (index->vtype index)))))

(defn- read-ea-first-value
  [lmdb schema e a decode]
  (let [native (kv/raw-lmdb lmdb)
        props  (schema a)
        aid    (:db/aid props)]
    (if (:datalog-prepare? (lmdb/request-context native))
      (when aid
        (cpp/read-resolution-value native lmdb e aid decode))
      (cd/with-snapshot lmdb
        (if (and (lmdb/writing? native)
                 (Thread/holdsLock (lmdb/write-txn native))
                 ;; Ordinary scalar decoding cannot reenter user codecs.
                 (case (:db/valueType props)
                   (:db.type/long :db.type/float :db.type/double
                    :db.type/boolean :db.type/string :db.type/keyword
                    :db.type/symbol :db.type/instant :db.type/uuid
                    :db.type/bytes :db.type/bigint :db.type/bigdec
                    :db.type/ref) true
                   false))
          (cpp/read-resolution-value native lmdb e aid decode)
          (when-let [bf (ea->avg-buffer lmdb e aid)]
            (decode lmdb bf)))))))

(defn ^:no-doc sample-ave-rows
  "Append sampled tuples and report the population and number drawn."
  [lmdb props out mcount ranges pred get-v? charge!]
  (let [aid   (:db/aid props)
        vt    (idx/storage-type lmdb props)
        visit (scans/ave-tuple-visitor lmdb out pred get-v?)]
    (scans/sample-ave-ranges
      lmdb aid vt ranges mcount c/init-exec-size-threshold
      charge! visit)))

(deftype Store [lmdb
                index-lmdb
                writer-indexes
                search-engines
                vector-indices
                embedding-indices
                ^:volatile-mutable idoc-indices
                embedding-providers
                column-pool
                ^AtomicReference read-opts
                ^:volatile-mutable writer-opts
                ^:volatile-mutable schema
                ^:volatile-mutable rschema
                ^:volatile-mutable attrs    ; aid -> attr
                ^AtomicReference read-schema
                ^:volatile-mutable max-aid
                ^:volatile-mutable max-gt
                ^:volatile-mutable giant-id-writer
                ^:volatile-mutable max-tx
                ^:volatile-mutable state-sync-ms
                write-txn
                ^ReentrantReadWriteLock lifecycle-lock
                ^clojure.lang.Volatile open-refs
                shared-dir-key]

  access/LocalStore

  (store-lmdb [_] lmdb)
  (store-read-lock [_] (.readLock lifecycle-lock))
  (store-current-tx [_] (transaction-max-tx lmdb))
  (store-dir-key [_] shared-dir-key)
  (store-refs [_] open-refs)

  access/SecondaryIndexes

  (search-engine-lookup [_]
    (secondary/index-lookup lmdb writer-indexes search-engines search/transfer))

  (vector-index-lookup [_]
    (secondary/index-lookup lmdb writer-indexes vector-indices v/transfer))

  (embedding-index-lookup [_]
    (secondary/index-lookup lmdb writer-indexes embedding-indices v/transfer))

  (idoc-index-lookup [_]
    (secondary/index-lookup lmdb writer-indexes idoc-indices idoc/transfer))

  (embedding-provider [this domain]
    (or (get-in (opts this) [:embedding-domain-providers domain])
        (embedding-providers domain)))

  (has-embedding-indices? [_] (boolean (seq embedding-indices)))

  idx/PreparationRead

  (preparation-first-v [_ e a]
    (with-read-schema [schema]
      (read-ea-first-value lmdb schema e a idx/avg-buffer->prepared-value)))

  IReadSchema

  (capture-read-schema [_ rtx]
    (let [revision (schemas/schema-revision-at lmdb rtx)
          cached   ^SchemaView (.get read-schema)]
      (if (and cached (== revision (.-revision cached)))
        cached
        (let [loaded  (schemas/load-schema-at lmdb rtx)
              live    schema
              schema* (if (= live loaded) live loaded)
              view    (SchemaView. revision schema* (init-attrs schema*)
                                   (schema->rschema schema*))]
          (when (or (nil? cached) (> revision (.-revision cached)))
            (.compareAndSet read-schema cached view))
          view))))

  (live-schema [_] schema)
  (live-attrs [_] attrs)
  (live-rschema [_] rschema)

  IStoreIdocIndices

  (store-idoc-indices [_] idoc-indices)

  IWriting

  (write-txn [_] write-txn)

  access/IStateSync

  (mark-state-current! [this last-modified-ms]
    (set! state-sync-ms (long (or last-modified-ms 0)))
    this)

  (observed-state-sync-ms [_] state-sync-ms)

  (sync-giant-id! [_]
    (set! max-gt (max (long max-gt) (long (init-max-gt lmdb)))))

  (giant-id-for-write! [this]
    (let [writer (when (lmdb/writing? lmdb) @write-txn)
          floor  (if writer (long (cpp/giant-id-floor writer)) 0)]
      ;; Multiple Store views can allocate inside the same native writer.
      (if (zero? floor)
        (sync-giant-id! this)
        (set! max-gt (max (long max-gt) floor)))
      (when writer
        (cpp/advance-giant-id-floor! writer max-gt))
      (set! giant-id-writer writer)
      max-gt))

  (ensure-current! [this]
    (when-not (or (snapshot/schema-view lmdb) (closed? this))
      (let [last-modified-ms (init-state-sync-ms lmdb)]
        (when (< ^long state-sync-ms ^long last-modified-ms)
          (let [schema* (load-schema lmdb)]
            ;; Data-only commits must retain schema identity so prepared
            ;; readers can keep their compiled attribute layouts.
            (when-not (= schema schema*)
              (set! schema schema*)
              (set! rschema (schema->rschema schema*))
              (set! attrs (init-attrs schema*))
              (set! max-aid (init-max-aid schema*))
              ;; Only a schema change can introduce new document domains, so
              ;; unchanged writes skip the schema-wide discovery.
              (set! idoc-indices
                    (merge-missing-idoc-indices lmdb idoc-indices schema*
                                                (opts this))))
            (mark-state-current! this last-modified-ms)))))
    this)

  IStore

  (opts [_]
    (or writer-opts
        (if-let [ctx (snapshot/scoped-reader lmdb)]
          ;; Read the options DBI once, even if the first lookup comes
          ;; after a commit or through another handle on this environment.
          (lmdb/read-index ctx c/opts
            (fn []
              (let [pinned (store-visible-opts (load-opts lmdb))
                    live   (.get read-opts)]
                ;; Preserve plan identity when the options are unchanged.
                (if (= pinned live) live pinned)))
            identity)
          (.get read-opts))))

  (assoc-opt [this k v]
    (i/assoc-opts this {k v}))

  (assoc-opts [this kvs]
    (lmdb/assert-writable! lmdb)
    (locking (lmdb/write-txn lmdb)
      (let [current  (opts this)
            new-opts (apply-option-mutations current kvs)]
        (vld/validate-ha-store-opts new-opts)
        (if (= current new-opts)
          current
          (let [res (transact-opts lmdb new-opts)]
            (if writer-opts
              (set! writer-opts new-opts)
              (.set read-opts new-opts))
            (when (contains? kvs :columnar-memory-mib)
              (columns/configure! column-pool new-opts))
            (when (some async-secondary-index-option-keys
                        (map c/canonical-wal-option-key (keys kvs)))
              (enqueue-secondary-index-work! this))
            res)))))

  (db-name [this] (:db-name (opts this)))

  (dir [_] (env-dir lmdb))

  (close [this]
    (when (registry/release! this)
      (close-store-resources! this))
    nil)

  (closed? [_] (or (zero? (long @open-refs)) (closed-kv? lmdb)))

  (last-modified [_]
    (if-let [^WriteGroup group (current-write-group lmdb)]
      (let [^longs metadata (.-metadata group)]
        (if (neg? (aget metadata 0))
          (get-value lmdb c/meta :last-modified :attr :long)
          (aget metadata 1)))
      (get-value lmdb c/meta :last-modified :attr :long)))

  (max-gt [_] max-gt)

  (advance-max-gt [_]
    (let [next-id (inc ^long max-gt)]
      (set! max-gt next-id)
      (when giant-id-writer
        (cpp/advance-giant-id-floor! giant-id-writer next-id))
      next-id))

  (max-tx [_]
    ;; A concurrent commit can advance the allocator past a pending overlay.
    (if (snapshot/revision lmdb) (transaction-max-tx lmdb) max-tx))

  (advance-max-tx [_] (set! max-tx (inc ^long max-tx)))

  (max-aid [_] max-aid)

  (schema [_] (with-read-schema [schema] schema))

  (schema-snapshot [_] (schemas/schema-snapshot lmdb))

  (rschema [_] (with-read-schema [rschema] rschema))

  (set-schema [this new-schema]
    (if-not (lmdb/writing? lmdb)
      ;; Route direct callers through the same serialized, atomic operation.
      (datalevin.interface/set-schema this new-schema nil nil)
      (let [new-schema (prepare-schema-update schema new-schema)]
        (when (seq new-schema)
          (vld/validate-schema (merge schema new-schema))
          (cd/validate-schema! lmdb (merge schema new-schema)))
        (doseq [[attr new] new-schema
                :let       [old (schema attr)]
                :when      old]
          (schema-update/check this attr old new))
        (doseq [[attr new] new-schema
                :let       [old (schema attr)]
                :when      old
                :let       [old-vt (value-type old)
                            new-vt (value-type new)]
                :when      (and (identical? old-vt :data)
                                (not (identical? new-vt :data)))]
          ;; Re-encode stored values before persisting schema change.
          (migrate-attr-values this attr new-vt))
        (when (schema-update-required? schema new-schema)
          ;; `new-schema` is already the complete effective definition for
          ;; every updated attribute. Persist it directly so an explicitly
          ;; retracted property is not reintroduced by applying the patch a
          ;; second time.
          (transact-schema lmdb (update-schema schema new-schema))
          (set! schema (load-schema lmdb))
          (set! rschema (schema->rschema schema))
          (set! attrs (init-attrs schema))
          (set! max-aid (init-max-aid schema))
          (mark-state-current! this (init-state-sync-ms lmdb)))
        schema)))

  (set-schema [this schema-update del-attrs rename-map]
    (.set-schema this schema-update del-attrs rename-map nil))

  (set-schema [this schema-update del-attrs rename-map expected-revision]
    ;; Keep the LMDB write lock through commit and in-memory state adoption.
    ;; The nested lock taken by with-transaction-kv is reentrant.
    (locking (lmdb/write-txn lmdb)
      (let [check-revision!
            (fn [kv]
              (when (some? expected-revision)
                (let [actual (metadata/schema-revision kv)]
                  (when-not (= expected-revision actual)
                    (raise "Schema revision has changed"
                           {:error :schema/revision-conflict
                            :expected expected-revision :actual actual})))))
            _        (check-revision! lmdb)
            prepared (prepare-schema-update (load-schema lmdb) schema-update)
            _        (cd/validate-schema! lmdb prepared)
            _        (cd/initialize! lmdb prepared)
            committed-state
            (volatile! nil)
            result
            (lmdb/with-transaction-kv [tx-lmdb lmdb]
              (check-revision! tx-lmdb)
              (let [tx-store (transfer-current this tx-lmdb)
                    result   (schema-update/apply-schema-update!
                               tx-store schema-update del-attrs rename-map)]
                (vreset! committed-state
                         {:schema  result
                          :revision (metadata/schema-revision tx-lmdb)
                          :max-aid (datalevin.interface/max-aid tx-store)
                          :max-gt  (datalevin.interface/max-gt tx-store)})
                result))
            {schema*  :schema
             max-aid* :max-aid
             max-gt*  :max-gt}
            @committed-state]
        (set! schema schema*)
        (set! rschema (schema->rschema schema*))
        (set! attrs (init-attrs schema*))
        (set! max-aid (max ^long max-aid ^long max-aid*))
        (set! max-gt (max ^long max-gt ^long max-gt*))
        ;; Opening a new idoc domain creates auxiliary DBIs, which must happen
        ;; only after the outermost LMDB write transaction has committed.
        (when-not (lmdb/writing? lmdb)
          (set! idoc-indices
                (merge-missing-idoc-indices lmdb idoc-indices schema*
                                            (opts this))))
        (mark-state-current! this (init-state-sync-ms lmdb))
        (if (some? expected-revision)
          (select-keys @committed-state [:schema :revision])
          result))))

  (attrs [_] (with-read-schema [attrs] attrs))

  (index-attr [this attr]
    (vld/validate-attr attr 'index-attr)
    (when (vld/definition? (schema attr))
      (raise "Schema definitions have no native index"
             {:error :schema/definition-not-attribute :attribute attr}))
    (locking (lmdb/write-txn lmdb)
      (if-not (lmdb/writing? lmdb)
        (let [result (lmdb/with-transaction-kv [tx-lmdb lmdb]
                       (i/index-attr (transfer-current this tx-lmdb) attr))]
          (set! schema result)
          (set! rschema (schema->rschema result))
          (set! attrs (init-attrs result))
          (set! max-aid (init-max-aid result))
          (mark-state-current! this (init-state-sync-ms lmdb))
          result)
        (let [current-schema (load-schema lmdb)]
          ;; Explicit transactions may start from an older connection wrapper.
          ;; Preserve every schema property committed before this write lock.
          (when-not (= schema current-schema)
            (set! schema current-schema)
            (set! rschema (schema->rschema schema))
            (set! attrs (init-attrs schema))
            (set! max-aid (init-max-aid schema)))
          (if-let [props (schema attr)]
            (if-not (:db/noindex props)
              schema
              (let [aid        (:db/aid props)
                    txs        (FastList.)
                    batch-size (max 1 (long c/*fill-db-batch-size*))
                    props      (dissoc props :db/noindex)]
                ;; Copy encoded AVGs, preserving giant IDs and custom
                ;; references.
                ;; Both the backfill and schema publication share this write
                ;; txn.
                (i/visit-list-range
                  lmdb c/eav
                  (fn [kv]
                    (let [^ByteBuffer avg (lmdb/v kv)]
                      (when (= aid (.getInt avg 0))
                        (.add txs (lmdb/kv-tx :put c/ave
                                              (b/read-buffer avg :raw)
                                              (b/read-buffer (lmdb/k kv) :id)
                                              :raw :id))
                        (when (>= (.size txs) batch-size)
                          (transact-kv lmdb txs)
                          (.clear txs)))))
                  [:all] :id [:all] :avg)
                (.add txs (lmdb/kv-tx :put c/schema attr props :attr :data))
                (schemas/transact-schema-txs lmdb txs)
                (set! schema (assoc schema attr props))
                (set! rschema (schema->rschema schema))
                (mark-state-current! this (init-state-sync-ms lmdb))
                schema))
            (raise "Cannot index missing attribute " attr
                   {:error :schema/missing-attribute :attribute attr}))))))

  (init-max-eid [_]
    (let [e (volatile! c/e0)]
      (scan/visit-key-range
        lmdb c/eav
        (fn [eid]
          (vreset! e eid)
          :datalevin/terminate-visit)
        [:all-back] :id false)
      @e))

  (swap-attr [this attr f]
    (.swap-attr this attr f nil nil))
  (swap-attr [this attr f x]
    (.swap-attr this attr f x nil))
  (swap-attr [this attr f x y]
    (locking (lmdb/write-txn lmdb)
      (when-not (lmdb/writing? lmdb) (ensure-current! this))
      (when (vld/definition? (schema attr))
        (raise "Schema definitions must be updated through schema operations"
               {:error :schema/definition-not-attribute :attribute attr}))
      (let [o (or (schema attr)
                  (let [m {:db/aid max-aid}]
                    (set! max-aid (inc ^long max-aid))
                    m))
            p (cond
                (and x
                     y) (f o x y)
                x         (f o x)
                :else     (f o))]
        (schema-update/check this attr o p)
        (transact-schema lmdb {attr p})
        (set! schema (assoc schema attr p))
        (set! rschema (schema->rschema schema))
        (set! attrs (assoc attrs (p :db/aid) attr))
        (mark-state-current! this (init-state-sync-ms lmdb))
        p)))

  (del-attr [this attr]
    (locking (lmdb/write-txn lmdb)
      (when-not (lmdb/writing? lmdb) (ensure-current! this))
      (if-let [props (schema attr)]
        (do
          (vld/validate-attr-deletable
            (populated-attr? this attr))
          (let [aid (props :db/aid)]
            (schemas/transact-schema-txs
              lmdb [(lmdb/kv-tx :del c/schema attr :attr)])
            (set! schema (dissoc schema attr))
            (set! rschema (schema->rschema schema))
            (set! attrs (dissoc attrs aid))
            (mark-state-current! this (init-state-sync-ms lmdb))
            attrs))
        attrs)))

  (rename-attr [this attr new-attr]
    (locking (lmdb/write-txn lmdb)
      (when-not (lmdb/writing? lmdb) (ensure-current! this))
      (let [props     (schema attr)
            new-props (schema new-attr)]
        (cond
          (= attr new-attr)
          attrs

          (and props
               new-props)
          (raise "Cannot rename attribute: target already exists"
                   {:error     :schema/rename-conflict
                    :attribute attr
                    :target    new-attr})

          props
          (do
            (schemas/transact-schema-txs
              lmdb [(lmdb/kv-tx :del c/schema attr :attr)
                    (lmdb/kv-tx :put c/schema new-attr props :attr)])
            (set! schema (-> schema (dissoc attr) (assoc new-attr props)))
            (set! rschema (schema->rschema schema))
            (when-some [aid (:db/aid props)]
              (set! attrs (assoc attrs aid new-attr)))
            (mark-state-current! this (init-state-sync-ms lmdb))
            attrs)

          ;; A replay after a successful rename sees only the target.
          new-props
          attrs

          :else
          (raise "Cannot rename missing attribute"
                   {:error     :schema/missing-attribute
                    :attribute attr
                    :target    new-attr})))))

  (datom-count [_ index]
    (entries lmdb (if (string? index) index (index->dbi index))))

  (load-datoms [this datoms]
    (if (and (seq (:db/tupleAttrs rschema))
             (seq datoms))
      (locking write-txn
        (let [[result tx-store] (load-datoms-with-tuples! this datoms)]
          (set! schema (datalevin.interface/schema tx-store))
          (set! rschema (datalevin.interface/rschema tx-store))
          (set! attrs (datalevin.interface/attrs tx-store))
          (set! max-aid (datalevin.interface/max-aid tx-store))
          (set! max-gt (datalevin.interface/max-gt tx-store))
          (set! max-tx (datalevin.interface/max-tx tx-store))
          (mark-state-current! this (observed-state-sync-ms tx-store))
          result))
      (load-datoms-with-plan! this datoms)))

  (fetch [_ datom]
    (with-read-schema [schema attrs]
      (cd/with-snapshot lmdb
        (let [[kr [_ lv :as vr]] (reads/eav-range lmdb schema datom datom)
              ds                 (mapv #(retrieved->datom lmdb attrs %)
                                       (list-range lmdb c/eav kr :id vr :avg))]
          (if (and (some? (:v datom))
                   (or (b/giant? lv)
                       (cd/custom-type? (:db/valueType (schema (:a datom))))))
            (filterv #(write/value-equal? (:v datom) (:v %)) ds)
            ds)))))

  (populated? [_ index low-datom high-datom]
    (with-read-schema [schema]
      (let [^Datom low-datom  low-datom
            ^Datom high-datom high-datom
            e                 (.-e low-datom)
            a                 (.-a low-datom)]
        (if (and (identical? index :eav)
                 (== e (.-e high-datom))
                 (keyword? a)
                 (= a (.-a high-datom))
                 (identical? (.-v low-datom) c/v0)
                 (identical? (.-v high-datom) c/vmax))
          (when (ea->avg-buffer schema lmdb e a) true)
          (let [lk (index->k index lmdb schema low-datom false)
                hk (index->k index lmdb schema high-datom true)
                lv (index->v index lmdb schema low-datom false)
                hv (index->v index lmdb schema high-datom true)]
            (list-range-first
              lmdb (index->dbi index)
              [:closed lk hk] (index->ktype index)
              [:closed lv hv] (index->vtype index)))))))

  (size [_ index low-datom high-datom]
    (with-read-schema [schema]
      (list-range-count
        lmdb (index->dbi index)
        [:closed
         (index->k index lmdb schema low-datom false)
         (index->k index lmdb schema high-datom true)] (index->ktype index))))

  (e-size [_ e] (list-count lmdb c/eav e :id))

  (a-size [this a]
    (with-read-schema [schema]
      (if (:db/aid (schema a))
        (when-not (.closed? this)
          (key-range-list-count
            lmdb c/ave
            [:closed
             (datom->indexable lmdb schema (d/datom c/e0 a nil) false)
             (datom->indexable lmdb schema (d/datom c/emax a nil) true)] :avg))
        0)))

  ;; Read the native population and sampled ranks on one revision.
  (e-sample [this a]
    (cd/with-snapshot lmdb
      (.sample-ave-tuples-list this a (.a-size this a)
                               [[[:closed c/v0] [:closed c/vmax]]] nil false)))

  (default-ratio [this a]
    (with-read-schema [schema]
      (let [{:db/keys [aid unique noindex]} (schema a)]
        (if (or unique noindex (nil? aid))
          1.0
          (cd/with-snapshot lmdb
            (if-some [n (stored-cardinality lmdb aid)]
              (if (zero? (long n)) 1.0 (/ (double (.a-size this a)) (long n)))
              (scans/legacy-fanout lmdb schema a (.a-size this a))))))))

  (analyze [this a]
    (analyze-attributes this a i/e-sample i/default-ratio))

  (v-size [_ v]
    (with-read-schema [schema]
      (reduce-kv
        (fn [total _ props]
          (if (identical? (:db/valueType props) :db.type/ref)
            (let [aid (:db/aid props)
                  vt  (idx/storage-type lmdb props)]
              (+ ^long total
                 ^long (list-count
                         lmdb c/ave (b/indexable nil aid v vt c/gmax) :avg)))
            total))
        0 schema)))

  (av-size [_ a v]
    (with-read-schema [schema]
      (if (cd/custom-type? (:db/valueType (schema a)))
        (count (av-entities lmdb schema a v))
        (let [key (datom->indexable lmdb schema (d/datom c/e0 a v) false)]
          (if (b/giant? key)
            (scans/scan-giant-av lmdb list-range-filter-count key)
            (list-count lmdb c/ave key :avg))))))

  (av-range-size ^long [_ a lv hv]
    (with-read-schema [schema]
      (key-range-list-count
        lmdb c/ave
        [:closed
         (datom->indexable lmdb schema (d/datom c/e0 a lv) false)
         (datom->indexable lmdb schema (d/datom c/emax a hv) true)]
        :avg)))

  (cardinality [_ a]
    (with-read-schema [schema]
      (let [props (schema a)
            aid   (:db/aid props)]
        (if (and aid
                 (not (:db/noindex props)))
          (or (stored-cardinality lmdb aid)
              ;; Existing databases acquire a counter on the first write.
              (key-range-count
                lmdb c/ave
                [:closed
                 (datom->indexable lmdb schema (d/datom c/e0 a nil) false)
                 (datom->indexable lmdb schema (d/datom c/emax a nil) true)]
                :avg))
          0))))

  (head [this index low-datom high-datom]
    (with-read-schema [attrs]
      (cd/with-snapshot lmdb
        (retrieved->datom lmdb attrs
                          (.populated? this index low-datom high-datom)))))

  (tail [_ index high-datom low-datom]
    (with-read-schema [schema attrs]
      (cd/with-snapshot lmdb
        (retrieved->datom
          lmdb attrs
          (list-range-first
            lmdb (index->dbi index)
            [:closed-back (index->k index lmdb schema high-datom true)
             (index->k index lmdb schema low-datom false)] (index->ktype index)
            [:closed-back
             (index->v index lmdb schema high-datom true)
             (index->v index lmdb schema low-datom false)]
            (index->vtype index))))))

  (slice [_ index low-datom high-datom]
    (with-read-schema [schema attrs]
      (cd/with-snapshot lmdb
        (mapv #(retrieved->datom lmdb attrs %)
              (list-range
                lmdb (index->dbi index)
                [:closed (index->k index lmdb schema low-datom false)
                 (index->k index lmdb schema high-datom true)]
                (index->ktype index)
                [:closed (index->v index lmdb schema low-datom false)
                 (index->v index lmdb schema high-datom true)]
                (index->vtype index))))))
  (slice [_ index low-datom high-datom n]
    (with-read-schema [schema attrs]
      (cd/with-snapshot lmdb
        (mapv #(retrieved->datom lmdb attrs %)
              (scan/list-range-first-n
                lmdb (index->dbi index) n
                [:closed (index->k index lmdb schema low-datom false)
                 (index->k index lmdb schema high-datom true)]
                (index->ktype index)
                [:closed (index->v index lmdb schema low-datom false)
                 (index->v index lmdb schema high-datom true)]
                (index->vtype index))))))

  (rslice [_ index high-datom low-datom]
    (with-read-schema [schema attrs]
      (cd/with-snapshot lmdb
        (mapv #(retrieved->datom lmdb attrs %)
              (list-range
                lmdb (index->dbi index)
                [:closed-back (index->k index lmdb schema high-datom true)
                 (index->k index lmdb schema low-datom false)]
                (index->ktype index)
                [:closed-back (index->v index lmdb schema high-datom true)
                 (index->v index lmdb schema low-datom false)]
                (index->vtype index))))))
  (rslice [_ index high-datom low-datom n]
    (with-read-schema [schema attrs]
      (cd/with-snapshot lmdb
        (mapv #(retrieved->datom lmdb attrs %)
              (list-range-first-n
                lmdb (index->dbi index) n
                [:closed-back (index->k index lmdb schema high-datom true)
                 (index->k index lmdb schema low-datom false)]
                (index->ktype index)
                [:closed-back(index->v index lmdb schema high-datom true)
                 (index->v index lmdb schema low-datom false)]
                (index->vtype index))))))

  (e-datoms [_ e]
    (with-read-schema [attrs]
      (cd/with-snapshot lmdb
        (mapv #(kv->datom lmdb attrs e %)
              (get-list lmdb c/eav e :id :avg)))))

  (e-first-datom [_ e]
    (with-read-schema [attrs]
      (cd/with-snapshot lmdb
        (when-let [avg (get-value lmdb c/eav e :id :avg true)]
          (kv->datom lmdb attrs e avg)))))

  (av-datoms [_ a v]
    (with-read-schema [schema]
      (mapv #(d/datom % a v) (av-entities lmdb schema a v))))

  (av-first-e [_ a v]
    (with-read-schema [schema]
      (if (cd/custom-type? (:db/valueType (schema a)))
        (first (av-entities lmdb schema a v))
        (let [^Indexable i
              (datom->indexable lmdb schema (d/datom c/e0 a v) false)]
          (if (b/giant? i)
            (scans/scan-giant-av lmdb list-range-some i)
            (get-value lmdb c/ave i :avg :id true))))))

  (av-first-datom [this a v]
    (when-let [e (.av-first-e this a v)] (d/datom e a v)))

  (ea-first-datom [_ e a]
    (with-read-schema [schema]
      (cd/with-snapshot lmdb
        (when-let [bf (ea->avg-buffer schema lmdb e a)]
          (idx/avg-buffer->datom lmdb bf e a)))))

  (ea-first-v [_ e a]
    (with-read-schema [schema]
      (read-ea-first-value lmdb schema e a idx/avg-buffer->v)))

  (v-datoms [_ v]
    (with-read-schema [schema rschema]
      (mapcat
        (fn [attr]
          (let [props (schema attr)
                aid   (:db/aid props)
                vt    (idx/storage-type lmdb props)]
            (when-let [es (not-empty (get-list
                                       lmdb c/ave
                                       (b/indexable nil aid v vt c/gmax)
                                       :avg :id))]
              (map #(d/datom % attr v) es))))
        (:db.type/ref rschema))))

  (size-filter [_ index pred low-datom high-datom]
    (with-read-schema [schema attrs]
      (list-range-filter-count
        lmdb (index->dbi index)
        (if (nil? pred)
          (constantly true)
          (datom-pred->kv-pred lmdb attrs index pred))
        [:closed (index->k index lmdb schema low-datom false)
         (index->k index lmdb schema high-datom true)] (index->ktype index)
        [:closed (index->v index lmdb schema low-datom false)
         (index->v index lmdb schema high-datom true)] (index->vtype index)
        true)))

  (head-filter [_ index pred low-datom high-datom]
    (filtered-datom-range lmdb schema attrs index pred
                          :closed low-datom high-datom list-range-some))

  (tail-filter [_ index pred high-datom low-datom]
    (filtered-datom-range lmdb schema attrs index pred
                          :closed-back high-datom low-datom list-range-some))

  (slice-filter [_ index pred low-datom high-datom]
    (filtered-datom-range lmdb schema attrs index pred
                          :closed low-datom high-datom list-range-keep))

  (rslice-filter [_ index pred high-datom low-datom]
    (filtered-datom-range lmdb schema attrs index pred
                          :closed-back high-datom low-datom list-range-keep))

  (ave-tuples [store out attr val-range]
    (.ave-tuples store out attr val-range nil false nil))
  (ave-tuples [store out attr val-range vpred]
    (.ave-tuples store out attr val-range vpred false nil))
  (ave-tuples [store out attr val-range vpred get-v?]
    (.ave-tuples store out attr val-range vpred get-v? nil))
  (ave-tuples [_ out attr val-ranges vpred get-v? indices]
    (with-read-schema [schema]
      (when-let [props (schema attr)]
        (or
          ;; A pipe receives each chunk as soon as the chunks before it have.
          (and (nil? indices)
               (parallel-ave-tuples lmdb schema attr val-ranges vpred get-v?
                                    #(p/add-batch out %)))
          (let [aid (props :db/aid)
                vt  (idx/storage-type lmdb props)]
            (cond
              (and vpred
                   (nil? indices)
                   (= vt :db.type/string)
                   (::qpred/value-scan (meta vpred))
                   (= val-ranges [[[:closed c/v0] [:closed c/vmax]]]))
              (scans/string-posting-scan lmdb out aid vpred get-v?)

              (and get-v?
                   vpred)
              (ave-tuples-scan-need-v-vpred lmdb out vpred aid vt val-ranges
                                            indices)
              vpred
              (ave-tuples-scan-no-v-vpred lmdb out vpred aid vt val-ranges
                                          indices)
              get-v?
              (ave-tuples-scan-need-v lmdb out aid vt val-ranges indices)
              :else
              (ave-tuples-scan-no-v lmdb out aid vt val-ranges indices)))))))

  (ave-tuples-list [store attr val-ranges vpred get-v?]
    (let [out (FastList.)]
      (.ave-tuples store out attr val-ranges vpred get-v? nil)
      (p/remove-end-scan out)
      out))

  (sample-ave-tuples [_ out attr mcount val-ranges vpred get-v?]
    (when mcount
      (with-read-schema [schema]
        (when-let [props (schema attr)]
          (sample-ave-rows lmdb props out mcount val-ranges vpred get-v? nil))
        (p/remove-end-scan out))))

  (sample-ave-tuples-list [store attr mcount val-ranges vpred get-v?]
    (let [out (FastList. (int c/init-exec-size-threshold))]
      (.sample-ave-tuples store out attr mcount val-ranges vpred get-v?)
      out))

  (eav-scan-v
    [_ in out eid-idx attrs-v]
    (with-read-schema [schema]
      (if (and (seq attrs-v)
               (scan-attrs-known? schema attrs-v))
        (let [attr->aid   #(:db/aid (schema %))
              get-aid     (comp attr->aid first)
              attrs-v     (sort-by get-aid attrs-v)
              aids        (mapv get-aid attrs-v)
              maps        (mapv peek attrs-v)
              dimensions  (EavScanDimensions. (count aids)
                                              (count (remove :skip? maps))
                                              (int eid-idx))
              skips       (boolean-array (map :skip? maps))
              ;; Streaming callers can run independent ranges of the same step.
              preds       (object-array (map (comp qpred/fork-predicate :pred)
                                             maps))
              has-fidx?   (boolean (some :fidx maps))
              cache-eids? (and (not has-fidx?)
                               (not-any? #(false? (:cache-eids? %)) maps))
              fidxs       (object-array (map :fidx maps))
              aids        (int-array aids)
              seen        (when cache-eids? (LongObjectHashMap.))
              dbi-name    c/eav]
          (scan/scan lmdb dbi-name
            (with-open [^AutoCloseable iter
                        (lmdb/val-iterator
                          (lmdb/iterate-list-val-full dbi rtx cur))]
              (if (single-attrs? schema attrs-v)
                (loop [tuple (p/produce in)]
                  (when tuple
                    (eav-scan-v-single* lmdb iter dimensions out tuple
                                        seen aids preds fidxs skips)
                    (recur (p/produce in))))
                (let [gcounts (group-counts aids)
                      gstarts ^ints (group-starts gcounts)
                      gcounts (int-array gcounts)]
                  (loop [tuple (p/produce in)]
                    (when tuple
                      (eav-scan-v-multi* lmdb iter dimensions out tuple
                                         seen aids preds fidxs skips gstarts
                                         gcounts)
                      (recur (p/produce in)))))))
            (raise "Fail to eav-scan-v: " e
                     {:eid-idx eid-idx :attrs-v attrs-v})))
        ;; Drain a pipe even when a missing attribute makes the result empty,
        ;; so its producer can complete without waiting on an unread batch.
        (loop []
          (when (p/produce in)
            (recur))))))

  (eav-scan-v-list [_ in eid-idx attrs-v]
    (with-read-schema [schema]
      (when-let [reader (prepare-eav-reader schema attrs-v column-pool)]
        (reader lmdb in eid-idx))))

  (val-eq-scan-e [_ in out v-idx attr]
    (with-read-schema [schema]
      (if attr
        (when-let [props (schema attr)]
          (let [vt       (idx/storage-type lmdb props)
                aid      (props :db/aid)
                seen     (QueryKey$KeyMap.)
                dbi-name c/ave]
            (scan/scan lmdb dbi-name
              (with-open [^AutoCloseable iter
                          (lmdb/val-iterator
                            (lmdb/iterate-list-val-full dbi rtx cur))]
                (loop [^objects tuple (p/produce in)]
                  (when tuple
                    (let [v (aget tuple v-idx)]
                      (val-eq-scan-e* lmdb iter out tuple seen aid v vt)
                      (recur (p/produce in))))))
              (raise "Fail to val-eq-scan-e: " e {:v-idx v-idx :attr attr}))))
        (loop []
          (when (p/produce in)
            (recur))))))

  (val-eq-scan-e-list [_ in v-idx attr]
    (with-read-schema [schema]
      (when attr
        (when-let [props (schema attr)]
          (scans/scan-postings lmdb in v-idx attr (:db/aid props)
                               (idx/storage-type lmdb props) nil)))))

  (val-eq-scan-e [_ in out v-idx attr bound]
    (with-read-schema [schema]
      (if attr
        (when-let [props (schema attr)]
          (let [vt       (idx/storage-type lmdb props)
                aid      (props :db/aid)
                dbi-name c/ave]
            (scan/scan lmdb dbi-name
              (loop [^objects tuple (p/produce in)]
                (when tuple
                  (let [v (aget tuple v-idx)]
                    (val-eq-scan-e-bound*
                      lmdb rtx cur out tuple aid v vt bound)
                    (recur (p/produce in)))))
              (raise "Fail to val-eq-scan-e-bound: " e
                       {:v-idx v-idx :attr attr}))))
        (loop []
          (when (p/produce in)
            (recur))))))

  (val-eq-scan-e-list [_ in v-idx attr bound]
    (with-read-schema [schema]
      (when attr
        (when-let [props (schema attr)]
          (let [vt  (idx/storage-type lmdb props)
                in  (sort-tuples-by-val in v-idx vt)
                aid (props :db/aid)]
            (ave-filter-bound-id-list*
              lmdb in v-idx aid vt bound))))))

  (val-eq-filter-e [_ in out v-idx attr f-idx]
    (with-read-schema [schema]
      (if attr
        (when-let [props (schema attr)]
          (let [vt       (idx/storage-type lmdb props)
                dbi-name c/ave
                aid      (props :db/aid)]
            (scan/scan lmdb dbi-name
              (loop [^objects tuple (p/produce in)]
                (when tuple
                  (let [old-e (aget tuple f-idx)
                        v     (aget tuple v-idx)]
                    (val-eq-filter-e*
                      lmdb rtx cur out tuple aid v vt old-e)
                    (recur (p/produce in)))))
              (raise "Fail to val-eq-filter-e: " e
                       {:v-idx v-idx :attr attr}))))
        (loop []
          (when (p/produce in)
            (recur))))))

  (val-eq-filter-e-list [_ in v-idx attr f-idx]
    (with-read-schema [schema]
      (when attr
        (when-let [props (schema attr)]
          (let [vt  (idx/storage-type lmdb props)
                in  (sort-tuples-by-val in v-idx vt)
                aid (props :db/aid)]
            (ave-filter-tuple-id-list*
              lmdb in v-idx f-idx aid vt)))))))

(defmacro ^:private make-store
  "Build a Store from a literal field map without allocating the map at runtime.
   Keys mirror the `Store` deftype fields."
  [fields]
  (assert (map? fields) "make-store requires a literal field map")
  (let [{:keys [lmdb index-lmdb writer-indexes
               search-engines vector-indices embedding-indices idoc-indices
               embedding-providers column-pool read-opts writer-opts
               schema rschema
               attrs read-schema max-aid max-gt
               max-tx state-sync-ms write-txn lifecycle-lock
               open-refs shared-dir-key]} fields]
    `(Store. ~lmdb ~(or index-lmdb lmdb) ~writer-indexes
             ~search-engines ~vector-indices ~embedding-indices ~idoc-indices
             ~embedding-providers ~column-pool ~read-opts ~writer-opts
             ~schema ~rschema
             ~attrs ~(or read-schema `(AtomicReference.)) ~max-aid
             ~max-gt nil ~max-tx ~state-sync-ms ~write-txn
             ~lifecycle-lock ~(or open-refs `(volatile! 1)) ~shared-dir-key)))

(defn ^:no-doc select-entities
  "Project scalar attributes for resolved IDs in input order with one EAV
  cursor."
  ([^Store store ids names aids id?]
   (entity/select-entities (.-lmdb store) ids names aids id?))
  ([^Store store ids names aids id? decode]
   (entity/select-entities (.-lmdb store) ids names aids id? decode))
  ([^Store store ids names aids id? decode slots]
   (entity/select-entities (.-lmdb store) ids names aids id? decode slots)))

(def ea-first-v-reader reads/ea-first-v-reader)
(def ref-attr-adjacency reads/ref-attr-adjacency)
(def ea-tuples reads/ea-tuples)
(def ev-tuples reads/ev-tuples)
(def e-tuples reads/e-tuples)
(def av-tuples reads/av-tuples)
(def a-tuples reads/a-tuples)
(def v-tuples reads/v-tuples)
(def all-tuples reads/all-tuples)
(def write-entity! projection/write-entity!)
(def prepare-tuple-writer projection/prepare-tuple-writer)
(def prepare-encoded-field-reader projection/prepare-encoded-field-reader)
(def batch-count-size? counts/batch-count-size?)
(def long-key-access? counts/long-key-access?)
(def entity-widths counts/entity-widths)
(def long-key-batch-counts counts/long-key-batch-counts)
(def long-key-fanout-summary-into counts/long-key-fanout-summary-into)
(def long-key-fanout-summary counts/long-key-fanout-summary)

(defn migrate-attr-values
  "Re-encode all datoms for `attr` from :data (untyped) to `new-vt`.
   Validates every value can be coerced first. Deletes old datoms with
   the old :data encoding, then inserts new datoms with the new typed
   encoding, all in a single atomic `transact-kv` call."
  [^Store store attr new-vt]
  (locking (.-write-txn store)
    (giant-id-for-write! store)
    (schema-update/migrate-attr-values! store attr new-vt)))

(defn ^:no-doc async-idoc-cache-token
  "Track worker progress independently of source transactions for query
  caching."
  [^Store store]
  (when (seq (store-idoc-indices store))
    (not-empty
      (reduce-kv (fn [versions domain index]
                   (if (async-idoc-domain? store domain)
                     (assoc versions domain (idoc/index-version index))
                     versions))
                 {} (store-idoc-indices store)))))

(defn- synchronous-index-domain?
  [store indices domain-config]
  (loop [domains (seq indices)]
    (when domains
      (or (si/sync-indexing? (domain-config store (key (first domains))))
          (recur (next domains))))))

(defn ^:no-doc synchronous-secondary-indexing?
  "True when writes can mutate secondary engine state before LMDB commits.
   Async domains only enqueue transactional jobs."
  [^Store store]
  (boolean
    (or (synchronous-index-domain? store (store-idoc-indices store)
                                   idoc-domain-indexing-opts)
        (synchronous-index-domain? store (.-search-engines store)
                                   search-domain-config)
        (synchronous-index-domain? store (.-vector-indices store)
                                   vector-domain-config)
        (synchronous-index-domain? store (.-embedding-indices store)
                                   embedding-domain-config))))

(def encode-group-storage-datoms staging/encode-group-storage-datoms)

(defn ^:no-doc seed-group-storage-attributes!
  "Copy proven logical bindings into the existing cold group/schema table.
  No request lookup callback or compiler scratch is retained. Plan selection
  decides whether seeding is worthwhile; ordinary misses always use schema."
  [^Store store captured-schema bindings]
  (let [store-schema (schema store)]
    (when (and (identical? store-schema captured-schema)
               (not (cd/custom-schema? store-schema)))
      (when-let [^WriteGroup group (current-write-group (.-lmdb store))]
        (staging/seed! (.-storage-context group) store-schema
                       captured-schema bindings)))))

(defn ^:no-doc stage-group-datoms!
  "Publish a fully accepted request to the group, reserving logical metadata.
  Value bounds and compaction evidence belong to this exact datom trace."
  ([^Store store datoms] (stage-group-datoms! store datoms false))
  ([^Store store datoms independent?]
   (when-let [^WriteGroup group (current-write-group (.-lmdb store))]
     (when-not *enforce-blind-unique-inserts?*
       (staging/stage! store datoms independent? (.-storage-context group)
                       (.-metadata group))))))

(defn- group-storage-schema
  [store lmdb]
  ;; The staging request may have expired. Refresh on the batch's writer.
  (schema (if (seq (:db/noindex (rschema store)))
            (ensure-current! (if lmdb (transfer store lmdb) store))
            store)))

(defn- detach-group-storage!
  [^WriteGroup group lmdb mode compact-eav?]
  (staging/detach! (.-storage-context group) lmdb mode compact-eav?
                   group-storage-schema))

(defn ^:no-doc take-group-storage-rows!
  "Encode and detach the group's pending datoms without advancing metadata
  again."
  ([group] (take-group-storage-rows! group nil))
  ([group lmdb] (detach-group-storage! group lmdb :eager false)))

(defn ^:no-doc freeze-group-storage-datoms!
  "Detach bounded ordinary datoms for encoding after dispatch. Schema refresh
  stays on the native owner. The encoder uses immutable metadata only."
  ([group] (freeze-group-storage-datoms! group nil))
  ([group lmdb] (freeze-group-storage-datoms! group lmdb false))
  ([group lmdb compact-eav?]
   (detach-group-storage! group lmdb :freeze compact-eav?)))

(defn ^:no-doc commit-empty-tx!
  "Consume a Datalog transaction ID without preparing any datom/index work.
  Standalone writes persist the metadata pair; groups defer it to their commit."
  [^Store store]
  (locking (.-write-txn store)
    (let [^WriteGroup group (current-write-group (.-lmdb store))]
      ;; Retain the ordinary planner's schema-version refresh without draining
      ;; an owned group's pending storage on an empty request.
      (when (and (not group)
                 (seq (:db/noindex (rschema store))))
        (ensure-current! store))
      (if group
        (metadata/reserve-group-tx! store (.-metadata group))
        (let [tx-id       (long (.advance-max-tx store))
              modified-ms (metadata/commit-time store nil)]
          (transact-kv (.-lmdb store)
                       (metadata/transaction-rows tx-id modified-ms))
          modified-ms)))))

(deftype ^:no-doc EncodedInserts [schema datoms ^FastList rows])

(defn ^:no-doc prepared-insert-data
  "Only a conditional write of the original report can use its encoded rows."
  [datoms ^EncodedInserts inserts]
  (if (and *enforce-blind-unique-inserts?*
           inserts
           (identical? datoms (.-datoms inserts)))
    inserts
    datoms))

(defn- prepare-datoms-kv-plan
  "Resolve the current writer and validate any pre-encoded insert rows."
  ([store datoms] (prepare-datoms-kv-plan store datoms nil nil))
  ([store datoms embedding-plan]
   (prepare-datoms-kv-plan store datoms embedding-plan nil))
  ([store datoms embedding-plan extra-kv-txs extra-kv-txs-fn last-modified-ms]
   (prepare-datoms-kv-plan store datoms embedding-plan
                           {:extra-kv-txs extra-kv-txs
                            :extra-kv-txs-fn extra-kv-txs-fn
                            :last-modified-ms last-modified-ms}))
  ([^Store store datoms embedding-plan commit-opts]
   ;; Another connection may have enabled AVE since this view was created.
   (when (seq (:db/noindex (rschema store)))
     (ensure-current! store))
   (let [^WriteGroup group (current-write-group (.-lmdb store))
         enforce?          *enforce-blind-unique-inserts?*
         ^EncodedInserts inserts
         (when (instance? EncodedInserts datoms) datoms)
         encoded
         (when (and inserts
                    enforce?
                    (identical? (schema store) (.-schema inserts))
                    ;; An earlier attempt may have appended metadata.
                    (= (count (.-datoms inserts))
                       (.size ^FastList (.-rows inserts))))
           (.-rows inserts))
         datoms (when-not encoded
                  (if inserts (.-datoms inserts) datoms))]
     (write/prepare store datoms encoded embedding-plan enforce?
                    (when group (.-attr-cache group))
                    (when group (.-metadata group))
                    commit-opts))))

(defn load-datoms-with-plan!
  ([^Store store datoms]
   ;; Raw bulk input can add an already stored fact before retracting it.
   ;; Cancel provider work, but retain its index deletions for existing facts.
   (load-datoms-with-plan! store datoms (prepare-embedding-plan store datoms)))
  ([^Store store datoms embedding-plan]
   (load-datoms-with-plan! store datoms embedding-plan nil))
  ([^Store store datoms embedding-plan
    {:keys [coalesce-fulltext? return-modified-ms?] :as commit-opts}]
   (let [[res secondary-index-job-count modified-ms]
         (locking (.-write-txn store)
           ;; Eager/custom/giant plans can read native state during encoding.
           (when-let [flush! (lmdb/prepare-flush (kv/raw-lmdb (.-lmdb store)))]
             (flush!))
           (let [custom-schema?
                 (cd/custom-schema? (schema store))
                 run (fn [tx-lmdb]
                       (let [plan (prepare-datoms-kv-plan
                                    store datoms embedding-plan commit-opts)
                             res  (commit-datoms-kv-plan!
                                   store tx-lmdb plan coalesce-fulltext?)]
                         (when *enforce-blind-unique-inserts?*
                           (.advance-max-tx store)
                           (when-let [^WriteGroup group
                                      (current-write-group tx-lmdb)]
                             (let [^longs metadata (.-metadata group)]
                               (aset metadata 0 (long (:tx-id plan)))
                               (aset metadata 1 (long (:modified-ms plan))))))
                         [res (:secondary-index-job-count plan)
                          (:modified-ms plan)]))]
             (if custom-schema?
               (lmdb/with-transaction-kv [tx-lmdb (.-lmdb store)] (run tx-lmdb))
               (run (.-lmdb store)))))]
     (when (pos? (long (or secondary-index-job-count 0)))
       (enqueue-secondary-index-work! store))
     (if return-modified-ms? modified-ms res))))

(defn ^:no-doc load-prepared-datoms!
  "Commit resolved datoms and discover embedding work during KV preparation."
  [^Store store datoms commit-opts]
  (load-datoms-with-plan! store datoms ::write/discover-embedding
                          commit-opts))

(defn- load-datoms-with-tuples!
  [^Store store datoms]
  (let [lmdb (.-lmdb store)
        run  (fn [writer]
               (let [tx-store (transfer store writer)
                     datoms   (tuples/prepare-bulk-datoms tx-store datoms)]
                 [(when (seq datoms)
                    (load-datoms-with-plan! tx-store datoms))
                  tx-store]))]
    (locking (.-write-txn store)
      ;; Local bulk loads already own an outer transaction even when their
      ;; Store retains the ordinary read handle. Use its writer for tuple
      ;; lookups without opening or committing another transaction.
      (if @(.-write-txn store)
        (run (lmdb/mark-write lmdb))
        (lmdb/with-transaction-kv [writer lmdb]
          (run writer))))))

(defn- commit-datoms-kv-plan!
  "Commit a prepared datom KV plan."
  [store lmdb {:keys [txs ft-ds vi-ds em-ds id-ds ft-add-only? vi-add-only?]}
   coalesce-fulltext?]
  ;; Transaction bodies can change indexing modes after admission and Store
  ;; transfer. Validate the prepared work before any engine state is mutated.
  (when (and *validate-secondary-indexing!*
             (or ft-ds vi-ds em-ds id-ds)
             (current-write-group lmdb))
    (*validate-secondary-indexing!* lmdb))
  (when ft-ds
    (fulltext-index (search-engine-lookup store) ft-ds coalesce-fulltext?
                    ft-add-only?))
  (when vi-ds
    (vector-index (vector-index-lookup store) vi-ds vi-add-only?))
  (when em-ds
    (embedding-index (embedding-index-lookup store) em-ds))
  (let [idoc-state-actions (when id-ds
                             (idoc-index (idoc-index-lookup store) id-ds txs))]
    ;; The collector already owns this writer. Its capture validates and
    ;; freezes the storage rows without repeating public KV routing.
    (if-let [capture (when *write-group*
                      (lmdb/row-capture (kv/raw-lmdb lmdb)))]
      (capture nil (encoding/storage-rows txs) :data :data)
      (transact-kv lmdb txs))
    (idoc/apply-state-actions! idoc-state-actions)))

(defn- open-dbis
  [lmdb]
  (open-dbi lmdb c/meta {:key-size c/+max-key-size+})
  ;; AVE duplicate values are fixed-width entity IDs. The binding keeps
  ;; DUPFIXED DBI values raw even when the environment compresses values.
  (open-list-dbi lmdb c/ave {:key-size c/+max-key-size+
                             :val-size c/+id-bytes+
                             :flags (conj c/default-dbi-flags :dupfixed)})
  ;; Prefix compression is fixed at DBI creation. Keep the catalog flags
  ;; when reopening an existing EAV tree.
  (let [flags (or (:flags (i/dbi-opts lmdb c/eav))
                  (disj c/default-dbi-flags :prefix-compression))]
    (open-list-dbi lmdb c/eav {:key-size c/+id-bytes+
                               :val-size c/+max-key-size+
                               :flags flags}))
  (open-dbi lmdb c/giants {:key-size c/+id-bytes+})
  (open-dbi lmdb c/ha-client-ops)
  (open-dbi lmdb c/opts {:key-size c/+max-key-size+})
  (open-dbi lmdb c/schema {:key-size c/+max-key-size+})
  (open-dbi lmdb c/secondary-index-jobs {:key-size c/+max-key-size+}))

(defn- load-existing-store-opts
  [dir _kv-opts]
  (when (existing-store? dir)
    ;; Reuse persisted opts from an already-open handle when available, but do
    ;; not probe closed stores just to read them; the real open can load opts.
    (when-let [probe (or (some-> ^Store (current-shared-local-store dir) .-lmdb)
                         (datalevin.binding.cpp/open-local-kv-handle dir))]
      (open-dbis probe)
      (not-empty (load-opts probe)))))

(defn- close-failed-open!
  [dir shared-store lmdb]
  (when-not shared-store
    (try
      (if-let [^Store store (current-shared-local-store dir)]
        (if (identical? lmdb (.-lmdb store))
          (datalevin.interface/close store)
          (close-kv lmdb))
        (close-kv lmdb))
      (catch Throwable _))))

(defn- with-open-failure-cleanup
  [dir shared-store lmdb f]
  (try
    (f)
    (catch Throwable t
      (close-failed-open! dir shared-store lmdb)
      (throw t))))

(defn- register-store!
  [store]
  (registry/register! store)
  (enqueue-secondary-index-work-if-needed! store))

(defn- attach-shared-store!
  [shared-store lmdb s-domains opts4 store-opts]
  (let [runtime-opts (:runtime-opts opts4)
        wrapper      (with-open-opts
                       shared-store
                       store-opts
                       (cond-> {}
                         (:udf-registry runtime-opts)
                         (assoc :search-engines
                                (init-engines lmdb s-domains
                                              runtime-opts))))]
    (columns/configure! (.-column-pool ^Store shared-store) store-opts)
    (register-store! wrapper)))

(defn- create-new-store!
  [lmdb dir s-domains v-domains e-domains i-domains embedding-providers
   opts4 store-opts schema dir-key]
  (let [e-providers (init-embedding-providers dir e-domains
                                              embedding-providers)
        store       (make-store
                      {:lmdb lmdb
                       :search-engines
                       (init-engines lmdb s-domains (:runtime-opts opts4))
                       :vector-indices (init-indices lmdb v-domains)
                       :embedding-indices (init-embedding-indices
                                            lmdb e-domains)
                       :idoc-indices (init-idoc-indices lmdb i-domains)
                       :embedding-providers e-providers
                       :column-pool (columns/pool store-opts)
                       :read-opts (AtomicReference. store-opts)
                       :schema schema
                       :rschema (schema->rschema schema)
                       :attrs (init-attrs schema)
                       :max-aid (init-max-aid schema)
                       :max-gt (init-max-gt lmdb)
                       :max-tx (init-max-tx lmdb)
                       :state-sync-ms (init-state-sync-ms lmdb)
                       ;; Keep allocation and commit under the same
                       ;; lock as explicit transactions and KV writes.
                       ;; A separate store mutex would invert the lock
                       ;; order when direct and explicit writes race.
                       :write-txn (lmdb/write-txn lmdb)
                       :lifecycle-lock (ReentrantReadWriteLock.)
                       :shared-dir-key dir-key})]
    ;; Upgrade composite tuple attributes after the Store exists so
    ;; legacy :data values can be re-encoded through set-schema.
    (when-not (:wal-read-only-reason @(i/kv-info lmdb))
      (datalevin.interface/set-schema store nil))
    (cpp/register-shutdown-close!
      (kv/raw-lmdb lmdb)
      #(close-store-resources! store))
    (register-store! store)))

(defn open
  "Open and return the storage."
  ([]
   (open nil nil))
  ([dir]
   (open dir nil))
  ([dir schema]
   (open dir schema nil))
  ([dir schema opts0]
   (let [incoming-opts0         opts0
         opts                   (-> opts0
                                    propagate-top-level-txlog-opts-to-kv-opts
                                    normalize-ha-open-opts)
         raw-persist-open-opts? (true? (get opts raw-persist-open-opts-key))
         opts                   (dissoc opts raw-persist-open-opts-key)
         {:keys [kv-opts search-opts search-domains vector-opts vector-domains
                 embedding-opts embedding-domains embedding-providers]}
         opts
         dir
         (or dir (u/tmp-dir (str "datalevin-" (UUID/randomUUID))))
         ^Store shared-store    (current-shared-local-store dir)
         _ (when shared-store
             (let [info @(i/kv-info (.-lmdb shared-store))
                   ^java.nio.channels.FileLock lock
                   (some-> (:compat-open-lease info) :lock deref)]
               (when (and (or protocol/*exclusive-native-open?*
                              (:exclusive-write-lease? kv-opts)
                              (:ha-mode kv-opts))
                          lock
                          (.isShared lock))
                 (raise "Exclusive open conflicts with a shared store"
                        {:dir dir :error :txlog/write-protocol-in-use}))
               (when (and (:wal? kv-opts)
                          (not (:wal? info)))
                 (raise "Reopen the store to enable WAL"
                        {:dir dir :error :txlog/upgrade-pending}))))
         persisted-opts         (load-existing-store-opts dir kv-opts)
         persisted-kv-opts
         ;; Only this open's options can request an HA writer.
         (dissoc (-> persisted-opts
                     propagate-top-level-txlog-opts-to-kv-opts
                     :kv-opts)
                 :ha-mode)
         new-db?                (not (existing-store? dir))
         wal-default-kv-opts    (when new-db?
                                  {:wal? c/*datalog-wal?*
                                   :wal-durability-profile
                                   c/*datalog-wal-durability-profile*})
         kv-opts
         (cond-> (merge persisted-kv-opts kv-opts)
           wal-default-kv-opts (#(merge wal-default-kv-opts %)))
         opened-with-wal?       (true? (:wal? kv-opts))
         lmdb
         (or (some-> shared-store .-lmdb)
             (lmdb/open-kv dir (cond-> kv-opts
                                (:runtime-opts opts)
                                (assoc :runtime-opts
                                       (:runtime-opts opts)))))]
     (with-open-failure-cleanup
       dir
       shared-store
       lmdb
       (fn []
         (open-dbis lmdb)
         (let [loaded-opts (when-not persisted-opts
                             (not-empty (load-opts lmdb)))
               opts3       (resolve-store-opts dir incoming-opts0 opts
                                               persisted-opts loaded-opts)
               read-only?  (:wal-read-only-reason @(i/kv-info lmdb))
               raw-open-metadata?
               (or raw-persist-open-opts?
                   (= :consensus-lease (:ha-mode opts3)))]
           (sync-wal-runtime-opts! lmdb opts3)
           (when (and (not read-only?)
                      (not opened-with-wal?)
                      (true? (:wal? opts3)))
             (kv/ensure-txlog-ready! lmdb))
           (let [schema
                 (cond
                   (and read-only?
                        (empty? schema))
                   (cd/initialize! lmdb (load-schema lmdb))

                   shared-store
                   (i/set-schema shared-store schema)

                   :else (init-schema lmdb schema))
                 {:keys [s-domains v-domains e-domains i-domains opts4]}
                 (init-store-domains dir schema opts3
                                     search-opts search-domains
                                     vector-opts vector-domains
                                     embedding-opts embedding-domains
                                     embedding-providers)
                 store-opts
                 (store-visible-opts opts4)]
             (when-not read-only?
               (if raw-open-metadata?
                 (transact-opts-raw lmdb opts4)
                 (transact-opts lmdb opts4))
               (ensure-open-last-modified! lmdb raw-open-metadata?))
             (if shared-store
               (attach-shared-store! shared-store lmdb s-domains opts4
                                     store-opts)
               (create-new-store! lmdb dir s-domains v-domains e-domains
                                  i-domains embedding-providers opts4
                                  store-opts schema
                                  (shared-local-store-key dir))))))))))

(defn ^:no-doc open-connection-store
  "Reuse the local connection handle while keeping direct opens independent."
  [key dir schema opts]
  (registry/acquire! key schema #(open dir schema opts)))

(defn- transfer-with-schema
  [^Store old lmdb schema* reuse-derived-schema-state? ^Store owner]
  (let [writing?         (lmdb/writing? lmdb)
        writer-indexes   (.-writer-indexes old)
        old-index-lmdb   (.-index-lmdb old)
        same-index-lmdb? (or writing?
                             (identical? old-index-lmdb lmdb)
                             (identical? (kv/raw-lmdb old-index-lmdb)
                                         (kv/raw-lmdb lmdb)))
        index-lmdb       (if same-index-lmdb? old-index-lmdb lmdb)
        engines          (.-search-engines owner)
        opts*            (opts old)
        idoc-indices     (if same-index-lmdb?
                           (store-idoc-indices old)
                           (transfer-idoc-indices (store-idoc-indices old)
                                                  index-lmdb))
        ;; Reusing the derived schema state means the schema is identical, so
        ;; its document domains are already reflected in idoc-indices.
        idoc-indices     (if (and (not writing?)
                                  (not reuse-derived-schema-state?))
                           (merge-missing-idoc-indices
                             index-lmdb idoc-indices schema* opts*)
                           idoc-indices)]
    (make-store
      {:lmdb lmdb
       :index-lmdb index-lmdb
       :writer-indexes (when writing? (or writer-indexes (volatile! nil)))
       :search-engines (if same-index-lmdb?
                         engines
                         (transfer-engines engines index-lmdb))
       :vector-indices (if same-index-lmdb?
                         (.-vector-indices old)
                         (transfer-indices (.-vector-indices old) index-lmdb))
       :embedding-indices (if same-index-lmdb?
                            (.-embedding-indices old)
                            (transfer-indices (.-embedding-indices old)
                                              index-lmdb))
       :idoc-indices idoc-indices
       :embedding-providers (.-embedding-providers old)
       :column-pool (if same-index-lmdb?
                      (.-column-pool old)
                      (columns/pool opts*))
       ;; Writers carry the reader's cache through the transaction. A new
       ;; read handle needs its own cache unless it wraps the same LMDB.
       :read-schema (if same-index-lmdb?
                      (.-read-schema old)
                      (AtomicReference.))
       ;; An option setter can start on an older reader and acquire the
       ;; writer monitor after its replacement. Keep the same options for
       ;; that open handle, but isolate each writer's snapshot.
       :read-opts (let [^AtomicReference cell (.-read-opts owner)]
                    (if (and same-index-lmdb?
                             (or writing?
                                 (not (identical? old owner))
                                 (identical? opts* (.get cell))))
                      cell
                      (AtomicReference. opts*)))
       :writer-opts (when writing? opts*)
       :schema schema*
       :rschema (if reuse-derived-schema-state?
                  (live-rschema old)
                  (schema->rschema schema*))
       :attrs (if reuse-derived-schema-state?
                (live-attrs old)
                (init-attrs schema*))
       :max-aid (if reuse-derived-schema-state?
                  (max-aid old)
                  (init-max-aid schema*))
       :max-gt (max-gt old)
       :max-tx (if (and writing?
                        (not (lmdb/writing? (.-lmdb old))))
                 (max (long (max-tx old)) (long (init-max-tx lmdb)))
                 (max-tx old))
       :state-sync-ms (if reuse-derived-schema-state?
                        (observed-state-sync-ms old)
                        (init-state-sync-ms lmdb))
       :write-txn (.-write-txn old)
       ;; Older wrappers can still be reading secondary index jobs.
       :lifecycle-lock (.-lifecycle-lock old)
       :open-refs (.-open-refs owner)
       :shared-dir-key (.-shared-dir-key old)})))

(defn transfer
  "transfer state of an existing store to a new store that has a different
  LMDB instance"
  [^Store old lmdb]
  ;; Ordinary transaction transfers preserve the exact in-memory schema.
  ;; Reuse its immutable reverse/aid maps and the already observed state
  ;; timestamp instead of rebuilding them (and rereading :last-modified) on
  ;; both sides of every write transaction.
  (transfer-with-schema old lmdb (live-schema old) true old))

(defn ^:no-doc batch-reader
  "A batch can commit writes from independently opened handles. Keep the
  original ownership and option cells when publishing the same commit."
  [^Store committed ^Store owner]
  (if (identical? (.-open-refs committed) (.-open-refs owner))
    committed
    (transfer-with-schema committed (.-lmdb owner) (live-schema committed)
                          true owner)))

(defn- transfer-current
  "Transfer a Store while taking its schema from the LMDB transaction. The
  caller must hold the write lock so planning cannot race another schema
  mutation."
  [^Store old lmdb]
  (transfer-with-schema old lmdb (load-schema lmdb) false old))

(defn ^:no-doc transfer-after-schema-change
  "Keep committed schema identity for prepared readers, but discard schema
  changes from an explicitly aborted transaction."
  [^Store old lmdb]
  (let [schema* (load-schema lmdb)
        live    (live-schema old)]
    ;; Schema updates on a writing handle defer document-index initialization
    ;; until commit. Even when the committed schema equals the in-memory one,
    ;; refresh its derived state so newly added document domains are opened.
    (transfer-with-schema old lmdb
                          (if (= schema* live) live schema*)
                          false old)))

(defn ^:no-doc publish-batch-opts!
  "Publish the writer's options only after the batch commits. A setter
  waiting on the writer must merge its changes with this committed map."
  [^Store writer]
  (let [^AtomicReference cell (.-read-opts writer)
        current               (opts writer)]
    (when-not (identical? current (.get cell))
      (.set cell current))))

(defn with-open-opts
  "Return a Store wrapper over the same open LMDB state but with different
  in-memory opts. This does not persist opts back into LMDB."
  ([^Store old new-opts]
   (with-open-opts old new-opts nil))
  ([^Store old new-opts {:keys [search-engines vector-indices
                                embedding-indices idoc-indices
                                embedding-providers]}]
    (let [schema*   (live-schema old)
          new-opts* (store-visible-opts new-opts)
          lmdb      (.-lmdb old)
          idoc*     (if (= new-opts* (opts old))
                      (or idoc-indices (store-idoc-indices old))
                      (merge-missing-idoc-indices
                        lmdb (or idoc-indices (store-idoc-indices old))
                        schema* new-opts*))]
      (make-store
        {:lmdb lmdb
         :index-lmdb (.-index-lmdb old)
         :writer-indexes (.-writer-indexes old)
         :search-engines (or search-engines (.-search-engines old))
         :vector-indices (or vector-indices (.-vector-indices old))
         :embedding-indices (or embedding-indices (.-embedding-indices old))
         :idoc-indices idoc*
         :embedding-providers (or embedding-providers
                                  (.-embedding-providers old))
         :column-pool (.-column-pool old)
         :read-schema (.-read-schema old)
         :read-opts (AtomicReference. new-opts*)
         :schema schema*
         :rschema (schema->rschema schema*)
         :attrs (init-attrs schema*)
         :max-aid (init-max-aid schema*)
         :max-gt (max-gt old)
         :max-tx (max-tx old)
         :state-sync-ms (init-state-sync-ms lmdb)
         :write-txn (.-write-txn old)
         :lifecycle-lock (.-lifecycle-lock old)
         :shared-dir-key (.-shared-dir-key old)}))))

(defn- close-store-resources!
  [^Store this]
  (try
    (u/with-lock (.writeLock ^ReentrantReadWriteLock (.-lifecycle-lock this))
      (when-not (closed-kv? (.-lmdb this))
        (doseq [indices [(.-vector-indices this) (.-embedding-indices this)]
                index   (vals indices)
                :when   (not (vec-closed? index))]
          (close-vecs index))
        ;; Several domains can share one supplied provider instance.
        (let [closed-providers (IdentityHashMap.)]
          (doseq [provider (vals (.-embedding-providers this))
                  :when (nil? (.put closed-providers provider true))]
            (emb/close-provider provider)))
        (close-kv (.-lmdb this))))
    (finally
      (columns/close! (.-column-pool this))
      (plan-cache/evict-store! this))))

(defn retire-shared-local-store!
  "Remove and close any shared local Store registered for dir."
  [dir]
  (when-let [store (registry/retire! (shared-local-store-key dir))]
    (when-not (closed? store)
      (close-store-resources! store))))

(defn sync-max-gt-floor!
  "Advance an open store's in-memory giant-id cursor to at least `next-gt`.
  HA follower replay writes raw giant rows directly into LMDB, so the cursor
  must be kept in sync without reopening the store."
  [^Store store next-gt]
  (locking (.-write-txn store)
    (loop [current (long (max-gt store))
           target  (long next-gt)]
      (if (< current target)
        (recur (long (advance-max-gt store)) target)
        current))))

(defn sync-max-tx-floor!
  "Advance an open store's in-memory transaction cursor to at least `next-tx`.
  HA replay can materialize durable metadata through raw KV rows, bypassing the
  normal local transaction path that advances this volatile cursor. An already
  satisfied floor does not need the writer lock."
  [^Store store next-tx]
  (let [current (long (max-tx store))
        target  (long next-tx)]
    (if (< current target)
      (locking (.-write-txn store)
        ;; A writer or another floor update may have advanced it while we
        ;; waited.
        (loop [current (long (max-tx store))]
          (if (< current target)
            (recur (long (.advance-max-tx store)))
            current)))
      current)))

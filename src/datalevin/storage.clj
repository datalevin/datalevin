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
  "Datalog Store implementation, transactions, workers, and resource lifecycle."
  (:refer-clojure :exclude [update assoc])
  (:require
   [clojure.string :as str]
   [datalevin.async :as a]
   [datalevin.binding.cpp :as cpp]
   [datalevin.bits :as b]
   [datalevin.buffer :as bf]
   [datalevin.constants :as c]
   [datalevin.custom-datalog :as cd]
   [datalevin.custom-kv :as custom-kv]
   [datalevin.datom :as d]
   [datalevin.db.tx.plan]
   [datalevin.embedding :as emb]
   [datalevin.idoc :as idoc]
   [datalevin.index :as idx
    :refer [value-type datom->indexable index->dbi index->ktype index->vtype
            index->k index->v retrieved->v encode-giant-datom]]
   [datalevin.inline :as inl :refer [update assoc]]
   [datalevin.interface :as i
    :refer [transact-kv get-range get-first get-value env-dir close-kv
            closed-kv? entries list-range list-range-first list-range-count
            list-count key-range-list-count key-range-count rschema
            list-range-first-n get-list list-range-filter-count max-aid
            list-range-some list-range-keep max-gt advance-max-gt max-tx
            open-list-dbi open-dbi attrs add-doc opts swap-attr add-vec
            remove-vec close-vecs vec-closed? schema closed? a-size db-name]]
   [datalevin.kv :as kv]
   [datalevin.kv.encoding :as encoding]
   [datalevin.lmdb :as lmdb :refer [IWriting]]
   [datalevin.pipe :as p]
   [datalevin.prepare :as prep]
   [datalevin.read-encode :as enc]
   [datalevin.pull-wire :as wire]
   [datalevin.query.predicate :as qpred]
   [datalevin.query.plan-cache :as plan-cache]
   [datalevin.query.snapshot :as snapshot]
   [datalevin.relation :as r]
   [datalevin.remote :as remote]
   [datalevin.scan :as scan]
   [datalevin.search :as search]
   [datalevin.secondary-index :as si]
   [datalevin.storage.columns :as columns]
   [datalevin.storage.entity :as entity]
   [datalevin.storage.domains
    :refer [embedding-attr-domains ensure-embedding-vector!
            init-embedding-indices init-embedding-providers init-engines
            init-idoc-domains init-idoc-indices init-indices
            init-store-domains transfer-engines transfer-idoc-indices
            transfer-indices]]
   [datalevin.storage.indexing :as indexing
    :refer [remove-fulltext-doc-idempotently!]]
   [datalevin.storage.jobs
    :refer [add-job-to-secondary-index-status claimable-secondary-index-job?
            claimed-secondary-index-job? embedding-job-item
            finalize-secondary-index-status secondary-index-job-matches?
            secondary-index-status-init]]
   [datalevin.storage.metadata :as metadata]
   [datalevin.storage.options :as options
    :refer [apply-option-mutations async-secondary-index-option-keys
            normalize-ha-open-opts raw-persist-open-opts-key
            resolve-store-opts store-visible-opts sync-wal-runtime-opts!
            transact-opts transact-opts-raw]]
   [datalevin.storage.scan :as scans
    :refer [av-entities ave-filter-bound-id-chunk ave-filter-tuple-id-chunk
            ave-tuples-scan* ave-tuples-scan-need-v
            ave-tuples-scan-need-v-vpred ave-tuples-scan-no-v
            ave-tuples-scan-no-v-vpred ave-tuples-parallel
            datom-pred->kv-pred ea->avg-buffer
            eav-filter-presence-chunk eav-scan-v-list-chunk eav-scan-v-multi*
            eav-scan-v-single* group-counts group-starts kv->datom
            ordered-parallel-list-chunks parallel-scan-participant-count
            retrieved->attr retrieved->datom single-attrs? sort-tuples-by-eid
            sort-tuples-by-val sorted-distinct-tuple-values val-eq-filter-e*
            val-eq-scan-e* val-eq-scan-e-bound*
            ;; Resolved here by query-not-test in the sibling test project.
            #_{:clj-kondo/ignore [:unused-referred-var]}
            parallel-scan-participant-capacity]]
   [datalevin.storage.schema :as schemas
    :refer [init-attrs init-max-aid init-schema load-schema
            normalize-schema-renames populated-attr? prepare-schema-update
            resolve-renamed-schema-patches schema-rename-plans
            schema-update-required? transact-schema update-schema
            validate-schema-operations]]
   [datalevin.storage.tuples :as tuples]
   [datalevin.tx-state.protocol :as protocol]
   [datalevin.util :as u :refer [conjv raise]]
   [datalevin.validate :as vld]
   [datalevin.vector :as v])
  (:import
   [java.util List Collection HashMap LinkedHashMap HashSet IdentityHashMap UUID
    Objects Arrays]
   [datalevin.utl QueryKey QueryKey$KeyMap]
   [java.util.concurrent TimeUnit ScheduledExecutorService ConcurrentHashMap
    ScheduledFuture]
   [java.util.concurrent.atomic AtomicReference]
   [java.util.concurrent.locks ReentrantReadWriteLock]
   [java.nio ByteBuffer]
   [java.lang AutoCloseable]
   [org.eclipse.collections.impl.list.mutable FastList]
   [org.eclipse.collections.impl.list.mutable.primitive LongArrayList]
   [org.eclipse.collections.impl.set.mutable.primitive LongHashSet]
   [org.eclipse.collections.impl.map.mutable.primitive LongObjectHashMap]
   [datalevin.cpp Cursor]
   [datalevin.datom Datom]
   [datalevin.db.tx.plan AttrInfo]
   [datalevin.kv.encoding FrozenEAV]
   [datalevin.query.snapshot SchemaView]
   [datalevin.storage.scan EavScanDimensions]
   [datalevin.interface IStore]
   [datalevin.async IAsyncWork]
   [datalevin.bits Retrieved Indexable EncodedGiant]))

(declare with-open-opts close-store-resources! release-shared-local-store!
         enqueue-secondary-index-work! enqueue-secondary-index-work-if-needed!
         insert-datom delete-datom check load-datoms-with-plan!
         load-datoms-with-tuples!
         prepare-embedding-plan prepare-secondary-index-plan
         prepare-datoms-kv-plan commit-datoms-kv-plan!
         migrate-attr-values ->SamplingWork e-sample* default-ratio* analyze*
         apply-schema-update! transfer transfer-current)

;; Retain the existing entry points for storage callers.
(def attr-tuples schemas/attr-tuples)
(def schema->rschema schemas/schema->rschema)
(def e-aid-v->datom scans/e-aid-v->datom)
(def fulltext-index indexing/fulltext-index)
(def vector-index indexing/vector-index)
(def embedding-index indexing/embedding-index)
(def idoc-index indexing/idoc-index)
(def vpred scans/vpred)

(defn- value-equal?
  [expected actual]
  ;; Decoding a giant produces new arrays, including quantized vector values.
  ;; Their identity cannot determine whether a stored datom matches a retract.
  (if (u/array? expected)
    (Objects/deepEquals expected actual)
    (d/value-equal? expected actual)))

;; Retain interned helpers used by sibling tests.
(def ^:private existing-store? options/existing-store?)
(def ^:private load-opts options/load-opts)
(def ^:private propagate-top-level-txlog-opts-to-kv-opts
  options/propagate-top-level-txlog-opts-to-kv-opts)

(def ^:dynamic ^:no-doc *enforce-blind-unique-inserts?* false)

(defonce ^:private shared-local-stores (atom {}))

(defn- shared-local-store-key
  [dir]
  (when (and (string? dir)
             (not (remote/dtlv-uri? dir)))
    (.getCanonicalPath ^java.io.File (u/file dir))))

(defn- current-shared-local-store
  [dir]
  (when-let [dir-key (shared-local-store-key dir)]
    (locking shared-local-stores
      (when-let [store (get-in @shared-local-stores [dir-key :store])]
        (if (closed? store)
          (do
            (swap! shared-local-stores dissoc dir-key)
            nil)
          store)))))

(defn- ^:redef init-max-gt
  [lmdb]
  (or (when-let [gt (-> (get-first lmdb c/giants [:all-back] :id :ignore)
                        first)]
        (inc ^long gt))
      c/g0))

(defn- init-max-tx
  [lmdb]
  (or (get-value lmdb c/meta :max-tx :attr :long)
      c/tx0))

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

(defprotocol IStateSync
  (mark-state-current! [this last-modified-ms])
  (observed-state-sync-ms [this])
  (ensure-current! [this])
  (sync-giant-id! [this]
    "Refresh the giant ID floor while holding the shared LMDB write lock.")
  (giant-id-for-write! [this]
    "Return the next giant ID, refreshing the floor on first use of a writer."))

(defn maybe-ensure-current!
  [this]
  (if (inl/implements-protocol? IStateSync this)
    (ensure-current! this)
    this))

(deftype ^:no-doc WriteGroup
  [lmdb owner ^longs metadata ^FastList datom-batches ^objects attr-cache
   ^FastList storage-datoms ^objects storage-context ^LongObjectHashMap
   scalar-pending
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
   (WriteGroup. lmdb (Thread/currentThread) (long-array [-1 0 0]) (FastList.)
                ;; Store, detached region, independent EID bounds, operation
                ;; kinds,
                ;; staged attribute metadata, and its immutable schema snapshot.
                (object-array 2) (FastList.) (object-array 6)
                (LongObjectHashMap. 8)
                (boolean retain-cache-datoms?))))

(defn ^:no-doc write-group-metadata
  "Return the final metadata pair for a native writing group."
  [^WriteGroup group]
  (let [^longs metadata (.-metadata group)
        tx-id           (aget metadata 0)]
    (when-not (neg? tx-id)
      [(lmdb/kv-tx :put c/meta :max-tx tx-id :attr :long)
       (lmdb/kv-tx :put c/meta :last-modified
                   (aget metadata 1) :attr :long)])))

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

(deftype Store [lmdb
                index-lmdb
                writer-indexes
                search-engines
                vector-indices
                embedding-indices
                ^:volatile-mutable idoc-indices
                embedding-providers
                ^ConcurrentHashMap counts   ; aid -> touched times
                column-pool
                ^:volatile-mutable opts
                ^:volatile-mutable schema
                ^:volatile-mutable rschema
                ^:volatile-mutable attrs    ; aid -> attr
                ^AtomicReference read-schema
                ^:volatile-mutable max-aid
                ^:volatile-mutable max-gt
                ^:volatile-mutable giant-id-writer
                ^:volatile-mutable max-tx
                ^:volatile-mutable state-sync-ms
                scheduled-sampling
                write-txn
                ^ReentrantReadWriteLock sampling-lock
                ^:volatile-mutable local-closed?
                shared-dir-key]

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

  IStateSync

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
                                                opts)))
            (mark-state-current! this last-modified-ms)))))
    this)

  IStore

  (opts [_] opts)

  (assoc-opt [this k v]
    (let [k'       (c/canonical-wal-option-key k)
          new-opts (apply-option-mutations opts {k v})]
      (vld/validate-ha-store-opts new-opts)
      (if (= opts new-opts)
        opts
        (do
          (set! opts new-opts)
          (let [res (transact-opts lmdb new-opts)]
            (when (= k' :columnar-memory-mib)
              (columns/configure! column-pool new-opts))
            (when (contains? async-secondary-index-option-keys k')
              (enqueue-secondary-index-work! this)
              nil)
            res)))))

  (assoc-opts [this kvs]
    (let [new-opts (apply-option-mutations opts kvs)]
      (vld/validate-ha-store-opts new-opts)
      (if (= opts new-opts)
        opts
        (do
          (set! opts new-opts)
          (let [res (transact-opts lmdb new-opts)]
            (when (contains? kvs :columnar-memory-mib)
              (columns/configure! column-pool new-opts))
            (when (some async-secondary-index-option-keys
                        (map c/canonical-wal-option-key (keys kvs)))
              (enqueue-secondary-index-work! this))
            res)))))

  (db-name [_] (:db-name opts))

  (dir [_] (env-dir lmdb))

  (close [this]
    (when-not local-closed?
      (case (release-shared-local-store! this)
        :detached
        (set! local-closed? true)

        :close
        (do
          (set! local-closed? true)
          (close-store-resources! this))))
    nil)

  (closed? [_] (or local-closed? (closed-kv? lmdb)))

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

  (max-tx [_] max-tx)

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
          (check this attr old new))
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
                    result   (apply-schema-update!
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
                (merge-missing-idoc-indices lmdb idoc-indices schema* opts)))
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
        (check this attr o p)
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
        (let [lk (index->k :eav lmdb schema datom false)
              hk (index->k :eav lmdb schema datom true)
              lv (index->v :eav lmdb schema datom false)
              hv (index->v :eav lmdb schema datom true)
              ds (mapv #(retrieved->datom lmdb attrs %)
                       (list-range lmdb c/eav [:closed lk hk] :id
                                   [:closed lv hv] :avg))]
          (if (and (some? (:v datom))
                   (or (b/giant? lv)
                       (cd/custom-type? (:db/valueType (schema (:a datom))))))
            (filterv #(value-equal? (:v datom) (:v %)) ds)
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

  (e-sample [this a]
    (with-read-schema [schema]
      (let [aid ( :db/aid (schema a))]
        (or (when-let [res (not-empty
                             (get-range lmdb c/meta
                                        [:closed-open [aid 0]
                                         [aid c/init-exec-size-threshold]]
                                        :int-int :id))]
              (r/vertical-tuples (sequence (map peek) res)))
            (e-sample* this a aid)))))

  (default-ratio [this a]
    (with-read-schema [schema]
      (let [aid ( :db/aid (schema a))]
        (or (get-value lmdb c/meta [aid :ratio] :data :double)
            (default-ratio* this a aid)))))

  (start-sampling [this]
    (when (:background-sampling? opts)
      (when-not @scheduled-sampling
        (let [scheduler ^ScheduledExecutorService (u/get-scheduler)
              fut       (.scheduleWithFixedDelay
                          scheduler
                          ^Runnable #(let [exe (a/get-executor)]
                                       (when (a/running? exe)
                                         (a/exec exe
                                                 (->SamplingWork this exe))))
                          ^long (rand-int c/sample-processing-interval)
                          ^long c/sample-processing-interval
                          TimeUnit/SECONDS)]
          (vreset! scheduled-sampling fut)))))

  (stop-sampling [_]
    (when-let [fut @scheduled-sampling]
      (.cancel ^ScheduledFuture fut true)
      (vreset! scheduled-sampling nil)))

  (analyze [this a]
    (if a
      (analyze* this a)
      (doseq [[attr props] schema
              :when (and (:db/aid props)
                         (not (contains? c/implicit-schema attr)))]
        (analyze* this attr)))
    :done)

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
      (if (:db/aid (schema a))
        (key-range-count
          lmdb c/ave
          [:closed
           (datom->indexable lmdb schema (d/datom c/e0 a nil) false)
           (datom->indexable lmdb schema (d/datom c/emax a nil) true)]
          :avg)
        0)))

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
    (with-read-schema [schema attrs]
      (list-range-some
        lmdb (index->dbi index)
        (datom-pred->kv-pred lmdb attrs index pred)
        [:closed (index->k index lmdb schema low-datom false)
         (index->k index lmdb schema high-datom true)] (index->ktype index)
        [:closed (index->v index lmdb schema low-datom false)
         (index->v index lmdb schema high-datom true)] (index->vtype index))))

  (tail-filter [_ index pred high-datom low-datom]
    (with-read-schema [schema attrs]
      (list-range-some
        lmdb (index->dbi index)
        (datom-pred->kv-pred lmdb attrs index pred)
        [:closed-back (index->k index lmdb schema high-datom true)
         (index->k index lmdb schema low-datom false)] (index->ktype index)
        [:closed-back (index->v index lmdb schema high-datom true)
         (index->v index lmdb schema low-datom false)] (index->vtype index))))

  (slice-filter [_ index pred low-datom high-datom]
    (with-read-schema [schema attrs]
      (list-range-keep
        lmdb (index->dbi index)
        (datom-pred->kv-pred lmdb attrs index pred)
        [:closed (index->k index lmdb schema low-datom false)
         (index->k index lmdb schema high-datom true)] (index->ktype index)
        [:closed (index->v index lmdb schema low-datom false)
         (index->v index lmdb schema high-datom true)] (index->vtype index))))

  (rslice-filter [_ index pred high-datom low-datom]
    (with-read-schema [schema attrs]
      (list-range-keep
        lmdb (index->dbi index)
        (datom-pred->kv-pred lmdb attrs index pred)
        [:closed-back (index->k index lmdb schema high-datom true)
         (index->k index lmdb schema low-datom false)] (index->ktype index)
        [:closed-back (index->v index lmdb schema high-datom true)
         (index->v index lmdb schema low-datom false)] (index->vtype index))))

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

  (sample-ave-tuples [store out attr mcount val-ranges vpred get-v?]
    (when mcount
      (let [indices (u/reservoir-sampling mcount c/init-exec-size-threshold)]
        (.ave-tuples store out attr val-ranges vpred get-v? indices)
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
               embedding-providers counts column-pool opts schema rschema
               attrs read-schema max-aid max-gt
               max-tx state-sync-ms scheduled-sampling write-txn sampling-lock
               local-closed? shared-dir-key]} fields]
    `(Store. ~lmdb ~(or index-lmdb lmdb) ~writer-indexes
             ~search-engines ~vector-indices ~embedding-indices ~idoc-indices
             ~embedding-providers ~counts ~column-pool ~opts ~schema ~rschema
             ~attrs ~(or read-schema `(AtomicReference.)) ~max-aid
             ~max-gt nil ~max-tx ~state-sync-ms ~scheduled-sampling ~write-txn
             ~sampling-lock ~local-closed? ~shared-dir-key)))

(defn ^:no-doc select-entities
  "Project scalar attributes for resolved IDs in input order with one EAV
  cursor."
  ([^Store store ids names aids id?]
   (entity/select-entities (.-lmdb store) ids names aids id?))
  ([^Store store ids names aids id? decode]
   (entity/select-entities (.-lmdb store) ids names aids id? decode))
  ([^Store store ids names aids id? decode slots]
   (entity/select-entities (.-lmdb store) ids names aids id? decode slots)))

(defn ^:no-doc ea-first-v-reader
  "Prepare repeated scalar reads inside the currently owned native writer.
  Return nil outside an owned writer. Callers must establish that attributes
  use built-in scalar types. The reader must not escape or cross a callback."
  ([^Store store] (ea-first-v-reader store idx/avg-buffer->v))
  ([^Store store decode]
   (let [lmdb   (.-lmdb store)
         native (kv/raw-lmdb lmdb)
         schema (schema store)]
     (when (and (lmdb/writing? native)
                (Thread/holdsLock (lmdb/write-txn native)))
       (let [read (cpp/resolution-value-reader native lmdb decode)]
         (fn [e a] (read e (:db/aid (schema a)))))))))

(defn ^:no-doc ref-attr-adjacency
  "Scan a ref-valued AVE attribute directly into a primitive adjacency map.
   `bound-side` selects whether entity IDs or ref values are map keys."
  [^Store store attr bound-side]
  (let [props       ((schema store) attr)
        capacity    (int (min (long Integer/MAX_VALUE)
                              (max 16 (long (.cardinality store attr)))))
        adjacency   (LongObjectHashMap. capacity)
        entity-key? (= bound-side :e)]
    (when props
      (let [lmdb (.-lmdb store)
            aid  (:db/aid props)
            vt   (idx/storage-type lmdb props)]
        (ave-tuples-scan*
          lmdb aid vt [[[:closed c/v0] [:closed c/vmax]]] nil
          (fn [kv]
            (let [entity (long (.getLong ^ByteBuffer (lmdb/v kv) 0))
                  value  (long (idx/avg-buffer->v lmdb (lmdb/k kv)))
                  k      (if entity-key? entity value)
                  v      (if entity-key? value entity)
                  values ^LongArrayList (.get adjacency k)]
              (if values
                (.add values v)
                (let [values (LongArrayList.)]
                  (.add values v)
                  (.put adjacency k values))))))))
    adjacency))

(defn- write-giant-value!
  [lmdb rtx giant-id out]
  (let [dbi (i/get-dbi lmdb c/giants false)]
    (lmdb/put-read-key dbi rtx giant-id :id)
    (if-let [buffer (lmdb/get-kv dbi rtx)]
      (enc/write-value!
        out (d/datom-v (idx/decode-giant-datom (b/get-bytes buffer))))
      (raise "Missing giant value" {:giant-id giant-id}))))

(defn write-entity!
  "Write a plain scalar projection from EAV into Nippy under one read snapshot.
  Attribute keys are pre-encoded Nippy keywords. No borrowed values escape;
  giant values use their existing decoder in the same snapshot."
  ([store out eid keys aids id?]
   (write-entity! store out eid keys aids id? nil))
  ([^Store store ^ByteBuffer out eid ^objects keys ^longs aids id? writer]
   (let [lmdb  (.-lmdb store)
         n     (alength aids)
         start (if writer (wire/start! writer out) (enc/start-map! out))]
     (when id?
       (when-not writer (enc/write-value! out :db/id))
       (enc/write-value! out eid))
     (if (zero? n)
       (if writer (wire/finish! writer out start (if id? 1 0))
           (enc/finish-map! out start (if id? 1 0)))
       (scan/scan lmdb c/eav
         (with-open [^AutoCloseable iter
                     (lmdb/val-iterator (lmdb/iterate-list-val-full
                                          dbi rtx cur))]
           (loop [index 0
                  next? (lmdb/seek-key iter eid :id)
                  count (long (if id? 1 0))]
             (if (and next?
                      (< index n))
               (let [^ByteBuffer value (lmdb/next-val iter)
                     aid               (b/avg->aid value)
                     index             (entity/advance-aid-index aids index n aid)
                     match?            (and (< index n)
                                            (= aid (aget aids index)))]
                 (when match?
                   (when-not writer (.put out ^bytes (aget keys index)))
                   (let [giant-id (b/avg->giant-id value)]
                     (if (= giant-id c/normal)
                       (enc/write-avg! out value)
                       (write-giant-value! lmdb rtx giant-id out))))
                 (recur (if match? (inc index) index)
                        (lmdb/has-next-val iter)
                        (long (if match?
                                (if writer
                                  (bit-set count (+ index (if id? 1 0)))
                                    (inc count))
                                count))))
               (if writer (wire/finish! writer out start count)
                   (enc/finish-map! out start count)))))
         ;; Preserve Nippy's overflow exception for transport growth/retry.
         #_{:clj-kondo/ignore [:type-mismatch]}
         ; scan's lint hook binds e to nil
         (throw e))))))

(defn- tuple-field-buffers
  [iter eid ^longs aids]
  (let [n      (alength aids)
        values (object-array n)]
    (loop [index 0
           next? (lmdb/seek-key iter eid :id)]
      (cond
        (= index n) values
        (not next?) nil
        :else
        (let [^ByteBuffer value (lmdb/next-val iter)
              aid               (b/avg->aid value)
              target            (aget aids index)]
          (cond
            (> aid target) nil
            (= aid target)
            (do
              ;; Cursor and decompression buffers can be reused on the next
              ;; move. Own the bytes until all required fields are present.
              (aset values index (ByteBuffer/wrap (b/get-bytes value)))
              (recur (inc index) (and (< (inc index) n)
                                      (lmdb/has-next-val iter))))
            :else (recur index (lmdb/has-next-val iter))))))))

(defn- write-tuple!
  [^Store store ^ByteBuffer out eid ^longs aids ^ints field-indexes]
  (let [lmdb (.-lmdb store)
        n    (alength field-indexes)]
    (scan/scan lmdb c/eav
      (with-open [^AutoCloseable iter
                  (lmdb/val-iterator (lmdb/iterate-list-val-full dbi rtx cur))]
        ;; Gather required fields in one forward EAV pass, then encode in find
        ;; order. Emit nothing until the row is complete: discarding a partial
        ;; tuple could invalidate the enclosing Nippy cache's references.
        (if-let [^objects values (tuple-field-buffers iter eid aids)]
          (do
            (enc/start-tuple! out n)
            (dotimes [index n]
              (let [value    (aget values (aget field-indexes index))
                    giant-id (b/avg->giant-id value)]
                (if (= giant-id c/normal)
                  (enc/write-avg! out value)
                  (write-giant-value! lmdb rtx giant-id out)))))
          (enc/write-value! out nil)))
      #_{:clj-kondo/ignore [:type-mismatch]}
      (throw e))))

(defn prepare-tuple-writer
  "Prepare direct encoding of required scalar attributes in find order. The
  writer opens its own snapshot on every invocation, including buffer retries."
  [schema attributes]
  (when (and (< (count attributes) (long c/+wire-datom-batch-size+))
             (every? #(let [props (schema %)]
                        (and (:db/aid props)
                             (not= :db.cardinality/many (:db/cardinality props))
                             (not (cd/custom-type? (value-type props)))))
                     attributes))
    (let [find-aids     (mapv #(:db/aid (schema %)) attributes)
          aids          (long-array (sort (distinct find-aids)))
          indexes       (zipmap (seq aids) (range))
          field-indexes (int-array (map indexes find-aids))]
      (fn [store out eid] (write-tuple! store out eid aids field-indexes)))))

(defn prepare-encoded-field-reader
  "Compile a reader that returns, for each entity id in order, the required
  scalar fields as owned storage buffers in `attributes` order under one EAV
  snapshot. Returns nil when an entity lacks a field or holds a giant value, so
  the caller can fall back to the general executor. Buffers are owned copies
  and may be written after the snapshot closes."
  [schema attributes]
  (when (and (seq attributes)
             (< (count attributes) (long c/+wire-datom-batch-size+))
             (every? #(let [props (schema %)]
                        (and (:db/aid props)
                             (not= :db.cardinality/many (:db/cardinality props))
                             (not (cd/custom-type? (value-type props)))))
                     attributes))
    (let [aids (long-array (map #(:db/aid (schema %)) attributes))]
      (fn [^Store store eids]
        (let [lmdb (.-lmdb store)]
          (scan/scan lmdb c/eav
            (with-open [^AutoCloseable iter
                        (lmdb/val-iterator (lmdb/iterate-list-val-full
                                             dbi rtx cur))]
              (loop [es  (seq eids)
                     out (transient [])]
                (if es
                  (when-let [^objects values
                             (tuple-field-buffers iter (long (first es)) aids)]
                    (if (some (fn [^ByteBuffer v]
                                (not= c/normal (b/avg->giant-id v)))
                              values)
                      nil
                      (recur (next es) (conj! out values))))
                  (persistent! out))))
            (throw e)))))))


(defn e-sample*
  [^Store store a aid]
  (when-not (.closed? store)
    (let [lmdb   (.-lmdb store)
          counts ^ConcurrentHashMap (.-counts store)
          as     (.a-size store a)
          ts     (FastList. (int c/init-exec-size-threshold))]
      (.put counts aid as)
      (.sample-ave-tuples store ts a as [[[:closed c/v0] [:closed c/vmax]]]
                          nil false)
      (when-not (.closed? store)
        ;; Sampling metadata is an advisory cache; query reads should still
        ;; succeed if persisting it loses a WAL race or times out.
        (try
          (transact-kv lmdb (map-indexed
                              (fn [i ^objects t]
                                [:put c/meta [aid i] ^long (aget t 0)
                                 :int-int :id])
                              ts))
          (catch Exception _)))
      ts)))

(defn batch-count-size?
  "Amortize batch setup while bounding temporary native memory."
  [n]
  (<= 256 n 4096))

(defn- packed-list-counts
  "Count a bounded batch of uncompressed, fixed-width keys. The cursor
  and key buffer remain live until the native batch is destroyed."
  ^longs [lmdb dbi-name n width fill!]
  (let [raw (kv/raw-lmdb lmdb)]
    (when (and (batch-count-size? n)
               (instance? datalevin.binding.cpp.CppLMDB raw)
               (not (lmdb/writing? raw))
               (nil? (i/key-compressor raw))
               (not (custom-kv/custom-dbi? raw dbi-name)))
      (let [buf (bf/allocate-buffer (* (long n) (long width)))]
        (try
          (when (fill! buf)
            #_{:clj-kondo/ignore [:unused-binding]} ; scan manages dbi and rtx
            (scan/scan raw dbi-name
              (.countBatch ^Cursor cur (.flip buf) width)
              (throw e)))
          (finally (bf/release-buffer! buf)))))))

(defn entity-widths
  "Return EAV duplicate counts in sample order, including repeated IDs."
  ^longs [lmdb ^List entities]
  (let [n (.size entities)]
    (or (packed-list-counts
          lmdb c/eav n Long/BYTES
          (fn [^ByteBuffer buf]
            (dotimes [i n] (.putLong buf (long (.get entities i))))
            true))
        (long-array (map #(i/list-count lmdb c/eav % :id) entities)))))

(defn long-key-batch-counts
  "Return AVE degrees in input order, or nil when scalar lookups are needed."
  ^longs [^Store store attr ^List rows index]
  (let [props ((schema store) attr)
        vt    (:db/valueType props)
        aid   (:db/aid props)
        n     (.size rows)]
    (when (and aid
               (or (identical? vt :db.type/ref)
                   (identical? vt :db.type/long)))
      ;; AVG has an int aid, type byte, long, separator and giant flag.
      (packed-list-counts
        (.-lmdb store) c/ave n 15
        (fn [^ByteBuffer buf]
          (loop [i 0]
            (if (< i n)
              (let [v (aget ^objects (.get rows i) index)]
                (when (instance? Long v)
                  (b/put-buffer buf (b/indexable c/e0 aid v vt c/g0) :avg)
                  (recur (inc i))))
              true)))))))

(defn long-key-fanout-summary
  "Read a sample's posting-list degrees using one AVE cursor. Consecutive
  occurrences of the same key share a lookup and each contribute a row.
  Returns nil for keys that need the ordinary per-row lookup."
  [^Store store attr ^List rows index]
  (let [props ((schema store) attr)
        vt    (:db/valueType props)
        aid   (:db/aid props)
        raw   (kv/raw-lmdb (.-lmdb store))
        n     (.size rows)]
    (when (and aid
               (or (identical? vt :db.type/ref)
                   (identical? vt :db.type/long))
               (instance? datalevin.binding.cpp.CppLMDB raw)
               (not (custom-kv/custom-dbi? raw c/ave)))
      #_{:clj-kondo/ignore [:unused-binding]} ; scan manages the DBI internally
      (scan/scan raw c/ave
        (loop [i           0
               last-key    0
               last-degree 0
               hits        0
               sum         0.0]
          (if (< i n)
            (let [v (aget ^objects (.get rows i) index)]
              (when (instance? Long v)
                (let [k      (long v)
                      degree (if (and (pos? i)
                                      (= k last-key))
                               last-degree
                               (long (cpp/list-count-at
                                       rtx cur (b/indexable c/e0 aid k vt c/g0)
                                       :avg)))]
                  (recur (inc i) k degree (if (pos? degree) (inc hits) hits)
                         (+ sum degree)))))
            {:n n :sum sum :hits hits}))
        (throw e)))))

(defn default-ratio*
  [^Store store a aid]
  (when-not (.closed? store)
    (let [card ^long (.cardinality store a)]
      (if (zero? card)
        1.0
        (let [ratio (double (/ ^long (.a-size store a) card))
              lmdb  (.-lmdb store)]
          (when-not (.closed? store)
            (try
              (transact-kv lmdb
                           [[:put c/meta [aid :ratio] ratio :data :double]])
              (catch Exception _)))
          ratio)))))

(defn- analyze*
  [^Store store attr]
  (when-let [aid (:db/aid ((schema store) attr))]
    (default-ratio* store attr aid)
    (e-sample* store attr aid)))

(defn sampling
  "sample a random changed attribute at a time"
  [^Store store]
  (let [n          (count (attrs store))
        [aid attr] (nth (seq (attrs store)) (rand-int n))
        counts     ^ConcurrentHashMap (.-counts store)
        acount     ^long (.getOrDefault counts aid 0)]
    (when-let [^long new-acount (a-size store attr)]
      (when (< (* acount ^double c/sample-change-ratio)
               (Math/abs (- new-acount acount)))
        (analyze* store attr)))))

(deftype SamplingWork [^Store store exe]
  IAsyncWork
  (work-key [_] (->> (db-name store) hash (str "sampling") keyword))
  (do-work [_]
    (when (a/running? exe)
      (let [rlock (.readLock ^ReentrantReadWriteLock (.-sampling-lock store))]
        (when (.tryLock rlock)
          (try
            (when-not (closed? store)
              (sampling store))
            (catch Throwable _)
            (finally
              (.unlock rlock)))))))
  (combine [_] nil)
  (callback [_] nil))

(defn- check [store attr old new]
  (vld/validate-schema-mutation store (.-lmdb ^Store store) attr old new))

(defn- plan-schema-update
  [^Store store schema-update del-attrs rename-map]
  (validate-schema-operations schema-update del-attrs rename-map)
  (let [schema-update (or schema-update {})
        deletions     (vec (set (or del-attrs [])))
        deletion-set  (set deletions)
        renames       (normalize-schema-renames (or rename-map {}))
        endpoints     (concat (keys renames) (vals renames))]
    (when-let [attr (first (filter deletion-set (keys schema-update)))]
      (raise "Cannot patch and delete the same schema attribute"
               {:error     :schema/update-conflict
                :attribute attr}))
    (when-let [attr (first (filter deletion-set endpoints))]
      (raise "Cannot delete an attribute participating in a rename"
               {:error     :schema/update-conflict
                :attribute attr}))
    (let [current-schema  (schema store)
          rename-plans    (schema-rename-plans
                            current-schema schema-update renames)
          resolved-update (resolve-renamed-schema-patches
                            schema-update rename-plans)
          prepared-update (prepare-schema-update
                            current-schema resolved-update)]
      ;; Check every property mutation before any value re-encoding begins.
      (when (seq prepared-update)
        (vld/validate-schema (merge current-schema prepared-update)))
      (doseq [[attr new] prepared-update
              :let       [old (current-schema attr)]
              :when      old]
        (check store attr old new))
      (let [patched-schema
            (if (seq prepared-update)
              (merge current-schema
                     (update-schema current-schema prepared-update))
              current-schema)
            deletions-to-apply
            (filterv #(contains? patched-schema %) deletions)]
        (doseq [attr deletions-to-apply]
          (vld/validate-attr-deletable (populated-attr? store attr)))
        (let [after-deletions (apply dissoc patched-schema deletions)
              final-schema
              (reduce
                (fn [result {:keys [old new pending?]}]
                  (if pending?
                    (let [props (result old)]
                      (when (or (nil? props) (contains? result new))
                        (raise "Schema rename cannot be applied"
                                 {:error     :schema/rename-conflict
                                  :attribute old
                                  :target    new}))
                      (-> result (dissoc old) (assoc new props)))
                    result))
                after-deletions rename-plans)
              renames-to-apply
              (into {} (keep (fn [{:keys [old new pending?]}]
                               (when pending? [old new])))
                    rename-plans)]
          (vld/validate-schema final-schema)
          (cd/validate-schema! (.-lmdb store) final-schema)
          {:schema-update resolved-update
           :del-attrs     deletions-to-apply
           :rename-map    renames-to-apply
           :final-schema  final-schema})))))

(defn- apply-schema-update!
  [store schema-update del-attrs rename-map]
  (let [{:keys [schema-update del-attrs rename-map final-schema]}
        (plan-schema-update store schema-update del-attrs rename-map)]
    (datalevin.interface/set-schema store schema-update)
    (doseq [attr del-attrs]
      (datalevin.interface/del-attr store attr))
    (doseq [[old new] rename-map]
      (datalevin.interface/rename-attr store old new))
    (let [result (schema store)]
      (when-not (= final-schema result)
        (raise "Schema update result differed from its validated plan"
                 {:error    :schema/update-conflict
                  :expected final-schema
                  :actual   result}))
      result)))

(defn- migrate-attr-values*
  [^Store store attr new-vt]
  (let [lmdb   (.-lmdb store)
        s      (schema store)
        props  (s attr)
        old-vt (idx/storage-type lmdb props)
        aid    (props :db/aid)
        noindex?
        (:db/noindex props)
        datoms (if noindex?
                 ;; Restrict duplicate values to this attribute before decoding.
                 ;; Unrelated custom payload references must not be resolved
                 ;; as a side effect of migrating this attribute.
                 (.slice store :eav
                         (d/datom c/e0 attr c/v0)
                         (d/datom c/emax attr c/vmax))
                 (.slice store :ave
                         (d/datom c/e0 attr c/v0)
                         (d/datom c/emax attr c/vmax)))]
    (when (seq datoms)
      (let [errors  (volatile! [])
            coerced (mapv
                      (fn [^Datom datom]
                        (try
                          (let [v     (.-v datom)
                                new-v (prep/type-coercion new-vt v)]
                            [datom new-v])
                          (catch Exception ex
                            (vswap! errors conj
                                    {:entity (.-e datom)
                                     :value  (.-v datom)
                                     :error  (.getMessage ex)})
                            nil)))
                      datoms)]
        (when (seq @errors)
          (raise "Cannot migrate attribute values to new type"
                   {:attribute   attr
                    :target-type new-vt
                    :errors      @errors}))
        (let [txs       (FastList.)
              threshold c/*giants-zstd-threshold*
              level     c/*giants-zstd-level*]
          ;; 1) delete old datoms using old :data encoding
          (doseq [[^Datom datom _] coerced]
            (let [e  (.-e datom)
                  v  (.-v datom)
                  i  ^Indexable (b/indexable e aid v old-vt c/g0)
                  gt (when (b/giant? i)
                       (let [[_ ^Retrieved r]
                             (nth
                               (list-range
                                 lmdb c/eav [:closed e e] :id
                                 [:closed
                                  i
                                  (Indexable. e aid v (.-f i) (.-b i) c/gmax)]
                                 :avg)
                               0)]
                         (.-g r)))
                  ii (Indexable. e aid v (.-f i) (.-b i) (or gt c/normal))]
              (when-not noindex?
                (.add txs (lmdb/kv-tx :del-list c/ave ii [e] :avg :id)))
              (.add txs (lmdb/kv-tx :del-list c/eav e [ii] :id :avg))
              (when gt
                (.add txs (lmdb/kv-tx :del c/giants gt :id)))))
          ;; 2) insert new datoms using new typed encoding
          (doseq [[^Datom datom new-v] coerced]
            (let [e      (.-e datom)
                  cur-gt (max-gt store)
                  i      (b/indexable e aid new-v new-vt cur-gt)
                  giant? (b/giant? i)]
              (when-not noindex?
                (.add txs (lmdb/kv-tx :put c/ave i e :avg :id)))
              (.add txs (lmdb/kv-tx :put c/eav e i :id :avg))
              (when giant?
                (.advance-max-gt store)
                (let [{:keys [value vtype]} (encode-giant-datom
                                              (d/datom e attr new-v) nil
                                              threshold level)]
                  (.add txs (lmdb/kv-tx :put c/giants cur-gt value
                                        :id vtype [:append]))))))
          ;; 3) single atomic write
          (transact-kv lmdb txs))))))

(defn migrate-attr-values
  "Re-encode all datoms for `attr` from :data (untyped) to `new-vt`.
   Validates every value can be coerced first. Deletes old datoms with
   the old :data encoding, then inserts new datoms with the new typed
   encoding, all in a single atomic `transact-kv` call."
  [^Store store attr new-vt]
  (locking (.-write-txn store)
    (giant-id-for-write! store)
    (migrate-attr-values* store attr new-vt)))

(def ^:private ^:const ft-ds-slot 0)
(def ^:private ^:const vi-ds-slot 1)
(def ^:private ^:const em-ds-slot 2)
(def ^:private ^:const id-ds-slot 3)
;; Keep asynchronous jobs grouped by index type when assigning ordinals.
(def ^:private ^:const ft-jobs-slot 4)
(def ^:private ^:const vi-jobs-slot 5)
(def ^:private ^:const em-jobs-slot 6)
(def ^:private ^:const id-jobs-slot 7)
(def ^:private ^:const em-candidates-slot 8)
(def ^:private ^:const ft-deletes-slot 9)
(def ^:private ^:const vi-deletes-slot 10)

(deftype ^:private PendingTextOp [^Datom datom op])
(deftype ^:private GiantWrites [^HashMap ids threshold level])

(def ^:private ^:const recent-attr-slot 0)
(def ^:private ^:const recent-info-slot 1)
(def ^:private ^:const attr-infos-slot 2)
(def ^:private ^:const work-slot 3)
(def ^:private ^:const giant-writes-slot 4)

(defn- index-work! ^objects [^objects state]
  (or (aget state work-slot)
      (let [work (object-array (inc vi-deletes-slot))]
        (aset state work-slot work)
        work)))

(defn- add-index-work!
  "Allocate a transaction's secondary-index list only on its first item."
  [^objects work ^long slot item]
  (let [^FastList items (or (aget work slot)
                          (let [items (FastList.)]
                            (aset work slot items)
                            items))]
    (.add items item)))

(defn- search-domain-config
  [^Store store domain]
  (let [store-opts (opts store)]
    (or (get-in store-opts [:search-domains domain])
        (when (= c/default-domain domain) (:search-opts store-opts))
        {})))

(defn- collect-fulltext
  [^Store store state domains text ref job-op op candidate]
  (when-not (str/blank? text)
    (doseq [domain domains]
      (let [^objects work (index-work! state)]
        (if (si/async-indexing? (search-domain-config store domain))
          (let [job {:type :fulltext :domain domain :op job-op :ref ref
                     :value text}]
            (add-index-work! work ft-jobs-slot
                             (if candidate (PendingTextOp. candidate job) job)))
          (let [op [[domain] op]]
            (add-index-work! work ft-ds-slot
                             (if candidate (PendingTextOp. candidate op) op))
            (when (identical? :delete job-op)
              (aset work ft-deletes-slot true))))))))

(defn embedding-domain-config
  [^Store store domain]
  (get-in (opts store) [:embedding-domains domain]))

(defn- async-embedding-domain?
  [^Store store domain]
  (si/async-indexing? (embedding-domain-config store domain)))

(defn- collect-embedding-work
  [store state domains ^Datom datom ref added? ^IdentityHashMap embedding-plan
   candidate]
  (let [^HashMap vectors (when embedding-plan (.get embedding-plan datom))]
    (doseq [domain domains]
      (if (async-embedding-domain? store domain)
        (let [job {:type :embedding :domain domain
                   :op (if added? :add :delete) :ref ref :value (.-v datom)}]
          (add-index-work! (index-work! state) em-jobs-slot
                           (if candidate (PendingTextOp. candidate job) job)))
        (let [vec-data (when vectors (.get vectors domain))]
          ;; Pending synchronous additions receive their vectors after the KV
          ;; loop has established cancellations and physical document refs.
          (when (or candidate vec-data (not added?))
            (let [op [domain (if added? [:a [ref vec-data]] [:d ref])]]
              (add-index-work! (index-work! state) em-ds-slot
                               (if candidate (PendingTextOp. candidate op)
                                 op)))))))))

(defn- vector-domain-config
  [^Store store domain]
  (or (get-in (opts store) [:vector-domains domain])
      (:vector-opts (opts store))
      {}))

(defn- async-vector-domain?
  [^Store store domain]
  (si/async-indexing? (vector-domain-config store domain)))

(defn- idoc-domain-indexing-opts
  [^Store store domain]
  (let [store-opts  (opts store)
        domain-opts (get-in store-opts [:idoc-domains domain])]
    ;; Idoc domain options merge over the defaults, including when a domain
    ;; overrides only its indexed paths and inherits the indexing mode.
    (if (contains? domain-opts :indexing-mode)
      domain-opts
      (:idoc-opts store-opts))))

(defn ^:no-doc async-idoc-domain?
  [^Store store domain]
  (si/async-indexing? (idoc-domain-indexing-opts store domain)))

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

(defn- collect-idoc
  [^Store store state domain op]
  (add-index-work! (index-work! state)
                   (if (async-idoc-domain? store domain)
                     id-jobs-slot id-ds-slot)
                   [domain op]))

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

(defn embedding-provider
  [^Store store domain]
  (or (get-in (opts store) [:embedding-domain-providers domain])
      ((.-embedding-providers store) domain)))

(defn- bound-index-view
  [^ConcurrentHashMap views index lmdb]
  (when-let [^objects entry (.get views index)]
    (when (identical? (aget entry 0) lmdb)
      (aget entry 1))))

(defn- index-lookup
  "Use the committed domain map for reads and bind requested domains to a
  scoped writer on demand. Index operators group work by handle identity."
  [^Store store indices transfer]
  (if-let [writer-indexes (.-writer-indexes store)]
    (let [lmdb (.-lmdb store)]
      (fn [domain]
        (when-let [index (indices domain)]
          (let [^ConcurrentHashMap views
                (or @writer-indexes
                    (locking writer-indexes
                      (or @writer-indexes
                          (vreset! writer-indexes (ConcurrentHashMap.)))))]
            (or (bound-index-view views index lmdb)
                (locking views
                  (or (bound-index-view views index lmdb)
                      (let [view (transfer index lmdb)]
                        (.put views index (object-array [lmdb view]))
                        view))))))))
    indices))

(defn ^:no-doc search-engine-lookup
  [^Store store]
  (index-lookup store (.-search-engines store) search/transfer))

(defn ^:no-doc vector-index-lookup
  [^Store store]
  (index-lookup store (.-vector-indices store) v/transfer))

(defn ^:no-doc embedding-index-lookup
  [^Store store]
  (index-lookup store (.-embedding-indices store) v/transfer))

(defn ^:no-doc idoc-index-lookup
  [^Store store]
  (index-lookup store (store-idoc-indices store) idoc/transfer))

(defn embedding-index-by-domain
  [^Store store domain]
  ((embedding-index-lookup store) domain))

(defn secondary-index-jobs
  [^Store store]
  ;; Share sampling's lifetime guard: close takes its write lock, while
  ;; ordinary writes can progress throughout this read-only snapshot.
  (let [rlock     (.readLock ^ReentrantReadWriteLock (.-sampling-lock store))
        read-jobs (fn []
                    (if (closed? store)
                      []
                      (mapv second
                            (get-range (.-lmdb store)
                                       c/secondary-index-jobs
                                       [:all]
                                       :data
                                       :data))))]
    (if (.tryLock rlock)
      (try (read-jobs) (finally (.unlock rlock)))
      ;; A caller may already hold the writer monitor. Never wait for close's
      ;; sampling lock while close is waiting for that same monitor.
      (locking (.-write-txn store) (read-jobs)))))

(defn- secondary-index-job
  [^Store store job-id]
  (locking (.-write-txn store)
    (when-not (closed? store)
      (get-value (.-lmdb store) c/secondary-index-jobs job-id :data :data))))

(defn secondary-index-status
  [^Store store]
  (let [jobs        (secondary-index-jobs store)
        now-ms      (System/currentTimeMillis)
        init-status (secondary-index-status-init)
        counts      (reduce add-job-to-secondary-index-status init-status jobs)
        by-domain   (reduce
                     (fn [acc job]
                       (let [k [(:job/type job) (:job/domain job)]]
                         (update acc k
                                 #(add-job-to-secondary-index-status
                                   (or % init-status)
                                   job))))
                     {}
                     jobs)]
    (assoc (finalize-secondary-index-status now-ms counts)
           :by-domain
           (into {}
                 (map (fn [[k status]]
                        [k (finalize-secondary-index-status now-ms status)]))
                 by-domain))))

(defn- update-secondary-index-job!
  [^Store store job]
  (transact-kv (.-lmdb store) [(si/job-tx job)]))

(defn- embedding-job-application
  [^Store store job]
  (let [domain (:job/domain job)
        ref    (:job/ref job)
        index  (or (embedding-index-by-domain store domain)
                   (raise "Embedding index is not initialized"
                            {:domain domain
                             :job job}))]
    (case (:job/op job)
      :add
      (let [provider   (or (embedding-provider store domain)
                           (raise "Embedding provider is not initialized"
                                    {:domain domain
                                     :job job}))
            dimensions (get-in (embedding-domain-config store domain)
                               [:dimensions])
            vec-data   (ensure-embedding-vector!
                        domain
                        dimensions
                        (first (emb/embedding provider
                                              [(embedding-job-item job)]
                                              nil)))]
        (fn []
          (remove-vec index ref)
          (add-vec index ref vec-data)))

      :delete
      (fn []
        (remove-vec index ref))

      (raise "Unsupported embedding secondary index op"
               {:op (:job/op job)
                :job job}))))

(defn- vector-job-application
  [^Store store job]
  (let [domain (:job/domain job)
        ref    (:job/ref job)
        index  (or ((vector-index-lookup store) domain)
                   (raise "Vector index is not initialized"
                            {:domain domain
                             :job job}))]
    (case (:job/op job)
      :add
      (let [vec-data (:job/value job)]
        (fn []
          (remove-vec index ref)
          (add-vec index ref vec-data)))

      :delete
      (fn []
        (remove-vec index ref))

      (raise "Unsupported vector secondary index op"
               {:op (:job/op job)
                :job job}))))

(defn- fulltext-job-application
  [^Store store job]
  (let [domain (:job/domain job)
        ref    (:job/ref job)
        engine (or ((search-engine-lookup store) domain)
                   (raise "Fulltext search engine is not initialized"
                            {:domain domain
                             :job job}))]
    (case (:job/op job)
      :add
      (let [doc-text (:job/value job)]
        (fn []
          (add-doc engine ref doc-text true)))

      :delete
      (fn []
        (remove-fulltext-doc-idempotently! engine ref))

      (raise "Unsupported fulltext secondary index op"
               {:op (:job/op job)
                :job job}))))

(defn- idoc-job-application
  [^Store store job]
  (let [domain (:job/domain job)
        index  (or ((idoc-index-lookup store) domain)
                   (raise "Idoc index is not initialized"
                          {:domain domain :job job}))]
    (when-not (= :transact (:job/op job))
      (raise "Unsupported idoc secondary index op" {:job job}))
    (fn []
      (let [ops (FastList.)
            txs (FastList.)]
        (doseq [[op patch] (:job/value job)]
          (.add ops [domain (cond-> op patch (with-meta {:idoc/patch patch}))]))
        (let [actions (idoc-index {domain index} ops txs)]
          ;; Index changes and acknowledgement are one durable transaction.
          ;; A retry after a crash cannot apply an already committed delta.
          (.add txs (si/job-tx (si/completed-job job)))
          (transact-kv (.-lmdb store) txs)
          (idoc/apply-state-actions! actions))))))

(defn- secondary-index-job-application
  [^Store store job]
  (case (:job/type job)
    :fulltext (fulltext-job-application store job)
    :vector (vector-job-application store job)
    :embedding (embedding-job-application store job)
    :idoc (idoc-job-application store job)
    (raise "Unsupported secondary index job type"
             {:type (:job/type job)
              :job job})))

(defn- secondary-index-retry-delay-ms
  [^Store store job]
  (let [base-ms  (long (get (opts store)
                            :async-secondary-index-retry-base-ms
                            c/*async-secondary-index-retry-base-ms*))
        max-ms   (long (get (opts store)
                            :async-secondary-index-retry-max-ms
                            c/*async-secondary-index-retry-max-ms*))
        attempts (inc (long (or (:job/attempts job) 0)))
        exp      (min 10 (dec attempts))
        delay-ms (* base-ms (bit-shift-left 1 exp))]
    (min max-ms delay-ms)))

(defn- claim-secondary-index-job!
  [^Store store job owner lease-ms retry-failed? retry-due-only?
   reclaim-failed-running?]
  (locking (.-write-txn store)
    (let [now-ms (System/currentTimeMillis)]
      (when-let [current (secondary-index-job store (:job/id job))]
        (when (claimable-secondary-index-job? now-ms
                                              retry-failed?
                                              retry-due-only?
                                              reclaim-failed-running?
                                              current)
          (let [claimed (si/claimed-job current
                                        owner
                                        (+ (long now-ms) (long lease-ms))
                                        now-ms)]
            (update-secondary-index-job! store claimed)
            claimed))))))

(defn- complete-claimed-secondary-index-job!
  [^Store store job owner apply-job!]
  (locking (.-write-txn store)
    (when-let [current (secondary-index-job store (:job/id job))]
      (when (claimed-secondary-index-job? current owner)
        (apply-job!)
        (when-not (= :idoc (:job/type current))
          (update-secondary-index-job! store (si/completed-job current)))
        true))))

(defn- fail-claimed-secondary-index-job!
  [^Store store job owner error]
  (locking (.-write-txn store)
    (when-let [current (secondary-index-job store (:job/id job))]
      (when (claimed-secondary-index-job? current owner)
        (update-secondary-index-job!
         store
         (si/failed-job current
                        error
                        (System/currentTimeMillis)
                        (secondary-index-retry-delay-ms store current)))
        true))))

(defn process-secondary-index-jobs!
  ([^Store store]
   (process-secondary-index-jobs! store nil))
  ([^Store store {:keys [max-jobs retry-due-only? reclaim-failed-running?]
                  :or {max-jobs Long/MAX_VALUE}
                  :as job-opts}]
   (let [now-ms       (System/currentTimeMillis)
         owner        (or (:owner job-opts)
                          (str (db-name store) "/" (UUID/randomUUID)))
         lease-ms     (long (get (opts store)
                                 :async-secondary-index-worker-lease-ms
                                 c/*async-secondary-index-worker-lease-ms*))
         retry-failed?
         (true? (:retry-failed? job-opts))
         processable? #(claimable-secondary-index-job? now-ms
                                                       retry-failed?
                                                       retry-due-only?
                                                       reclaim-failed-running?
                                                       %)
         jobs         (sort-by (juxt :job/type :job/domain :job/tx :job/ordinal)
                               (secondary-index-jobs store))
         blocked-idoc-domains
         (HashSet.)
         result       (volatile! {:processed-count 0
                                  :claimed-count 0
                                  :completed-count 0
                                  :failed-count 0
                                  :skipped-count 0})
         inc-result!  (fn [k]
                        (vswap! result update k (fnil u/long-inc 0)))]
     ;; Sort decoded keys: :data encoding does not preserve numeric tx order.
     ;; An idoc delta must not overtake an earlier failed or leased delta
     ;; in its domain.
     (doseq [job jobs
             :while (< (long (:processed-count @result)) (long max-jobs))
             :when (secondary-index-job-matches? job-opts job)]
       (let [idoc?  (= :idoc (:job/type job))
             domain (:job/domain job)]
         (when-not (and idoc?
                        (.contains blocked-idoc-domains domain))
           (let [run (fn []
                       (let [job (if idoc?
                                   (secondary-index-job store (:job/id job))
                                   job)]
                         (if (processable? job)
                           (do
                             (inc-result! :processed-count)
                             (if-let [claimed (claim-secondary-index-job!
                                                store job owner lease-ms
                                                retry-failed?
                                                retry-due-only?
                                                reclaim-failed-running?)]
                               (do
                                 (inc-result! :claimed-count)
                                 (try
                                   (let [apply-job!
                                         (secondary-index-job-application
                                           store claimed)]
                                     (if (complete-claimed-secondary-index-job!
                                           store claimed owner apply-job!)
                                       (do (inc-result! :completed-count) true)
                                       (do (inc-result! :skipped-count) false)))
                                   (catch Throwable e
                                     (if (fail-claimed-secondary-index-job!
                                           store claimed owner e)
                                       (inc-result! :failed-count)
                                       (inc-result! :skipped-count))
                                     false)))
                               (do (inc-result! :skipped-count) false)))
                           (si/completed-job? job))))
                 ;; Unlike embedding, idoc has no external provider call.
                 ;; Serialize claim through completion so another processor
                 ;; cannot skip its in-flight head and apply a later delta.
                 completed?
                 (if idoc?
                   (locking (.-write-txn store) (run))
                   (run))]
             (when (and idoc?
                        (not completed?))
               (.add blocked-idoc-domains domain))))))
     (cond-> (assoc @result :status (secondary-index-status store))
       (not (.isEmpty blocked-idoc-domains))
       (assoc :blocked-idoc-domains (set blocked-idoc-domains))))))

(defn- runnable-secondary-index-pending?
  [{:keys [status blocked-idoc-domains]}]
  (some (fn [[[type domain] stats]]
          (and (pos? (long (:pending-count stats)))
               (not (and (= type :idoc)
                         (contains? blocked-idoc-domains domain)
                         (or (pos? (long (:failed-count stats)))
                             (pos? (long (:running-count stats))))))))
        (:by-domain status)))

(defn- unfinished-secondary-index-jobs
  [^Store store opts]
  (filter #(and (secondary-index-job-matches? opts %)
                (si/unfinished-job? %))
          (secondary-index-jobs store)))

(defn wait-for-secondary-index
  ([^Store store]
   (wait-for-secondary-index store nil))
  ([^Store store {:keys [tx timeout-ms poll-ms process? max-jobs retry-failed?]
                  :or {timeout-ms 0
                       poll-ms 50}
                  :as opts}]
   (let [target-tx    (long (or tx (max-tx store)))
         timeout-ms   (max 0 (long timeout-ms))
         poll-ms      (max 1 (long poll-ms))
         deadline-ms  (+ (System/currentTimeMillis) timeout-ms)
         opts         (assoc opts :tx target-tx)
         process-opts (merge (select-keys opts [:tx :type :domain])
                             {:max-jobs (or max-jobs Long/MAX_VALUE)
                              :retry-failed? retry-failed?
                              :reclaim-failed-running? retry-failed?})]
     (loop []
       (when process?
         (process-secondary-index-jobs! store process-opts))
       (let [unfinished (vec (unfinished-secondary-index-jobs store opts))
             status     (secondary-index-status store)]
         (if (empty? unfinished)
           {:caught-up? true
            :target-tx target-tx
            :unfinished-count 0
            :failed-count 0
            :status status}
           (let [now-ms       (System/currentTimeMillis)
                 failed-count (count (filter si/failed-job? unfinished))]
             (if (>= now-ms deadline-ms)
               {:caught-up? false
                :target-tx target-tx
                :unfinished-count (count unfinished)
                :failed-count failed-count
                :status status}
               (do
                 (Thread/sleep (min poll-ms
                                    (max 1 (- deadline-ms now-ms))))
                 (recur))))))))))

(defn- async-secondary-index-worker-opts
  [^Store store]
  {:max-jobs (long (get (opts store)
                        :async-secondary-index-worker-max-jobs
                        c/*async-secondary-index-worker-max-jobs*))
   :retry-failed? true
   :retry-due-only? true})

(defn- wait-for-secondary-index-time!
  [^Store store target-ms]
  (loop []
    (let [remaining-ms (- (long target-ms) (System/currentTimeMillis))]
      (when (and (pos? remaining-ms)
                 (not (closed? store)))
        (Thread/sleep (min 1000 remaining-ms))
        (recur)))))

(deftype SecondaryIndexWork [^Store store exe]
  IAsyncWork
  (work-key [_]
    (->> (db-name store) hash (str "secondary-index") keyword))
  (do-work [_]
    (let [^Store store (or (current-shared-local-store (env-dir (.-lmdb store)))
                           store)]
      (when (and (a/running? exe)
                 (not (closed? store)))
        ;; Fast local transactions enqueue this work while their outer LMDB
        ;; transaction is still open. Wait for that commit before looking for
        ;; jobs, otherwise an empty pre-commit read can consume the only wakeup.
        ;; Release the monitor before processing so external embedding provider
        ;; calls do not hold up source writes. Job reads lock it again to
        ;; protect
        ;; their mapped buffers against concurrent close.
        (locking (lmdb/write-txn (.-lmdb store)) nil)
        (when (and (a/running? exe)
                   (not (closed? store)))
          (try
            (let [result        (process-secondary-index-jobs!
                                 store
                                 (async-secondary-index-worker-opts store))
                  status        (:status result)
                  pending?      (runnable-secondary-index-pending? result)
                  next-retry-ms (:next-retry-ms status)
                  next-lease-ms (:next-lease-ms status)]
              (cond
                (and pending?
                     (not (closed? store)))
                (enqueue-secondary-index-work! store)

                (and next-retry-ms
                     (not (closed? store)))
                (do
                  (wait-for-secondary-index-time! store next-retry-ms)
                  (enqueue-secondary-index-work! store))

                (and next-lease-ms
                     (not (closed? store)))
                (do
                  (wait-for-secondary-index-time! store next-lease-ms)
                  (enqueue-secondary-index-work! store))))
            (catch Throwable _))))))
  (combine [_]
    (fn [works]
      (peek (vec works))))
  (callback [_] nil))

(defn enqueue-secondary-index-work!
  [^Store store]
  (when-not (closed? store)
    (let [exe (a/get-executor)]
      (when (a/running? exe)
        (a/exec-noresult exe (->SecondaryIndexWork store exe)))))
  store)

(defn ^:no-doc enqueue-secondary-index-work-if-needed!
  [^Store store]
  (when (and (not (:wal-read-only-reason @(i/kv-info (.-lmdb store))))
             (some si/unfinished-job? (secondary-index-jobs store)))
    (enqueue-secondary-index-work! store))
  store)

(defn- first-embedding-addition!
  ^Datom [embedding-attrs ^java.util.Iterator datoms]
  (loop []
    (when (.hasNext datoms)
      (let [^Datom datom (.next datoms)]
        (if (and (d/datom-added datom)
                 (string? (.-v datom))
                 (contains? embedding-attrs (.-a datom)))
          datom
          (recur))))))

(defn- collect-embedding-candidate
  ^objects [state ^Datom datom added?]
  (let [attr                (.-a datom)
        value               (.-v datom)
        ^objects state      (or state (object-array [(FastList.) nil nil]))
        ^FastList additions (aget state 0)
        ^HashMap pending    (aget state 1)]
    (if added?
      (do
        (.add additions datom)
        (when pending
          (let [key [(.-e datom) attr value]]
            (.put pending key (cons datom (.get pending key))))))
      ;; Most commits have no retractions after an addition.
      ;; Build cancellation state only at that first boundary.
      (let [key [(.-e datom) attr value]
            ^HashMap pending
            (or pending
                (let [pending (HashMap.)]
                  (doseq [^Datom addition additions]
                    (let [key [(.-e addition) (.-a addition) (.-v addition)]]
                      (.put pending key
                            (cons addition (.get pending key)))))
                  (aset state 1 pending)
                  pending))]
        (when-let [cancelled (.remove pending key)]
          (let [^IdentityHashMap skipped
                (or (aget state 2)
                    (let [skipped (IdentityHashMap.)]
                      (aset state 2 skipped)
                      skipped))]
            (doseq [addition cancelled] (.put skipped addition true))
            (.put skipped datom true)))))
    state))

(defn- embedding-candidate-state
  ^objects [embedding-attrs state ^Datom datom]
  (let [added? (d/datom-added datom)]
    (if (or state added?)
      (let [attr  (.-a datom)
            value (.-v datom)]
        (if (and (string? value)
                 (contains? embedding-attrs attr))
          (collect-embedding-candidate state datom added?)
          state))
      state)))

(defn- embedding-candidates
  "Find text additions and cancellations within one storage commit segment."
  [^Store store datoms]
  (when-let [embedding-attrs (when (seq (.-embedding-indices store))
                              (:db/embedding (rschema store)))]
    (let [state
          (if (instance? java.util.Collection datoms)
            (when-not (.isEmpty ^java.util.Collection datoms)
              (let [^java.util.Iterator rows (.iterator ^java.util.Collection
                                                        datoms)]
                ;; Guard and collection share the cursor: a late first addition
                ;; must not cause a second traversal of the retraction prefix.
                (when-let [first-added (first-embedding-addition!
                                         embedding-attrs rows)]
                  (loop [state (collect-embedding-candidate nil first-added
                                                            true)]
                    (if (.hasNext rows)
                      (recur (embedding-candidate-state embedding-attrs state
                                                        (.next rows)))
                      state)))))
            ;; Streaming inputs retain their reduction protocol. An empty
            ;; state gives the same addition guard in that single traversal.
            (reduce (fn [state datom]
                      (embedding-candidate-state embedding-attrs state datom))
                    nil datoms))]
      (when state
        (let [^objects state           state
              ^IdentityHashMap skipped (aget state 2)
              ;; A bulk loader may reuse the same Datom at distinct positions.
              ;; Only cancel work when identity distinguishes its occurrences.
              repeated?
              (when skipped
                (let [seen (IdentityHashMap.)]
                  (reduce (fn [_ datom]
                            (when (and (.containsKey skipped datom)
                                       (.put seen datom true))
                              (reduced true)))
                          nil datoms)))]
          {:additions (aget state 0)
           :embedding-skips (when-not repeated? skipped)})))))

(defn prepare-embedding-plan
  ([^Store store datoms]
   (:embedding-plan (prepare-secondary-index-plan store datoms)))
  ([^Store store datoms ^IdentityHashMap skipped]
   ;; Ordinary commits need only attribute membership checks, even when this
   ;; store has embedding domains. Keep provider work before KV preparation.
   (when-let [embedding-attrs (when (seq (.-embedding-indices store))
                               (:db/embedding (rschema store)))]
     (let [schema  (schema store)
           batches (reduce
                     (fn [m ^Datom datom]
                       (let [attr  (.-a datom)
                             props (when (and (d/datom-added datom)
                                              (string? (.-v datom))
                                              (contains? embedding-attrs attr)
                                              (not (and skipped
                                                        (.containsKey
                                                          skipped datom))))
                                     (schema attr))]
                         (if (and props
                                  (props :db/embedding))
                           (let [v (.-v datom)]
                             (reduce
                               (fn [m domain]
                                 (update m domain conj
                                         {:datom datom
                                          :text  v
                                          :attr  attr
                                          :ref   [(.-e datom) attr v]
                                          :kind  :document
                                          :domain domain}))
                               m
                               (remove #(async-embedding-domain? store %)
                                       (embedding-attr-domains attr props))))
                           m)))
                     {}
                     datoms)]
       (when (seq batches)
         (let [plan (IdentityHashMap.)]
           (doseq [[domain items] batches
                   :let [provider (or (embedding-provider store domain)
                                      (raise "Embedding provider is not i"
                                             "nitialized"
                                               {:domain domain}))
                         dimensions
                         (get-in (embedding-domain-config store domain)
                                 [:dimensions])
                         vectors  (emb/embedding provider
                                                 (mapv #(dissoc % :datom)
                                                       items)
                                                 nil)]]
             (when-not (= (count items) (count vectors))
               (raise "Embedding provider returned the wrong number of vectors"
                        {:domain  domain
                         :items   (count items)
                         :vectors (count vectors)}))
             (doseq [[item vec-data] (map vector items vectors)]
               (let [datom      (:datom item)
                     domain-map (or (.get plan datom)
                                    (let [m (HashMap.)]
                                      (.put plan datom m)
                                      m))]
                 (.put ^HashMap domain-map domain
                       (ensure-embedding-vector! domain dimensions vec-data)))))
           plan))))))

(defn ^:no-doc prepare-secondary-index-plan
  "Plan embedding and associated fulltext work for one commit segment.
   Reports, primary writes and their validation retain every original datom."
  [^Store store datoms]
  (when-let [{:keys [additions embedding-skips]} (embedding-candidates
                                                   store datoms)]
    {:embedding-plan (prepare-embedding-plan store additions embedding-skips)
     :embedding-skips embedding-skips}))

(defn- resolve-pending-text-op
  [^PendingTextOp pending ^IdentityHashMap plan ^IdentityHashMap skips
   embedding?]
  (let [datom (.-datom pending)
        op    (.-op pending)]
    (when-not (and skips
                   (.containsKey skips datom))
      (if (and embedding?
               (d/datom-added datom))
        (let [[domain [_ [ref]]] op
              ^HashMap vectors   (when plan (.get plan datom))]
          (when-let [vec-data (when vectors (.get vectors domain))]
            [domain [:a [ref vec-data]]]))
        op))))

(defn- finish-embedding-work!
  [store ^objects work]
  (when-let [candidates (aget work em-candidates-slot)]
    (let [{:keys [embedding-plan embedding-skips]}
          (prepare-secondary-index-plan store candidates)]
      ;; Pending entries occupy their eventual positions among other index
      ;; work, including fulltext work for unrelated attributes.
      (doseq [slot [ft-ds-slot ft-jobs-slot em-ds-slot em-jobs-slot]]
        (when-let [^FastList pending (aget work (int slot))]
          (let [resolved         (FastList. (.size pending))
                embedding?       (= slot em-ds-slot)
                recheck-deletes? (and (= slot ft-ds-slot)
                                      embedding-skips
                                      (aget work ft-deletes-slot))]
            (when recheck-deletes?
              (aset work ft-deletes-slot nil))
            (doseq [op pending]
              (when-let [op (if (instance? PendingTextOp op)
                              (resolve-pending-text-op
                                op embedding-plan embedding-skips embedding?)
                              op)]
                (when (and recheck-deletes?
                           (not (indexing/index-add? (peek op))))
                  (aset work ft-deletes-slot true))
                (.add resolved op)))
            (aset work (int slot) (when-not (.isEmpty resolved) resolved))))))))

(defn- buffered-datom-value?
  [value]
  ;; Mutable values and giants retain their eager encoding/native lookup scope.
  ;; A bounded string also bounds its UTF-8 encoding below the native key limit.
  (or (instance? Long value) (instance? Integer value)
      (instance? Double value) (instance? Float value)
      (instance? Boolean value) (instance? java.util.UUID value)
      (and (string? value)
           (<= (count value) 100))
      (and (keyword? value)
           (<= (count (str value)) 100))))

(defn- buffered-tuple-value?
  [value types]
  ;; Attribute preflight has checked the component types. Bound the components
  ;; and the complete tuple before deferring native encoding.
  (and (vector? types)
       (vector? value)
       (<= 1 (count value) 8)
       (loop [idx  0
              size 3]
         (if (< idx (count value))
           (let [v     (nth value idx)
                 bytes (cond
                         (nil? v) 0
                         (string? v) (when (<= (count v) 48) (* 4 (count v)))
                         (keyword? v) (let [n (count (str v))]
                                        (when (<= n 48) (* 4 n)))
                         (buffered-datom-value? v) 16)]
             (and bytes
                  (<= (+ size 3 (long bytes)) c/+val-bytes-wo-hdr+)
                  (recur (inc idx) (+ size 3 (long bytes)))))
           true))
       (b/valid-data? value types)))

(defn- group-storage-attr-info
  [store-schema attr]
  (let [props (store-schema attr)]
    ;; The physical table belongs to the group, not to any compiler request.
    (object-array [(:db/aid props) (idx/value-type props) (:db/noindex props)
                   props])))

(defn- seed-storage-attributes!
  [^HashMap attrs store-schema captured-schema ^HashMap bindings]
  (when (identical? store-schema captured-schema)
    (doseq [^java.util.Map$Entry entry (.entrySet bindings)]
      (let [attr (.getKey entry)
            info (.getValue entry)]
        (when (and (instance? AttrInfo info)
                   (.-ordinary? ^AttrInfo info)
                   (not (.containsKey attrs attr)))
          (let [^AttrInfo info info
                props          (.-props info)]
            (.put attrs attr
                  (object-array [(:db/aid props) (.-storage-type info)
                                 (:db/noindex props) props]))))))))

(defn- group-storage-attr-info!
  [^HashMap attrs store-schema attr]
  (or (.get attrs attr)
      (let [info (group-storage-attr-info store-schema attr)]
        (.put attrs attr info)
        info)))

(defn- group-storage-attrs!
  "Resolve one table per group/schema epoch. Frozen regions detach their table."
  ^HashMap [^objects context store-schema]
  (let [^HashMap attrs (aget context 4)]
    (if (and attrs
             (identical? store-schema (aget context 5)))
      attrs
      (let [updated (HashMap.)]
        (when attrs
          (doseq [attr (.keySet attrs)]
            (.put updated attr (group-storage-attr-info store-schema attr))))
        (aset context 4 updated)
        (aset context 5 store-schema)
        updated))))

(defn ^:no-doc seed-group-storage-attributes!
  "Copy proven logical bindings into the existing cold group/schema table.
  No request lookup callback or compiler scratch is retained. Plan selection
  decides whether seeding is worthwhile; ordinary misses always use schema."
  [^Store store captured-schema bindings]
  (let [store-schema (schema store)]
    (when (and (identical? store-schema captured-schema)
               (not (cd/custom-schema? store-schema)))
      (when-let [^WriteGroup group (current-write-group (.-lmdb store))]
        (let [^objects context (.-storage-context group)]
          (when (or (nil? (aget context 4))
                    (not (identical? store-schema (aget context 5))))
            (seed-storage-attributes!
              (group-storage-attrs! context store-schema) store-schema
              captured-schema bindings)))))))

(defn- stageable-attr?
  [^objects info]
  (let [props (aget info 3)
        vt    (aget info 1)]
    (and (aget info 0)
         (not (:db/fulltext props))
         (not (:db/embedding props))
         (if (identical? :db.type/tuple (:db/valueType props))
           (and (vector? vt)
                (<= 1 (count vt) 8)
                (every? #{:db.type/long :db.type/ref :db.type/double
                          :db.type/float
                          :db.type/boolean :db.type/uuid :db.type/string
                          :db.type/keyword}
                        vt))
           (not (#{:db.type/vec :db.type/idoc :db.type/bytes :db.type/instant
                   :db.type/bigint :db.type/bigdec :db.type/symbol} vt))))))

(defn- storage-layout
  "Precheck the distinct attributes of a report before touching its values.
  Ordered E/A runs need no membership set; disjoint EIDs need no pair checks."
  [datoms ^HashMap attrs store-schema independent?]
  (let [checked (HashSet.)]
    (loop [i          (dec (count datoms))
           next-datom nil
           kinds      0
           low        Long/MAX_VALUE
           high       Long/MIN_VALUE
           order      :distinct]
      (if (neg? i)
        [(cond (or independent? (identical? order :distinct)) :independent
               (not (== kinds 3)) :single-kind
               :else order)
         (long-array [low high kinds])]
        (let [^Datom datom (nth datoms i)
              a            (.-a datom)
              e            (.-e datom)
              ^Datom later next-datom
              same-attr?   (and later
                                (= a (.-a later)))]
          (when (or same-attr? (not (.add checked a))
                    (stageable-attr? (group-storage-attr-info!
                                       attrs store-schema a)))
            (recur (dec i) datom
                   (bit-or kinds (if (d/datom-added datom) 1 2))
                   (min low e) (max high e)
                   (cond (or independent? (identical? order :unordered))
                     :unordered
                         (or (nil? later) (< e (.-e later))) order
                         (and (== e (.-e later))
                              same-attr?) :ordered
                         :else :unordered))))))))

(defn- independent-storage-run?
  "An E/A may occur once or as an adjacent retract/add of different physical
  values. Unordered runs also have to be distinct from every previous run."
  [^LongHashSet seen ^Datom previous ^Datom datom]
  (let [e (.-e datom)
        a (.-a datom)]
    (if (and previous
             (== e (.-e previous))
             (= a (.-a previous)))
      (and (not (d/datom-added previous))
           (d/datom-added datom)
           (not (Objects/equals (.-v previous) (.-v datom))))
      (or (nil? seen)
          (.add seen (bit-xor e (bit-shift-left (long (hash a)) 32)))))))

(defn- stageable-datom?
  [^Datom datom ^HashMap attrs store-schema ^HashSet stream-attrs]
  (let [a (.-a datom)
        v (.-v datom)]
    (and (or (nil? stream-attrs) (not (.add stream-attrs a))
             (stageable-attr? (group-storage-attr-info! attrs store-schema a)))
         (or (buffered-datom-value? v)
             (and (vector? v)
                  (let [^objects info (.get attrs a)]
                    (buffered-tuple-value? v (aget info 1))))))))

(defn- stage-storage-request
  [datoms ^HashMap attrs store-schema independent?]
  (let [t             (class datoms)
        materialized? (or (identical? t clojure.lang.PersistentVector)
                          (and (identical?
                                 t clojure.lang.APersistentVector$SubVector)
                               (identical?
                                 clojure.lang.PersistentVector
                                 (class
                                   (.-v
                                     ^clojure.lang.APersistentVector$SubVector
                                     datoms)))))]
    (when-let [[mode ^longs summary]
               (if materialized?
                 (storage-layout datoms attrs store-schema independent?)
                 [(if independent? :independent :unordered)
                  (long-array [Long/MAX_VALUE Long/MIN_VALUE 0])])]
      (let [n            (int (if materialized? (count datoms) 0))
            staged       (FastList. n)
            stream-attrs (when-not materialized? (HashSet.))
            seen         (when (identical? mode :unordered) (LongHashSet. n))
            proven?      (identical? mode :independent)
            safe?
            (reduce
              (fn [safe? ^Datom datom]
                (if (stageable-datom? datom attrs store-schema
                                      stream-attrs)
                  (let [safe? (and safe?
                                   (or proven?
                                       (independent-storage-run?
                                         seen (.getLast staged) datom)))]
                    ;; One-shot sources have no layout preflight. Read
                    ;; their metadata and values at the same demand point.
                    (when-not materialized?
                      (let [e (.-e datom)]
                        (aset summary 0 (min (aget summary 0) e))
                        (aset summary 1 (max (aget summary 1) e))
                        (aset summary 2 (bit-or (aget summary 2)
                                                (if (d/datom-added datom)
                                                  1 2)))))
                    (.add staged datom)
                    safe?)
                  (reduced nil)))
              (not (identical? mode :single-kind)) datoms)]
        (when (some? safe?)
          [staged (aget summary 2) (when safe? summary)])))))

(defn- merge-storage-bounds
  "Two local independence proofs compose when their entity ranges are disjoint."
  [^longs prefix ^longs request]
  (when (and prefix
             request
             (or (< (aget prefix 1) (aget request 0))
                 (< (aget request 1) (aget prefix 0))))
    (aset request 0 (min (aget prefix 0) (aget request 0)))
    (aset request 1 (max (aget prefix 1) (aget request 1)))
    request))

(defn ^:no-doc stage-group-datoms!
  "Publish a fully accepted request to the group, reserving logical metadata.
  Value bounds and compaction evidence belong to this exact datom trace."
  ([^Store store datoms] (stage-group-datoms! store datoms false))
  ([^Store store datoms independent?]
   (when-let [^WriteGroup group (current-write-group (.-lmdb store))]
     (let [native           (kv/raw-lmdb (.-lmdb store))
           store-schema     (schema store)
           ^objects context (.-storage-context group)]
       (when (and (:datalog-prepare? (lmdb/request-context native))
                  (not lmdb/*raw-kv?*)
                  (not *enforce-blind-unique-inserts?*)
                  (not c/*ordered-datom-writes?*)
                  (not (cd/custom-schema? store-schema)))
         (when-let [[^FastList request kinds bounds]
                    (stage-storage-request datoms (group-storage-attrs!
                                                    context store-schema)
                                           store-schema independent?)]
           ;; Demanding a one-shot source can invoke caller code under the
           ;; writer.
           (when (identical? store-schema (schema store))
             (let [^FastList pending (or (aget context 1)
                                         (.-storage-datoms group))
                   first?            (.isEmpty pending)
                   ^longs metadata   (.-metadata group)
                   modified-ms
                   (long (max (long (observed-state-sync-ms store))
                              (System/currentTimeMillis)))]
               (aset metadata 0 (long (.advance-max-tx store)))
               (aset metadata 1 modified-ms)
               (aset context 0 store)
               (aset context 3
                     (Long/valueOf (bit-or (long (or (aget context 3) 0))
                                           (long kinds))))
               (when-not (.isEmpty request)
                 (.addAll pending request)
                 (aset context 2 (if first? bounds
                                     (merge-storage-bounds (aget context 2)
                                                           bounds)))
                 ((lmdb/storage-staged native)))
               modified-ms))))))))

(deftype ^:private StorageDatomKey [^Datom datom]
  Object
  (hashCode [_] (.hashCode datom))
  (equals [_ other]
    (and (instance? StorageDatomKey other)
         (let [^Datom that (.-datom ^StorageDatomKey other)]
           (and (== (.-e datom) (.-e that))
                (= (.-a datom) (.-a that))
                ;; Datom equality uses numeric equivalence. Storage must also
                ;; distinguish signed zero and serialized numeric classes.
                (Objects/equals (.-v datom) (.-v that)))))))

(defn- compact-group-storage-datoms
  "Apply exact E/A/V compaction when staging could not rule out cancellation."
  [^FastList datoms ^long kinds independent-bounds]
  (if (or (not (== kinds 3)) independent-bounds)
    datoms
    (let [changes   (LinkedHashMap.)
          compacted (FastList.)]
      (doseq [^Datom datom datoms]
        ;; LinkedHashMap retains the first key and the last value. Resolved
        ;; changes establish the initial presence from their first operation.
        (.put changes (StorageDatomKey. datom) datom))
      (doseq [^java.util.Map$Entry entry (.entrySet changes)]
        (let [^StorageDatomKey key (.getKey entry)
              ^Datom last-datom    (.getValue entry)]
          (when (= (d/datom-added (.-datom key)) (d/datom-added last-datom))
            (.add compacted last-datom))))
      compacted)))

(defn- group-storage-byte-estimate
  "Decide the >4096 scheduling threshold with at most 128 datoms inspected."
  ^long [^FastList datoms]
  (if (> (.size datoms) 128)
    ;; Every row contributes at least 32 bytes to the scheduling estimate.
    4097
    (long
      (reduce (fn [total ^Datom datom]
                (let [v     (.-v datom)
                      total (+ (long total) 32
                               (long (cond
                                       (string? v) (* 4 (count v))
                                       (vector? v) (* 2 c/+val-bytes-wo-hdr+)
                                       :else 0)))]
                  (if (> total 4096) (reduced 4097) total)))
              0 datoms))))

(defn ^:no-doc ^:redef encode-group-storage-datoms
  "Encode ordinary frozen datoms using immutable schema metadata only.
  The caller has checked grouping eligibility. Only the embedded writer
  can consume compact EAV rows directly in both WAL and native passes."
  ([store-schema datoms] (encode-group-storage-datoms store-schema datoms nil))
  ([store-schema datoms attrs]
   (encode-group-storage-datoms store-schema datoms attrs false))
  ([store-schema datoms ^HashMap attrs compact-eav?]
   (let [n                  (count datoms)
         it                 (clojure.lang.RT/iter datoms)
         txs                (FastList. n)
         unindexed          (FastList.)
         utf8-context       (when (>= n 32) (object-array 1))
         ^ByteBuffer buffer (bf/get-array-buffer)]
     (try
       (while (.hasNext it)
         (let [^Datom datom (.next it)
               ^objects info
               (when attrs (.get attrs (.-a datom)))
               props   (when-not info (store-schema (.-a datom)))
               aid     (if info (aget info 0) (:db/aid props))
               vt      (if info (aget info 1) (idx/value-type props))
               noindex?
               (if info (aget info 2) (:db/noindex props))
               encoded (b/encode-storage-avg aid (.-v datom) vt buffer
                                             utf8-context)
               avg     (if (bytes? encoded)
                         encoded
                         (b/indexable-bytes
                           (if (instance? EncodedGiant encoded)
                             (b/indexable nil aid (.-v datom) vt c/g0
                                          (.-bytes ^EncodedGiant encoded))
                             (b/indexable nil aid (.-v datom) vt c/g0)) buffer))
               added?  (d/datom-added datom)
               row     (if (and noindex?
                                compact-eav?)
                         (FrozenEAV. (.-e datom) avg added?)
                         (lmdb/datom-kv-tx (.-e datom) avg added? false
                                           noindex?))]
           (.add ^FastList (if noindex? unindexed txs) row)))
       (.addAll txs ^FastList unindexed)
       txs
       (finally (bf/return-array-buffer buffer))))))

(defn- group-storage-store
  [^objects context lmdb]
  (let [store (aget context 0)]
    (if (seq (:db/noindex (rschema store)))
      ;; The staging request may already have expired. Schema refresh belongs
      ;; to the batch's writer, while encoding uses the resulting schema only.
      (ensure-current! (if lmdb (transfer store lmdb) store))
      store)))

(defn ^:no-doc take-group-storage-rows!
  "Encode and detach the group's pending datoms without advancing metadata
  again."
  ([group] (take-group-storage-rows! group nil))
  ([^WriteGroup group lmdb]
   (let [^objects context (.-storage-context group)
         ^FastList datoms (or (aget context 1) (.-storage-datoms group))]
     (when-not (.isEmpty datoms)
       (let [store        (group-storage-store context lmdb)
             store-schema (schema store)
             attrs        (group-storage-attrs! context store-schema)
             compacted    (compact-group-storage-datoms
                            datoms (long (aget context 3)) (aget context 2))
             rows
             (encode-group-storage-datoms store-schema compacted attrs)]
         (.clear datoms)
         (aset context 0 nil)
         (aset context 2 nil)
         (aset context 3 nil)
         rows)))))

(defn ^:no-doc freeze-group-storage-datoms!
  "Detach bounded ordinary datoms for encoding after dispatch. Schema refresh
  stays on the native owner. The encoder uses immutable metadata only."
  ([group] (freeze-group-storage-datoms! group nil))
  ([group lmdb] (freeze-group-storage-datoms! group lmdb false))
  ([^WriteGroup group lmdb compact-eav?]
   (let [^objects context (.-storage-context group)
         ^FastList datoms (or (aget context 1) (.-storage-datoms group))]
     (when-not (.isEmpty datoms)
       (let [store        (group-storage-store context lmdb)
             store-schema (schema store)
             attrs        (group-storage-attrs! context store-schema)
             compacted    (compact-group-storage-datoms
                            datoms (long (aget context 3)) (aget context 2))
             ;; This is a scheduling bound, not a charge or serialized length.
             bytes        (group-storage-byte-estimate compacted)]
         ;; The old region belongs exclusively to the frozen plan. Any later
         ;; staging gets a fresh region, including an unexpected read boundary.
         (aset context 1 (FastList. 0))
         (aset context 0 nil)
         (aset context 2 nil)
         (aset context 3 nil)
         (aset context 4 nil)
         (aset context 5 nil)
         {:row-count (.size ^FastList compacted) :native-tail-bytes bytes
          :encode (fn []
                    (encode-group-storage-datoms store-schema compacted attrs
                                                 compact-eav?))})))))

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
      (let [tx-id       (long (.advance-max-tx store))
            modified-ms (max (long (observed-state-sync-ms store))
                             (System/currentTimeMillis))]
        (if group
          (let [^longs metadata (.-metadata group)]
            (aset metadata 0 tx-id)
            (aset metadata 1 modified-ms))
          (transact-kv (.-lmdb store)
                       [(lmdb/kv-tx :put c/meta :max-tx tx-id :attr :long)
                        (lmdb/kv-tx :put c/meta :last-modified modified-ms :attr
                                    :long)]))
        modified-ms))))

(deftype ^:no-doc EncodedInserts [schema datoms ^FastList rows])

(defn ^:no-doc prepared-insert-data
  "Only a conditional write of the original report can use its encoded rows."
  [datoms ^EncodedInserts inserts]
  (if (and *enforce-blind-unique-inserts?*
           inserts
           (identical? datoms (.-datoms inserts)))
    inserts
    datoms))

(defn load-datoms-with-plan!
  ([^Store store datoms]
   ;; Raw bulk input can add an already stored fact before retracting it.
   ;; Cancel provider work, but retain its index deletions for existing facts.
   (load-datoms-with-plan! store datoms (prepare-embedding-plan store datoms)))
  ([^Store store datoms embedding-plan]
   (load-datoms-with-plan! store datoms embedding-plan nil))
  ([^Store store datoms embedding-plan
    {:keys [extra-kv-txs extra-kv-txs-fn last-modified-ms embedding-skips
            coalesce-fulltext?
            return-modified-ms?]}]
   (let [[res secondary-index-job-count modified-ms]
         (locking (.-write-txn store)
           ;; Eager/custom/giant plans can read native state during encoding.
           (when-let [flush! (lmdb/prepare-flush (kv/raw-lmdb (.-lmdb store)))]
             (flush!))
           (let [custom-schema?
                 (cd/custom-schema? (schema store))
                 run (fn [tx-lmdb]
                       (let [plan (prepare-datoms-kv-plan
                                    store datoms embedding-plan extra-kv-txs
                                    extra-kv-txs-fn last-modified-ms nil
                                    embedding-skips
                                    coalesce-fulltext?)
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
  (load-datoms-with-plan! store datoms ::discover-embedding commit-opts))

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

(defn- make-write-attr-info
  [^Store store attr value insert?]
  (let [schema (schema store)
        props  (schema attr)
        _      (when insert?
                 (vld/validate-closed-schema
                   schema (opts store) attr value))
        props  (if insert?
                 (or props (swap-attr store attr identity))
                 props)
        vt     (idx/storage-type (.-lmdb store) props)
        info   (object-array 7)]
    ;; Nonempty domain lists also serve as the enabled flags. They
    ;; share this cache's schema epoch; indexing modes remain live.
    (aset info 0 props)
    (aset info 1 vt)
    (aset info 2 (:db/aid props))
    (when (:db/embedding props)
      (aset info 3 (embedding-attr-domains attr props)))
    (when (:db/fulltext props)
      (let [domains (seq (:db.fulltext/domains props))
            auto?   (:db.fulltext/autoDomain props)]
        (aset info 4
              (if (or domains auto?)
                (vec (distinct (cond-> (or domains [c/default-domain])
                                 auto? (conj (u/keyword->string attr)))))
                [c/default-domain]))))
    (aset info 5 (:db/noindex props))
    (when (identical? vt :db.type/vec)
      (aset info 6 (conjv (:db.vec/domains props) (v/attr-domain attr))))
    info))

(defn- write-attr-info
  [^Store store ^objects cache attr value insert?]
  (if-let [^HashMap infos (aget cache attr-infos-slot)]
    (or (.get infos attr)
        (let [^objects info (make-write-attr-info store attr value insert?)]
          (when (aget info 0) (.put infos attr info))
          info))
    (let [recent (aget cache recent-info-slot)]
      (if (and recent
               (= attr (aget cache recent-attr-slot)))
        recent
        (let [^objects info (make-write-attr-info store attr value insert?)]
          (when (aget info 0)
            (if recent
              (let [infos (HashMap.)]
                (.put infos (aget cache recent-attr-slot) recent)
                (.put infos attr info)
                (aset cache attr-infos-slot infos))
              (do (aset cache recent-attr-slot attr)
                  (aset cache recent-info-slot info))))
          info)))))

(defn- giant-datom-key
  [^long e a v]
  (if (bytes? v) [e a ::bytes (ByteBuffer/wrap ^bytes v)] [e a v]))

(defn- insert-datom
  "Append a datom's writes and return the next giant ID."
  [^Store store ^Datom d ^FastList txs ^objects state
   ^objects ai enforce-unique? embedding-plan embedding-work? candidate
   ^ByteBuffer avg-bf max-gt utf8-context]
  (let [attr              (.-a d)
        e                 (.-e d)
        v                 (.-v d)
        props             (aget ai 0)
        vt                (aget ai 1)
        aid               (aget ai 2)
        embedding-domains (when embedding-work? (aget ai 3))
        fulltext-domains  (when embedding-work? (aget ai 4))
        noindex?          (aget ai 5)
        encoded           (b/encode-storage-avg aid v vt avg-bf utf8-context)
        avg               (when (bytes? encoded) encoded)
        vb                (if (instance? EncodedGiant encoded)
                            (.-bytes ^EncodedGiant encoded)
                            (when-not avg (b/value-bytes v vt)))
        ^Indexable i      (when-not avg
                           (b/indexable nil aid v vt (or max-gt c/g0) vb))
        giant?            (and i
                               (b/giant? i))
        ;; Inline writes leave allocation untouched. The first giant asks
        ;; for the next ID under the shared writer lock.
        refresh?          (and giant?
                               (nil? max-gt))
        max-gt            (if refresh?
                            (giant-id-for-write! store)
                            max-gt)
        ;; Reuse the encoded prefix when the refreshed ID differs from the
        ;; probe. In particular, do not serialize a user value a second time.
        ^Indexable i      (if (and refresh?
                                   (not= (.-g i) (long max-gt)))
                            (Indexable. nil aid v (.-f i) (.-b i) max-gt)
                            i)
        key               (when giant? (giant-datom-key e attr v))
        ^GiantWrites giant-writes
        (when giant? (aget state giant-writes-slot))
        ^HashMap giants   (when giant-writes (.-ids giant-writes))]
    ;; Reports can retain repeated adds after a retraction. Reuse their
    ;; logical identity instead of allocating another physical giant key.
    (if (and giants
             (not (.isEmpty giants))
             (.containsKey giants key))
      max-gt
      (do
        (.add txs (lmdb/datom-kv-tx
                    e
                    (or avg (b/indexable-bytes i avg-bf))
                    true
                    (boolean (and enforce-unique?
                                  (:db/unique props)))
                    noindex?))
        (let [next-gt (if giant? (.advance-max-gt store) max-gt)]
          (when giant?
            (let [^GiantWrites writes
                  (or giant-writes
                      ;; Capture the policy only when this plan emits a giant.
                      (let [writes (GiantWrites. (HashMap.)
                                                 c/*giants-zstd-threshold*
                                                 c/*giants-zstd-level*)]
                        (aset state giant-writes-slot writes)
                        writes))
                  {:keys [value vtype]}
                  (encode-giant-datom (d/datom e attr v)
                                      (when (zero? (.-f i)) vb)
                                      (.-threshold writes) (.-level writes))]
              (.put ^HashMap (.-ids writes) key max-gt)
              (.add txs (lmdb/kv-tx :put c/giants max-gt value
                                    :id vtype (when-not noindex?
                                                [:append])))))
          (when (identical? vt :db.type/vec)
            (let [ref (if giant? [:g max-gt e aid] [e aid v])
                  op  (if giant? [:g [e aid max-gt v]] [:a [e aid v]])]
              (doseq [domain (aget ai 6)]
                (if (async-vector-domain? store domain)
                  (add-index-work! (index-work! state) vi-jobs-slot
                                   {:type :vector
                                                    :domain domain
                                                    :op :add
                                                    :ref ref
                                                    :value v})
                  (add-index-work! (index-work! state) vi-ds-slot
                                   [[domain] op])))))
          (when embedding-domains
            (collect-embedding-work
              store state embedding-domains d
              (if giant? [:g max-gt e aid] [e aid v]) true embedding-plan
              candidate))
          (when (identical? vt :db.type/idoc)
            (let [domain (or (props :db/domain) (u/keyword->string attr))
                  op     (if giant?
                           [:g [e aid max-gt v]]
                           [:a [e aid v]])
                  patch  (some-> (meta d) :idoc/patch)
                  op     (if patch (with-meta op {:idoc/patch patch}) op)]
              (collect-idoc store state domain op)))
          (when fulltext-domains
            (let [text (str v)
                  ref  (if giant? [:g max-gt e aid] [e aid text])]
              (collect-fulltext store
                                state
                                fulltext-domains
                                text
                                ref
                                :add
                                (if giant? [:g [e aid max-gt text]] [:a ref])
                                candidate)))
          next-gt)))))

(defn- delete-datom
  [^Store store ^Datom d ^FastList txs ^objects state
   ^objects ai embedding-work? candidate
   ^ByteBuffer avg-bf utf8-context]
  (let [e                 (.-e d)
        attr              (.-a d)
        v                 (.-v d)
        props             (aget ai 0)
        vt                (aget ai 1)
        aid               (aget ai 2)
        embedding-domains (when embedding-work? (aget ai 3))
        fulltext-domains  (when embedding-work? (aget ai 4))
        noindex?          (aget ai 5)
        ^GiantWrites giant-writes
        (aget state giant-writes-slot)
        ^HashMap giants   (when giant-writes (.-ids giant-writes))
        planned?          (and giants
                               (not (.isEmpty giants)))
        candidate-key     (when (d/storage-reference d)
                            (idx/take-giant-key! (.-lmdb store) d aid))
        plan-key          (when (and candidate-key
                                     planned?)
                            (giant-datom-key e attr v))
        plan-gt           (when plan-key (.get giants plan-key))
        ;; A same-plan addition owns a newer ID even while the old row is
        ;; still visible natively. Otherwise verify the retained physical row.
        retained-key      (when (and candidate-key
                                     (not plan-gt)
                                     (i/in-list? (.-lmdb store) c/eav e
                                                 candidate-key :id :raw))
                            candidate-key)
        prefix-key        (when-not retained-key
                            (b/retraction-indexable aid v vt avg-bf))
        encoded           (when-not (or retained-key prefix-key)
                            (b/encode-storage-avg aid v vt avg-bf utf8-context))
        inline-avg        (when (bytes? encoded) encoded)
        ^Indexable i      (when-not (or retained-key inline-avg)
                            (or prefix-key
                                (if (instance? EncodedGiant encoded)
                                  (b/indexable nil aid v vt c/g0
                                               (.-bytes ^EncodedGiant encoded))
                                  (b/indexable nil aid v vt c/g0))))
        giant?            (or retained-key (and i
                                                (b/giant? i)))
        d-eav             (or plan-key
                              (when (and giant?
                                         planned?)
                                (giant-datom-key e attr v)))
        gt-cur            (if plan-key plan-gt (when d-eav (.get giants d-eav)))
        gt-read           (when (and giant?
                                     (not retained-key))
                            (idx/take-giant-reference! (.-lmdb store) d))
        gt
        (when giant?
          (or gt-cur
              (when retained-key
                (b/avg->giant-id (ByteBuffer/wrap retained-key)))
              (when (and gt-read
                         (i/in-list?
                           (.-lmdb store) c/eav e
                           (Indexable. nil aid v (.-f i) (.-b i)
                                       gt-read)
                           :id :avg))
                gt-read)
              ;; A truncated prefix can name several different
              ;; values on the same entity. Resolve the full value.
              (some
                (fn [[_ ^Retrieved r]]
                  (let [value (retrieved->v (.-lmdb store) r)]
                    (when (value-equal? v value)
                      (.-g r))))
                (list-range
                  (.-lmdb store) c/eav [:closed e e] :id
                  [:closed i (Indexable. nil aid v (.-f i) (.-b i)
                                         c/gmax)]
                  :avg))
              (raise "Cannot retract missing giant value"
                     {:e e :a attr})))]
    (when fulltext-domains
      (let [text (str v)
            ref  (if gt [:g gt e aid] [e aid text])]
        (collect-fulltext store
                          state
                          fulltext-domains
                          text
                          ref
                          :delete
                          (if gt [:r [e aid gt]] [:d ref])
                          candidate)))
    (when embedding-domains
      (collect-embedding-work
        store state embedding-domains d (if gt [:g gt e aid] [e aid v])
        false nil candidate))
    (when (identical? vt :db.type/idoc)
      (let [domain (or (props :db/domain) (u/keyword->string attr))]
        (collect-idoc store state domain
                      (if gt [:r [e aid gt v]] [:d [e aid v]]))))
    (let [avg (or retained-key inline-avg
                  (b/indexable-bytes
                    (if gt (Indexable. nil aid v (.-f i) (.-b i) gt) i)
                    avg-bf))]
      (.add txs (lmdb/datom-kv-tx e avg
                                 false false noindex?))
      (when gt
        (when gt-cur (.remove giants d-eav))
        (.add txs (lmdb/kv-tx :del c/giants gt :id)))
      (when (identical? vt :db.type/vec)
        (let [ref (if gt [:g gt e aid] [e aid v])
              op  (if gt [:r [e aid gt]] [:d [e aid v]])]
          (doseq [domain (aget ai 6)]
            (let [^objects work (index-work! state)]
              (if (async-vector-domain? store domain)
                (add-index-work! work vi-jobs-slot {:type :vector
                                                   :domain domain
                                                   :op :delete
                                                   :ref ref
                                                   :value v})
                (do
                  (add-index-work! work vi-ds-slot [[domain] op])
                  (aset work vi-deletes-slot true))))))))))

(defn- ^:redef prepare-datoms-kv-plan
  "Prepare KV write plan for a datom batch.
   This is an extraction step toward sharing DL/KV commit flow."
  ([^Store store datoms]
   (prepare-datoms-kv-plan store datoms nil))
  ([^Store store datoms embedding-plan]
   (prepare-datoms-kv-plan store datoms embedding-plan nil nil nil))
  ([^Store store datoms embedding-plan extra-kv-txs extra-kv-txs-fn
    last-modified-ms]
   (prepare-datoms-kv-plan store datoms embedding-plan extra-kv-txs
                           extra-kv-txs-fn
                          last-modified-ms nil))
  ([^Store store datoms embedding-plan extra-kv-txs extra-kv-txs-fn
    last-modified-ms ^longs reserved-metadata]
   (prepare-datoms-kv-plan store datoms embedding-plan extra-kv-txs
                           extra-kv-txs-fn
                          last-modified-ms reserved-metadata nil))
  ([^Store store datoms embedding-plan extra-kv-txs extra-kv-txs-fn
    last-modified-ms ^longs reserved-metadata ^IdentityHashMap embedding-skips]
   (prepare-datoms-kv-plan store datoms embedding-plan extra-kv-txs
                           extra-kv-txs-fn
                          last-modified-ms reserved-metadata embedding-skips
                           false))
  ([^Store store datoms embedding-plan extra-kv-txs extra-kv-txs-fn
    last-modified-ms ^longs reserved-metadata ^IdentityHashMap embedding-skips
    coalesce-fulltext?]
   ;; Another connection may have enabled AVE since this wrapper was created.
   ;; The caller holds the write lock, so index participation cannot change
   ;; between this refresh and the commit.
   (when (seq (:db/noindex (rschema store)))
     (ensure-current! store))
   ;; Datom operations lead the batch so LMDB can select the primitive-EID
   ;; executor once; generic giant, job, and metadata operations follow.
   (let [^WriteGroup group
         (current-write-group (.-lmdb store))
         enforce-unique? *enforce-blind-unique-inserts?*
         store-schema    (schema store)
         ;; Custom descriptors also depend on the current UDF registry and
         ;; native transaction. Keep their existing per-request cache scope.
         ^objects
         attr-cache
         (when (and group
                    (not (cd/custom-schema? store-schema)))
           (.-attr-cache group))
         ;; Encoding metadata is stable until preparation changes the schema.
         ;; Reuse it across the owned group instead of resolving each attribute
         ;; and allocating its cache again for every request.
         state           (object-array (inc giant-writes-slot))
         ^objects attr-infos
         (if attr-cache
           (if (identical? (aget attr-cache 0) store-schema)
             (aget attr-cache 1)
             (let [infos (object-array (inc attr-infos-slot))]
               (aset attr-cache 0 store-schema)
               (aset attr-cache 1 infos)
               infos))
           state)
         native-write    (when (cd/custom-schema? store-schema)
                           (lmdb/write-txn (.-lmdb store)))
         descriptor-txn  (when native-write (volatile! @native-write))
         ^EncodedInserts inserts
         (when (instance? EncodedInserts datoms) datoms)
         encoded         (when (and inserts
                                    enforce-unique?
                                    (identical? store-schema (.-schema inserts))
                                    ;; A previous attempt may have appended
                                    ;; metadata to this mutable list.
                                    (= (count (.-datoms inserts))
                                       (.size ^FastList (.-rows inserts))))
                           (.-rows inserts))
         datoms          (when-not encoded
                           (if inserts (.-datoms inserts) datoms))
         n               (count datoms)
         ^FastList txs   (or encoded (FastList. (+ 2 n (count extra-kv-txs))))
         unindexed-txs   (when (seq (:db/noindex (rschema store))) (FastList.))
         discover?       (and (identical? ::discover-embedding embedding-plan)
                              (seq (.-embedding-indices store)))
         embedding-plan  (when-not (identical? ::discover-embedding
                                               embedding-plan)
                           embedding-plan)
         ;; Bulk rows amortize a JDK encoder and its bounded character scratch.
         ;; The encoder itself is allocated only for a short typed text value.
         utf8-context    (when (>= n 32) (object-array 1))
         avg-bf          (when-not encoded (bf/get-array-buffer))]
     (try
       ;; Carry the next ID through the plan; only new giant rows advance it.
       (reduce
         (fn [max-gt ^Datom datom]
           ;; A custom payload can grow the map and replace the writer while
           ;; this plan is being prepared. Resolve its callbacks again before
           ;; encoding another datom against that new native transaction.
           (when (and native-write
                      (not (identical? @descriptor-txn @native-write)))
             (Arrays/fill attr-infos (int recent-attr-slot)
                          (int (inc attr-infos-slot)) nil)
             (vreset! descriptor-txn @native-write))
           (let [added?          (d/datom-added datom)
                 ^objects ai     (write-attr-info store attr-infos (.-a datom)
                                                  (.-v datom)
                                                 added?)
                 vt              (aget ai 1)
                 noindex?        (aget ai 5)
                 datom-txs       (if noindex? unindexed-txs txs)
                 candidate
                 (when (and discover?
                            (aget ai 3)
                            (string? (.-v datom)))
                   datom)
                 embedding-work? (not (and embedding-skips
                                           (.containsKey embedding-skips
                                                         datom)))]
             (when candidate (add-index-work! (index-work! state)
                                              em-candidates-slot candidate))
             (if-let [type (when (map? vt) (:custom/type vt))]
               (let [lmdb   (.-lmdb store)
                     ;; Serializer callbacks can grow the map. The collector
                     ;; refreshes this scoped writer, so retain it for the reads
                     ;; and writes that follow the callback.
                     writer (if (lmdb/writing? lmdb) lmdb
                              (lmdb/mark-write lmdb))]
                 ((if added? cd/put-datom! cd/delete-datom!)
                  writer (.-e datom) (aget ai 2) type (.-v datom) noindex?)
                 max-gt)
               (if added?
                 (insert-datom store datom datom-txs state ai enforce-unique?
                               embedding-plan embedding-work? candidate avg-bf
                               max-gt utf8-context)
                 (do (delete-datom store datom datom-txs state ai
                                   embedding-work? candidate avg-bf
                                   utf8-context)
                     max-gt)))))
         nil datoms)
       (finally
         (when avg-bf (bf/return-array-buffer avg-bf))))
     (let [^objects work
           (aget state work-slot)
           _       (when work (finish-embedding-work! store work))
           ;; Keep primitive datom operations first for native executor
           ;; selection.
           ;; Attribute IDs are disjoint, so the EAV-only writes can follow
           ;; them.
           _       (when unindexed-txs (.addAll txs ^FastList unindexed-txs))
           ft-ds   (when work (aget work ft-ds-slot))
           vi-ds   (when work (aget work vi-ds-slot))
           ft-jobs (when-let [jobs (when work (aget work ft-jobs-slot))]
                     (if coalesce-fulltext?
                       (indexing/coalesce-fulltext-operations
                         jobs :op (juxt :domain :ref))
                       jobs))
           vi-jobs (when work (aget work vi-jobs-slot))
           em-jobs (when work (aget work em-jobs-slot))
           id-jobs (when-let [ops (when work (aget work id-jobs-slot))]
                     (mapv (fn [[domain changes]]
                             {:type :idoc :domain domain :op :transact
                              ;; Carry old/new documents, including giants, and
                              ;; preserve patch hints without relying on Nippy
                              ;; metadata settings. No source lookup on replay.
                              :value (mapv (fn [[_ op]]
                                             [(with-meta op nil)
                                              (:idoc/patch (meta op))])
                                           changes)})
                           (group-by first ops)))
           tx-id   (long (cond reserved-metadata (aget reserved-metadata 0)
                               enforce-unique? (inc (long (max-tx store)))
                               :else (.advance-max-tx store)))
           ;; Auto-created attributes can advance this store's schema version
           ;; while the datom plan is built. Never overwrite that newer version
           ;; with a timestamp chosen before preparation. Reuse the caller's
           ;; commit time when supplied instead of reading the clock again.
           modified-ms
           (long (if reserved-metadata (aget reserved-metadata 1)
                    (max (long (or last-modified-ms
                                   (System/currentTimeMillis)))
                         (long (observed-state-sync-ms store)))))]
       (when (or ft-jobs vi-jobs em-jobs id-jobs)
         (doseq [[ordinal job] (map-indexed vector
                                            (concat ft-jobs vi-jobs em-jobs
                                                    id-jobs))]
           (.add txs (si/job-tx (assoc job
                                       :tx tx-id
                                       :ordinal ordinal
                                       :created-ms modified-ms
                                       :updated-ms modified-ms)))))
       (if group
         (when-not enforce-unique?
           (let [^longs metadata (.-metadata group)]
             (aset metadata 0 tx-id)
             (aset metadata 1 modified-ms)))
         (do
           (.add txs (lmdb/kv-tx :put c/meta :max-tx tx-id :attr :long))
           (.add txs (lmdb/kv-tx :put c/meta :last-modified
                                  modified-ms
                                  :attr :long))))
       (doseq [tx extra-kv-txs]
         (.add txs tx))
       (when extra-kv-txs-fn
         (doseq [tx (extra-kv-txs-fn modified-ms)]
           (.add txs tx)))
       (cond-> {:txs txs
                :tx-id tx-id
                :modified-ms modified-ms
                :ft-ds ft-ds
                :vi-ds vi-ds
                :em-ds (when work (aget work em-ds-slot))
                :id-ds (when work (aget work id-ds-slot))
                :secondary-index-job-count (+ (count ft-jobs) (count vi-jobs)
                                              (count em-jobs) (count id-jobs))}
         ft-ds (assoc :ft-add-only? (not (aget work ft-deletes-slot)))
         vi-ds (assoc :vi-add-only? (not (aget work vi-deletes-slot))))))))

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

(defn ea-tuples
  [^Store store e a]
  (cd/with-snapshot (.-lmdb store)
    (let [lmdb       (.-lmdb store)
          schema     (schema store)
          low-datom  (d/datom e a c/v0)
          high-datom (d/datom e a c/vmax)
          coll       (list-range
                       lmdb c/eav
                       [:closed (index->k :eav lmdb schema low-datom false)
                        (index->k :eav lmdb schema high-datom true)] :id
                       [:closed (index->v :eav lmdb schema low-datom false)
                        (index->v :eav lmdb schema high-datom true)] :avg)
          size       (.size ^Collection coll)
          res        (FastList. size)]
      (doseq [[_ r] coll]
        (.add res (object-array [(retrieved->v lmdb r)])))
      res)))

(defn ev-tuples
  [^Store store e v]
  (let [lmdb       (.-lmdb store)
        attrs      (attrs store)
        low-datom  (d/datom e nil nil)
        high-datom low-datom
        pred       (fn [kv]
                     (let [^ByteBuffer vb (lmdb/v kv)
                           ^Retrieved r   (b/read-buffer vb :avg)
                           rv             (retrieved->v lmdb r)]
                       (when ((vpred rv) v) (attrs (.-a r)))))
        coll       (list-range-keep
                     lmdb (index->dbi :eav) pred
                     [:closed (index->k :eav lmdb schema low-datom false)
                      (index->k :eav lmdb schema high-datom true)] :id
                     [:closed (index->v :eav lmdb schema low-datom false)
                      (index->v :eav lmdb schema high-datom true)] :avg)
        size       (.size ^Collection coll)
        res        (FastList. size)]
    (doseq [attr coll] (.add res (object-array [attr])))
    res))

(defn e-tuples
  [^Store store e]
  (cd/with-snapshot (.-lmdb store)
    (let [lmdb  (.-lmdb store)
          attrs (attrs store)
          coll  (get-list lmdb c/eav e :id :avg)
          size  (.size ^Collection coll)
          res   (FastList. size)]
      (doseq [^Retrieved r coll]
        (.add res (object-array [(attrs (.-a r)) (retrieved->v lmdb r)])))
      res)))

(defn av-tuples
  [^Store store a v]
  (let [lmdb   (.-lmdb store)
        schema (schema store)
        vt     (idx/storage-type lmdb (schema a))
        coll   (if (scans/content-scan? vt v)
                 (scans/content-entities lmdb (:db/aid (schema a)) v
                                          #(QueryKey/equiv %1 %2))
                 (av-entities lmdb schema a v))
        size   (.size ^Collection coll)
        res    (FastList. size)]
    (doseq [e coll] (.add res (object-array [e])))
    res))

(defn a-tuples
  [^Store store a]
  (.ave-tuples-list store a [[[:closed c/v0] [:closed c/vmax]]] nil true))

(defn v-tuples
  [^Store store v]
  (let [lmdb       (.-lmdb store)
        attrs      (attrs store)
        low-datom  (d/datom c/e0 nil nil)
        high-datom (d/datom c/emax nil nil)
        pred       (fn [kv]
                     (let [^ByteBuffer kb (lmdb/k kv)
                           e              (b/read-buffer kb :id)
                           ^ByteBuffer vb (lmdb/v kv)
                           ^Retrieved r   (b/read-buffer vb :avg)
                           rv             (retrieved->v lmdb r)]
                       (when ((vpred rv) v) [e (attrs (.-a r))])))
        coll       (list-range-keep
                     lmdb (index->dbi :eav) pred
                     [:closed (index->k :eav lmdb schema low-datom false)
                      (index->k :eav lmdb schema high-datom true)] :id
                     [:closed (index->v :eav lmdb schema low-datom false)
                      (index->v :eav lmdb schema high-datom true)] :avg)
        size       (.size ^Collection coll)
        res        (FastList. size)]
    (doseq [[e attr] coll] (.add res (object-array [e attr])))
    res))

(defn all-tuples
  [^Store store]
  (cd/with-snapshot (.-lmdb store)
    (let [lmdb       (.-lmdb store)
          schema     (schema store)
          attrs      (attrs store)
          low-datom  (d/datom c/e0 nil nil)
          high-datom (d/datom c/emax nil nil)
          coll       (list-range
                       lmdb c/eav
                       [:closed (index->k :eav lmdb schema low-datom false)
                        (index->k :eav lmdb schema high-datom true)] :id
                       [:closed (index->v :eav lmdb schema low-datom false)
                        (index->v :eav lmdb schema high-datom true)] :avg)
          size       (.size ^Collection coll)
          res        (FastList. size)]
      (doseq [[e r] coll]
        (.add res (object-array [e
                                 (retrieved->attr attrs r)
                                 (retrieved->v lmdb r)])))
      res)))

(defn- open-dbis
  [lmdb]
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
  (open-dbi lmdb c/meta {:key-size c/+max-key-size+})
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

(defn- attach-shared-store!
  [shared-store lmdb s-domains opts4 store-opts dir-key]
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
    (when dir-key
      (locking shared-local-stores
        (swap! shared-local-stores
               assoc dir-key
               {:store wrapper
                :refs  (unchecked-inc
                        (long (get-in @shared-local-stores
                                      [dir-key :refs]
                                      0)))})))
    (enqueue-secondary-index-work-if-needed! wrapper)))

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
                       :counts (ConcurrentHashMap.)
                       :column-pool (columns/pool store-opts)
                       :opts store-opts
                       :schema schema
                       :rschema (schema->rschema schema)
                       :attrs (init-attrs schema)
                       :max-aid (init-max-aid schema)
                       :max-gt (init-max-gt lmdb)
                       :max-tx (init-max-tx lmdb)
                       :state-sync-ms (init-state-sync-ms lmdb)
                       :scheduled-sampling (volatile! nil)
                       ;; Keep allocation and commit under the same
                       ;; lock as explicit transactions and KV writes.
                       ;; A separate store mutex would invert the lock
                       ;; order when direct and explicit writes race.
                       :write-txn (lmdb/write-txn lmdb)
                       :sampling-lock (ReentrantReadWriteLock.)
                       :local-closed? false
                       :shared-dir-key dir-key})]
    ;; Upgrade composite tuple attributes after the Store exists so
    ;; legacy :data values can be re-encoded through set-schema.
    (when-not (:wal-read-only-reason @(i/kv-info lmdb))
      (datalevin.interface/set-schema store nil))
    (when dir-key
      (locking shared-local-stores
        (swap! shared-local-stores
               assoc dir-key {:store store :refs 1})))
    (cpp/register-shutdown-close!
      (kv/raw-lmdb lmdb)
      #(close-store-resources! store))
    (enqueue-secondary-index-work-if-needed! store)))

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
                 (store-visible-opts opts4)
                 dir-key (shared-local-store-key dir)]
             (when-not read-only?
               (if raw-open-metadata?
                 (transact-opts-raw lmdb opts4)
                 (transact-opts lmdb opts4))
               (ensure-open-last-modified! lmdb raw-open-metadata?))
             (if shared-store
               (attach-shared-store! shared-store lmdb s-domains opts4
                                     store-opts dir-key)
               (create-new-store! lmdb dir s-domains v-domains e-domains
                                  i-domains embedding-providers opts4
                                  store-opts schema dir-key)))))))))

(defn- transfer-with-schema
  [^Store old lmdb schema* reuse-derived-schema-state?]
  (let [writing?         (lmdb/writing? lmdb)
        writer-indexes   (.-writer-indexes old)
        old-index-lmdb   (.-index-lmdb old)
        same-index-lmdb? (or writing?
                             (identical? old-index-lmdb lmdb)
                             (identical? (kv/raw-lmdb old-index-lmdb)
                                         (kv/raw-lmdb lmdb)))
        index-lmdb       (if same-index-lmdb? old-index-lmdb lmdb)
        engines          (.-search-engines old)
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
    ;; Writer wrappers have private search caches. Refresh the shared readers
    ;; for domains used by the writer once its native scope has closed.
    (when-not writing?
      (when-let [^ConcurrentHashMap views (some-> writer-indexes deref)]
        (doseq [engine (vals engines)
                :when (.containsKey views engine)]
          (search/invalidate-cache! engine))))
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
       :counts (.-counts old)
       :column-pool (if same-index-lmdb?
                      (.-column-pool old)
                      (columns/pool opts*))
       ;; Writers carry the reader's cache through the transaction. A new
       ;; read handle needs its own cache unless it wraps the same LMDB.
       :read-schema (if same-index-lmdb?
                      (.-read-schema old)
                      (AtomicReference.))
       :opts opts*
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
       :scheduled-sampling (.-scheduled-sampling old)
       :write-txn (.-write-txn old)
       ;; Sampling work may still be queued against an older Store wrapper.
       ;; Keep close/sampling coordination on a shared lock across wrappers
       ;; that refer to the same logical store/LMDB lifecycle.
       :sampling-lock (.-sampling-lock old)
       :local-closed? false
       :shared-dir-key (.-shared-dir-key old)})))

(defn transfer
  "transfer state of an existing store to a new store that has a different
  LMDB instance"
  [^Store old lmdb]
  ;; Ordinary transaction transfers preserve the exact in-memory schema.
  ;; Reuse its immutable reverse/aid maps and the already observed state
  ;; timestamp instead of rebuilding them (and rereading :last-modified) on
  ;; both sides of every write transaction.
  (transfer-with-schema old lmdb (live-schema old) true))

(defn- transfer-current
  "Transfer a Store while taking its schema from the LMDB transaction. The
  caller must hold the write lock so planning cannot race another schema
  mutation."
  [^Store old lmdb]
  (transfer-with-schema old lmdb (load-schema lmdb) false))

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
                          false)))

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
         :counts (.-counts old)
         :column-pool (.-column-pool old)
         :read-schema (.-read-schema old)
         :opts new-opts*
         :schema schema*
         :rschema (schema->rschema schema*)
         :attrs (init-attrs schema*)
         :max-aid (init-max-aid schema*)
         :max-gt (max-gt old)
         :max-tx (max-tx old)
         :state-sync-ms (init-state-sync-ms lmdb)
         :scheduled-sampling (.-scheduled-sampling old)
         :write-txn (.-write-txn old)
         :sampling-lock (.-sampling-lock old)
         :local-closed? false
         :shared-dir-key (.-shared-dir-key old)}))))

(defn- close-store-resources!
  [^Store this]
  (let [^ReentrantReadWriteLock sampling-lock (.-sampling-lock this)
        wlock                                 (.writeLock sampling-lock)]
    (.lock wlock)
    (try
      (when-not (closed-kv? (.-lmdb this))
        (.stop-sampling this)
        (doseq [index (vals (.-vector-indices this))]
          (when-not (vec-closed? index)
            (close-vecs index)))
        (doseq [index (vals (.-embedding-indices this))]
          (when-not (vec-closed? index)
            (close-vecs index)))
        ;; Several domains can share one supplied provider instance.
        (let [closed-providers (IdentityHashMap.)]
          (doseq [provider (vals (.-embedding-providers this))
                  :when (nil? (.put closed-providers provider true))]
            (emb/close-provider provider)))
        (close-kv (.-lmdb this)))
      (finally
        (try
          (columns/close! (.-column-pool this))
          (plan-cache/evict-store! this)
          (finally (.unlock wlock)))))))

(defn- release-shared-local-store!
  [^Store store]
  (if-let [dir-key (.-shared-dir-key store)]
    (locking shared-local-stores
      (if-let [{shared-store :store refs :refs}
               (get @shared-local-stores dir-key)]
        (if (> ^long refs 1)
          (let [replacement (if (identical? shared-store store)
                              (with-open-opts shared-store (opts shared-store))
                              shared-store)]
            (swap! shared-local-stores
                   assoc dir-key {:store replacement
                                  :refs  (unchecked-dec (long refs))})
            :detached)
          (do
            (swap! shared-local-stores dissoc dir-key)
            :close))
        :close))
    :close))

(defn retire-shared-local-store!
  "Remove and close any shared local Store registered for dir."
  [dir]
  (when-let [dir-key (shared-local-store-key dir)]
    (when-let [^Store store (locking shared-local-stores
                              (let [store (get-in @shared-local-stores
                                                  [dir-key :store])]
                                (swap! shared-local-stores dissoc dir-key)
                                store))]
      (when-not (closed? store)
        (datalevin.interface/close store)))))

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

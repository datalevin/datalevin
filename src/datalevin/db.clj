;;
;; Copyright (c) Nikita Prokopov, Huahai Yang. All rights reserved.
;; The use and distribution terms for this software are covered by the
;; Eclipse Public License 2.0 (https://opensource.org/license/epl-2-0)
;; which can be found in the file LICENSE at the root of this distribution.
;; By using this software in any fashion, you are agreeing to be bound by
;; the terms of this license.
;; You must not remove this notice, or any other, from this software.
;;
(ns ^:no-doc datalevin.db
  "Datalog DB abstraction"
  (:refer-clojure :exclude [assoc])
  (:require
   [clojure.walk]
   [datalevin.bits :as b]
   [datalevin.client-op :as cop]
   [datalevin.client.snapshot :as remote-read]
   [datalevin.constants :as c :refer [e0 emax v0 vmax]]
   [datalevin.datom :as d :refer [datom]]
   [datalevin.custom-datalog :as cd]
   [datalevin.db.read-cache :as cache :refer [wrap-cache wrap-cache-when]]
   [datalevin.db.store :as store]
   [datalevin.db.tx.common :as txcommon]
   [datalevin.db.tx.execute :as-alias txexec]
   [datalevin.db.tx.prepare :as txprep]
   [datalevin.db.tx.overlay :as overlay]
   [datalevin.index :as idx]
   [datalevin.util :as u
    :refer [case-tree defrecord-updatable]]
   [datalevin.lmdb :as l]
   [datalevin.storage :as s]
   [datalevin.storage.metadata :as metadata]
   [datalevin.storage.scan :as scans]
   [datalevin.prepare :as prepare]
   [datalevin.query.snapshot :as snapshot]
   [datalevin.udf :as udf]
   [datalevin.validate :as vld]
   [datalevin.relation :as rel]
   [datalevin.inline :as inl :refer [assoc]]
   [datalevin.interface :as i
    :refer [last-modified opts schema rschema ave-tuples ave-tuples-list
            sample-ave-tuples sample-ave-tuples-list e-sample eav-scan-v
            eav-scan-v-list val-eq-scan-e val-eq-scan-e-list val-eq-filter-e
            val-eq-filter-e-list fetch slice slice-filter e-datoms av-datoms
            ea-first-datom head-filter e-first-datom av-first-datom head
            size-filter e-size av-size a-size v-size
            datom-count populated? rslice cardinality default-ratio
            av-range-size init-max-eid db-name load-datoms
            close assoc-opt
            max-tx abort-transact-kv]])
  (:import
   [datalevin.datom Datom]
   [datalevin.interface IStore]
   [datalevin.storage Store WriteGroup]
   [datalevin.utl LRUCache QueryKey]
   [java.util Comparator HashMap SortedSet]
   [org.eclipse.collections.impl.list.mutable FastList]
   [org.eclipse.collections.impl.set.sorted.mutable TreeSortedSet]))

;;;;;;;;;; Protocols

(defprotocol ISearch
  (-search [db pattern])
  (-search-tuples [db pattern])
  (-count [db pattern] [data pattern cap])
  (-first [db pattern]))

(defprotocol IIndexAccess
  (-populated? [db index c1 c2 c3])
  (-datoms [db index] [db index c1] [db index c1 c2] [db index c1 c2 c3]
    [db index c1 c2 c3 n])
  (-e-datoms [db e])
  (-av-datoms [db attr v])
  (-range-datoms [db index start-datom end-datom])
  (-seek-datoms [db index c1 c2 c3] [db index c1 c2 c3 n])
  (-rseek-datoms [db index c1 c2 c3] [db index c1 c2 c3 n])
  (-cardinality [db attr])
  (-index-range [db attr start end])
  (-index-range-size [db attr start end]))

(defprotocol IDB
  (-schema [db])
  (-rschema [db])
  (-attrs-by [db property])
  (-is-attr? [db attr property])
  (-clear-tx-cache [db]))

(defprotocol ISearchable (-searchable? [_]))

(extend-type Object ISearchable (-searchable? [_] false))
(extend-type nil ISearchable (-searchable? [_] false))

(defprotocol IControlledTuples
  (-init-tuples-controlled [db out attr get-v? policy]
    "Enumerate an attribute with explicit admission and bounded decoding.")
  (-lookup-tuples-controlled [db out attr entities get-v? policy]
    "Read one attribute for distinct entity keys in the pinned schema.")
  (-value-tuples-controlled [db out attr values policy]
    "Read one indexed attribute for distinct value keys in the pinned schema."))

(defprotocol ITuples
  (-init-tuples [db out a v-range pred get-v?])
  (-init-tuples-list [db a v-range pred get-v?])
  (-sample-init-tuples [db out a mcount v-range pred get-v?])
  (-sample-init-tuples-list [db a mcount v-range pred get-v?])
  (-e-sample [db a])
  (-default-ratio [db a])
  (-eav-scan-v [db in out eid-idx attrs-v])
  (-eav-scan-v-list [db in eid-idx attrs-v] [db in eid-idx attrs-v prepared])
  (-eav-filter-presence-list [db in eid-idx attr])
  (-val-eq-scan-e [db in out v-idx attr] [db in out v-idx attr bound])
  (-val-eq-scan-e-list [db in v-idx attr] [db in v-idx attr bound])
  (-val-eq-filter-e [db in out v-idx attr f-idx])
  (-val-eq-filter-e-list [db in v-idx attr f-idx]))

;; ----------------------------------------------------------------------------

(declare empty-db resolve-datom validate-attr components->pattern
         components->end-datom)

(defrecord TxReport [db-before db-after tx-data tempids tx-meta])

(def ^:dynamic *tx-compiler-observer*
  "Optional diagnostic observer, outside compilation and uninstrumented timings.
  Server binding retries emit :compiler-exception with :phase and :exception;
  an observer may throw to reject the retry during tests or diagnostics."
  nil)

(defmacro ^:no-doc observe-tx-compiler!
  "Notify the compiler observer. Evaluate the predicate and payload only when
  an observer is present."
  ([event payload]
   `(observe-tx-compiler! ~event ~payload true))
  ([event payload predicate]
   `(when-let [observe# *tx-compiler-observer*]
      (when ~predicate (observe# ~event ~payload)))))

;; (defmethod print-method TxReport [^TxReport rp, ^java.io.Writer w]
;;   (binding [*out* w]
;;     (pr {:datoms-transacted (count (:tx-data rp))})))

(defonce dbs (atom {}))

(defn remote-store?
  "Fast Datalog routing for built-in stores. Keep protocol extensions available
  to other store implementations without paying their lookup cost locally."
  [store]
  (store/remote-store? store))

(defn remote-prepared-store?
  "Whether a Datalog store provides remote prepared reads."
  [store]
  (store/remote-prepared-store? store))

(defn- sample-init-cache-key
  [a mcount v-ranges pred get-v?]
  [:sample-init-tuples a mcount v-ranges pred get-v?
   c/init-exec-size-threshold u/*reservoir-sampling-seed*])

(defn- cached-e-sample [store a]
  (wrap-cache
    store [:e-sample a c/init-exec-size-threshold u/*reservoir-sampling-seed*]
    (e-sample store a)))

(defn- cached-default-ratio [store a]
  (wrap-cache store [:default-ratio a] (default-ratio store a)))

(defn ^:no-doc retained-default-ratio
  "Look up an existing local prior on the current reader without computing it."
  [store attr]
  (when (and (instance? Store store)
             (cache/cache-active? store))
    (when-let [key (cache/index-cache-key store [:default-ratio attr])]
      (cache/cache-get store key))))

(defn- full-index-value-match?
  [db ^Datom low]
  (let [schema (-schema db)]
    (or (cd/custom-type? (:db/valueType (schema (.-a low))))
        (b/giant? (idx/datom->indexable schema low false)))))

(defn runtime-opts [x] (or (:runtime-opts (meta x)) {}))

(defn runtime-opt [x k] (get (runtime-opts x) k))

(defn with-runtime-opts
  [x opts]
  (with-meta x
    (cond-> (or (meta x) {})
      (some? opts) (assoc :runtime-opts opts)
      (nil? opts)  (dissoc :runtime-opts))))

(defn carry-runtime-opts
  [x source]
  (let [opts (:runtime-opts (meta source))]
    (if (or (some? opts) (contains? (meta x) :runtime-opts))
      (with-runtime-opts x opts)
      x)))

(defn udf-registry [x] (runtime-opt x :udf-registry))

(defn udf-cache-token
  [x]
  (when-some [registry (udf-registry x)]
    [(System/identityHashCode registry) (udf/generation registry)]))

(defn ^:no-doc make-write-group
  "Keep precise dependencies for a warm cache. A cold cache can be cleared
  at commit if concurrent readers populated it."
  [^Store store]
  (let [^LRUCache cache (cache/cache-for-store store)
        retain?         (if cache
                          (locking cache
                            (not (.isEmpty cache)))
                          true)]
    (s/write-group (.-lmdb store) retain?)))

(defn ^:no-doc invalidate-write-group!
  "Register consolidated dependencies for the native commit boundary."
  [store ^WriteGroup group]
  (let [^longs metadata (.-metadata group)]
    (when-not (neg? (aget metadata 0))
      (cache/invalidate-cache
        store (when (.-retain-cache-datoms? group)
                (eduction cat (.-datom-batches group)))
        (aget metadata 1) nil (aget metadata 2)))))

(defn ^:no-doc execute-write-group
  "Execute on a private writing connection and register combined dependencies."
  [conn execute]
  (let [^Store store      (:store @conn)
        _                 (assert (cache/writing-view? store))
        ^WriteGroup group (make-write-group store)]
    (binding [s/*write-group* group]
      (let [result (execute conn)]
        (s/flush-write-group! group)
        (invalidate-write-group! (:store @conn) group)
        {:result   result
         :changed? (pos? (aget ^longs (.-metadata group) 2))}))))

(defn ^:no-doc pending-tx-cache?
  [db]
  (overlay/tx-cache-active? db))

(defn- content-search?
  [store attr value]
  (when-let [props ((schema store) attr)]
    (scans/content-scan? (idx/value-type props) value)))

(defn- content-search-tuples
  [store entity attr value]
  (if (some? entity)
    (when (some #(QueryKey/equiv value (aget ^objects % 0))
                (s/ea-tuples store entity attr))
      (rel/single-tuples (inl/array entity attr value)))
    (s/av-tuples store attr value)))

(defn- stored-datoms
  [db store index c1 c2 c3 cache?]
  (wrap-cache-when cache?
    store [:datoms index c1 c2 c3]
    (let [value  (case index :eav c3 :ave c2)
          low    (components->pattern db index c1 c2 c3 e0 v0)
          datoms (slice
                   store index low
                   (components->pattern db index c1 c2 c3 emax vmax))]
      (if (and (some? value)
               (full-index-value-match? db low))
        (filterv #(d/value-equal? (:v low) (:v %)) datoms)
        datoms))))

(defn- init-controlled
  [^IStore store out attr get-v? policy]
  ((:check! policy))
  (when-let [props (get (:schema policy) attr)]
    (let [kv (.-lmdb ^datalevin.storage.Store store)]
      ((if (:db/noindex props)
         scans/eav-attribute-tuples-scan-controlled
         scans/ave-tuples-scan-controlled)
       kv out (:db/aid props) get-v? policy))))

(defn- lookup-controlled
  [^IStore store out attr entities get-v? policy]
  ((:check! policy))
  (when-let [props (get (:schema policy) attr)]
    (scans/eav-tuples-scan-controlled
      (.-lmdb ^datalevin.storage.Store store) out (:db/aid props)
      entities get-v? policy)))

(defn- values-controlled
  [^IStore store out attr values policy]
  ((:check! policy))
  (when-let [props (get (:schema policy) attr)]
    (let [kv (.-lmdb ^datalevin.storage.Store store)]
      (if (:db/noindex props)
        (dotimes [n (.size ^java.util.List values)]
          ((:check! policy))
          (scans/eav-attribute-tuples-scan-controlled
            kv out (:db/aid props) true
            (assoc policy
                   :key (.get ^java.util.List values n)
                   :value-first? true)))
        (scans/ave-value-tuples-scan-controlled
          kv out (:db/aid props) values policy)))))

(defn- initial-tuples
  [^IStore store a v-ranges pred get-v?]
  ;; A predicate is a fresh function per query, so its key never matches
  ;; again; caching would only copy the result.
  (if pred
    (ave-tuples-list store a v-ranges pred get-v?)
    (wrap-cache
      store [:init-tuples a v-ranges pred get-v?]
      (ave-tuples-list store a v-ranges pred get-v?))))

(defn- sampled-tuples
  [^IStore store a mcount v-ranges pred get-v?]
  (if pred
    (sample-ave-tuples-list store a mcount v-ranges pred get-v?)
    (wrap-cache
      store (sample-init-cache-key a mcount v-ranges pred get-v?)
      (sample-ave-tuples-list store a mcount v-ranges pred get-v?))))

(defn- prepared-eav-scan
  [^IStore store in eid-idx attrs-v prepared]
  (if (instance? Store store)
    (prepared (.-lmdb ^Store store) in eid-idx)
    (eav-scan-v-list store in eid-idx attrs-v)))

(defn- validate-search-attr
  ([^IStore store attr]
   (vld/validate-indexed-attr (schema store) attr))
  ([store e attr]
   (when (nil? e)
     (validate-search-attr store attr))))

(defn- search-pattern
  [db ^IStore store pattern cache?]
  (let [[e a v _] pattern]
    (validate-search-attr store e a)
    (overlay/with-tx-cache-search
      db pattern
      (wrap-cache-when cache?
        store [:search e a v]
        (case-tree
          [e a (some? v)]
          [(fetch store (datom e a v)) ; e a v
           (slice store :eav (datom e a c/v0) (datom e a c/vmax)) ; e a _
           (slice-filter
             store :eav
             (scans/value-filter v)
             (datom e nil nil) (datom e nil nil))  ; e _ v
           (e-datoms store e) ; e _ _
           (av-datoms store a v) ; _ a v
           (if (remote-store? store)
             ;; Client-side overlays merge remote datoms with pending writes.
             ;; The tuple storage primitive is available only to local stores.
             (slice store :ave (datom e0 a c/v0) (datom emax a c/vmax))
             (mapv
               #(datom (aget ^objects % 0) a (aget ^objects % 1))
               (ave-tuples-list
                 store a [[[:closed c/v0] [:closed c/vmax]]] nil
                 true))) ; _ a _
           (slice-filter
             store :eav
             (scans/value-filter v)
             (datom e0 nil nil)
             (datom emax nil nil)) ; _ _ v
           (slice store :eav (datom e0 nil nil)
                  (datom emax nil nil))]))))) ; _ _ _

(defn- search-tuples
  [^IStore store pattern cache?]
  (let [[e a v _] pattern]
    (validate-search-attr store e a)
    (wrap-cache-when cache?
      store [:search-tuples e a v]
      (if (content-search? store a v)
        (content-search-tuples store e a v)
        (case-tree
          [e a (some? v)]
          [(when (if (cd/custom-type? (:db/valueType ((schema store) a)))
                   (seq (fetch store (d/datom e a v)))
                   (populated? store :eav (d/datom e a v) (d/datom e a v)))
             (rel/single-tuples (inl/array e a v))) ; e a v
           (s/ea-tuples store e a) ; e a _
           (s/ev-tuples store e v)  ; e _ v
           (s/e-tuples store e) ; e _ _
           (s/av-tuples store a v) ; _ a v
           (s/a-tuples store a) ; _ a _
           (s/v-tuples store v) ; _ _ v
           (s/all-tuples store)]))))) ; _ _ _

(defn- first-match
  [db ^IStore store pattern cache?]
  (if (overlay/tx-cache-active? db)
    (first (search-pattern db store pattern cache?))
    (let [[e a v _] pattern]
      (validate-search-attr store e a)
      (wrap-cache-when cache?
        store [:first e a v]
        (case-tree
          [e a (some? v)]
          [(first (fetch store (datom e a v))) ; e a v
           (ea-first-datom store e a) ; e a _
           (head-filter store :eav
                        (scans/value-filter v)
                        (datom e nil nil)
                        (datom e nil nil))  ; e _ v
           (e-first-datom store e) ; e _ _
           (av-first-datom store a v) ; _ a v
           (head store :ave (datom e0 a nil) (datom emax a nil)) ; _ a _
           (head-filter store :eav
                        (scans/value-filter v)
                        (datom e0 nil nil)
                        (datom emax nil nil)) ; _ _ v
           (head store :eav (datom e0 nil nil)
                 (datom emax nil nil))]))))) ; _ _ _

(defn- count-matches
  [db ^IStore store pattern cap cache?]
  (if (overlay/tx-cache-active? db)
    (if cap
      (bounded-count cap (search-pattern db store pattern cache?))
      (count (search-pattern db store pattern cache?)))
    (let [[e a v] pattern]
      (validate-search-attr store e a)
      (wrap-cache-when cache?
        store [:count e a v cap]
        (if (content-search? store a v)
          (count (content-search-tuples store e a v))
          (case-tree
            [e a (some? v)]
            [(count (fetch store (datom e a v))) ; e a v
             ;; Older servers require a predicate. Every datom has an ID.
             (size-filter store :eav (when (remote-store? store) :e)
                          (datom e a c/v0) (datom e a c/vmax)) ; e a _
             (size-filter store :eav
                          (scans/value-filter v)
                          (datom e nil nil) (datom e nil nil))  ; e _ v
             (e-size store e) ; e _ _
             (av-size store a v) ; _ a v
             (a-size store a) ; _ a _
             (v-size store v) ; _ _ v, for ref only
             (datom-count store :eav)])))))) ; _ _ _

(defn- index-datoms
  [db ^IStore store index c1 c2 c3 cache?]
  (let [native (stored-datoms db store index c1 c2 c3 cache?)]
    (if (overlay/tx-cache-active? db)
      (overlay/with-tx-cache-range db index
        (components->pattern db index c1 c2 c3 e0 v0)
        (components->pattern db index c1 c2 c3 emax vmax) native)
      native)))

(defn- populated-index?
  [db ^IStore store index c1 c2 c3 cache?]
  (if (overlay/tx-cache-active? db)
    (boolean (seq (index-datoms db store index c1 c2 c3 cache?)))
    (wrap-cache-when cache?
      store [:populated? index c1 c2 c3]
      (populated? store index
                  (components->pattern db index c1 c2 c3 e0 v0)
                  (components->pattern db index c1 c2 c3 emax vmax)))))

(defn- limited-index-datoms
  [db ^IStore store index c1 c2 c3 n cache?]
  (if (overlay/tx-cache-active? db)
    (take n (index-datoms db store index c1 c2 c3 cache?))
    (wrap-cache-when cache?
      store [:datoms index c1 c2 c3 n]
      (let [v   (case index :eav c3 :ave c2)
            low (components->pattern db index c1 c2 c3 e0 v0)]
        (if (and (some? v)
                 (full-index-value-match? db low))
          (take n (index-datoms db store index c1 c2 c3 cache?))
          (slice store index low
                 (components->pattern db index c1 c2 c3 emax vmax)
                 n))))))

(defn- entity-datoms
  [db ^IStore store e]
  (if (overlay/tx-cache-empty? db)
    (wrap-cache store [:e-datoms e] (e-datoms store e))
    (overlay/with-tx-cache-e-datoms db e (e-datoms store e))))

(defn- attr-value-datoms
  [db ^IStore store attr v]
  (validate-search-attr store attr)
  (overlay/with-tx-cache-search db [nil attr v]
    (wrap-cache store [:av-datoms attr v] (av-datoms store attr v))))

(defn- range-datoms
  [db ^IStore store index start-datom end-datom cache?]
  (if (overlay/tx-cache-empty? db)
    (wrap-cache-when cache?
      store [:range-datoms index start-datom end-datom]
      (slice store index start-datom end-datom))
    (overlay/with-tx-cache-range
      db index start-datom end-datom
      (slice store index start-datom end-datom))))

(defn- seek-index
  [db ^IStore store index c1 c2 c3]
  (if (overlay/tx-cache-active? db)
    (let [low  (components->pattern db index c1 c2 c3 e0 v0)
          high (components->end-datom db index c1 c2 c3 emax vmax)]
      (overlay/with-tx-cache-range db index low high
        (slice store index low high)))
    (wrap-cache
      store [:seek index c1 c2 c3]
      (slice store index
             (components->pattern db index c1 c2 c3 e0 v0)
             (components->end-datom db index c1 c2 c3 emax vmax)))))

(defn- limited-seek-index
  [db ^IStore store index c1 c2 c3 n]
  (if (overlay/tx-cache-active? db)
    (take n (-seek-datoms db index c1 c2 c3))
    (wrap-cache
      store [:seek index c1 c2 c3 n]
      (slice store index
             (components->pattern db index c1 c2 c3 e0 v0)
             (components->end-datom db index c1 c2 c3 emax vmax)
             n))))

(defn- reverse-seek-index
  [db ^IStore store index c1 c2 c3]
  (if (overlay/tx-cache-active? db)
    (let [low  (components->end-datom db index c1 c2 c3 e0 v0)
          high (components->pattern db index c1 c2 c3 emax vmax)]
      (reverse
        (overlay/with-tx-cache-range db index low high
          (slice store index low high))))
    (wrap-cache
      store [:rseek index c1 c2 c3]
      (rslice store index
              (components->pattern db index c1 c2 c3 emax vmax)
              (components->end-datom db index c1 c2 c3 e0 v0)))))

(defn- limited-reverse-seek-index
  [db ^IStore store index c1 c2 c3 n]
  (if (overlay/tx-cache-active? db)
    (take n (-rseek-datoms db index c1 c2 c3))
    (wrap-cache
      store [:rseek index c1 c2 c3 n]
      (rslice store index
              (components->pattern db index c1 c2 c3 emax vmax)
              (components->end-datom db index c1 c2 c3 e0 v0)
              n))))

(defn- attr-cardinality
  [^IStore store attr]
  (validate-search-attr store attr)
  (wrap-cache store [:cardinality attr]
              (cardinality store attr)))

(defn- attr-range
  [db ^IStore store attr start end]
  (validate-search-attr store attr)
  (if (overlay/tx-cache-active? db)
    (let [low  (resolve-datom db nil attr start e0 v0)
          high (resolve-datom db nil attr end emax vmax)]
      (overlay/with-tx-cache-range db :ave low high
        (slice store :ave low high)))
    (wrap-cache
      store [:index-range attr start end]
      (do (vld/validate-attr attr (list '-index-range 'db attr start end))
          (slice store :ave (resolve-datom db nil attr start e0 v0)
                 (resolve-datom db nil attr end emax vmax))))))

(defn- attr-range-size
  [^IStore store attr start end]
  (validate-search-attr store attr)
  (wrap-cache
    store [:index-range-size attr start end]
    (av-range-size store attr start end)))

(defrecord-updatable DB [^IStore store
                         ^long max-eid
                         ^long max-tx
                         ^SortedSet eavt
                         ^SortedSet avet
                         pull-patterns
                         pull-readers]

  ISearchable
  (-searchable? [_] true)

  IDB
  (-schema [_] (schema store))
  (-rschema [_] (rschema store))
  (-attrs-by [db property] ((-rschema db) property))
  (-is-attr? [db attr property] (contains? (-attrs-by db property) attr))
  (-clear-tx-cache [db]
    (.clear eavt)
    (.clear avet)
    db)

  IControlledTuples
  (-init-tuples-controlled [_ out attr get-v? policy]
    (init-controlled store out attr get-v? policy))
  (-lookup-tuples-controlled [_ out attr entities get-v? policy]
    (lookup-controlled store out attr entities get-v? policy))
  (-value-tuples-controlled [_ out attr values policy]
    (values-controlled store out attr values policy))

  ITuples
  (-init-tuples [_ out a v-ranges pred get-v?]
    (ave-tuples store out a v-ranges pred get-v?))
  (-init-tuples-list [_ a v-ranges pred get-v?]
    (initial-tuples store a v-ranges pred get-v?))
  (-sample-init-tuples [_ out a mcount v-ranges pred get-v?]
    (sample-ave-tuples store out a mcount v-ranges pred get-v?))
  (-sample-init-tuples-list [_ a mcount v-ranges pred get-v?]
    (sampled-tuples store a mcount v-ranges pred get-v?))
  (-e-sample [_ a] (cached-e-sample store a))
  (-default-ratio [_ a] (cached-default-ratio store a))
  (-eav-scan-v [_ in out eid-idx attrs-v]
    (eav-scan-v store in out eid-idx attrs-v))
  (-eav-scan-v-list
    [_ in eid-idx attrs-v]
    ;; Derived rows belong to this query's operators. Their keys contain
    ;; mutable input tuples, not stable lookup parameters. Keep them out of
    ;; the shared read cache. Presence filters may reuse input rows.
    (eav-scan-v-list store in eid-idx attrs-v))
  (-eav-scan-v-list [_ in eid-idx attrs-v prepared]
    (prepared-eav-scan store in eid-idx attrs-v prepared))
  (-eav-filter-presence-list [_ in eid-idx attr]
    (eav-scan-v-list store in eid-idx [[attr {:skip? true}]]))
  (-val-eq-scan-e [_ in out v-idx attr] (val-eq-scan-e store in out v-idx attr))
  (-val-eq-scan-e-list [_ in v-idx attr]
    (val-eq-scan-e-list store in v-idx attr))
  (-val-eq-scan-e [_ in out v-idx attr bound]
    (val-eq-scan-e store in out v-idx attr bound))
  (-val-eq-scan-e-list [_ in v-idx attr bound]
    (val-eq-scan-e-list store in v-idx attr bound))
  (-val-eq-filter-e [_ in out v-idx attr f-idx]
    (val-eq-filter-e store in out v-idx attr f-idx))
  (-val-eq-filter-e-list [_ in v-idx attr f-idx]
    (val-eq-filter-e-list store in v-idx attr f-idx))

  ISearch
  (-search [db pattern] (search-pattern db store pattern true))
  (-search-tuples [_ pattern] (search-tuples store pattern true))
  (-first [db pattern] (first-match db store pattern true))
  (-count [db pattern] (.-count db pattern nil))
  (-count [db pattern cap] (count-matches db store pattern cap true))

  IIndexAccess
  (-populated? [db index c1 c2 c3]
    (populated-index? db store index c1 c2 c3 true))
  (-datoms [db index] (-datoms db index nil nil nil))
  (-datoms [db index c1] (-datoms db index c1 nil nil))
  (-datoms [db index c1 c2] (-datoms db index c1 c2 nil))
  (-datoms [db index c1 c2 c3] (index-datoms db store index c1 c2 c3 true))
  (-datoms [db index c1 c2 c3 n]
    (limited-index-datoms db store index c1 c2 c3 n true))
  (-e-datoms [db e] (entity-datoms db store e))
  (-av-datoms [db attr v] (attr-value-datoms db store attr v))
  (-range-datoms [db index start-datom end-datom]
    (range-datoms db store index start-datom end-datom true))
  (-seek-datoms [db index c1 c2 c3] (seek-index db store index c1 c2 c3))
  (-seek-datoms [db index c1 c2 c3 n]
    (limited-seek-index db store index c1 c2 c3 n))
  (-rseek-datoms [db index c1 c2 c3]
    (reverse-seek-index db store index c1 c2 c3))
  (-rseek-datoms [db index c1 c2 c3 n]
    (limited-reverse-seek-index db store index c1 c2 c3 n))
  (-cardinality [_ attr] (attr-cardinality store attr))
  (-index-range [db attr start end] (attr-range db store attr start end))
  (-index-range-size [_ attr start end] (attr-range-size store attr start end)))

(defn ^:no-doc -ea-populated?
  "Test whether an entity has an attribute without caching or retrieving its
   value. Intended for batched existence probes with mostly unique entities."
  [^DB db e a]
  (let [store (.-store db)]
    (populated? store :eav
                (d/datom e a c/v0)
                (d/datom e a c/vmax))))

(defn ^:no-doc writing?
  "True when this embedded DB uses a write transaction's thread-bound handle."
  [^DB db]
  (l/writing? (.-lmdb ^Store (.-store db))))

(defn ^:no-doc local-db?
  "True for a DB backed by a local store, including simulated DBs."
  [source]
  (and (instance? DB source)
       (instance? Store (.-store ^DB source))))

(defn ^:no-doc native-tuples?
  "Native tuple scans need a local store with no simulated datoms to merge."
  [db]
  (and (local-db? db)
       (not (pending-tx-cache? db))))

;; Executor loops already own a read view. Use the same validation, codecs
;; and transaction overlays as statement reads without retaining each key.
;; Other searchable sources keep their protocol implementations.
(defn ^:no-doc probe-tuples
  "Read native tuples for one probe. As with -search-tuples, callers with
  pending datoms must use probe-search to merge them."
  [db pattern]
  (if (local-db? db)
    (search-tuples (.-store ^DB db) pattern false)
    (-search-tuples db pattern)))

(defn ^:no-doc probe-search [db pattern]
  (if (local-db? db)
    (search-pattern db (.-store ^DB db) pattern false)
    (-search db pattern)))

(defn ^:no-doc probe-first [db pattern]
  (if (local-db? db)
    (first-match db (.-store ^DB db) pattern false)
    (-first db pattern)))

(defn ^:no-doc probe-count
  ([db pattern]
   (if (local-db? db)
     (count-matches db (.-store ^DB db) pattern nil false)
     (-count db pattern)))
  ([db pattern cap]
   (if (local-db? db)
     (count-matches db (.-store ^DB db) pattern cap false)
     (-count db pattern cap))))

(defn ^:no-doc probe-populated? [db index c1 c2 c3]
  (if (local-db? db)
    (populated-index? db (.-store ^DB db) index c1 c2 c3 false)
    (-populated? db index c1 c2 c3)))

(defn ^:no-doc probe-range [db index start end]
  (if (local-db? db)
    (range-datoms db (.-store ^DB db) index start end false)
    (-range-datoms db index start end)))

(defn ^:no-doc probe-datoms [db index c1 c2 c3 n]
  (if (local-db? db)
    (limited-index-datoms db (.-store ^DB db) index c1 c2 c3 n false)
    (-datoms db index c1 c2 c3 n)))

(defn ^:no-doc indexed-attr?
  "Allow index lookups on searchable sources unless explicitly disabled."
  [source attr]
  (and (-searchable? source)
       (not (:db/noindex (get (-schema source) attr)))))

(defn ^:no-doc indexed-scalar-string?
  [props]
  (and (= :db.type/string (:db/valueType props))
       (not (:db/noindex props))
       (not= :db.cardinality/many (:db/cardinality props))))

(defn ^:no-doc standalone-local-kv
  "Return the KV handle when this DB is outside a local write transaction."
  [^DB db]
  (let [store (.-store db)]
    (when (instance? Store store)
      (let [kv (.-lmdb ^Store store)]
        (when-not (or (l/writing? kv) (Thread/holdsLock (l/write-txn kv)))
          kv)))))

(defn ^:no-doc ref-attr-adjacency
  [^DB db attr bound-side]
  (when (local-db? db)
    (s/ref-attr-adjacency (.-store db) attr bound-side)))

;; (defmethod print-method DB [^DB db, ^java.io.Writer w]
;;   (binding [*out* w]
;;     (let [{:keys [store eavt max-eid max-tx]} db]
;;       (pr {:db-name       (s/db-name store)
;;            :last-modified (s/last-modified store)
;;            :datom-count   (count eavt)
;;            :max-eid       max-eid
;;            :max-tx        max-tx}))))

(defn ^:no-doc prepare-remote-read
  "Prepare against the local handle. Execution validates cached results."
  [^DB db operation args]
  (let [store (.-store db)]
    (when (and (remote-prepared-store? store)
               (not (pending-tx-cache? db)))
      (cache/check-remote-read! store)
      (cache/ensure-remote-cache! store)
      (i/prepare-remote-read store operation args))))

(defn db?
  "Check if x is an instance of DB.
  For remote DBs, refresh the local cache when the server reports newer state.
  Local DB cache freshness is maintained by local transaction invalidation."
  [x]
  (when (-searchable? x)
    (let [store (.-store ^DB x)]
      (when (remote-store? store)
        (cache/refresh-remote-cache! store)))
    true))

(defn with-read-view
  "Run a logical Datalog read on one native revision, including schema and
  cache eligibility. Nested reads inherit the reader. A writer already owns
  its transaction and must see staged changes."
  ([db f] (with-read-view db false f))
  ([^DB db explicit? f]
   (let [store (.-store db)]
     (if (instance? Store store)
       (let [lmdb (.-lmdb ^Store store)]
         (cond
           (l/writing? lmdb)
           (snapshot/with-reader lmdb nil nil explicit? f)

           (snapshot/schema-view lmdb)
           (if explicit? (snapshot/with-reader lmdb nil nil true f) (f))

           :else
           (do
             (when-not (pending-tx-cache? db)
               (s/maybe-ensure-current! store))
             (snapshot/with-reader lmdb (cache/cache-for-store store)
               #(s/capture-read-schema store %) explicit? f))))
       (f)))))

(defn search-datoms [db e a v]
  (with-read-view db #(-search db [e a v])))

(defn count-datoms [^DB db e a v]
  (with-read-view db
    (fn []
      (if (and (nil? e)
               (nil? a)
               (some? v)
               (not (pending-tx-cache? db)))
        ;; The planner's value-only count probes reference attributes.
        ;; Keep its cache entry separate from this exact EAV scan.
        (let [store (.-store db)]
          (wrap-cache store [:count nil nil v :exact]
            (size-filter store :eav (scans/value-filter v)
                         (datom e0 nil nil) (datom emax nil nil))))
        (-count db [e a v] nil)))))

(defn datoms
  ([db index]
   (datoms db index nil nil nil))
  ([db index c1]
   (datoms db index c1 nil nil))
  ([db index c1 c2]
   (datoms db index c1 c2 nil))
  ([db index c1 c2 c3]
   (with-read-view db #(-datoms db index c1 c2 c3)))
  ([db index c1 c2 c3 n]
   (with-read-view db #(-datoms db index c1 c2 c3 n))))

(defn seek-datoms
  ([db index]
   (seek-datoms db index nil nil nil))
  ([db index c1]
   (seek-datoms db index c1 nil nil))
  ([db index c1 c2]
   (seek-datoms db index c1 c2 nil))
  ([db index c1 c2 c3]
   (with-read-view db #(-seek-datoms db index c1 c2 c3)))
  ([db index c1 c2 c3 n]
   (with-read-view db #(-seek-datoms db index c1 c2 c3 n))))

(defn rseek-datoms
  ([db index]
   (rseek-datoms db index nil nil nil))
  ([db index c1]
   (rseek-datoms db index c1 nil nil))
  ([db index c1 c2]
   (rseek-datoms db index c1 c2 nil))
  ([db index c1 c2 c3]
   (with-read-view db #(-rseek-datoms db index c1 c2 c3)))
  ([db index c1 c2 c3 n]
   (with-read-view db #(-rseek-datoms db index c1 c2 c3 n))))

(defn max-eid [db] (init-max-eid (:store db)))

(defn analyze-store [store attr]
  (s/analyze-attributes store attr cached-e-sample cached-default-ratio))

(defn analyze
  ([db] (analyze db nil))
  ([db attr] {:pre [(db? db)]}
   (let [store (:store db)]
     (if (remote-store? store)
       (i/analyze store attr)
       (analyze-store store attr)))))

;; ----------------------------------------------------------------------------

(defn- custom-tx-datom-comparator
  [store index schema-fn resolver-kv]
  (let [kv        (when (instance? Store store) (.-lmdb ^Store store))
        value-cmp (cd/value-comparator
                    kv schema-fn (or resolver-kv (constantly kv)))]
    (if (= index :eav)
      (reify Comparator
        (compare [_ x y]
          (let [^Datom x x
                ^Datom y y]
            (int (u/combine-cmp
                   (Long/compare (.-e x) (.-e y))
                   (d/nil-cmp (.-a x) (.-a y))
                   (value-cmp (.-a x) (.-v x) (.-v y))
                   (Long/compare (d/datom-tx x) (d/datom-tx y)))))))
      (reify Comparator
        (compare [_ x y]
          (let [^Datom x x
                ^Datom y y]
            (int (u/combine-cmp
                   (d/nil-cmp (.-a x) (.-a y))
                   (value-cmp (.-a x) (.-v x) (.-v y))
                   (Long/compare (.-e x) (.-e y))
                   (Long/compare (d/datom-tx x) (d/datom-tx y))))))))))

(deftype ^:private TxDatomComparator
    [store index schema-fn resolver-kv ordinary ^:volatile-mutable state]
  Comparator
  (compare [_ x y]
    ;; Store schemas can change independently across transaction wrappers.
    ;; Keep the target binding, but allocate custom ordering only on first use.
    (let [current (if schema-fn (schema-fn) (schema store))
          cached  state
          comparator
          (if (identical? current (nth cached 0 nil))
            (nth cached 1)
            (let [custom?    (cd/custom-schema? current)
                  ;; Preserve equal-prefix ordinals across schema
                  ;; changes without reordering the live overlay.
                  custom     (or (nth cached 2 nil)
                                 (when custom?
                                   (custom-tx-datom-comparator
                                     store index
                                     (or schema-fn #(schema store))
                                     resolver-kv)))
                  comparator (if custom? custom ordinary)]
              ;; Publish the schema, comparator and custom state as
              ;; one snapshot, including for shared same-store views.
              (set! state [current comparator custom])
              comparator))]
      (.compare ^Comparator comparator x y))))

(defn- tx-datom-comparator
  ([store index] (tx-datom-comparator store index nil nil))
  ([store index schema-fn] (tx-datom-comparator store index schema-fn nil))
  ([store index schema-fn resolver-kv]
   (TxDatomComparator. store index schema-fn resolver-kv
                       (if (= index :eav) d/cmp-datoms-eavt d/cmp-datoms-avet)
                       nil)))

(defn ^:no-doc batch-tx-indexes
  "Create batch-owned resolver indexes. Custom comparisons use the owner's
  unexposed native Store for cache identity; resolver-kv supplies the active
  member's scoped handle for custom functions."
  [store schema-fn resolver-kv]
  [(TreeSortedSet.
     ^Comparator (tx-datom-comparator store :eav schema-fn resolver-kv))
   (TreeSortedSet.
     ^Comparator (tx-datom-comparator store :ave schema-fn resolver-kv))])

(defn ^:no-doc adopt-current-db!
  "Register a readable DB for entity deserialization. A nested transaction
  can finish while its caller still owns the writer and may abort."
  [^DB db]
  (let [store  (.-store db)
        handle (s/store->lmdb store)]
    (when-not (and (instance? datalevin.lmdb.IWriting handle)
                   (l/writing? handle))
      (swap! dbs assoc (db-name store) db)))
  db)

(defn new-db
  "Construct a current DB view. Rebuilds of the same database can supply
  `previous` to retain its parsed pull patterns; pull checks schema identity
  before using each entry. Transaction-local datom overlays are always fresh.
  Secondary-index recovery is owned by store open, and newly queued jobs wake
  the worker in `load-datoms-with-plan!`; publishing a transaction must not
  rescan the durable job table."
  ([^IStore store] (new-db store nil))
  ([^IStore store info] (new-db store info nil))
  ([^IStore store info ^DB previous]
   (let [info (or info
                  (when (remote-store? store)
                    (i/db-info store)))
         db
         (map->DB
           {:store   store
            :max-eid (if info (:max-eid info) (init-max-eid store))
            :max-tx  (if info (:max-tx info) (max-tx store))
            :eavt
            (TreeSortedSet. ^Comparator (tx-datom-comparator store :eav))
            :avet
            (TreeSortedSet. ^Comparator (tx-datom-comparator store :ave))
            :pull-patterns
            (if previous
              (.-pull-patterns previous)
              (LRUCache. 64))
            :pull-readers
            (if previous
              (.-pull-readers previous)
              (LRUCache. 64))})]
     (adopt-current-db! db)
     (cache/ensure-cache
       store (if info (:last-modified info) (last-modified store))
       (when info (:max-tx info))
       (when info (:schema-revision info))
       ;; A remote open already supplied the cache options with its counters.
       ;; A follow-up read can require HA admission while peers are starting.
       (get-in info [:opts :cache-limit]))
     db)))

(defn transfer
  [^DB old store]
  (let [same-store?         (identical? store (.-store old))
        ^Comparator eav-cmp (if same-store?
                              (.comparator ^SortedSet (.-eavt old))
                              (tx-datom-comparator store :eav))
        ^Comparator ave-cmp (if same-store?
                              (.comparator ^SortedSet (.-avet old))
                              (tx-datom-comparator store :ave))]
    (carry-runtime-opts
      ;; eavt/avet are mutable transaction-local overlays, not durable indexes.
      ;; A transferred DB view must get fresh caches so local write transactions
      ;; do not leak in-memory datoms across connection/transaction wrappers.
      (DB. store
           (.-max-eid old)
           (.-max-tx old)
           (TreeSortedSet. eav-cmp)
           (TreeSortedSet. ave-cmp)
           (.-pull-patterns old)
           (.-pull-readers old))
      old)))

(defn ^:no-doc refresh-writer-counters
  "Refresh the allocation bounds of a local DB after entering its native
  writer."
  [^DB db]
  (let [store  (.-store db)
        stored (long (max-tx store))
        cached (.-max-tx db)]
    (if (== stored cached)
      db
      (assoc db :max-tx (max cached stored)
                :max-eid (max (.-max-eid db) (long (init-max-eid store)))))))

(defn ^:no-doc transfer-report-db
  "Publish a report view using the committed store's index comparators.
  Each view still owns fresh mutable indexes, while comparator setup is shared."
  [^DB old ^DB committed]
  (carry-runtime-opts
    (DB. (.-store committed)
         (.-max-eid old)
         (.-max-tx old)
         (TreeSortedSet. (.comparator ^SortedSet (.-eavt committed)))
         (TreeSortedSet. (.comparator ^SortedSet (.-avet committed)))
         (.-pull-patterns old)
         (.-pull-readers old))
    old))

(defn ^:no-doc initial-db
  "Build the first DB view with the caller's runtime options, even when the
  underlying store is shared with other connections."
  [store opts]
  (let [runtime-opts (when (map? opts) (:runtime-opts opts))]
    (cond-> (new-db store)
      (some? runtime-opts) (with-runtime-opts runtime-opts))))

(defn empty-db
  ([] (empty-db nil nil))
  ([dir] (empty-db dir nil))
  ([dir schema] (empty-db dir schema nil))
  ([dir schema opts]
   {:pre [(or (nil? schema) (map? schema))]}
   (vld/validate-schema-update schema)
   (initial-db (store/open-store dir schema opts) opts)))

(def coerce-inst prepare/coerce-inst)

(def coerce-uuid prepare/coerce-uuid)

(def ^:no-doc pour store/pour)

(defn ^:no-doc assert-store-writable!
  "Reject writes before taking writer locks or changing shared state."
  [store]
  (if (instance? Store store)
    (l/assert-writable! (.-lmdb ^Store store))
    (remote-read/assert-writable! store)))

(defn close-db [^DB db]
  (let [store ^IStore (.-store db)]
    (assert-store-writable! store)
    (cache/remove-cache store)
    (swap! dbs dissoc (db-name store))
    (close store)
    nil))

(defn init-db
  ([datoms] (init-db datoms nil nil nil))
  ([datoms dir] (init-db datoms dir nil nil))
  ([datoms dir schema] (init-db datoms dir schema nil))
  ([datoms dir schema opts]
   {:pre [(or (nil? schema) (map? schema))]}
   (vld/validate-schema-update schema)
   (let [store (store/open-store dir schema opts)]
     (try
       (initial-db (store/load-initial-datoms! store datoms) opts)
       (catch Throwable failure
         ;; Only the returned DB can own this opened store. Release it after
         ;; transaction retries have ended, including lazy input failures.
         (u/close-on-failure failure #(i/close store)))))))

(defn fill-db
  [db datoms]
  (let [store (.-store ^DB db)]
    (assert-store-writable! store)
    (try
      (let [loaded-store (store/quick-fill store datoms)
            target       (last-modified loaded-store)]
        (when (instance? Store loaded-store)
          (s/mark-state-current! ^Store loaded-store target))
        (cache/refresh-cache loaded-store target)
        (carry-runtime-opts (new-db loaded-store nil db) db))
      (catch Throwable failure
        (when (remote-store? store)
          ;; Earlier remote batches can commit before a later batch fails.
          ;; Clear without RPCs so cleanup preserves the original failure,
          ;; and prevent pre-import readers from repopulating this cache.
          (cache/invalidate-remote-cache! store))
        (throw failure)))))

;; ----------------------------------------------------------------------------

(declare entid-strict ref?)

(defn- resolve-datom
  [db e a v default-e default-v]
  (when a
    (vld/validate-attr a (list 'resolve-datom 'db e a v default-e default-v)))
  (let [v? (some? v)]
    (datom
      (or (txcommon/entid-some db e) default-e)
      a
      (if (and v?
               (ref? db a))
        (entid-strict db v)
        (if v? v default-v)))))

(defn- components->pattern
  [db index c0 c1 c2 default-e default-v]
  (when (identical? index :ave)
    (vld/validate-indexed-attr (-schema db) c0))
  (case index
    :eav (resolve-datom db c0 c1 c2 default-e default-v)
    :ave (resolve-datom db c2 c0 c1 default-e default-v)))

(defn- components->end-datom
  [_ index c0 c1 _ default-e default-v]
  (datom default-e
         (case index
           :eav c1
           :ave c0)
         default-v))

;; ----------------------------------------------------------------------------

(defn multival? ^Boolean [db attr] (txcommon/multival? db attr))

(defn multi-value?
  ^Boolean [db attr value]
  (txcommon/multi-value? db attr value))

(defn ref? ^Boolean [db attr] (txcommon/ref? db attr))

(defn component? ^Boolean [db attr] (txcommon/component? db attr))

(defn entid [db eid]
  (if (integer? eid)
    (txcommon/entid db eid)
    (with-read-view db #(txcommon/entid db eid))))

(defn entid-strict [db eid] (txcommon/entid-strict db eid))

(defn reverse-ref? ^Boolean [attr] (txcommon/reverse-ref? attr))

(defn reverse-ref [attr] (txcommon/reverse-ref attr))

;;;;;;;;;; Transacting

(defn- tempid? ^Boolean [x] (txprep/tempid? x))

(def ^:private tx-ensures-key ::txexec/ensures)

(defn- report-ensures
  [report]
  (when report
    (seq (get report tx-ensures-key))))

(defn- ensure-udf-reference?
  [pred]
  (or (udf/descriptor? pred) (keyword? pred)))

(defn- resolve-ensure-pred
  [db pred entity ^HashMap pred-vars]
  (vld/validate-ensure-predicate pred entity)
  (if (ensure-udf-reference? pred)
    (txprep/resolve-predicate-udf db pred nil)
    (let [callable (cond
                     (not (symbol? pred)) pred
                     pred-vars (u/get-or-put! pred-vars pred
                                              (requiring-resolve pred))
                     :else (requiring-resolve pred))
          callable (if (var? callable) @callable callable)]
      (if (ifn? callable)
        callable
        (vld/validate-ensure-predicate callable entity)))))

(defn- resolve-ensure-arg
  [tempids arg entity]
  (cond
    (identical? :db/current-tx arg)
    (get tempids :db/current-tx)

    (tempid? arg)
    (if (contains? tempids arg)
      (get tempids arg)
      (vld/validate-ensure-tempid arg entity))

    :else
    arg))

(defn- run-report-ensures!
  [db report]
  (let [ensures   (report-ensures report)
        tempids   (:tempids report)
        ;; Share Vars only within this report. Each check reads its binding.
        pred-vars (when (next ensures) (HashMap.))]
    (doseq [[pred args entity] ensures]
      (let [resolved-args (mapv #(resolve-ensure-arg tempids % entity) args)
            callable      (resolve-ensure-pred db pred entity pred-vars)
            result        (apply callable db resolved-args)]
        (vld/validate-ensure-result result pred resolved-args entity)))))

(defn installed-udf-descriptor
  ([db target]
   (installed-udf-descriptor db nil target))
  ([db allowed target]
   (txprep/installed-udf-descriptor db allowed target)))

(defn- committed-client-op-response
  [report last-modified-ms]
  (let [tx-meta       (:tx-meta report)
        client-op-id  (:client-op/id tx-meta)
        request-type  (:client-op/request-type tx-meta)
        request-hash  (:client-op/hash tx-meta)
        response-kind (:client-op/response-kind tx-meta)
        db-after      (:db-after report)]
    (when (and client-op-id
               request-type
               request-hash
               response-kind)
      (let [response
            ;; Persist replay payloads without Datom objects so reopening a DB
            ;; doesn't depend on the custom Datom Nippy reader being loaded.
            (cond-> (if (= response-kind cop/tx-data-ack-response-kind)
                      {:result :transacted}
                      {:tx-data (mapv (fn [datom]
                                        [(d/datom-e datom)
                                         (d/datom-a datom)
                                         (d/datom-v datom)
                                         (d/datom-tx datom)
                                         (d/datom-added datom)])
                                      (:tx-data report))
                       :tempids (assoc (:tempids report)
                                       :max-eid
                                       (:max-eid db-after))})
              (and (not= response-kind cop/tx-data-ack-response-kind)
                   (:new-attributes report))
              (assoc :new-attributes (:new-attributes report))

              (#{cop/tx-data+db-info-response-kind
                 cop/tx-data-ack-response-kind} response-kind)
              (assoc :db-info
                     {:max-eid         (:max-eid db-after)
                      :max-tx          (:max-tx db-after)
                      :last-modified   last-modified-ms
                      :schema-revision (metadata/schema-revision
                                         (.-lmdb ^Store (:store db-after)))}))]
        (cop/committed-record-tx
          client-op-id
          (cop/committed-record request-type
                                request-hash
                                response-kind
                                response))))))

(defn ^:no-doc commit-prepared-tx-data!
  "Persist already prepared tx-data to the given DB store. independent? may
   only be supplied for resolved scalar transitions with distinct E/A keys."
  ([^DB db tx-data]
   (commit-prepared-tx-data! db tx-data nil))
  ([^DB db tx-data report]
   (commit-prepared-tx-data! db tx-data report false))
  ([^DB db tx-data report independent?]
   (let [store   (.-store db)
         ensures (report-ensures report)]
     (cond
       ;; A no-op writes nothing and spends no transaction ID. An idempotent
       ;; client operation still commits, since retries read its response.
       (and (empty? tx-data)
            (not (:client-op/id (:tx-meta report))))
       (do
         (when ensures
           (run-report-ensures! (transfer (:db-after report) store) report))
         db)

       (and ensures
            (instance? Store store)
            (not (l/writing? (.-lmdb ^Store store))))
       (let [kv             (.-lmdb ^Store store)
             prepared-store (volatile! nil)
             prepared-db    (volatile! nil)]
         (l/with-transaction-kv [kv1 kv]
           (let [store1 ^Store (s/transfer ^Store store kv1)
                 db1    ^DB    (transfer db store1)
                 db2    ^DB    (commit-prepared-tx-data!
                                 db1 tx-data report independent?)]
             (vreset! prepared-store (.-store db2))
             (vreset! prepared-db db2)))
         (let [new-store ^Store (s/transfer ^Store @prepared-store kv)]
           (carry-runtime-opts
             (transfer ^DB @prepared-db new-store)
             db)))

       :else
       (if (instance? Store store)
         (let [tx-meta   (:tx-meta report)
               staged-ms (when (and txcommon/*batch-prepare*
                                    (not ensures)
                                    (not (:client-op/id tx-meta)))
                           (s/stage-group-datoms! store tx-data independent?))
               modified-ms
               (long
                 (or staged-ms
                     (let [client-op? (and (:client-op/id tx-meta)
                                           (:client-op/request-type tx-meta)
                                           (:client-op/hash tx-meta)
                                           (:client-op/response-kind tx-meta))
                           commit-opts
                           (cond-> {;; Raw bulk loads can add an existing fact
                                    ;; before deleting it. Only resolved reports
                                    ;; prove the initial index membership here.
                                    :coalesce-fulltext? (some? report)
                                    :return-modified-ms? true}
                             client-op?
                             (assoc :extra-kv-txs-fn
                                    (fn [modified-ms]
                                      [(committed-client-op-response
                                         report modified-ms)])))]
                       (s/load-prepared-datoms!
                         store
                         (s/prepared-insert-data
                           tx-data (::txexec/encoded-inserts report))
                         commit-opts))))]
           (when ensures
             (txcommon/flush-batch-prepare!)
             (run-report-ensures! (transfer (:db-after report) store)
                                  report))
           (s/mark-state-current! ^Store store modified-ms)
           (if-let [^WriteGroup group
                    (s/current-write-group (.-lmdb ^Store store))]
             (let [n (count tx-data)]
               (when (pos? n)
                 (let [^longs metadata (.-metadata group)]
                   (aset metadata 2 (+ (aget metadata 2) (long n))))
                 (when (or (.-retain-cache-datoms? group)
                           txcommon/*batch-prepare*)
                   ;; Reports own persistent vectors. Snapshot external mutable
                   ;; collections before retaining their pending history.
                   (.add ^FastList (.-datom-batches group)
                         (if (vector? tx-data) tx-data (vec tx-data))))))
             (cache/invalidate-cache store tx-data modified-ms))
           db)
         (do
           (load-datoms store tx-data)
           (when ensures
             (run-report-ensures! (transfer (:db-after report) store)
                                  report))
           (cache/invalidate-cache store tx-data (last-modified store))
           db))))))

(defn abort-transact
  [conn]
  (let [s (.-store ^DB (deref conn))]
    (if (remote-store? s)
      (i/abort-transact s)
      (abort-transact-kv (.-lmdb ^Store s)))))

(defn datalog-index-cache-limit
  ([^DB db]
   (let [^Store store (.-store db)]
     (:cache-limit (opts store))))
  ([^DB db ^long n]
   (let [^Store store (.-store db)]
     (assoc-opt store :cache-limit n)
     (cache/refresh-cache store (System/currentTimeMillis)))))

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
  (:refer-clojure :exclude [update assoc])
  (:require
   [clojure.walk]
   [datalevin.bits :as b]
   [datalevin.client-op :as cop]
   [datalevin.client.snapshot :as remote-read]
   [datalevin.constants :as c :refer [e0 emax v0 vmax]]
   [datalevin.datom :as d :refer [datom datom?]]
   [datalevin.custom-datalog :as cd]
   [datalevin.db.cache-dependencies :as cache-deps]
   [datalevin.db.read-cache :as cache]
   [datalevin.db.store :as store]
   [datalevin.db.tx.add :as txadd]
   [datalevin.db.tx.common :as txcommon]
   [datalevin.db.tx.compile :as txcompile]
   [datalevin.db.tx.plan :as txplan]
   [datalevin.db.tx.execute :as txexec]
   [datalevin.db.tx.bind :as txbind]
   [datalevin.db.tx.dynamic :as txdynamic]
   [datalevin.db.tx.prepare :as txprep]
   [datalevin.db.tx.overlay :as overlay]
   [datalevin.index :as idx]
   [datalevin.util :as u
    :refer [case-tree defrecord-updatable raise]]
   [datalevin.lmdb :as l]
   [datalevin.storage :as s]
   [datalevin.storage.metadata :as metadata]
   [datalevin.storage.scan :as scans]
   [datalevin.prepare :as prepare]
   [datalevin.query.snapshot :as snapshot]
   [datalevin.udf :as udf]
   [datalevin.validate :as vld]
   [datalevin.relation :as rel]
   [datalevin.inline :refer [update assoc]]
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
   [datalevin.db.tx.plan TxPlan MixedOperands BlindTemplate BlindRows]
   [datalevin.interface IStore]
   [datalevin.storage Store WriteGroup]
   [datalevin.utl LRUCache QueryKey]
   [java.util Comparator List]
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

(defn refresh-cache
  ([store]
   (cache/refresh-cache store))
  ([store target]
   (cache/refresh-cache store target))
  ([store target remote-max-tx]
   (cache/refresh-cache store target remote-max-tx)))

(defn refresh-cache-if-stale
  "Refresh a local read cache only when the store has advanced past its target.
  Writers already invalidate affected entries and advance that target. Empty
  capacity and writer views need no read-side validation."
  [store]
  (cache/refresh-cache-if-stale store))

(defn cache-disabled?
  [store]
  (cache/cache-disabled? store))

(defn ^:no-doc cache-active?
  "Whether results can be retained. Zero capacity avoids the LRU monitor."
  [store]
  (cache/cache-active? store))

(defn disable-cache
  [store]
  (cache/disable-cache store))

(defn enable-cache
  [store]
  (cache/enable-cache store))

(defn cache-get
  [store k]
  (cache/cache-get store k))

(defn ^:no-doc cache-token
  [store]
  (cache/cache-token store))

(defn ^:no-doc cache-put-if-current
  [store token k v]
  (cache/cache-put-if-current store token k v))

(defn cache-put
  "Seed a value for the current generation. For a computed result, capture
  the token before reading and pass it to cache-put-if-current."
  [store k v]
  (when-let [token (cache-token store)]
    (cache-put-if-current store token k v))
  nil)

(defn ^:no-doc cache-result
  "Publish an owned snapshot. Fresh native tuple lists already belong to the
  caller; other results retain normalization through the cache entry."
  [store token k result]
  (cache/cache-result store token k result))

(defn ^:no-doc check-remote-read!
  "Validate local lifecycle and cancellation before a remote read, without an
  RPC."
  [store]
  (cache/check-remote-read! store))

(defn ^:no-doc cached-remote-read
  "Retain an RPC result in the DB's bounded read cache. Callers either validate
  freshness before entering or supply a validator, run only for prospective
  hits. All writes invalidate these opaque results. Transaction reads,
  receiver bindings, and mutable inputs/results bypass retention. Local
  lifecycle
  and cancellation checks apply independently of the freshness interval. Request
  identity uses serialized bytes."
  ([store key read-result]
   (cache/cached-remote-read store key read-result))
  ([store key validate read-result]
   (cache/cached-remote-read store key validate read-result)))

(defn remove-cache
  [store]
  (cache/remove-cache store))

(defn ^:no-doc retain-cache!
  "Retain a connection's shared result cache and return an idempotent release.
  The last release retires results and freshness metadata. Capture only the
  directory so closed connections do not retain their Store through this hook."
  [store]
  (cache/retain-cache! store))

(defn ^:no-doc index-cache-key
  "Distinguish storage representations and custom-codec generations. Keep an
  owned snapshot of mutable lookup inputs for dependency and range checks.
  Opaque representation-sensitive inputs bypass retention."
  [store pattern]
  (cache/index-cache-key store pattern))

(defn cached-string-capacity
  "Cache advisory string-dictionary eligibility until the attribute changes.
  compute-capacity is called outside the cache monitor on a miss."
  [store attr compute-capacity]
  (cache/cached-string-capacity store attr compute-capacity))

(defmacro wrap-cache
  [store pattern body]
  `(cache/wrap-cache ~store ~pattern ~body))

;; The sibling integration suite inspects shared cache state and dependencies.
#_{:clj-kondo/ignore [:unused-private-var]}
(def ^:private caches cache/caches)
#_{:clj-kondo/ignore [:unused-private-var]}
(def ^:private cache-owners cache/cache-owners)
#_{:clj-kondo/ignore [:unused-private-var]}
(def ^:private remote-cache-check-ms cache/remote-cache-check-ms)
#_{:clj-kondo/ignore [:unused-private-var]}
(def ^:private remote-cache-max-tx cache/remote-cache-max-tx)
#_{:clj-kondo/ignore [:unused-private-var]}
(def ^:private remote-cache-schema-revision cache/remote-cache-schema-revision)
#_{:clj-kondo/ignore [:unused-private-var]}
(def ^:private invalidate-cache cache/invalidate-cache)
#_{:clj-kondo/ignore [:unused-private-var]}
(def ^:private cache-key-dependencies cache-deps/cache-key-dependencies)
#_{:clj-kondo/ignore [:unused-private-var]}
(def ^:private tx-touch-summary cache-deps/tx-touch-summary)
#_{:clj-kondo/ignore [:unused-private-var]}
(def ^:private tx-affects-cache-key? cache-deps/tx-affects-cache-key?)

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
    (when-let [key (index-cache-key store [:default-ratio attr])]
      (cache-get store key))))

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
      (rel/single-tuples (object-array [entity attr value])))
    (s/av-tuples store attr value)))

(defn- stored-datoms
  [db store index c1 c2 c3]
  (wrap-cache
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

(defrecord-updatable DB [^IStore store
                         ^long max-eid
                         ^long max-tx
                         ^TreeSortedSet eavt
                         ^TreeSortedSet avet
                         pull-patterns
                         pull-readers]

  ISearchable
  (-searchable? [_] true)

  IDB
  (-schema [_] (schema store))
  (-rschema [_] (rschema store))
  (-attrs-by [db property] ((-rschema db) property))
  (-is-attr? [db attr property] (contains? (-attrs-by db property) attr))
  (-clear-tx-cache
    [db]
    (let [clear #(.clear ^TreeSortedSet %)]
      (clear eavt)
      (clear avet)
      db))

  IControlledTuples
  (-init-tuples-controlled
    [_ out attr get-v? policy]
    ((:check! policy))
    (when-let [props (get (:schema policy) attr)]
      (let [kv (.-lmdb ^datalevin.storage.Store store)]
        ((if (:db/noindex props)
           scans/eav-attribute-tuples-scan-controlled
           scans/ave-tuples-scan-controlled)
         kv out (:db/aid props) get-v? policy))))

  (-lookup-tuples-controlled
    [_ out attr entities get-v? policy]
    ((:check! policy))
    (when-let [props (get (:schema policy) attr)]
      (scans/eav-tuples-scan-controlled
        (.-lmdb ^datalevin.storage.Store store) out (:db/aid props)
        entities get-v? policy)))

  (-value-tuples-controlled
    [_ out attr values policy]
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

  ITuples
  (-init-tuples
    [_ out a v-ranges pred get-v?]
    (ave-tuples store out a v-ranges pred get-v?))

  (-init-tuples-list
    [_ a v-ranges pred get-v?]
    ;; A predicate is a fresh function per query, so its key never matches
    ;; again; caching would only copy the result.
    (if pred
      (ave-tuples-list store a v-ranges pred get-v?)
      (wrap-cache
        store [:init-tuples a v-ranges pred get-v?]
        (ave-tuples-list store a v-ranges pred get-v?))))

  (-sample-init-tuples
    [_ out a mcount v-ranges pred get-v?]
    (sample-ave-tuples store out a mcount v-ranges pred get-v?))

  (-sample-init-tuples-list
    [_ a mcount v-ranges pred get-v?]
    (if pred
      (sample-ave-tuples-list store a mcount v-ranges pred get-v?)
      (wrap-cache
        store (sample-init-cache-key a mcount v-ranges pred get-v?)
        (sample-ave-tuples-list store a mcount v-ranges pred get-v?))))

  (-e-sample [_ a] (cached-e-sample store a))

  (-default-ratio [_ a] (cached-default-ratio store a))

  (-eav-scan-v
    [_ in out eid-idx attrs-v]
    (eav-scan-v store in out eid-idx attrs-v))

  (-eav-scan-v-list
    [_ in eid-idx attrs-v]
    ;; Derived rows belong to this query's operators. Their keys contain
    ;; mutable input tuples, not stable lookup parameters. Keep them out of
    ;; the shared read cache. Presence filters may reuse input rows.
    (eav-scan-v-list store in eid-idx attrs-v))

  (-eav-scan-v-list
    [_ in eid-idx attrs-v prepared]
    (if (instance? Store store)
      (prepared (.-lmdb ^Store store) in eid-idx)
      (eav-scan-v-list store in eid-idx attrs-v)))

  (-eav-filter-presence-list
    [_ in eid-idx attr]
    (eav-scan-v-list store in eid-idx [[attr {:skip? true}]]))

  (-val-eq-scan-e
    [_ in out v-idx attr]
    (val-eq-scan-e store in out v-idx attr))

  (-val-eq-scan-e-list
    [_ in v-idx attr]
    (val-eq-scan-e-list store in v-idx attr))

  (-val-eq-scan-e
    [_ in out v-idx attr bound]
    (val-eq-scan-e store in out v-idx attr bound))

  (-val-eq-scan-e-list
    [_ in v-idx attr bound]
    (val-eq-scan-e-list store in v-idx attr bound))

  (-val-eq-filter-e
    [_ in out v-idx attr f-idx]
    (val-eq-filter-e store in out v-idx attr f-idx))

  (-val-eq-filter-e-list
    [_ in v-idx attr f-idx]
    (val-eq-filter-e-list store in v-idx attr f-idx))

  ISearch
  (-search
    [db pattern]
    (let [[e a v _] pattern]
      (when (nil? e) (vld/validate-indexed-attr (schema store) a))
      (overlay/with-tx-cache-search
        db pattern
        (wrap-cache
          store [:search e a v]
          (case-tree
            [e a (some? v)]
            [(fetch store (datom e a v)) ; e a v
             (slice store :eav (datom e a c/v0) (datom e a c/vmax)) ; e a _
             (slice-filter
               store :eav
               (fn [^Datom d] (when ((s/vpred v) (.-v d)) d))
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
               (fn [^Datom d] (when ((s/vpred v) (.-v d)) d))
               (datom e0 nil nil)
               (datom emax nil nil)) ; _ _ v
             (slice store :eav (datom e0 nil nil)
                    (datom emax nil nil))]))))) ; _ _ _

  (-search-tuples
    [_ pattern]
    (let [[e a v _] pattern]
      (when (nil? e) (vld/validate-indexed-attr (schema store) a))
      (wrap-cache
        store [:search-tuples e a v]
        (if (content-search? store a v)
          (content-search-tuples store e a v)
          (case-tree
            [e a (some? v)]
            [(when (if (cd/custom-type? (:db/valueType ((schema store) a)))
                     (seq (fetch store (d/datom e a v)))
                     (populated? store :eav (d/datom e a v) (d/datom e a v)))
               (rel/single-tuples (object-array [e a v]))) ; e a v
             (s/ea-tuples store e a) ; e a _
             (s/ev-tuples store e v)  ; e _ v
             (s/e-tuples store e) ; e _ _
             (s/av-tuples store a v) ; _ a v
             (s/a-tuples store a) ; _ a _
             (s/v-tuples store v) ; _ _ v
             (s/all-tuples store)]))))) ; _ _ _

  (-first
    [db pattern]
    (if (overlay/tx-cache-active? db)
      (first (-search db pattern))
      (let [[e a v _] pattern]
        (when (nil? e) (vld/validate-indexed-attr (schema store) a))
        (wrap-cache
          store [:first e a v]
          (case-tree
            [e a (some? v)]
            [(first (fetch store (datom e a v))) ; e a v
             (ea-first-datom store e a) ; e a _
             (head-filter store :eav
                          (fn [^Datom d]
                            (when ((s/vpred v) (.-v d)) d))
                          (datom e nil nil)
                          (datom e nil nil))  ; e _ v
             (e-first-datom store e) ; e _ _
             (av-first-datom store a v) ; _ a v
             (head store :ave (datom e0 a nil) (datom emax a nil)) ; _ a _
             (head-filter store :eav
                          (fn [^Datom d]
                            (when ((s/vpred v) (.-v d)) d))
                          (datom e0 nil nil)
                          (datom emax nil nil)) ; _ _ v
             (head store :eav (datom e0 nil nil)
                   (datom emax nil nil))]))))) ; _ _ _

  (-count
    [db pattern]
    (.-count db pattern nil))
  (-count
    [db pattern cap]
    (if (overlay/tx-cache-active? db)
      (if cap
        (bounded-count cap (-search db pattern))
        (count (-search db pattern)))
      (let [[e a v] pattern]
        (when (nil? e) (vld/validate-indexed-attr (schema store) a))
        (wrap-cache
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
                            (fn [^Datom d] ((s/vpred v) (.-v d)))
                            (datom e nil nil) (datom e nil nil))  ; e _ v
               (e-size store e) ; e _ _
               (av-size store a v) ; _ a v
               (a-size store a) ; _ a _
               (v-size store v) ; _ _ v, for ref only
               (datom-count store :eav)])))))) ; _ _ _

  IIndexAccess
  (-populated?
    [db index c1 c2 c3]
    (if (overlay/tx-cache-active? db)
      (boolean (seq (-datoms db index c1 c2 c3)))
      (wrap-cache
        store [:populated? index c1 c2 c3]
        (populated? store index
                    (components->pattern db index c1 c2 c3 e0 v0)
                    (components->pattern db index c1 c2 c3 emax vmax)))))

  (-datoms
    [db index]
    (-datoms db index nil nil nil))
  (-datoms
    [db index c1]
    (-datoms db index c1 nil nil))
  (-datoms
    [db index c1 c2]
    (-datoms db index c1 c2 nil))
  (-datoms
    [db index c1 c2 c3]
    (let [native (stored-datoms db store index c1 c2 c3)]
      (if (overlay/tx-cache-active? db)
        (overlay/with-tx-cache-range db index
          (components->pattern db index c1 c2 c3 e0 v0)
          (components->pattern db index c1 c2 c3 emax vmax) native)
        native)))
  (-datoms
    [db index c1 c2 c3 n]
    (if (overlay/tx-cache-active? db)
      (take n (-datoms db index c1 c2 c3))
      (wrap-cache
        store [:datoms index c1 c2 c3 n]
        (let [v   (case index :eav c3 :ave c2)
              low (components->pattern db index c1 c2 c3 e0 v0)]
          (if (and (some? v)
                   (full-index-value-match? db low))
            (take n (-datoms db index c1 c2 c3))
            (slice store index low
                   (components->pattern db index c1 c2 c3 emax vmax)
                   n))))))

  (-e-datoms
    [db e]
    (if (overlay/tx-cache-empty? db)
      (wrap-cache store [:e-datoms e] (e-datoms store e))
      (overlay/with-tx-cache-e-datoms db e (e-datoms store e))))

  (-av-datoms
    [db attr v]
    (vld/validate-indexed-attr (schema store) attr)
    (overlay/with-tx-cache-search db [nil attr v]
      (wrap-cache store [:av-datoms attr v] (av-datoms store attr v))))

  (-range-datoms
    [db index start-datom end-datom]
    (if (overlay/tx-cache-empty? db)
      (wrap-cache
        store [:range-datoms index start-datom end-datom]
        (slice store index start-datom end-datom))
      (overlay/with-tx-cache-range
        db index start-datom end-datom
        (slice store index start-datom end-datom))))

  (-seek-datoms
    [db index c1 c2 c3]
    (if (overlay/tx-cache-active? db)
      (overlay/with-tx-cache-range
        db index (components->pattern db index c1 c2 c3 e0 v0)
        (components->end-datom db index c1 c2 c3 emax vmax)
        (slice store index (components->pattern db index c1 c2 c3 e0 v0)
               (components->end-datom db index c1 c2 c3 emax vmax)))
      (wrap-cache
        store [:seek index c1 c2 c3]
        (slice store index
               (components->pattern db index c1 c2 c3 e0 v0)
               (components->end-datom db index c1 c2 c3 emax vmax)))))
  (-seek-datoms
    [db index c1 c2 c3 n]
    (if (overlay/tx-cache-active? db)
      (take n (-seek-datoms db index c1 c2 c3))
      (wrap-cache
        store [:seek index c1 c2 c3 n]
        (slice store index
               (components->pattern db index c1 c2 c3 e0 v0)
               (components->end-datom db index c1 c2 c3 emax vmax)
               n))))

  (-rseek-datoms
    [db index c1 c2 c3]
    (if (overlay/tx-cache-active? db)
      (reverse
        (overlay/with-tx-cache-range
          db index (components->end-datom db index c1 c2 c3 e0 v0)
          (components->pattern db index c1 c2 c3 emax vmax)
          (slice store index (components->end-datom db index c1 c2 c3 e0 v0)
                 (components->pattern db index c1 c2 c3 emax vmax))))
      (wrap-cache
        store [:rseek index c1 c2 c3]
        (rslice store index
                (components->pattern db index c1 c2 c3 emax vmax)
                (components->end-datom db index c1 c2 c3 e0 v0)))))
  (-rseek-datoms
    [db index c1 c2 c3 n]
    (if (overlay/tx-cache-active? db)
      (take n (-rseek-datoms db index c1 c2 c3))
      (wrap-cache
        store [:rseek index c1 c2 c3 n]
        (rslice store index
                (components->pattern db index c1 c2 c3 emax vmax)
                (components->end-datom db index c1 c2 c3 e0 v0)
                n))))

  (-cardinality
    [_ attr]
    (vld/validate-indexed-attr (schema store) attr)
    (wrap-cache store [:cardinality attr]
                (cardinality store attr)))

  (-index-range
    [db attr start end]
    (vld/validate-indexed-attr (schema store) attr)
    (if (overlay/tx-cache-active? db)
      (overlay/with-tx-cache-range db :ave
        (resolve-datom db nil attr start e0 v0)
        (resolve-datom db nil attr end emax vmax)
        (slice store :ave (resolve-datom db nil attr start e0 v0)
               (resolve-datom db nil attr end emax vmax)))
      (wrap-cache
        store [:index-range attr start end]
        (do (vld/validate-attr attr (list '-index-range 'db attr start end))
            (slice store :ave (resolve-datom db nil attr start e0 v0)
                   (resolve-datom db nil attr end emax vmax))))))

  (-index-range-size
    [_ attr start end]
    (vld/validate-indexed-attr (schema store) attr)
    (wrap-cache
      store [:index-range-size attr start end]
      (av-range-size store attr start end))))

(defn ^:no-doc -ea-populated?
  "Test whether an entity has an attribute without caching or retrieving its
   value. Intended for batched existence probes with mostly unique entities."
  [^DB db e a]
  (let [store (.-store db)]
    (populated? store :eav
                (d/datom e a c/v0)
                (d/datom e a c/vmax))))

(defn ^:no-doc native-tuples?
  "Native tuple scans need a local store with no simulated datoms to merge."
  [^DB db]
  (and (instance? Store (.-store db))
       (not (pending-tx-cache? db))))

(defn ^:no-doc local-ref-attr-adjacency?
  [^DB db]
  (instance? Store (.-store db)))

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
  (when (local-ref-attr-adjacency? db)
    (s/ref-attr-adjacency (.-store db) attr bound-side)))

;; (defmethod print-method DB [^DB db, ^java.io.Writer w]
;;   (binding [*out* w]
;;     (let [{:keys [store eavt max-eid max-tx]} db]
;;       (pr {:db-name       (s/db-name store)
;;            :last-modified (s/last-modified store)
;;            :datom-count   (count eavt)
;;            :max-eid       max-eid
;;            :max-tx        max-tx}))))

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

(defn count-datoms [db e a v]
  (with-read-view db #(-count db [e a v] nil)))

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

(defn- split-runtime-opts
  [opts]
  (if (map? opts)
    [(dissoc opts :runtime-opts) (:runtime-opts opts)]
    [opts nil]))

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
     (swap! dbs assoc (db-name store) db)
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
                              (.comparator ^TreeSortedSet (.-eavt old))
                              (tx-datom-comparator store :eav))
        ^Comparator ave-cmp (if same-store?
                              (.comparator ^TreeSortedSet (.-avet old))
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
         (TreeSortedSet. (.comparator ^TreeSortedSet (.-eavt committed)))
         (TreeSortedSet. (.comparator ^TreeSortedSet (.-avet committed)))
         (.-pull-patterns old)
         (.-pull-readers old))
    old))

(defn ^:no-doc adopt-current-db!
  "Register an already constructed current DB value without repeating the
  store-open lifecycle work performed by `new-db`."
  [^DB db]
  (swap! dbs assoc (db-name (.-store db)) db)
  db)

(defn empty-db
  ([] (empty-db nil nil))
  ([dir] (empty-db dir nil))
  ([dir schema] (empty-db dir schema nil))
  ([dir schema opts]
   {:pre [(or (nil? schema) (map? schema))]}
   (vld/validate-schema-update schema)
   (let [[_ runtime-opts] (split-runtime-opts opts)]
     (cond-> (new-db (store/open-store dir schema opts))
       (some? runtime-opts) (with-runtime-opts runtime-opts)))))

(def coerce-inst prepare/coerce-inst)

(def coerce-uuid prepare/coerce-uuid)

;; The sibling bulk-loading suite exercises this bounded loader directly.
#_{:clj-kondo/ignore [:unused-private-var]}
(def ^:private pour store/pour)

(defn ^:no-doc assert-store-writable!
  "Reject writes before taking writer locks or changing shared state."
  [store]
  (if (instance? Store store)
    (l/assert-writable! (.-lmdb ^Store store))
    (remote-read/assert-writable! store)))

(defn close-db [^DB db]
  (let [store ^IStore (.-store db)]
    (assert-store-writable! store)
    (remove-cache store)
    (swap! dbs dissoc (db-name store))
    (close store)
    nil))

(defn- local-store
  [^DB db op]
  (let [store (.-store db)]
    (if (instance? Store store)
      store
      (raise "Secondary index job APIs require a local Datalog store"
               {:op op
                :store (some-> store class str)}))))

(defn secondary-index-status
  [^DB db]
  (s/secondary-index-status (local-store db :secondary-index-status)))

(defn process-secondary-index-jobs!
  ([^DB db]
   (process-secondary-index-jobs! db nil))
  ([^DB db opts]
   (s/process-secondary-index-jobs!
    (local-store db :process-secondary-index-jobs!)
    opts)))

(defn wait-for-secondary-index
  ([^DB db]
   (wait-for-secondary-index db nil))
  ([^DB db opts]
   (s/wait-for-secondary-index
    (local-store db :wait-for-secondary-index)
    opts)))

(defn init-db
  ([datoms] (init-db datoms nil nil nil))
  ([datoms dir] (init-db datoms dir nil nil))
  ([datoms dir schema] (init-db datoms dir schema nil))
  ([datoms dir schema opts]
   {:pre [(or (nil? schema) (map? schema))]}
   (vld/validate-schema-update schema)
   (let [[_ runtime-opts] (split-runtime-opts opts)
         store            (store/open-store dir schema opts)]
     (try
       (let [loaded-store (store/load-initial-datoms! store datoms)]
         (cond-> (new-db loaded-store)
           (some? runtime-opts) (with-runtime-opts runtime-opts)))
       (catch Throwable failure
         ;; Only the returned DB can own this opened store. Release it after
         ;; transaction retries have ended, including lazy input failures.
         (try
           (i/close store)
           (catch Throwable close-error
             (when-not (identical? failure close-error)
               (.addSuppressed failure close-error))))
         (throw failure))))))

(defn fill-db
  [db datoms]
  (let [store (.-store ^DB db)]
    (assert-store-writable! store)
    (try
      (let [loaded-store (store/quick-fill store datoms)
            target       (last-modified loaded-store)]
        (when (instance? Store loaded-store)
          (s/mark-state-current! ^Store loaded-store target))
        (refresh-cache loaded-store target)
        (carry-runtime-opts (new-db loaded-store nil db) db))
      (catch Throwable failure
        (when (remote-store? store)
          ;; Earlier remote batches can commit before a later batch fails.
          ;; Clear without RPCs so cleanup preserves the original failure,
          ;; and prevent pre-import readers from repopulating this cache.
          (cache/invalidate-remote-cache! store))
        (throw failure)))))

;; ----------------------------------------------------------------------------

(declare entid-strict entid-some ref?)

(defn- resolve-datom
  [db e a v default-e default-v]
  (when a
    (vld/validate-attr a (list 'resolve-datom 'db e a v default-e default-v)))
  (let [v? (some? v)]
    (datom
      (or (entid-some db e) default-e)  ;; e
      a                                 ;; a
      (if (and v?
               (ref? db a))          ;; v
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

(defn tuple-attr? ^Boolean [db attr] (txcommon/tuple-attr? db attr))

(defn tuple-type? ^Boolean [db attr] (txcommon/tuple-type? db attr))

(defn tuple-types? ^Boolean [db attr] (txcommon/tuple-types? db attr))

(defn tuple-source? ^Boolean [db attr] (txcommon/tuple-source? db attr))

(defn entid [db eid]
  (if (integer? eid)
    (txcommon/entid db eid)
    (with-read-view db #(txcommon/entid db eid))))

(defn entid-strict [db eid] (txcommon/entid-strict db eid))

(defn entid-some [db eid] (txcommon/entid-some db eid))

(defn reverse-ref? ^Boolean [attr] (txcommon/reverse-ref? attr))

(defn reverse-ref [attr] (txcommon/reverse-ref attr))

;;;;;;;;;; Transacting

(declare commit-prepared-tx-data!)

(defn- tempid? ^Boolean [x] (txprep/tempid? x))

(def ^:private tx-ensures-key ::txexec/ensures)

(defn- report-ensures
  [report]
  (when report
    (seq (get report tx-ensures-key))))

(defn- ensure-udf-reference?
  [pred]
  (or (udf/descriptor? pred) (keyword? pred)))

(defn- ensure-udf-context
  [db]
  {:db        db
   :kind      :predicate
   :embedded? true
   :store     (:store db)})

(defn- resolve-ensure-udf
  [db pred]
  (let [registry   (udf-registry db)
        descriptor (or (txprep/installed-udf-descriptor db :predicate pred)
                       (udf/descriptor-or-registered registry :predicate pred))]
    (udf/materialize registry (ensure-udf-context db) descriptor)))

(defn- resolve-ensure-pred
  [db pred entity]
  (vld/validate-ensure-predicate pred entity)
  (if (ensure-udf-reference? pred)
    (resolve-ensure-udf db pred)
    (let [callable (if (symbol? pred)
                     (requiring-resolve pred)
                     pred)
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
  (doseq [[pred args entity] (report-ensures report)]
    (let [tempids       (:tempids report)
          resolved-args (mapv #(resolve-ensure-arg tempids % entity) args)
          callable      (resolve-ensure-pred db pred entity)
          result        (apply callable db resolved-args)]
      (vld/validate-ensure-result result pred resolved-args entity))))

(defn installed-udf-descriptor
  ([db target]
   (installed-udf-descriptor db nil target))
  ([db allowed target]
   (txprep/installed-udf-descriptor db allowed target)))

(defn- mark-simulated-tx-cache!
  [report]
  ;; Reuse the resolver's last-transition rules, including supplied stamps.
  ;; Keep simulated writes in the report's own indexes.
  (binding [txcommon/*batch-prepare* nil]
    (txcommon/stage-batch-datoms! (:db-after report) (:tx-data report) nil))
  report)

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
     (if (and ensures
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
       (if (instance? Store store)
         (let [tx-meta   (:tx-meta report)
               staged-ms (when (and txcommon/*batch-prepare*
                                    (not ensures)
                                    (not (:client-op/id tx-meta)))
                           (s/stage-group-datoms! store tx-data independent?))
               modified-ms
               (long
                 (or staged-ms
                     ;; Staging already reserves grouped metadata. Only check
                     ;; for an empty report before the full storage planner.
                     (when (and (empty? tx-data)
                                (not ensures)
                                (not s/*enforce-blind-unique-inserts?*)
                                (not (:client-op/id tx-meta)))
                       (s/commit-empty-tx! store))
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

(defn- remote-tx-result
  [res]
  (if (map? res)
    (let [{:keys [tx-data tempids new-attributes]} res]
      [tx-data (dissoc tempids :max-eid) (tempids :max-eid) new-attributes])
    (let [[tx-data tempids] (split-with datom? res)
          tempids           (into {} tempids)]
      [tx-data (dissoc tempids :max-eid) (:max-eid tempids) nil])))

(defn- resolved-remote-db-info
  [store db db-info max-eid simulated?]
  {:max-eid       (or max-eid
                      (:max-eid db-info)
                      (:max-eid db)
                      (when-not simulated? (init-max-eid store)))
   :max-tx        (or (:max-tx db-info)
                      (when-not simulated? (max-tx store))
                      (:max-tx db))
   :last-modified (or (:last-modified db-info)
                      (when-not simulated? (last-modified store))
                      0)})

(defn- expand-transactable-entity
  [entity]
  (txprep/expand-transactable-entity entity))

(defn- remote-tx-input
  "Retain recognized materialized input for server compilation. Such forms
  cannot be Entity objects requiring client-side expansion. Other inputs keep
  the existing sequence demand and expansion; compilation remains server-owned."
  [forms]
  (if (txcompile/literal-request-shape forms)
    forms
    (sequence (mapcat expand-transactable-entity) forms)))

(defn ^:no-doc blind-local-tx-unique-values-absent?
  "Check a prepared batch's unique values against the current store snapshot.
   The caller invokes this after opening its LMDB write transaction, so all
   probes share that transaction and no concurrent insert can race the check."
  [db prepared]
  (txexec/blind-unique-values-absent?
    db (:unique-avs prepared) (::txcompile/unique-av-proof prepared)))

(defn- blind-keys-distinct?
  [prepared]
  (txcompile/blind-unique-avs-distinct?
    (:unique-avs prepared) (::txcompile/unique-av-proof prepared)))

(defn ^:no-doc blind-local-tx-valid?
  [^DB db prepared]
  (let [store (.-store db)]
    (and (identical? :blind (:strategy prepared))
         (txplan/current? (:ctx prepared) (schema store) (opts store))
         (blind-keys-distinct? prepared))))

(defn- stamp-blind-inserts
  ([db prepared tx-meta] (stamp-blind-inserts db prepared tx-meta false))
  ([db prepared tx-meta fused?]
   (let [entries (:entries prepared)
         initial (->TxReport db db [] {} tx-meta)
         report  (if (instance? BlindRows entries)
                   (txexec/execute-flat-inserts
                     initial entries (when fused? (:schema (:ctx prepared))))
                   (txexec/execute-blind-inserts
                     initial entries (:auto-entity-time? prepared)))]
     (observe-tx-compiler! :execute-blind prepared)
     report)))

(defn- stamp-blind-upserts
  [^DB db prepared tx-meta first-owner]
  (let [entries      (:entries prepared)
        bound?       (::bound-operands? prepared)
        identity-avs (when (:independent-identity-upserts? prepared)
                       (:unique-avs prepared))]
    (when (and (not (:auto-entity-time? prepared))
               (not (:has-many? prepared))
               (:has-unique? prepared)
               (= (count entries) (.size ^List (:unique-avs prepared)))
               (or bound? identity-avs))
      (when-let [report (txexec/execute-blind-upserts
                          (->TxReport db db [] {} tx-meta)
                          entries
                          identity-avs (:schema (:ctx prepared))
                          (:identity-upsert-reads prepared)
                          (::txcompile/unique-av-proof prepared)
                          first-owner)]
        (observe-tx-compiler! :execute-blind-upsert prepared)
        report))))

(defn ^:no-doc stamp-blind-local-upsert-tx
  "Reuse a collided blind batch's normalized scalar values. Independent maps
   with one identity each can resolve insert versus upsert under the same
   writer. Repeated owners and ambiguous identities retain general resolution."
  [db prepared tx-meta]
  (when (blind-local-tx-valid? db prepared)
    (stamp-blind-upserts db prepared tx-meta nil)))

(defn- stamp-blind-batch
  [db plan tx-meta identity-upsert?]
  (if-let [first-owner (txexec/first-blind-owner db (:unique-avs plan))]
    (when identity-upsert?
      (when-let [report (stamp-blind-upserts db plan tx-meta first-owner)]
        [report true]))
    [(stamp-blind-inserts db plan tx-meta) false]))

(defn- stamp-blind-identity
  [db prepared tx-meta recheck-after-probe?]
  (when-let [[identity-attr identity-value] (:identity-upsert-av prepared)]
    (if-some [eid (txcommon/av-first-e db identity-attr identity-value)]
      (let [report (txexec/execute-blind-identity-upsert
                     (->TxReport db db [] {} tx-meta)
                     (.get ^FastList (:entries prepared) 0)
                     identity-attr eid (:identity-upsert-read prepared))]
        (observe-tx-compiler! :execute-blind-upsert prepared)
        [report true])
      [(when (or (not recheck-after-probe?) (blind-local-tx-valid? db prepared))
         (stamp-blind-inserts db prepared tx-meta))
       false])))

(defn ^:no-doc stamp-blind-local-identity-tx
  "Probe a simple identity plan through a supplied store. A standalone store
  adapter can change the epoch during owner lookup, so recheck before insert."
  [db prepared tx-meta]
  (when (blind-local-tx-valid? db prepared)
    (stamp-blind-identity db prepared tx-meta true)))

(defn ^:no-doc stamp-direct-blind-upsert
  "Validate once under the native writer before resolving identity owners."
  [db prepared tx-meta]
  (when (blind-local-tx-valid? db prepared)
    (or (stamp-blind-identity db prepared tx-meta false)
        (when-let [report (stamp-blind-upserts db prepared tx-meta nil)]
          [report true]))))

(defn ^:no-doc scalar-update-tx-valid?
  [^DB db ^TxPlan prepared]
  (let [store (.-store db)]
    (and (::bound-operands? prepared)
         (identical? :scalar (:strategy prepared))
         (txplan/current? (:ctx prepared) (schema store) (opts store)))))

(defn- bind-scalar-entities
  "Attach writer-bound operands/layouts to the adapter-owned representation."
  [db {:keys [entries] :as prepared} store-schema]
  (when-let [entries (txbind/resolve-scalar-update-entries db entries)]
    (assoc prepared
           :entries entries
           :entity-reads
           (when (and (> (count entries) 1)
                      (not (:single-attribute? prepared)))
             (txcompile/scalar-update-entity-reads store-schema entries)))))

(def ^:dynamic *specialize-scalar-stamping?*
  "Internal comparison switch for resolved scalar stamping."
  true)

(defn- binding-context
  "Capture metadata after the caller's shape/ID preflight."
  [db]
  (let [store         (:store db)
        store-schema  (schema store)
        store-opts    (opts store)
        store-rschema (rschema store)]
    (prepare/->PrepareCtx store-schema store-rschema store-opts)))

(defn- bind-admitted-operands
  "Bind admitted operands at their established caller checkpoint. Scalar/blind
  correction retains explicit runtime provenance; patch operands use the pure
  patch rule. Results carry ::bound-operands? to select the binding adapter.
  Ownership and old-value reads remain current-writer work."
  [db forms {:keys [strategy defer-entity-resolution?
                    allow-small-unique? check-unique-avs? entity-kinds
                    scalar-decision]
             :or   {check-unique-avs? true}}]
  (case strategy
    :scalar
    (let [prepare-plan
          (fn []
            (let [ctx        (or (:ctx scalar-decision) (binding-context db))
                  candidates (:binding scalar-decision)]
              (when-let [entries
                         (if (instance? FastList candidates)
                           (txbind/bind-resolved-scalar-candidates
                             db ctx candidates)
                           (txbind/prepare-scalar-operands
                             db ctx forms defer-entity-resolution?))]
                (let [deferred? (and defer-entity-resolution?
                                     (some #(not (integer? (first %)))
                                           entries))]
                  (cond->
                      (assoc (txplan/->TxPlan
                               ctx :scalar entries
                               (when-not deferred?
                                 (txcompile/scalar-update-entity-reads
                                   (:schema ctx) entries)))
                             ::bound-operands? true)
                    deferred? (assoc :deferred-entity-resolution? true))))))]
      (if defer-entity-resolution?
        (prepare-plan)
        (txcommon/with-lookup-ref-cache db (prepare-plan))))

    :blind
    (when (txbind/blind-entity-kinds forms entity-kinds)
      (let [ctx (binding-context db)]
        (when-let [template (txcompile/compile-blind-template
                              ctx forms
                              {:caller-bound?       true
                               :allow-small-unique? allow-small-unique?})]
          (when-let [prepared (txbind/bind-blind-operands
                                template check-unique-avs?)]
            (assoc prepared ::bound-operands? true)))))
    :patch
    (when-let [prepared (txbind/prepare-patch-operands
                          (binding-context db) forms)]
      (assoc prepared ::bound-operands? true))
    nil))

(defn- resume-scalar-admission
  "Apply deferred correction at the caller's binding checkpoint. A changed
  epoch leaves the captured fallback for the authoritative writer to recompile."
  [db forms decision checkpoint]
  (if (:binding decision)
    (let [ctx   (:ctx decision)
          store (:store db)]
      (or (when (and ;; Inside an owned writer the ordered rule precedes runtime
                     ;; binding. Standalone caller binding has the opposite
                     ;; priority.
                  (not (and (identical? checkpoint :owned)
                            (identical? :ordered
                                        (:strategy (:fallback decision)))))
                  (txplan/current? ctx (schema store) (opts store)))
            (bind-admitted-operands db forms {:strategy :scalar
                                             :scalar-decision decision
                                             :defer-entity-resolution?
                                             (identical? checkpoint
                                                         :collected)}))
          (dissoc decision :binding)))
    decision))

(defn ^:no-doc stamp-direct-blind-insert
  "Validate once on the active writer before probing for unique owners.
  Fused inserts enforce ownership during the native write."
  [db prepared tx-meta fused?]
  (when (and (blind-local-tx-valid? db prepared)
             (or fused?
                 (nil? (txexec/first-blind-owner db (:unique-avs prepared)))))
    (stamp-blind-inserts db prepared tx-meta fused?)))

(defn ^:no-doc stamp-prepared-request
  "Execute shared scalar/blind/patch operands against the current writer
  snapshot.
  Bound scalar operands retain epoch and entity-binding checks. Request adapters
  use the authoritative compiler hook with their original forms."
  [db prepared tx-meta]
  (case (:strategy prepared)
    :scalar
    (when-let [prepared (when (scalar-update-tx-valid? db prepared)
                          (if (:deferred-entity-resolution? prepared)
                            (bind-scalar-entities
                              db prepared (:schema (:ctx prepared)))
                            prepared))]
      (txexec/execute-scalar-report
        (->TxReport db db [] {} tx-meta)
        (:entries prepared) (:entity-reads prepared)
        (inc (long (:max-tx db))) *specialize-scalar-stamping?*))

    :blind
    (when (blind-local-tx-valid? db prepared)
      (stamp-blind-inserts db prepared tx-meta))
    :patch
    (when (txplan/current? (:ctx prepared) (schema (:store db))
                           (opts (:store db)))
      (txexec/execute-patch-region (->TxReport db db [] {} tx-meta) prepared))
    nil))

(defn- published-literal-ids?
  "A caller-side decision can rely on a literal ID only up to the published
  allocation floor. An alias or a writer-bound plan still needs resolution."
  [db forms entity-id]
  (let [max-eid (long (:max-eid db))]
    (every? (fn [form]
              (let [e (entity-id form)]
                (or (not (instance? Long e)) (<= (.longValue ^Long e) max-eid))))
            forms)))

(defn- compile-at-checkpoint
  [ctx forms checkpoint shape options]
  (txcompile/compile-tx
    ctx forms
    (case checkpoint
      :isolated {:literal-shape shape}
      :standalone
      {:request-shape       shape
       :allow-small-unique? true
       :ordered?            false
       :scalar-admission?   (:retain-declines? options)
       :capture-decline?    (:retain-declines? options)}
      :capture
      {:request-shape       shape
       :allow-small-unique? (get options :allow-small-unique? true)
       :check-unique-avs?   (get options :check-unique-avs? true)
       :ordered?            (get options :ordered? true)
       :scalar-admission?   (:scalar-admission? options)
       :capture-decline?    (:capture-decline? options)}
      :owned
      {:request-shape       shape
       :allow-small-unique? true
       :scalar-admission?   (some? shape)
       :dynamic?            true}
      :resolve
      {:request-shape shape :allow-small-unique? true :dynamic? true})))

(defn- admit-isolated-scalars
  [db forms]
  (when (and (identical? clojure.lang.PersistentVector (class forms))
             (pos? (count forms))
             (nil? (l/explicit-transaction-timeout))
             (standalone-local-kv db)
             ;; Reject before collection if validation may require correction.
             (not (:validate-data? (opts (:store db)))))
    (when-let [shape (txcompile/literal-scalar-shape forms)]
      (let [ctx (prepare/make-prepare-ctx db)]
        ;; Recheck against the options snapshot used by the compiler.
        (when-let [outcome (when-not (:validate-data? (:opts ctx))
                             (compile-at-checkpoint ctx forms :isolated shape
                                                    nil))]
          (when (or (instance? TxPlan outcome)
                    (published-literal-ids?
                      db forms #(long (if (map? %) (:db/id %) (nth % 1)))))
            (let [outcome (if (instance? TxPlan outcome)
                            outcome
                            (assoc outcome :origin :standalone-local :isolated?
                                   true))]
              (observe-tx-compiler! :prepared outcome)
              outcome)))))))

(defn- capture-admission
  [db original checkpoint {:keys [request-shape retain-declines?]
                            :or {retain-declines? true} :as options}]
  (let [standalone? (identical? :standalone checkpoint)]
    (when (if standalone? (standalone-local-kv db)
            (instance? Store (:store db)))
      (let [forms (txcompile/snapshot-request original)
            shape (or request-shape (txcompile/literal-request-shape forms))]
        (when (and shape
                   (not (txcompile/dynamic-request-shape? shape))
                   (or (not standalone?)
                       (and (not (identical? :ordered shape))
                            (or (nil? (l/explicit-transaction-timeout))
                                (#{:scalar :scalar-operations :scalar-aliases
                                   :explicit-additions} shape)))))
          (let [options (if standalone?
                          ;; A snapshot of mutable input cannot carry its
                          ;; decline to a writer that takes its own snapshot.
                          {:retain-declines? (and request-shape
                                                  retain-declines?
                                                  (identical? original forms))}
                          options)
                outcome (compile-at-checkpoint
                          (prepare/make-prepare-ctx db) forms checkpoint shape
                          options)]
            (if (or (identical? :scalar-decline (:outcome outcome))
                    (txcompile/family-decline? outcome))
              outcome
              (when (and (instance? TxPlan outcome)
                         (or (not (:explicit-tx? outcome))
                             (published-literal-ids? db (:entries outcome)
                                                     first)))
                (observe-tx-compiler! :prepared outcome)
                outcome))))))))

(defn- admit-writer-forms
  [db forms request-shape bind-patch?]
  (let [plan (compile-at-checkpoint (prepare/make-prepare-ctx db) forms
                                    :owned request-shape nil)]
    (or (when (and bind-patch?
                   (identical? :dynamic (:strategy plan)))
          (bind-admitted-operands db forms {:strategy :patch}))
        (do
          (observe-tx-compiler! :prepared plan
                                (not (identical? :scalar-decline
                                                 (:outcome plan))))
          plan))))

(defn- resume-blind-admission
  "Resume blind binding at its existing correction checkpoint. Literal and
  mixed selection have already run for this request under the captured epoch."
  [db forms decision allow-small-unique? check-unique-avs?]
  (let [ctx   (:ctx decision)
        store (:store db)]
    (if (and (identical? (:input decision) forms)
             (txplan/current? ctx (schema store) (opts store)))
      (if-let [^BlindTemplate template (:blind-template decision)]
        (or (when (or allow-small-unique? (> (count forms) 1)
                      (not (.-identity? template)))
              (when-let [plan (txbind/bind-blind-operands
                                template check-unique-avs?)]
                (assoc plan ::bound-operands? true)))
            (dissoc decision :blind-template))
        (let [fallback (txcompile/continue-declined-family decision forms)]
          ;; A structural attribute rejection applies to both blind adapters.
          ;; Deferred runtime references may still succeed at caller binding.
          (if (identical? :ordered (:strategy fallback))
            (do (observe-tx-compiler! :prepared fallback)
                fallback)
            (or (when-not (:blind-attribute-declined? decision)
                  (bind-admitted-operands db forms {:strategy :blind
                                                     ;; The carried shape admits
                                                     ;; implicit IDs and
                                                     ;; tempids.
                                                     :entity-kinds 1
                                                     :allow-small-unique?
                                                      allow-small-unique?
                                                     :check-unique-avs?
                                                      check-unique-avs?}))
                (assoc decision :fallback fallback)))))
      decision)))

(defn- admit-classified-blind
  "Prepare an admitted blind request without a failed literal probe followed by
  another operand walk. Canonical input still produces a literal plan; runtime
  values bind the collected template. Other families retain normal selection."
  [db forms {:keys [allow-small-unique? check-unique-avs? ordered?
                    request-shape]
             :or   {allow-small-unique? true check-unique-avs? true
                    ordered?            true}}]
  (let [shape      (or request-shape (txcompile/stable-request-shape forms))
        options    {:allow-small-unique? allow-small-unique?
                    :request-shape       shape
                    :check-unique-avs?   check-unique-avs? :ordered? ordered?}
        attempted? (and (instance? Store (:store db))
                        (identical? :blind shape))
        candidate  (when attempted?
                     (txcompile/compile-blind-preparation
                       (prepare/make-prepare-ctx db)
                       forms (assoc options :request-shape :blind)))]
    (cond
      (instance? TxPlan candidate)
      (do (observe-tx-compiler! :prepared candidate)
          candidate)
      (instance? BlindTemplate candidate)
      (when-let [prepared (txbind/bind-blind-operands
                            candidate check-unique-avs?)]
        (assoc prepared ::bound-operands? true))
      candidate
      (throw (IllegalStateException. "Unexpected blind preparation result"))
      :else
      ;; Family selection already ran under this context for admitted blind
      ;; shapes. Proceed directly to caller binding in that case.
      (or (when-not attempted? (capture-admission db forms :capture options))
          (bind-admitted-operands db forms (assoc options :strategy :blind))))))

(defn- admit-local
  [db forms checkpoint {:keys [outcome kind request-shape patch-idoc?
                               allow-small-unique? fuse-unique?]}]
  (let [owned?              (identical? :owned checkpoint)
        check-unique-avs?   (and owned?
                                 (not fuse-unique?))
        allow-small-unique? (or owned? allow-small-unique?)
        outcome             (if owned? outcome
                                (resume-scalar-admission db forms outcome
                                                         :direct))
        prepared
        (cond
          (and (txcompile/family-decline? outcome)
               (identical? :blind (:request-shape outcome)))
          (resume-blind-admission db forms outcome allow-small-unique?
                                  check-unique-avs?)

          outcome outcome

          (identical? :blind kind)
          (admit-classified-blind
            db forms {:request-shape :blind
                      :allow-small-unique? allow-small-unique?
                      :check-unique-avs? check-unique-avs?})

          owned?
          (admit-writer-forms db forms request-shape
                             (and patch-idoc?
                                  (identical? :patch kind)))

          (#{:scalar :scalar-operations :scalar-aliases} kind)
          (bind-admitted-operands db forms {:strategy :scalar})

          (and patch-idoc?
               (identical? :patch kind))
          (bind-admitted-operands db forms {:strategy :patch}))]
    (if owned? (resume-scalar-admission db forms prepared :owned) prepared)))

(defn ^:no-doc admit
  "Select or resume the compiler outcome at the caller's checkpoint. The
  checkpoint determines when operands can be bound and which declines may
  travel to the writer. A captured request shape can be supplied as input."
  ([db forms checkpoint] (admit db forms checkpoint nil))
  ([db forms checkpoint options]
   (case checkpoint
     :isolated (admit-isolated-scalars db forms)
     (:standalone :capture) (capture-admission db forms checkpoint options)
     (:direct :owned) (admit-local db forms checkpoint options)
     :collected (resume-scalar-admission db forms (:outcome options) :collected)
     :server-binding
     (or (bind-admitted-operands db forms {:strategy :scalar
                                           :defer-entity-resolution? true})
         (bind-admitted-operands db forms
                                 {:strategy :blind :allow-small-unique? true}))
     :resolve
     (compile-at-checkpoint (:ctx options) forms :resolve
                            (:request-shape options) nil)
     :bound (bind-admitted-operands db forms options)
     :classified-blind (admit-classified-blind db forms options))))

;; The focused compiler suites also probe individual admission stages.
(defn ^:no-doc prepare-local-request
  [db forms origin]
  (when (identical? :standalone-local origin)
    (admit db forms :isolated)))

(defn ^:no-doc prepare-compiled-request
  ([db forms] (admit db forms :capture))
  ([db forms options] (admit db forms :capture options)))

(defn ^:no-doc prepare-local-compiled-request
  ([db forms] (prepare-local-compiled-request db forms nil))
  ([db forms request-shape] (prepare-local-compiled-request
                              db forms request-shape nil))
  ([db forms request-shape retain-declines?]
   (admit db forms :standalone {:request-shape request-shape
                               :retain-declines? retain-declines?})))

(defn ^:no-doc prepare-admitted-request
  [db forms options]
  (admit db forms :bound options))

(defn ^:no-doc prepare-classified-blind-request
  [db forms options]
  (admit db forms :classified-blind options))

(defn ^:no-doc finish-scalar-admission
  [db forms decision checkpoint]
  (resume-scalar-admission db forms decision checkpoint))

(defn- single-identity-entity?
  [db forms]
  (let [entities (seq forms)
        entity   (first entities)]
    (and entities
         (nil? (next entities))
         (map? entity)
         (some #(-is-attr? db % :db.unique/identity) (keys entity)))))

(defn ^:no-doc prepare-standalone-request
  "Finish caller admission and select the standalone executor and its writer
  fallback. A declined fast path retains its original binding checkpoint."
  [db forms outcome kind request-shape wal? identity-upsert? patch-idoc?]
  (let [declined?        (txcompile/family-decline? outcome)
        request-shape    (if declined? (:request-shape outcome) request-shape)
        kind             (if declined? request-shape (or kind request-shape))
        bind-blind?      (and (identical? :blind kind)
                              (or declined? (nil? outcome)))
        single-identity? (and bind-blind?
                              (not wal?)
                              identity-upsert?
                              (single-identity-entity? db forms))
        prepared         (admit db forms :direct
                               {:outcome outcome :kind kind
                                :allow-small-unique? (or wal? single-identity?)
                                :patch-idoc? (and wal?
                                                  patch-idoc?)})
        outcome          (if (and outcome
                                  (not declined?)) prepared outcome)
        route
        (txcompile/request-route prepared (and identity-upsert?
                                               (or outcome wal?
                                                   single-identity?)))
        native?
        (cond
          declined?
          (or (not bind-blind?)
              (and (identical? :ordered route)
                   (not single-identity?)))

          outcome (not (identical? :scalar-decline (:outcome outcome)))

          :else (or (#{:mixed :explicit-additions} kind)
                    (#{:mixed :ordered} route)))
        fallback-plan
        (cond
          native? prepared
          (and declined?
               (or (identical? :ordered route)
                   (txcompile/family-decline? prepared))) prepared
          :else outcome)]
    {:route (case route
              (:blind-insert :identity-upsert :scalar-update) route
              :patch-idoc (when-not outcome route)
              nil)
     :plan prepared
     :request-shape request-shape
     :fallback (if native? :native :general)
     :fallback-plan fallback-plan}))

(def ^:private fresh-request-keys
  #{:db-before :db-after :tx-data :tempids :tx-meta ::txexec/max-eid-before})

(defn- fresh-request-report?
  [report]
  (and (txcommon/fresh-report? report)
       (every? fresh-request-keys (keys report))))

(defn ^:no-doc compiled-request-route [report] (::compiled-route report))

(defn ^:no-doc clear-compiled-request-route
  [report]
  (dissoc report ::compiled-route ::independent-scalar?))

(defn ^:no-doc request-storage-independent?
  "Validate resolved scalar-transition evidence against its exact logical trace
  and current storage schema. An input plan alone supplies neither proof."
  [report]
  (let [proof (::independent-scalar? report)]
    (and (vector? proof)
         (= 2 (count proof))
         (identical? (nth proof 1) (:tx-data report))
         (identical? (nth proof 0) (schema (:store (:db-after report)))))))

(defn ^:no-doc seed-request-storage-attributes!
  "Apply the compiler's metadata-reuse decision to the existing group table.
  Seeding copies encoding fields under the current schema epoch; no request
  cache, dynamic binding or lookup provider is introduced."
  [db plan]
  (when (and txcommon/*batch-prepare*
             (instance? TxPlan plan)
             (identical? :mixed (:strategy plan))
             (.-storage? ^MixedOperands (:entries plan)))
    (s/seed-group-storage-attributes!
      (:store db) (:schema (:ctx plan))
      (.-infos ^MixedOperands (:entries plan)))))

(defn- compiled-report
  "Finalize an executor report. Executors that start their own report also
  need the original caller context restored."
  ([report route independent? ctx]
   (when report
     (cond-> (-> report
                 (dissoc ::txexec/max-eid-before ::independent-scalar?)
                 (assoc ::compiled-route route))
       independent? (assoc ::independent-scalar?
                           [(:schema ctx) (:tx-data report)]))))
  ([initial report route independent? ctx]
   (when report
     (compiled-report (assoc (merge initial report)
                             :db-before (:db-before initial)
                             :tx-meta (:tx-meta initial))
                      route independent? ctx))))

(defn- request-execution-report
  "Give ordered work its own resolver overlays. Collected preparation owns its
  pending indexes and restore boundary; other DB values retain their old view."
  [report]
  (if (txcommon/resolver-index-active? (:db-after report))
    report
    ;; Invariant: :eavt/:avet are transaction/simulation overlays, never the
    ;; stored indexes in Store. new-db/transfer create empty sets; staging and
    ;; mark-simulated-tx-cache! populate them only from transaction datoms.
    ;; Copy size follows retained transaction data, which can itself be large.
    ;; Copies protect prior DB/report views from in-place clears and retries.
    (update report :db-after txcommon/copy-resolver-indexes)))

(defn- execute-current-request-plan
  "Dispatch after selection has established the plan's schema and options."
  [initial plan {:keys [owned-max-eid identity-upsert? tx-time request-route]
                 :or   {identity-upsert? true}}]
  (when (::bound-operands? plan)
    (assert (true? (::bound-operands? plan))
            "Expected caller-bound transaction operands")
    (when-not (case (:strategy plan) (:scalar :blind :patch) true false)
      (throw (IllegalArgumentException.
               (str "Unsupported caller-bound transaction strategy: "
                    (:strategy plan))))))
  (if (identical? :dynamic (:strategy plan))
    (let [report (txdynamic/execute-dynamic-region
                   (request-execution-report initial) plan tx-time)]
      (observe-tx-compiler! :execute-dynamic plan)
      (assoc report ::compiled-route :compiled-dynamic))
    (let [db       (:db-after initial)
          before   (max (long (:max-eid db))
                        (long (or owned-max-eid
                                  (::txexec/max-eid-before initial)
                                  (i/init-max-eid (:store db)))))
          db       (assoc db :max-eid before)
          initial  (assoc initial :db-after db)
          tx-id    (inc (long (:max-tx db)))
          strategy (:strategy plan)
          route    (or request-route (txcompile/request-route
                                       plan identity-upsert?))]
      (case route
        :scalar-update
        (when-let [report
                   (if (identical? :scalar-map strategy)
                     (txexec/execute-scalar-map-report
                       initial (:entries plan) tx-id)
                     (let [offset (if (identical? :scalar-operations strategy)
                                    1 0)
                           bound  (if (or (identical? :scalar-aliases strategy)
                                          (:deferred-entity-resolution? plan))
                                    (bind-scalar-entities
                                      db plan (:schema (:ctx plan)))
                                    (when (txexec/scalar-plan-within-bound?
                                            plan before)
                                      plan))]
                       (when bound
                         (txexec/execute-scalar-report
                           initial (:entries bound) (:entity-reads bound) tx-id
                           (and *specialize-scalar-stamping?*
                                (not (:explicit-tx? plan))) offset))))]
          (observe-tx-compiler! :execute-scalar plan)
          (compiled-report
            report :compiled-scalar
            (and txcommon/*batch-prepare*
                 (> (count (:tx-data report)) 2)) (:ctx plan)))

        :scalar-map-sequence
        (when-let [report (txexec/execute-scalar-map-report
                            initial (:entries plan) tx-id)]
          (observe-tx-compiler! :execute-scalar-sequence plan)
          (compiled-report report :compiled-ordered false (:ctx plan)))

        :scalar-sequence
        (let [operands (:entries plan)]
          (when (txexec/scalar-plan-within-bound? plan before)
            (let [report (txexec/execute-scalar-sequence initial operands
                                                         tx-id)]
              (observe-tx-compiler! :execute-scalar-sequence plan)
              (compiled-report
                report :compiled-ordered false (:ctx plan)))))

        :scalar-program
        (when-let [bound (if (:resolve-ids? plan)
                           (txbind/resolve-scalar-program db plan)
                           plan)]
          (let [operands (:entries bound)]
            (when (txexec/scalar-plan-within-bound? bound before)
              (let [report (txexec/execute-scalar-program
                             initial operands tx-id)]
                (observe-tx-compiler! :execute-scalar-program bound)
                (compiled-report
                  report :compiled-ordered false (:ctx plan))))))

        (:blind-insert :identity-upsert)
        (when-let [[report upsert?]
                   (when (blind-keys-distinct? plan)
                     (if (identical? :identity-upsert route)
                       (stamp-blind-identity db plan (:tx-meta initial) false)
                       (stamp-blind-batch db plan (:tx-meta initial)
                                          identity-upsert?)))]
          (compiled-report
            initial report (if upsert? :identity-upsert :blind-insert)
            (or upsert? (false? (:has-many? plan))) (:ctx plan)))

        :ordered
        (let [report (txdynamic/execute-ordered-region
                       (request-execution-report initial) plan tx-time)]
          (observe-tx-compiler! :execute-ordered plan)
          (compiled-report initial report :compiled-ordered false (:ctx plan)))

        :ordered-program
        (let [report (txdynamic/execute-bound-program
                       (request-execution-report initial) plan tx-time)]
          (observe-tx-compiler! :execute-ordered-program plan)
          (compiled-report initial report :compiled-ordered false (:ctx plan)))

        :patch-idoc
        (when-let [report (txexec/execute-patch-region initial plan)]
          (observe-tx-compiler! :execute-patch plan)
          (compiled-report report :patch-idoc false (:ctx plan)))

        :mixed
        (do
          (seed-request-storage-attributes! db plan)
          (when-let [report (txadd/execute-current-additions
                              initial plan before)]
            (observe-tx-compiler! :execute-mixed plan)
            (compiled-report report :mixed-add true (:ctx plan))))
        nil))))

(defn- execute-request-plan
  "Validate a plan supplied directly to the dispatcher."
  [initial plan options]
  (let [store (:store (:db-after initial))]
    (when (txplan/current? (:ctx plan) (schema store) (opts store))
      (execute-current-request-plan initial plan options))))

;; The compiler regressions also exercise the individual provenance checks.
#_{:clj-kondo/ignore [:unused-private-var]}
(defn- execute-bound-request
  "Execute only operand layouts supported by the caller-binding adapter."
  [initial plan options]
  (assert (true? (::bound-operands? plan))
          "Expected caller-bound transaction operands")
  (execute-request-plan initial plan options))

#_{:clj-kondo/ignore [:unused-private-var]}
(defn- execute-compiled-request
  [initial plan options]
  (assert (not (::bound-operands? plan))
          "Caller-bound plan cannot enter the compiler route")
  (execute-request-plan initial plan options))

(defn- prepare-local-report*
  [initial forms tx-time outcome
   {:keys [stage? route? simulated? retain-staging?]
    :as options}]
  (let [db                 (:db-after initial)
        captured           (:ctx outcome)
        preserve-overlays? (txcommon/resolver-index-active? db)
        valid?
        (and outcome
             (or (not (txcompile/family-decline? outcome))
                 (identical? (:input outcome) forms))
             (let [store (:store db)]
               (txplan/current? captured (schema store) (opts store))))
        eligible?
        (and (instance? Store (:store db))
             (fresh-request-report? initial)
             ;; Queryable simulation inside a live batch still uses
             ;; the established pending-view/flush integration.
             (not (and stage?
                       txcommon/*batch-prepare*)))
        ctx
        (if (and eligible?
                 valid?) captured
            (prepare/make-prepare-ctx (if eligible? db (:db-before initial))))
        selected
        (when eligible?
          (if valid?
            (cond
              (identical? :scalar-decline (:outcome outcome))
              (let [fallback (:fallback outcome)]
                (observe-tx-compiler! :prepared fallback)
                fallback)

              (txcompile/family-decline? outcome)
              (let [fallback (txcompile/continue-declined-family outcome forms)]
                (observe-tx-compiler! :prepared fallback)
                fallback)

              :else outcome)
            (let [forms (txplan/request-forms forms)]
              (when outcome (observe-tx-compiler! :recompile forms))
              (let [selected (admit db forms :resolve
                                    {:ctx ctx
                                     :request-shape (:request-shape options)})]
                (when (and selected
                           (nil? outcome))
                  (observe-tx-compiler! :prepared selected))
                selected))))
        prepared
        (when (instance? TxPlan selected)
          (let [options (cond-> (assoc options :tx-time tx-time)
                          (and (:request-route options)
                               (not (identical? selected outcome)))
                          (dissoc :request-route))]
            (if (identical? ctx (:ctx selected))
              (execute-current-request-plan initial selected options)
              (execute-request-plan initial selected options))))
        report
        (or prepared
            (do
              (when outcome
                (txcommon/materialize-pending-scalars! db))
              (let [program (if (identical? :dynamic (:strategy selected))
                              selected
                              (txcompile/compile-program
                                ctx (txplan/request-forms forms)
                                (:request-shape options)))
                    report  (txdynamic/execute-dynamic-region
                              (request-execution-report initial) program
                              tx-time)]
                (observe-tx-compiler! :execute-dynamic program)
                (cond-> report
                  route? (assoc ::compiled-route :compiled-dynamic)))))]
    (cond
      (and stage?
           prepared
           (not= :dynamic (:strategy selected)))
      (txexec/stage-compiled-report! report preserve-overlays?)

      simulated? (mark-simulated-tx-cache! report))
    (cond-> report
      (and (::txexec/staged-resolver-trace report)
           (not retain-staging?))
      (dissoc ::txexec/staged-resolver-trace)
      (not route?) (dissoc ::compiled-route)
      stage?       (dissoc ::independent-scalar?))))

(defn- prepare-local-report
  [initial forms tx-time outcome options]
  (let [view (:db-after initial)]
    (if (and (nil? txcommon/*batch-prepare*)
             (not (identical? txcommon/*resolver-index* (:eavt view)))
             (pending-tx-cache? view))
      (let [owned (txcommon/copy-resolver-indexes view)]
        (binding [txcommon/*resolver-index* (:eavt owned)]
          (prepare-local-report*
            (assoc initial :db-after owned) forms tx-time outcome options)))
      (prepare-local-report* initial forms tx-time outcome options))))

(defn ^:no-doc prepare-local-tx-data
  "Resolve one request through shared compilation and writer execution.
  Three-argument preparation returns a queryable request-local view; writer
  adapters may reuse a captured outcome and retain the existing commit staging."
  ([initial forms]
   (prepare-local-tx-data initial forms (System/currentTimeMillis)))
  ([initial forms tx-time]
   (prepare-local-report initial forms tx-time nil {:stage? true}))
  ([db forms tx-meta tx-time outcome]
   (prepare-local-tx-data db forms tx-meta tx-time outcome nil))
  ([db forms tx-meta tx-time outcome initial]
   (prepare-local-tx-data db forms tx-meta tx-time outcome initial
                          {:stage? false :owned-max-eid (:max-eid db)}))
  ([db forms tx-meta tx-time outcome initial options]
   (prepare-local-report (or initial (->TxReport db db [] {} tx-meta))
                         forms tx-time outcome options)))

(defn ^:no-doc remote-tx-report
  "Publish an ordinary remote transaction result through shared metadata and
  read-cache invalidation, including failures with an indeterminate outcome."
  [initial-report simulated? execute]
  (let [^DB db (:db-before initial-report)
        store  (.-store db)]
    (try
      (let [res     (execute)
            db-info (when (map? res) (:db-info res))
            res     (if db-info (dissoc res :db-info) res)
            [tx-data tempids max-eid new-attributes]
            (remote-tx-result res)
            info    (resolved-remote-db-info
                      store db (or db-info {}) max-eid simulated?)]
        (when-not simulated?
          (cache/invalidate-cache store tx-data (:last-modified info)
                                  (:max-tx info)))
        (cond->
            (assoc initial-report
                   :db-after
                   (-> (carry-runtime-opts (new-db store info db) db)
                       (assoc :max-eid (:max-eid info))
                       (#(if simulated? (update % :max-tx u/long-inc) %)))
                   :tx-data tx-data
                   :tempids tempids)
          (seq new-attributes) (assoc :new-attributes new-attributes)
          simulated?           mark-simulated-tx-cache!))
      (catch Throwable e
        (when-not simulated? (cache/invalidate-remote-cache! store))
        (throw e)))))

(defn transact-tx-data
  "Resolve transaction data. owned-max-eid may be supplied only for a current
  local DB view whose native writer is owned by the caller."
  ([initial-report initial-es simulated?]
   (transact-tx-data initial-report initial-es simulated? nil))
  ([initial-report initial-es simulated? owned-max-eid]
   (transact-tx-data initial-report initial-es simulated? owned-max-eid nil))
  ([initial-report initial-es simulated? owned-max-eid request-shape]
   (transact-tx-data initial-report initial-es simulated? owned-max-eid
                     request-shape nil))
  ([initial-report initial-es simulated? owned-max-eid request-shape outcome]
   (let [^DB db  (:db-before initial-report)
         store   (.-store db)
         tx-time (System/currentTimeMillis)]
     (if (remote-store? store)
       (remote-tx-report
         initial-report simulated?
         #(i/tx-data store (remote-tx-input initial-es) simulated?))
       (let [initial-report (cond-> initial-report
                              (some? owned-max-eid)
                              (assoc ::txexec/max-eid-before owned-max-eid))
             options        {:stage? true :request-shape request-shape}]
         (if simulated?
           (do
             (txcommon/flush-batch-prepare!)
             (let [after  (:db-after initial-report)
                   source (cond (pending-tx-cache? after) after
                                (pending-tx-cache? db)    db)
                   owned  (transfer after store)
                   owned  (if source
                            (txcommon/copy-resolver-indexes source owned)
                            owned)]
               (binding [txcommon/*batch-prepare*  nil
                         txcommon/*resolver-index* (:eavt owned)]
                 (prepare-local-report
                   (assoc initial-report :db-after owned) initial-es tx-time nil
                   (assoc options :simulated? true)))))
           (let [report (prepare-local-report
                          initial-report initial-es tx-time outcome options)]
             (assoc report :db-after
                    (commit-prepared-tx-data!
                      (:db-after report) (:tx-data report) report)))))))))

(defn transact-ack
  "Transact on a remote store without fetching a transaction report.
   Return the refreshed DB view after clearing cached reads."
  [^DB db tx-data]
  (vld/validate-tx-data-shape tx-data)
  (let [store (.-store db)
        txs   (remote-tx-input tx-data)]
    (try
      (let [response (i/tx-data-ack store txs)
            info     (:db-info response)]
        (when-not (= :transacted (:result response))
          (raise "Invalid transaction acknowledgement" {:response response}))
        (cache/invalidate-remote-ack! store info)
        (carry-runtime-opts (new-db store info db) db))
      (catch Throwable e
        (cache/invalidate-remote-cache! store)
        (throw e)))))

(defn tx-data->simulated-report
  [db tx-data]
  {:pre [(db? db)]}
  (vld/validate-tx-data-shape tx-data)
  (let [initial-report (map->TxReport
                         {:db-before db
                          :db-after  (transfer db (.-store ^DB db))
                          :tx-data   []
                          :tempids   {}
                          :tx-meta   nil})]
    (transact-tx-data initial-report tx-data true)))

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
     (refresh-cache store (System/currentTimeMillis)))))

;;
;; Copyright (c) Huahai Yang. All rights reserved.
;; The use and distribution terms for this software are covered by the
;; Eclipse Public License 2.0 (https://opensource.org/license/epl-2-0)
;; which can be found in the file LICENSE at the root of this distribution.
;; By using this software in any fashion, you are agreeing to be bound by
;; the terms of this license.
;; You must not remove this notice, or any other, from this software.
;;
(ns ^:no-doc datalevin.db.read-cache
  "Share bounded Datalog read results across views of a store."
  (:refer-clojure :exclude [update assoc])
  (:require
   [datalevin.client.request :as cr]
   [datalevin.constants :as c]
   [datalevin.custom-datalog :as cd]
   [datalevin.datom :as d]
   [datalevin.db.cache-dependencies :as deps]
   [datalevin.db.result-cache :as result-cache]
   [datalevin.db.store :refer [remote-store?]]
   [datalevin.index :as idx]
   [datalevin.inline :as inl :refer [update assoc]]
   [datalevin.interface :as i :refer [dir kv-info last-modified opts schema]]
   [datalevin.lmdb :as l]
   [datalevin.native-value :as nv]
   [datalevin.query.shape :as shape]
   [datalevin.query.snapshot :as snapshot]
   [datalevin.remote-cache :as remote-cache]
   [datalevin.storage :as s]
   [datalevin.udf :as udf])
  (:import
   [datalevin.datom Datom]
   [datalevin.storage Store]
   [datalevin.utl LRUCache]
   [java.util Collection Date]
   [java.util.concurrent ConcurrentHashMap]
   [java.util.concurrent.atomic AtomicBoolean]
   [java.util.function Function]
   [org.eclipse.collections.impl.list.mutable FastList]))

(defonce caches (ConcurrentHashMap.))

(defonce cache-owners (atom {}))

(defonce remote-cache-check-ms (ConcurrentHashMap.))

(defonce remote-cache-max-tx (ConcurrentHashMap.))

(defonce remote-cache-schema-revision (ConcurrentHashMap.))

(defn cache-for-store
  ^LRUCache [store]
  (.get ^ConcurrentHashMap caches (dir store)))

(defn writing-view?
  [store]
  (if (instance? Store store)
    (l/writing? (.-lmdb ^Store store))
    (and (inl/implements-protocol? l/IWriting store)
         (l/writing? store))))

(declare stage-invalidation!)

(defn- with-current-cache
  "Serialize replacement and native commit without taking the entry monitor."
  [cache-dir f]
  (loop []
    (if-let [^LRUCache cache (.get ^ConcurrentHashMap caches cache-dir)]
      (let [result (locking (.publicationLock cache)
                     (if (identical? cache (.get ^ConcurrentHashMap caches
                                                 cache-dir))
                       (f cache)
                       ::retry))]
        (if (identical? result ::retry) (recur) result))
      (let [result (locking caches
                     (if (.get ^ConcurrentHashMap caches cache-dir)
                       ::retry
                       (f nil)))]
        (if (identical? result ::retry) (recur) result)))))

(def ^:private cache-dependencies
  (reify Function
    (apply [_ k] (deps/cache-key-dependencies (deps/cache-key-pattern k)))))

(defn- mark-remote-cache-check!
  [store]
  (when (remote-store? store)
    (.put ^ConcurrentHashMap remote-cache-check-ms
          (dir store)
          (System/currentTimeMillis))))

(defn- cached-remote-cache-max-tx
  [store]
  (when (remote-store? store)
    (.get ^ConcurrentHashMap remote-cache-max-tx (dir store))))

(defn- mark-remote-cache-max-tx!
  [store remote-max-tx]
  (when (and (remote-store? store)
             (some? remote-max-tx))
    (.put ^ConcurrentHashMap remote-cache-max-tx
          (dir store)
          (long remote-max-tx))))

(defn- remote-schema-changed?
  [store revision]
  (and (some? revision)
       (not= revision
             (.get ^ConcurrentHashMap remote-cache-schema-revision
                   (dir store)))))

(defn- mark-remote-schema-revision!
  [store revision]
  (when (and (remote-store? store)
             (some? revision))
    (.put ^ConcurrentHashMap remote-cache-schema-revision (dir store)
          revision)))

(defn- should-check-remote-cache?
  [store cache]
  (let [interval-ms (long c/*remote-db-last-modified-check-interval-ms*)]
    (or (nil? cache)
        (not (pos? interval-ms))
        (let [last-check-ms (.get ^ConcurrentHashMap remote-cache-check-ms
                                  (dir store))]
          (or (nil? last-check-ms)
              (let [elapsed-ms (- (System/currentTimeMillis)
                                  (long last-check-ms))]
                (>= elapsed-ms interval-ms)))))))

(defn refresh-cache
  ([store]
   (refresh-cache store (last-modified store) nil))
  ([store target]
   (refresh-cache store target nil))
  ([store target remote-max-tx]
   (refresh-cache store target remote-max-tx nil))
  ([store target remote-max-tx cache-limit]
   (if (writing-view? store)
     (when (instance? Store store)
       (stage-invalidation! store nil target 1 nil))
     (do
       ;; An older wrapper can retain attribute IDs from before a schema change.
       (s/maybe-ensure-current! store)
       (with-current-cache
         (dir store)
         (fn [^LRUCache old]
           (let [target (long (or target 0))
                 limit  (or cache-limit (:cache-limit (opts store)))
                 cache  (LRUCache. limit target cache-dependencies)]
             (if old
               (locking old
                 (when (.isDisabled old) (.disable cache))
                 (.beginInvalidation old (.target old))
                 (.clear old)
                 (.put ^ConcurrentHashMap caches (dir store) cache))
               (.put ^ConcurrentHashMap caches (dir store) cache))
             (mark-remote-cache-max-tx! store remote-max-tx)
             (mark-remote-cache-check! store))))))))

(defn ensure-cache
  ([store target]
   (ensure-cache store target nil))
  ([store target remote-max-tx]
   (ensure-cache store target remote-max-tx nil))
  ([store target remote-max-tx schema-revision]
   (ensure-cache store target remote-max-tx schema-revision nil))
  ([store target remote-max-tx schema-revision cache-limit]
   (when-not (writing-view? store)
     (let [target        (long (or target 0))
           cached-max-tx (cached-remote-cache-max-tx store)]
       (if-some [^LRUCache cache (cache-for-store store)]
         (if (or (< ^long (.target cache) ^long target)
                 (remote-schema-changed? store schema-revision)
                 (and (some? remote-max-tx)
                      (some? cached-max-tx)
                      (< (long cached-max-tx)
                         (long remote-max-tx))))
           (refresh-cache store target remote-max-tx cache-limit)
           (do
             (.setTarget cache target)
             (mark-remote-cache-max-tx! store remote-max-tx)
             (mark-remote-cache-check! store)))
         (refresh-cache store target remote-max-tx cache-limit))
       (mark-remote-schema-revision! store schema-revision)))))

(defn refresh-remote-cache!
  [store]
  (when-not (writing-view? store)
    (let [cache (cache-for-store store)]
      (when (should-check-remote-cache? store cache)
        (let [{:keys [last-modified max-tx schema-revision]}
              (i/db-info store)
              target        (long (or last-modified 0))
              cached-max-tx (cached-remote-cache-max-tx store)]
          (if (or (nil? cache)
                  (remote-schema-changed? store schema-revision)
                  (< ^long (.target ^LRUCache cache) ^long target)
                  (and (some? max-tx)
                       (some? cached-max-tx)
                       (< (long cached-max-tx)
                          (long max-tx))))
            (refresh-cache store target max-tx)
            (do
              (mark-remote-cache-max-tx! store max-tx)
              (mark-remote-cache-check! store)))
          (mark-remote-schema-revision! store schema-revision))))))

(defn refresh-cache-if-stale
  "Refresh a local read cache only when the store has advanced past its target.
  Writers already invalidate affected entries and advance that target. Empty
  capacity and writer views need no read-side validation."
  [store]
  (when-not (writing-view? store)
    (if-some [^LRUCache cache (cache-for-store store)]
      (when (and (pos? (.capacity cache))
                 (not (.isDisabled cache)))
        (let [target (long (or (last-modified store) 0))]
          (when (< (.target cache) target)
            (refresh-cache store target))))
      (refresh-cache store))))

(defn cache-disabled?
  [store]
  (.isDisabled (cache-for-store store)))

(defn ^:no-doc cache-active?
  "Whether results can be retained. Zero capacity avoids the LRU monitor."
  [store]
  (when-not (writing-view? store)
    (let [cache (cache-for-store store)]
      (and cache
           (pos? (.capacity cache))
           (not (.isDisabled cache))))))

(defn disable-cache
  [store]
  (.disable (cache-for-store store)))

(defn enable-cache
  [store]
  (.enable (cache-for-store store)))

(defn- current-view? [store cache]
  (or (not (instance? Store store))
      (snapshot/cache-current? (.-lmdb ^Store store) cache)))

(defn get-current [store ^LRUCache cache k]
  (when-some [entry (.get cache k)]
    (when (current-view? store cache) entry)))

(defn cache-get
  [store k]
  (when-let [^LRUCache cache (when-not (writing-view? store)
                               (cache-for-store store))]
    (when-some [entry (get-current store cache k)]
      (result-cache/restore entry))))

(defn cache-put
  [store k v]
  (when-let [^LRUCache cache (when-not (writing-view? store)
                               (cache-for-store store))]
    (when-some [entry (result-cache/snapshot v)]
      (.put cache k entry))))

(defn ^:no-doc cache-token
  [store]
  (when-let [^LRUCache cache (when-not (writing-view? store)
                               (cache-for-store store))]
    [cache (.generation cache)]))

(defn- cache-entry-if-current
  [store [^LRUCache cache generation] k entry]
  (and cache
       (not (writing-view? store))
       (current-view? store cache)
       (identical? cache
                   (cache-for-store store))
       (.putIfGeneration cache k entry (long generation))))

(defn ^:no-doc cache-put-if-current
  [store token k v]
  (if-some [entry (result-cache/snapshot v)]
    (cache-entry-if-current store token k entry)
    false))

(def ^:private owned-tuple-cache-ops
  ;; These native readers allocate their result lists and rows.
  #{:init-tuples :search-tuples})

(defn ^:no-doc cache-result
  "Publish an owned snapshot. Fresh native tuple lists already belong to the
  caller; other results retain normalization through the cache entry."
  [store token k result]
  (if-some [entry (result-cache/snapshot result)]
    (do
      (cache-entry-if-current store token k entry)
      (if (and (instance? Store store)
               (instance? FastList result)
               (contains? owned-tuple-cache-ops (first k)))
        result
        (result-cache/restore entry)))
    result))

(defn ^:no-doc check-remote-read!
  "Validate local lifecycle and cancellation before a remote read, without an
  RPC."
  [store]
  ;; Cache hits may run without a request budget. Do not clear the interrupt.
  (when (.isInterrupted (Thread/currentThread))
    (throw (InterruptedException. "Request interrupted")))
  (cr/check! :request)
  (when (inl/implements-protocol? i/IRemoteReadLifecycle store)
    (i/check-remote-read-open! store)))

(defn remote-read-cacheable?
  ([store] (remote-read-cacheable? store false))
  ([store prepare?]
   (and (not nv/*wire-reader*)
        (or (not (inl/implements-protocol? i/IRemoteReadCache store))
            (do
              (when prepare? (i/prepare-remote-read-cache! store))
              (i/remote-read-cacheable? store))))))

(defn ^:no-doc cached-remote-read
  "Retain an RPC result in the DB's bounded read cache. Callers either validate
  freshness before entering or supply a validator, run only for prospective
  hits. All writes invalidate these opaque results. Transaction reads,
  receiver bindings, and mutable inputs/results bypass retention. Local
  lifecycle
  and cancellation checks apply independently of the freshness interval. Request
  identity uses serialized bytes."
  ([store key read-result] (cached-remote-read store key nil read-result))
  ([store key validate read-result]
   (check-remote-read! store)
   (when (and validate
              (nil? (cache-for-store store)))
     (validate))
   (if (and (cache-active? store)
            (remote-cache/immutable-data? key)
            (remote-read-cacheable? store true))
     (let [key    [:remote-read (remote-cache/serialized-key key)]
           cached (cache-get store key)
           _      (when (and validate
                             cached) (validate))
           token  (cache-token store)
           cached (if (and validate
                           cached) (cache-get store key) cached)]
       (if-some [cached cached]
         (if (remote-read-cacheable? store)
           (do
             ;; Validation and policy checks can overlap close or cancellation.
             (check-remote-read! store)
             (first cached))
           (read-result))
         (let [result (read-result)]
           ;; Publication only inspects local policy. Missing metadata skips
           ;; retention without another RPC that could discard this success.
           ;; Wrap nil and false so both can be distinguished from a miss.
           (when (and (remote-read-cacheable? store)
                      (remote-cache/immutable-data? result))
             (cache-put-if-current store token key [result]))
           result)))
     (read-result))))

(defn- remove-cache-by-dir!
  [cache-dir]
  (with-current-cache
    cache-dir
    (fn [^LRUCache cache]
      (when cache
        (locking cache
          (.remove ^ConcurrentHashMap caches cache-dir)
          (.beginInvalidation cache (.target cache))
          (.clear cache)))))
  (.remove ^ConcurrentHashMap remote-cache-max-tx cache-dir)
  (.remove ^ConcurrentHashMap remote-cache-schema-revision cache-dir)
  (.remove ^ConcurrentHashMap remote-cache-check-ms cache-dir))

(defn remove-cache
  [store]
  (remove-cache-by-dir! (dir store)))

(defn ^:no-doc retain-cache!
  "Retain a connection's shared result cache and return an idempotent release.
  The last release retires results and freshness metadata. Capture only the
  directory so closed connections do not retain their Store through this hook."
  [store]
  (let [cache-dir (dir store)
        released? (AtomicBoolean.)]
    (locking cache-owners
      ;; A prior connection can close between new-db and connection creation.
      (when-not (.containsKey ^ConcurrentHashMap caches cache-dir)
        (refresh-cache store))
      (swap! cache-owners update cache-dir (fnil inc 0)))
    (fn []
      (when (.compareAndSet released? false true)
        (locking cache-owners
          (if (> (long (get @cache-owners cache-dir 0)) 1)
            (swap! cache-owners update cache-dir dec)
            (do
              (remove-cache-by-dir! cache-dir)
              (swap! cache-owners dissoc cache-dir))))))))

(def ^:private stored-value-cache-ops
  #{:search :search-tuples :first :count :populated? :datoms :av-datoms
    :e-datoms :range-datoms :seek :rseek :index-range :index-range-size})

(defn- representation-sensitive?
  [value]
  (if (d/datom? value)
    (or (representation-sensitive? (.-a ^Datom value))
        (representation-sensitive? (.-v ^Datom value)))
    (or (some? (meta value))
        (not (or (nil? value) (instance? Long value) (string? value)
                 (keyword? value) (symbol? value) (boolean? value)
                 (char? value) (uuid? value))))))

(defn- portable-index-input?
  [value]
  (if (d/datom? value)
    (and (portable-index-input? (.-a ^Datom value))
         (portable-index-input? (.-v ^Datom value))
         (remote-cache/immutable-data? (meta value)))
    (or (bytes? value) (= Date (class value))
        (remote-cache/immutable-data? value))))

(defn- mutable-index-input?
  [value]
  (if (d/datom? value)
    (or (mutable-index-input? (.-a ^Datom value))
        (mutable-index-input? (.-v ^Datom value)))
    (or (bytes? value) (= Date (class value)))))

(defn- storage-cache-dependencies
  "Keep lookup identity intact while matching invalidation at storage precision.
  Numeric tuple reports can retain uncoerced components, so use their attribute
  bucket rather than comparing those components with decoded native values."
  [store key]
  (if (instance? Store store)
    (let [pattern  (deps/cache-key-pattern key)
          position (case (first pattern)
                     (:search :search-tuples :first :count) 3
                     :av-datoms                             2
                     (:datoms :populated?)
                     (case (get pattern 1)
                       :ave 3
                       :eav 4
                       nil)
                     nil)
          value    (when position (get pattern position))]
      (if (or (number? value) (sequential? value))
        (let [attr (get pattern (dec (long position)))
              vt   (when attr (idx/value-type ((schema store) attr)))
              normalized
              (case vt
                (:db.type/long :db.type/ref)
                (if (and (number? value)
                         (not (instance? Long value)))
                  (long value)
                  value)

                :db.type/double
                (if (and (number? value)
                         (not (instance? Double value)))
                  (double value)
                  value)

                :db.type/float
                (if (and (number? value)
                         (not (instance? Float value)))
                  (float value)
                  value)

                (if (and (vector? vt)
                         (some #{:db.type/long :db.type/ref
                                 :db.type/double :db.type/float} vt)
                         (not (shape/lookup-ref? value)))
                  nil value))]
          (if (identical? value normalized)
            key
            (with-meta key (assoc (meta key) :datalevin.db/index-pattern
                                  (assoc pattern position normalized)))))
        key))
    key))

(defn ^:no-doc index-cache-key
  "Distinguish storage representations and custom-codec generations. Keep an
  owned snapshot of mutable lookup inputs for dependency and range checks.
  Opaque representation-sensitive inputs bypass retention."
  [store pattern]
  (when-let [pattern
             (if (and (stored-value-cache-ops (first pattern))
                      (some representation-sensitive? (next pattern)))
               (when (every? portable-index-input? pattern)
                 (let [mutable? (some mutable-index-input? pattern)
                       owned    (if mutable?
                                  (result-cache/restore
                                    (result-cache/snapshot pattern))
                                  pattern)
                       ;; Keep immutable components, including signed zero,
                       ;; which serialization alone does not distinguish.
                       identity (if mutable?
                                  (mapv #(if (mutable-index-input? %)
                                           :datalevin.db/mutable-input %) owned)
                                  owned)
                       key      (conj identity :datalevin.db/storage-key
                                      (remote-cache/serialized-key owned))]
                   ;; Metadata is excluded from key equality and hashing.
                   (if mutable?
                     (with-meta key {:datalevin.db/index-pattern owned}) key)))
               pattern)]
    (storage-cache-dependencies
      store
      (if-let [registry (when (instance? Store store)
                          (get-in @(kv-info (.-lmdb ^Store store))
                                  [:runtime-opts :udf-registry]))]
        (if (cd/custom-schema? (schema store))
          (conj pattern :datalevin.db/codec
                [registry (udf/generation registry)])
          pattern)
        pattern))))

(defmacro wrap-cache
  [store pattern body]
  `(let [store#      ~store
         remote?#    (remote-store? store#)
         ;; Direct index reads can bypass db?, including on retained DB views.
         _#          (when (and remote?#
                                (cache-active? store#))
                       (refresh-remote-cache! store#))
         cache#      (when-not (writing-view? store#) (cache-for-store store#))
         cache?#     (and cache#
                          (pos? (.capacity cache#))
                          (not (.isDisabled cache#))
                          (or (not remote?#)
                              (remote-read-cacheable? store# true)))
         generation# (if cache?# (.generation cache#) 0)
         key#        (when cache?# (index-cache-key store# ~pattern))]
     ;; A zero entry limit bypasses key construction and the LRU monitor as
     ;; well as retention. Keep the native read and transaction-overlay paths.
     (if-some [cached# (when key# (get-current store# cache# key#))]
       (do
         ;; A positive freshness interval can skip the RPC's termination checks.
         (when remote?# (check-remote-read! store#))
         (result-cache/restore cached#))
       (let [res# ~body]
         (if (and key#
                  (or (not remote?#) (remote-read-cacheable? store#)))
           (cache-result store# [cache# generation#] key# res#)
           res#)))))

(defn cached-string-capacity
  "Cache advisory string-dictionary eligibility until the attribute changes.
  compute-capacity is called outside the cache monitor on a miss."
  [store attr compute-capacity]
  (wrap-cache store [:string-cache-capacity attr] (compute-capacity)))

(defn- invalidation-limit ^long [^LRUCache cache]
  (max 4096 (* 8 (if cache (long (.capacity cache)) 0))))

(defn- invalidate-local!
  [store ^LRUCache cache tx-data target n]
  (if (pos? (long n))
    (do
      (.beginInvalidation cache (long target))
      (when-not (.isEmpty cache)
        (if (or (nil? tx-data) (>= (long n) (invalidation-limit cache)))
          (.clear cache)
          (let [touches (deps/tx-touch-summary tx-data cache)]
            (deps/remove-affected-cache-entries! store cache touches
                                                 tx-data)))))
    (.setTarget cache (long target))))

(deftype ^:private ReadCacheCommit [store ^objects pending]
  l/ITransactionState
  (restore-transaction-state! [_ _] nil)
  l/ITransactionCommitBoundary
  (commit-with-publication! [_ commit!]
    (with-current-cache
      (dir store)
      (fn [^LRUCache cache]
        (if cache
          (do
            (locking cache
              (let [batches
                    (aget pending 3)
                    datoms (if batches (eduction cat batches) (aget pending 0))]
                (invalidate-local! store cache datoms
                                   (long (aget pending 1))
                                   (long (aget pending 2))))
              (.beginCommit cache))
            (try (commit!) (finally (.endCommit cache))))
          (commit!))))))

(defn- stage-invalidation!
  [^Store store tx-data target n cache]
  ;; The Store's shared native slot identifies the transaction without borrowing
  ;; the scoped writer or draining a frozen suffix.
  (let [rtx              @(.-write-txn store)
        ^ReadCacheCommit boundary
        (or (l/transaction-commit-boundary rtx)
            (let [boundary (ReadCacheCommit. store
                                             (object-array [nil 0 0 nil]))]
              (l/enlist-commit-boundary! rtx boundary)
              boundary))
        ^objects pending (.-pending boundary)
        before           (long (aget pending 2))
        total            (+ before (long n))]
    (aset pending 1 (Long/valueOf (max (long (aget pending 1))
                                       (long (or target 0)))))
    (aset pending 2 (Long/valueOf total))
    (when (pos? (long n))
      (if (and tx-data
               (< total (invalidation-limit cache)))
        (if-let [^FastList batches (aget pending 3)]
          (.add batches tx-data)
          (if (zero? before)
            (aset pending 0 tx-data)
            (when-let [first-batch (aget pending 0)]
              (let [batches (FastList. (int 2))]
                (.add batches first-batch)
                (.add batches tx-data)
                (aset pending 0 nil)
                (aset pending 3 batches)))))
        ;; Once precise invalidation has been abandoned, keep only the count.
        (do (aset pending 0 nil)
            (aset pending 3 nil))))))

(defn invalidate-cache
  ([store tx-data target]
   (invalidate-cache store tx-data target nil))
  ([store tx-data target remote-max-tx]
   (invalidate-cache store tx-data target remote-max-tx nil))
  ([store tx-data target remote-max-tx datom-count]
   (let [^LRUCache cache
         (cache-for-store store)
         n (long (or datom-count
                     (when (instance? Collection tx-data)
                       (.size ^Collection tx-data))
                     (bounded-count (invalidation-limit cache) tx-data)))]
     (if (writing-view? store)
       (when (instance? Store store)
         (stage-invalidation! store tx-data target n cache))
       (if cache
         (with-current-cache
           (dir store)
           (fn [^LRUCache current]
             (when current
               (locking current
                 (if (remote-store? store)
                   ;; Reports omit other clients' commits and in-flight reads.
                   (do (.beginInvalidation current (long (or target 0)))
                       (.clear current))
                   (invalidate-local! store current tx-data (long (or target 0))
                                      n))))
             (mark-remote-cache-max-tx! store remote-max-tx)))
         (refresh-cache store target remote-max-tx))))))

(defn invalidate-remote-cache!
  "Discard results after an uncertain write without fetching remote metadata."
  [store]
  (let [cache-dir (dir store)]
    (when-let [^LRUCache cache (.get ^ConcurrentHashMap caches cache-dir)]
      (locking cache
        ;; Even an empty cache may have readers awaiting pre-commit responses.
        ;; Preserve the target until the next successful metadata refresh.
        (.beginInvalidation cache (.target cache))
        (.clear cache)))
    (.remove ^ConcurrentHashMap remote-cache-check-ms cache-dir)))

(defn invalidate-remote-ack!
  [store info]
  ;; Without changed datoms we cannot selectively invalidate cached reads.
  ;; Reuse the cache's capacity without an extra remote `opts` request, and
  ;; advance its generation so pre-commit readers cannot repopulate it.
  (if-some [^LRUCache cache (cache-for-store store)]
    (do
      (locking cache
        (.beginInvalidation cache (long (:last-modified info)))
        (.clear cache))
      (mark-remote-cache-max-tx! store (:max-tx info))
      (mark-remote-cache-check! store))
    (refresh-cache store (:last-modified info) (:max-tx info))))

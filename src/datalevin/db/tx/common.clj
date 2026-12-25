;;
;; Copyright (c) Nikita Prokopov, Huahai Yang. All rights reserved.
;; The use and distribution terms for this software are covered by the
;; Eclipse Public License 2.0 (https://opensource.org/license/epl-2-0)
;; which can be found in the file LICENSE at the root of this distribution.
;; By using this software in any fashion, you are agreeing to be bound by
;; the terms of this license.
;; You must not remove this notice, or any other, from this software.
;;
(ns ^:no-doc datalevin.db.tx.common
  "Shared transaction helpers."
  (:require
   [datalevin.constants :refer [e0 tx0 emax txmax v0 vmax]]
   [datalevin.datom :as d :refer [datom]]
   [datalevin.db.tx.plan :as plan]
   [datalevin.interface :as i :refer [rschema]]
   [datalevin.util :as u :refer [concatv]]
   [datalevin.index :as idx]
   [datalevin.validate :as vld])
  (:import
   [datalevin.datom Datom]
   [datalevin.utl QueryKey ResolverIndex]
   [java.util HashMap SortedSet]
   [org.eclipse.collections.impl.map.mutable.primitive LongObjectHashMap]
   [org.eclipse.collections.impl.set.sorted.mutable TreeSortedSet]))

(definline fresh-report?
  "Whether a report has no resolved datoms or temporary IDs."
  [report]
  `(let [report# ~report]
     (and (empty? (:tx-data report#))
          (empty? (:tempids report#)))))

(defn stamped-report
  "Attach resolved datoms and advance the report's transaction counter. A
  no-op spends no transaction ID: its :db/current-tx is only the ID it would
  have used. Callers that bind entity IDs supply the complete tempid map."
  ([report db tx-id datoms]
   (stamped-report report db tx-id datoms {:db/current-tx tx-id}))
  ([report db tx-id datoms tempids]
   (assoc report
          :db-after (if (empty? datoms) db (assoc db :max-tx tx-id))
          :tx-data datoms :tempids tempids)))

(definline addition-transition
  "Classify an addition against its prepared old value as :new, :same or
  :replace. Compare logical values while retaining the old value for
  retraction."
  [old-value value]
  `(let [old#   ~old-value
         value# ~value]
     (cond
       (nil? old#) :new
       (d/value-equal? (idx/logical-value old#) value#) :same
       :else :replace)))

(defmacro emit-scalar
  "Inline one normalized add using the caller's append operation and locals.
  A nil addition or annotation form removes that choice from the field loop."
  [append out e attr old value tx-id addition annotations]
  (let [add `(Datom. (long ~e) ~attr ~value (long ~tx-id) 0 nil)
        add (if annotations
              `(cond-> ~add ~annotations (with-meta ~annotations))
              add)
        add (if addition `(or ~addition ~add) add)]
    `(let [logical# (idx/logical-value ~old)]
       (if (and (some? ~old)
                (if (instance? String logical#)
                  (.equals ^String logical# ~value)
                  (QueryKey/equiv logical# ~value)))
         ~out
         ;; A resolved giant needs its physical reference on the retraction.
         (~append (if (nil? ~old)
                    ~out
                    (~append ~out
                      (if (identical? logical# ~old)
                        (Datom. (long ~e) ~attr ~old (- (long ~tx-id)) 0 nil)
                        (idx/retraction ~e ~attr ~old ~tx-id))))
                  ~add)))))

(defn emit-transition
  "Append a normalized, non-nil cardinality-one value and return the output
  state.
  append accepts state and one datom (conj, conj! or an array cursor adapter).
  A supplied addition is retained, including its metadata and transaction ID;
  otherwise construct it only for a changed value. Prepared old values retain
  their physical reference on retraction, never on the addition."
  ([append out old-value ^Datom addition]
   (emit-transition
     append out (.-e addition) (.-a addition) old-value
     (.-v addition) (d/datom-tx addition) addition nil))
  ([append out e attr old-value value tx-id]
   (emit-transition append out e attr old-value value tx-id nil nil))
  ([append out e attr old-value value tx-id annotations]
   (emit-transition append out e attr old-value value tx-id nil annotations))
  ([append out e attr old-value value tx-id addition annotations]
   (emit-scalar append out e attr old-value value tx-id addition annotations)))

(def ^:dynamic *batch-prepare* nil)

(def ^:dynamic *resolver-index* nil)

(defn copy-resolver-indexes
  "Give each resolver its own mutable view. Empty indexes stay on the
  ordinary write path. A populated index moves to a persistent tree on its
  first fork, then subsequent versions share the unchanged branches."
  ([db] (copy-resolver-indexes db db))
  ([source target]
   (reduce
     (fn [view key]
       (let [^SortedSet index (key source)]
         (assoc view key (if (.isEmpty index)
                           (TreeSortedSet. (.comparator index))
                           (ResolverIndex/fork index)))))
     target [:eavt :avet])))

(defn resolver-index-active?
  "Whether this DB's indexes describe the active resolver attempt. Committed
   caches must not override native state when preparing a later request."
  ([db] (resolver-index-active? db *batch-prepare*))
  ([db preparation]
   (or (boolean preparation)
       (let [resolver *resolver-index*]
         (and (some? resolver)
              (identical? resolver (:eavt db))))
       ;; A returned simulated DB remains a valid resolver view outside the
       ;; invocation that produced it. Committed caches never pass this bound.
       (let [^SortedSet index (:eavt db)]
         (and index
              (not (.isEmpty index))
              (> (long (:max-tx db)) (long (or (i/max-tx (:store db)) 0))))))))

(defprotocol BatchPreparation
  (flush-preparation! [context])
  (restore-preparation! [context db]))

(defprotocol ScalarDatomBuffer
  "Thread-confined batch scratch space. A failed lease uses request-local
  storage;
  callers must clear the array and release it without publishing it."
  (acquire-scalar-datom-buffer! [context capacity])
  (release-scalar-datom-buffer! [context buffer]))

(defprotocol ScalarPendingIndex
  (pending-scalar-index [context])
  (pending-unique-index [context])
  (retain-pending-index? [context])
  (prepare-pending-index! [context db])
  (materialize-scalar-pending! [context db])
  (discard-scalar-pending! [context]))

(definline materialize-pending-scalars!
  "Materialize the active batch owner's scalar index before general execution."
  [db]
  `(let [preparation# *batch-prepare*]
     (when (instance? datalevin.db.tx.common.ScalarPendingIndex preparation#)
       (materialize-scalar-pending! preparation# ~db))))

(defn scalar-pending-index
  "Return the owner's E/A index while preparation contains only scalar writes."
  ([] (scalar-pending-index *batch-prepare*))
  ([preparation]
   (when (instance? datalevin.db.tx.common.ScalarPendingIndex preparation)
     (pending-scalar-index preparation))))

(defn flush-batch-prepare!
  "Make previously frozen writes visible to ordinary native reads in user code."
  []
  (when-let [context *batch-prepare*]
    (if (instance? datalevin.db.tx.common.BatchPreparation context)
      (flush-preparation! context)
      (when-let [flush! (:flush! context)] (flush!)))))

(defn stage-batch-datom!
  "Update the resolver's existing indexes with the latest pending E/A/V state."
  ([db ^Datom datom]
   (let [store (:store db)]
     (stage-batch-datom! db datom ((i/schema store) (.-a datom)))))
  ([db ^Datom datom props]
   (stage-batch-datom! db datom props *batch-prepare*))
  ([db ^Datom datom props preparation]
   (if-let [^LongObjectHashMap pending (scalar-pending-index preparation)]
     ;; Scalar preparation has cardinality-one E/A keys. The latest datom,
     ;; including a retraction, replaces its entire pending attribute state.
     (let [e              (.-e datom)
           ^HashMap attrs (or (.get pending e)
                              (let [attrs (HashMap. 4)]
                                (.put pending e attrs)
                                attrs))]
       (.put attrs (.-a datom) datom)
       (when (:db/unique props)
         (.put ^HashMap (pending-unique-index preparation)
               (plan/unique-av-key [(.-a datom) (.-v datom)]) datom)))
     (let [^SortedSet eavt (:eavt db)
           ^SortedSet avet (:avet db)
           ^SortedSet cached
           (.subSet eavt
                    (d/datom (.-e datom) (.-a datom) (.-v datom) tx0)
                    (d/datom (.-e datom) (.-a datom) (.-v datom) txmax))]
       (while (not (.isEmpty cached))
         (let [old (.first cached)] (.remove eavt old) (.remove avet old)))
       ;; Keep the retraction bit: it masks an older native value until the
       ;; frozen writes have been applied. One latest datom per E/A/V is enough.
       (.add eavt datom)
       (when-not (:db/noindex props)
         (.add avet datom))))))

(defn stage-batch-datoms!
  "Stage a resolved trace under its current preparation owner and schema."
  [db datoms preparation]
  (when (seq datoms)
    (let [schema (i/schema (:store db))]
      (doseq [^Datom datom datoms]
        (stage-batch-datom! db datom (schema (.-a datom)) preparation)))))

(defn first-added-datom
  "Return the first live datom in a resolver range, skipping tombstones."
  [^SortedSet datoms]
  (let [iterator (.iterator datoms)]
    (loop []
      (when (.hasNext iterator)
        (let [^Datom datom (.next iterator)]
          (if (d/datom-added datom) datom (recur)))))))

(defn- unshadowed-stored
  [db datoms]
  (let [^SortedSet eavt (:eavt db)]
    (remove
      (fn [^Datom d]
        (not (.isEmpty (.subSet eavt
                                (datom (.-e d) (.-a d) (.-v d) tx0)
                                (datom (.-e d) (.-a d) (.-v d) txmax)))))
      datoms)))

(defn visible-stored
  "Let the resolver overlay's latest datom replace an older native value."
  [db datoms]
  (if (resolver-index-active? db)
    (unshadowed-stored db datoms)
    datoms))

(defn- cached-av-first-e
  "Resolve an identity in the transaction index, skipping retracted values."
  [db a v]
  (let [^SortedSet cached (.subSet ^SortedSet (:avet db)
                                  (datom e0 a v tx0) (datom emax a v txmax))]
    (:e (first-added-datom cached))))

(defn ea-first-datom
  "Resolve the first current entity/attribute datom during write preparation."
  ([db e a] (ea-first-datom db e a true))
  ([db e a stored?]
   (ea-first-datom db e a stored? (resolver-index-active? db)))
  ([db e a stored? resolver?]
   (if resolver?
     (let [^SortedSet cached (.subSet ^SortedSet (:eavt db)
                                      (datom e a nil tx0)
                                      (datom e a nil txmax))]
       (if (.isEmpty cached)
         (when stored? (i/ea-first-datom (:store db) e a))
         (or (first-added-datom cached)
             (when stored?
               (first (unshadowed-stored
                        db (i/slice (:store db) :eav
                                    (datom e a v0) (datom e a vmax))))))))
     (when stored? (i/ea-first-datom (:store db) e a)))))

(defn eav-first-datom
  "Resolve an exact value. The pending index holds one addition or tombstone
  per E/A/V, so either one completely answers the read."
  [db e a v stored?]
  (let [^Datom pending
        (when (resolver-index-active? db)
          (let [^SortedSet cached (.subSet ^SortedSet (:eavt db)
                                           (datom e a v tx0)
                                           (datom e a v txmax))]
            (when-not (.isEmpty cached) (.first cached))))]
    (if pending
      (when (d/datom-added pending) pending)
      (when stored? (first (i/fetch (:store db) (datom e a v)))))))

(defn preparation-first-v
  "Resolve a value, retaining a giant reference under the current writer.
  An optional owned native reader is used only when the pending view has no
  entry. Pending additions and retractions retain the ordinary resolver rules."
  ([db e a] (preparation-first-v db e a nil))
  ([db e a read-stored]
   (let [preparation *batch-prepare*
         pending     (scalar-pending-index preparation)]
     (preparation-first-v db e a read-stored pending
                          (when-not pending
                            (resolver-index-active? db preparation)))))
  ([db e a read-stored ^LongObjectHashMap pending resolver?]
   (if pending
     (if-let [^Datom datom (some-> ^HashMap (.get pending (long e)) (.get a))]
       (when (d/datom-added datom) (.-v datom))
       (if read-stored (read-stored e a)
           (idx/preparation-first-v (:store db) e a)))
     (if resolver?
       (let [^SortedSet cached (.subSet ^SortedSet (:eavt db)
                                        (datom e a nil tx0)
                                        (datom e a nil txmax))]
         (if (.isEmpty cached)
           (if read-stored (read-stored e a)
               (idx/preparation-first-v (:store db) e a))
           (if-let [^Datom pending (first-added-datom cached)]
             (.-v pending)
             (idx/datom-prepared-value
               (first (unshadowed-stored
                        db (i/slice (:store db) :eav
                                    (datom e a v0) (datom e a vmax))))))))
       (if read-stored (read-stored e a)
           (idx/preparation-first-v (:store db) e a))))))

(defn scalar-value-reader
  "Capture the pending view for one callback-free scalar region."
  ([db] (scalar-value-reader db *batch-prepare*))
  ([db preparation] (scalar-value-reader db preparation nil))
  ([db preparation read-stored]
   (let [pending   (scalar-pending-index preparation)
         resolver? (when-not pending (resolver-index-active? db preparation))]
     (fn [db e a]
       (preparation-first-v db e a read-stored pending resolver?)))))

(defn- pending-scalar-datom
  [^LongObjectHashMap pending e a]
  (when pending
    (when-let [^HashMap attrs (.get pending (long e))]
      (.get attrs a))))

(defn preparation-first-datom
  "Read a scalar slot with its original stamp and metadata for CAS diagnostics.
  Collected scalar writes are authoritative before their indexes materialize."
  [db e a]
  (let [preparation *batch-prepare*
        pending     (scalar-pending-index preparation)]
    (if-let [^Datom datom (pending-scalar-datom pending e a)]
      (when (d/datom-added datom) datom)
      (ea-first-datom db e a true (resolver-index-active? db preparation)))))

(defn scalar-datom-reader
  "Capture the pending view for scalar CAS and retraction reads."
  [db]
  (let [preparation *batch-prepare*
        pending     (scalar-pending-index preparation)
        resolver?   (resolver-index-active? db preparation)]
    (fn [db e a]
      (if-let [^Datom datom (pending-scalar-datom pending e a)]
        (when (d/datom-added datom) datom)
        (ea-first-datom db e a true resolver?)))))

(defn ea-first-v
  "Resolve the logical entity/attribute value during write preparation."
  [db e a]
  (idx/logical-value (preparation-first-v db e a)))

(defn- visible-av-owner
  [db a v stored-eid]
  (when (and stored-eid
             (.isEmpty (.subSet ^SortedSet (:eavt db)
                                (datom stored-eid a v tx0)
                                (datom stored-eid a v txmax))))
    stored-eid))

(defn- unique-pending-index
  [preparation]
  (when (scalar-pending-index preparation)
    (pending-unique-index preparation)))

(defmacro ^:private resolve-av-owner
  "Consult the active overlay before demanding the native owner."
  [db a v pending resolver? stored-eid]
  `(if-let [^HashMap pending# ~pending]
     (if-let [^Datom datom# (.get pending# (plan/unique-av-key [~a ~v]))]
       (when (d/datom-added datom#) (.-e datom#))
       ~stored-eid)
     (if ~resolver?
       (or (cached-av-first-e ~db ~a ~v)
           (visible-av-owner ~db ~a ~v ~stored-eid))
       ~stored-eid)))

(defn av-first-e
  "Resolve the current owner of a unique indexed value during write preparation.
  The four-argument form carries a planned native result, including absence."
  ([db a v]
   (let [preparation *batch-prepare*]
     (resolve-av-owner db a v (unique-pending-index preparation)
                       (resolver-index-active? db preparation)
                       (i/av-first-e (:store db) a v))))
  ([db a v stored-eid]
   (let [preparation *batch-prepare*]
     (resolve-av-owner db a v (unique-pending-index preparation)
                       (resolver-index-active? db preparation) stored-eid))))

(defn av-owner-reader
  "Capture the unique-owner view for a callback-free scan of normalized AVs.
  The returned reader accepts a planned native result, including absence."
  ([db] (av-owner-reader db *batch-prepare*))
  ([db preparation]
   (let [pending   (unique-pending-index preparation)
         resolver? (when-not pending (resolver-index-active? db preparation))
         store     (:store db)]
     (fn
       ([_ a v]
        (resolve-av-owner db a v pending resolver? (i/av-first-e store a v)))
       ([_ a v stored-eid]
        (resolve-av-owner db a v pending resolver? stored-eid))))))

(defn ea-datoms
  "Resolve current attribute datoms for CAS and retraction preparation."
  [db e a]
  (let [stored (i/slice (:store db) :eav (datom e a v0) (datom e a vmax))]
    (if (resolver-index-active? db)
      (concatv
        (filter d/datom-added
                (.subSet ^SortedSet (:eavt db)
                         (datom e a nil tx0) (datom e a nil txmax)))
        (unshadowed-stored db stored))
      stored)))

(defn e-datoms
  "Resolve current entity datoms for retraction preparation."
  [db e]
  (let [stored (i/e-datoms (:store db) e)]
    (if (resolver-index-active? db)
      (concatv
        (filter d/datom-added
                (.subSet ^SortedSet (:eavt db)
                         (datom e nil nil tx0) (datom e nil nil txmax)))
        (unshadowed-stored db stored))
      stored)))

(defn v-datoms
  "Resolve current incoming references for entity retraction preparation."
  [db e]
  (let [stored (i/v-datoms (:store db) e)]
    (if (resolver-index-active? db)
      (concatv
        (filter d/datom-added
                ;; Reference attributes are always indexed. Seek each
                ;; A/V range instead of scanning unrelated writes.
                (mapcat (fn [a]
                          (.subSet ^SortedSet (:avet db)
                                   (datom e0 a e tx0)
                                   (datom emax a e txmax)))
                        (:db.type/ref (rschema (:store db)))))
        (unshadowed-stored db stored))
      stored)))

(defn attrs-by [db property] ((rschema (:store db)) property))

(defn is-attr?
  ^Boolean [db attr property]
  (contains? (attrs-by db property) attr))

(defn multival?
  ^Boolean [db attr]
  (is-attr? db attr :db.cardinality/many))

(defn multi-value?
  ([db attr value]
   (multi-value? (is-attr? db attr :db.cardinality/many) value))
  ([many? value]
   (and many?
        (or
          (and (some? value)
               (.isArray (class value)))
          (and (coll? value)
               (not (map? value)))))))

(defn ref? ^Boolean [db attr] (is-attr? db attr :db.type/ref))

(defn component? ^Boolean [db attr] (is-attr? db attr :db/isComponent))

(defn tuple-attr? ^Boolean [db attr] (is-attr? db attr :db/tupleAttrs))

(defn tuple-type? ^Boolean [db attr] (is-attr? db attr :db/tupleType))

(defn tuple-types? ^Boolean [db attr] (is-attr? db attr :db/tupleTypes))

(defn tuple-source? ^Boolean [db attr] (is-attr? db attr :db/attrTuples))

(declare entid-strict)

(deftype LookupRefCache [store owner ^HashMap entries])

(def ^:dynamic *lookup-ref-cache* nil)

(defmacro with-lookup-ref-cache
  "Reuse persisted identity reads within one transaction attempt. Always check
  the changing AVET overlay first; retries and nested transactions get a fresh
  cache, and conveyed bindings must not share it with another thread."
  [db & body]
  `(binding [*lookup-ref-cache*
             (LookupRefCache. (:store ~db) (Thread/currentThread) (HashMap.))]
     ~@body))

(defn- immutable-lookup-value?
  [value]
  (or (string? value) (keyword? value) (symbol? value) (number? value)
      (boolean? value) (uuid? value)
      (and (vector? value)
           (every? immutable-lookup-value? value))))

(defn- stored-lookup-ref-eid
  [store attr value ^HashMap entries]
  (if (and entries
           (immutable-lookup-value? value))
    (let [key    [attr value]
          cached (.getOrDefault entries key ::uncached)]
      (if-not (identical? cached ::uncached)
        cached
        (let [eid (i/av-first-e store attr value)]
          (.put entries key eid)
          eid)))
    (i/av-first-e store attr value)))

(defn- lookup-ref-cache-entries
  [store preparation]
  (let [^LookupRefCache cache (when-not preparation *lookup-ref-cache*)]
    (when (and cache
               (identical? store (.-store cache))
               (identical? (Thread/currentThread) (.-owner cache)))
      (.-entries cache))))

(defn lookup-ref-eid
  "Resolve a proven lookup against current pending ownership and native state.
  The ordinary attempt cache holds only native results; pending writes always
  override them. Callers retain lookup syntax and attribute validation."
  [db attr value]
  (let [preparation *batch-prepare*]
    (resolve-av-owner db attr value (unique-pending-index preparation)
                      (resolver-index-active? db preparation)
                      (let [store (:store db)]
                        (stored-lookup-ref-eid
                          store attr value (lookup-ref-cache-entries
                                             store preparation))))))

(defn lookup-ref-reader
  "Capture lookup ownership for one callback-free scalar program under its
  writer."
  [db]
  (let [preparation *batch-prepare*
        pending     (unique-pending-index preparation)
        resolver?   (when-not pending (resolver-index-active? db preparation))
        store       (:store db)
        entries     (when-not preparation (HashMap.))]
    (fn [attr value]
      (resolve-av-owner db attr value pending resolver?
                        (stored-lookup-ref-eid store attr value entries)))))

(defn entid
  [db eid]
  (cond
    (and (integer? eid)
         (not (neg? ^long eid)))
    eid

    (sequential? eid)
    (let [[attr value] eid]
      (cond
        (not= (count eid) 2)
        (vld/validate-lookup-ref-shape eid)

        (not (is-attr? db attr :db/unique))
        (vld/validate-lookup-ref-unique false eid)

        (nil? value)
        nil

        :else
        (lookup-ref-eid db attr value)))

    (keyword? eid)
    (lookup-ref-eid db :db/ident eid)

    :else
    (vld/validate-entity-id-syntax eid)))

(defn entid-strict
  [db eid]
  (let [result (entid db eid)]
    (vld/validate-entity-id-exists result eid)
    result))

(defn entid-some
  [db eid]
  (when eid
    (entid-strict db eid)))

(defn reverse-ref?
  ^Boolean [attr]
  (if (keyword? attr)
    (plan/reverse-ref-attr? attr)
    (do (vld/validate-reverse-ref-attr attr)
        false)))

(defn reverse-ref
  [attr]
  (if (reverse-ref? attr)
    (keyword (namespace attr) (subs (name attr) 1))
    (keyword (namespace attr) (str "_" (name attr)))))

(defn udf-registry
  [x]
  (get (:runtime-opts (meta x)) :udf-registry))

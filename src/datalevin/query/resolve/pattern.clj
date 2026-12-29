;;
;; Copyright (c) Huahai Yang, Nikita Prokopov. All rights reserved.
;; The use and distribution terms for this software are covered by the
;; Eclipse Public License 2.0 (https://opensource.org/license/epl-2-0)
;; which can be found in the file LICENSE at the root of this distribution.
;; By using this software in any fashion, you are agreeing to be bound by
;; the terms of this license.
;; You must not remove this notice, or any other, from this software.
;;
(ns ^:no-doc datalevin.query.resolve.pattern
  "Indexed and collection pattern lookup, bounded probes, and presence
  filtering."
  (:refer-clojure :exclude [assoc])
  (:require
   [datalevin.bits :as b]
   [datalevin.constants :as c]
   [datalevin.datom :as datom]
   [datalevin.db :as db]
   [datalevin.index :as index]
   [datalevin.inline :as inl :refer [assoc]]
   [datalevin.query.optimizer.lookup :as lookup]
   [datalevin.query.optimizer.memo.choice :as mc]
   [datalevin.query.shape :as shape]
   [datalevin.query.predicate :as qpred]
   [datalevin.query.resolve.context :refer [rel-with-attr]]
   [datalevin.relation :as r]
   [datalevin.storage.access :refer [store-lmdb]]
   [datalevin.storage.scan :as scan]
   [datalevin.timeout :as timeout]
   [datalevin.util :as u]
   [datalevin.validate :as vld])
  (:import
   [java.util Set List]
   [datalevin.utl QueryKey QueryKey$KeyMap QueryKey$KeySet]
   [org.eclipse.collections.impl.list.mutable FastList]))

(defn substitute-constant [context pattern-el]
  (when (shape/binding-var? pattern-el)
    (when-some [rel (rel-with-attr context pattern-el)]
      (let [tuples (:tuples rel)]
        (when-some [tuple (first tuples)]
          (when (nil? (fnext tuples))
            (let [idx ((:attrs rel) pattern-el)]
              (if (u/array? tuple)
                (aget ^objects tuple idx)
                (get tuple idx)))))))))

(defn substitute-constants [context pattern]
  (mapv (fn [pattern-el]
          (if (shape/binding-var? pattern-el)
            (let [substituted (substitute-constant context pattern-el)]
              (if (nil? substituted) pattern-el substituted))
            pattern-el))
        pattern))

(defn- compute-rels-bound-values
  "Compute bound values for a variable from context relations."
  [context var]
  (when-some [rel (rel-with-attr context var)]
    (let [^List tuples (:tuples rel)
          n            (.size tuples)]
      (when (> n 1)
        (let [idx ((:attrs rel) var)
              res (QueryKey$KeySet.)]
          (dotimes [i n]
            (timeout/check-every! i timeout/short-mask
              (timeout/assert-time-left))
            (.add res (aget ^objects (.get tuples i) idx)))
          res)))))

(defn- bound-values
  "Extract unique values for a variable from context relations.
   Returns nil if not bound, or a set of values if bound to multiple values.
   Uses :rels-bound-cache volatile for lazy caching within a clause resolution."
  [context var]
  (when (shape/binding-var? var)
    (if-some [cache (:rels-bound-cache context)]
      (let [cached @cache]
        (if (contains? cached var)
          (get cached var)
          (let [result (or (compute-rels-bound-values context var)
                           (get (:delta-bound-values context) var))]
            (vswap! cache assoc var result)
            result)))
      (or (compute-rels-bound-values context var)
          (get (:delta-bound-values context) var)))))

(defn resolve-pattern-lookup-refs [source pattern]
  (if (db/-searchable? source)
    (let [[e a v] pattern
          e'      (if (or (shape/lookup-ref? e) (keyword? e))
                    (db/entid-strict source e)
                    e)
          v'      (if (and v
                           (keyword? a)
                           (db/ref? source a)
                           (or (shape/lookup-ref? v) (keyword? v)))
                    (db/entid-strict source v)
                    v)]
      (subvec [e' a v'] 0 (count pattern)))
    pattern))

(defn resolve-entity-pairs
  [db entity-values]
  (keep-indexed
    (fn [i e]
      (timeout/check-every! i timeout/short-mask (timeout/assert-time-left))
      (cond
        (integer? e)
        (when-not (neg? (long e))
          [e e])

        (or (shape/lookup-ref? e) (keyword? e))
        (when-let [eid (db/entid db e)]
          [e eid])

        :else
        nil))
    entity-values))

;; Amortize cursor setup over medium and large entity domains. Smaller domains
;; still use point probes to avoid sorting and projecting an input batch.

(def ^:const ^long merged-eav-lookup-threshold
  lookup/merged-eav-lookup-threshold)

(def multi-lookup-cheaper? lookup/multi-lookup-cheaper?)

(defn lookup-pattern-multi-entity
  "Perform multiple point lookups for bound entity values.
   More efficient than full table scan when entity is bound to multiple values.
   Large value-producing batches use one merged EAV scan. Wildcard values use
   existence probes and emit one tuple per entity."
  [db pattern entity-pairs v-is-var?]
  (let [[_ a v]         pattern
        a'              (if (keyword? a) a nil)
        v'              (if (or (shape/free-var? v) (= v '_)) nil v)
        existence-only? (or (= v '_) (shape/placeholder? v))
        acc             (FastList.)]
    (cond
      existence-only?
      (let [input (FastList. (count entity-pairs))]
        (doseq [[e eid] entity-pairs]
          (.add input (inl/array e eid)))
        (when-let [^List matches
                   (db/-eav-filter-presence-list db input 1 a')]
          (dotimes [i (.size matches)]
            (let [^objects tuple (.get matches i)]
              (.add acc (inl/array (aget tuple 0)))))))

      (and v-is-var?
           (<= lookup/plain-eav-scan-threshold (count entity-pairs)))
      (let [input (FastList. (count entity-pairs))]
        ;; Keep the original value beside its resolved eid. EAV appends the
        ;; attribute value, after which the resolved eid is projected away.
        ;; This preserves lookup refs (and aliases resolving to the same eid).
        (doseq [[e eid] entity-pairs]
          (.add input (inl/array e eid)))
        (when-let [^List matches
                   (db/-eav-scan-v-list
                     db input 1 [[a' {:skip? false}]])]
          (dotimes [i (.size matches)]
            (let [^objects tuple (.get matches i)]
              (.add acc (inl/array (aget tuple 0) (aget tuple 2)))))))

      :else
      (doseq [[e eid] entity-pairs]
        (let [tuples (db/probe-tuples db [eid a' v'])]
          (when tuples
            (let [^List ts tuples
                  n        (.size ts)]
              (if v-is-var?
                (dotimes [i n]
                  (let [^objects t (.get ts i)]
                    (.add acc (inl/array e (aget t 0)))))
                (when (pos? n)
                  (.add acc (inl/array e)))))))))
    acc))

(defn- integer-representations
  [value]
  (let [n (long value)]
    (cond-> [n]
      (<= Integer/MIN_VALUE n Integer/MAX_VALUE) (conj (int n))
      (<= Short/MIN_VALUE n Short/MAX_VALUE) (conj (short n))
      (<= Byte/MIN_VALUE n Byte/MAX_VALUE) (conj (byte n)))))

(defn- incompatible-numeric-key?
  "After resolving lookup refs, a non-number cannot join a numeric column.
  Keep generic values and custom codecs on their usual lookup paths."
  [value-type value]
  (case value-type
    :db.type/bigint (not (integer? value))
    (:db.type/long :db.type/ref :db.type/double :db.type/float)
    (not (number? value))
    false))

(defn- value-key
  "Compare a bound integer with the decoded bigint key. Keep the original
  binding in the returned tuple so later joins still see the caller's value."
  [value-type value]
  (if (identical? value-type :db.type/bigint) (b/bigint-key value) value))

(defn- key-candidates
  [database [e a v :as pattern]]
  (let [schema (db/-schema database)
        vt     (index/value-type (get schema a))]
    (cond
      (incompatible-numeric-key? vt v) []

      ;; Generic storage retains boxed integer widths in separate encoded
      ;; keys. Enumerate their finite representations to avoid a full scan.
      (and (keyword? a)
           (int? v)
           (= :data vt))
      (distinct (mapcat #(db/probe-search database (assoc pattern 2 %))
                        (integer-representations v)))

      (scan/content-scan? vt v)
      (db/probe-search database (assoc pattern 2 nil))

      (and (nil? e)
           a
           (some? v))
      (do
        (vld/validate-indexed-attr schema a)
        ;; AV entity probes echo the requested value. Decode the candidate
        ;; range so key checks see the stored value, including normalization.
        (db/probe-range database :ave
                        (datom/datom c/e0 a v) (datom/datom c/emax a v)))

      :else (db/probe-search database pattern))))

(defn- lookup-pattern-multi-value
  "Perform multiple AV lookups for bound value variable.
   More efficient than full table scan when value is bound to multiple values.
   Returns tuples in format [e v] or [e] depending on pattern."
  [db pattern value-set e-is-var?]
  (let [[_ a _]    pattern
        value-type (get-in (db/-schema db) [a :db/valueType])
        ref-attr?  (identical? :db.type/ref value-type)
        native?    (db/native-tuples? db)
        acc        (FastList.)]
    (doseq [v value-set]
      (when-some [v' (if (and ref-attr?
                              (or (shape/lookup-ref? v) (keyword? v)))
                       (db/entid db v)
                       (value-key value-type v))]
        (if (and native?
                 (lookup/exact-index-key? value-type v'))
          (let [^List tuples (db/probe-tuples db [nil a v'])]
            (dotimes [i (.size tuples)]
              (.add acc (if e-is-var?
                          (inl/array (aget ^objects (.get tuples i) 0) v)
                          (inl/array v)))))
          (doseq [datom (key-candidates db [nil a v'])
                  :when (QueryKey/equals v' (:v datom))]
            (.add acc (if e-is-var? (inl/array (:e datom) v) (inl/array v)))))))
    acc))

(defn- resolve-value-pairs
  [db attr values]
  (let [value-type (get-in (db/-schema db) [attr :db/valueType])
        ref-attr?  (and (keyword? attr)
                        (db/ref? db attr))]
    (keep-indexed
      (fn [i value]
        (timeout/check-every! i timeout/short-mask (timeout/assert-time-left))
        (cond
          (and ref-attr?
               (or (shape/lookup-ref? value) (keyword? value)))
          (when-some [resolved (db/entid db value)]
            [value resolved])
          (incompatible-numeric-key? value-type value) nil
          :else [value (value-key value-type value)]))
      values)))

(defn- pairs-by-resolved
  [pairs]
  ;; These buckets replace a hash join, so use its Java key equality. A
  ;; Clojure map conflates decimal scales and other distinct numeric keys.
  ;; Build once, then publish read-only to the domain-filtered scan workers.
  (let [buckets (QueryKey$KeyMap.)]
    (dotimes [i (count pairs)]
      (timeout/check-every! i timeout/short-mask (timeout/assert-time-left))
      (let [[original resolved] (nth pairs i)]
        (.put buckets resolved
              (conj (or (.get buckets resolved) []) original))))
    buckets))

(def ^:no-doc bounded-side-cost lookup/bounded-side-cost)
(def ^:private bounded-both-strategy lookup/bounded-both-strategy)

(defn- pair-input-list
  [pairs]
  (let [input (FastList. (count pairs))]
    (doseq [[_ resolved] pairs]
      (.add input (inl/array resolved)))
    input))

(defn- add-bounded-match!
  [^List acc entity-originals value-originals]
  (doseq [entity entity-originals
          value  value-originals]
    (.add acc (inl/array entity value)))
  acc)

(defn lookup-pattern-domain-filtered-entity
  "Scan a set of bound entities once while applying an immutable value-domain
  predicate in the EAV read. This avoids the exact per-entity fan-out probes
  used to choose among the fully generic bounded-both alternatives."
  [db pattern entity-values value-values]
  (let [[_ attr _]   pattern
        entity-pairs (vec (resolve-entity-pairs db entity-values))
        value-pairs  (vec (resolve-value-pairs db attr value-values))
        values       (pairs-by-resolved value-pairs)
        acc          (FastList.)]
    (if (<= merged-eav-lookup-threshold (count entity-pairs))
      (let [input (FastList. (count entity-pairs))
            pred  (qpred/shareable-predicate #(contains? values %))]
        ;; Preserve each original entity binding beside the eid used by EAV.
        ;; The scan appends the matched value, so the eid can be discarded.
        (doseq [[entity eid] entity-pairs]
          (.add input (inl/array entity eid)))
        (when-let [^List matches
                   (db/-eav-scan-v-list
                     db input 1 [[attr {:skip? false :pred pred}]])]
          (dotimes [i (.size matches)]
            (let [^objects tuple (.get matches i)
                  entity         (aget tuple 0)
                  value          (aget tuple 2)]
              (doseq [original (get values value)]
                (.add acc (inl/array entity original)))))))
      (doseq [[entity eid] entity-pairs]
        (when-let [^List tuples (db/probe-tuples db [eid attr nil])]
          (dotimes [i (.size tuples)]
            (let [value (aget ^objects (.get tuples i) 0)]
              (doseq [original (get values value)]
                (.add acc (inl/array entity original))))))))
    acc))

(defn- collect-domain-matches!
  "Restore original value bindings after a scan, optionally restricting
  the entity column to another bound domain."
  [^List acc ^List tuples entities values]
  (when tuples
    (dotimes [i (.size tuples)]
      (let [^objects tuple (.get tuples i)
            entity         (aget tuple 0)]
        (when-let [matches (get values (aget tuple 1))]
          (if entities
            (when-let [originals (get entities entity)]
              (add-bounded-match! acc originals matches))
            (doseq [value matches]
              (.add acc (inl/array entity value))))))))
  acc)

(defn- lookup-pattern-bounded-both
  "Intersect a pattern with bound sets on both entity and value while reading
   only the cheaper indexed side (or one full scan). Unlike a generic lookup
   followed by two hash joins, non-matching tuples are never materialized."
  [db pattern entity-values value-values]
  (let [[_ attr _]   pattern
        entity-pairs (vec (resolve-entity-pairs db entity-values))
        value-pairs  (vec (resolve-value-pairs db attr value-values))
        strategy     (bounded-both-strategy db attr entity-pairs value-pairs)
        entities     (pairs-by-resolved entity-pairs)
        values       (pairs-by-resolved value-pairs)
        acc          (FastList.)]
    (case strategy
      :entity
      (collect-domain-matches!
        acc (db/-eav-scan-v-list db (pair-input-list entity-pairs) 0
                                 [[attr {:skip? false}]])
        entities values)

      :value
      (when-let [^List tuples
                 (lookup-pattern-multi-value db pattern value-values true)]
        (dotimes [i (.size tuples)]
          (let [^objects tuple   (.get tuples i)
                entity-originals (get entities (aget tuple 0))]
            (when entity-originals
              (add-bounded-match! acc entity-originals [(aget tuple 1)])))))

      :full
      (collect-domain-matches! acc (db/-search-tuples db [nil attr nil])
                               entities values))
    acc))

(declare lookup-pattern-coll)

(defn- lookup-overlay
  [context database pattern entity-values]
  (let [pattern  (resolve-pattern-lookup-refs
                   database (substitute-constants context pattern))
        entity   (first pattern)
        entities (or entity-values
                     (when-not (or (shape/free-var? entity) (= entity '_))
                       [entity]))
        datoms   (if entities
                   (for [[entity eid] (resolve-entity-pairs database entities)
                         datom        (db/-e-datoms database eid)]
                     [entity (:a datom) (:v datom)])
                   (for [datom
                         (db/-search
                           database
                           (mapv
                             #(when-not (or (shape/free-var? %)
                                            (= % '_)) %)
                             (if (QueryKey/containsBytes (nth pattern 2 nil))
                               (assoc pattern 2 '_)
                               pattern)))]
                     [(:e datom) (:a datom) (:v datom)]))]
    (lookup-pattern-coll datoms pattern)))

(defn- pattern-columns
  "Keep original positions when a lookup restores the bound columns."
  [pattern]
  (into {} (keep-indexed #(when (shape/binding-var? %2) [%2 %1])) pattern))

(defn- lookup-bound-value
  "Use the index for candidates, then check the stored value as a join key.
  An index can normalize a bound value (for example signed floating zero);
  removing its column without checking would lose the binding's equality."
  [context database pattern search-pattern entity-values value]
  (let [[_ attr operand]        search-pattern
        value-type              (get-in (db/-schema database)
                                        [attr :db/valueType])
        resolved-value          (value-key value-type operand)
        original-entity         (first pattern)
        bound-entity            (substitute-constant context original-entity)
        entities                (if entity-values
                                  (resolve-entity-pairs database entity-values)
                                  [[bound-entity (first search-pattern)]])
        exact?
        (and (db/native-tuples? database)
             (lookup/exact-index-key? value-type resolved-value))
        rows                    (FastList.)]
    (if (and entity-values
             (keyword? attr)
             (db/native-tuples? database))
      ;; A scalar value is a one-element domain. Retain the bounded-side cost
      ;; choice instead of issuing one EAV probe for every input entity.
      (let [^List tuples ((if (get-in (db/-schema database) [attr :db/noindex])
                            lookup-pattern-domain-filtered-entity
                            lookup-pattern-bounded-both)
                          database [original-entity attr (nth pattern 2)]
                          entity-values [value])]
        (dotimes [i (.size tuples)]
          (let [^objects tuple (.get tuples i)]
            (.add rows (inl/array (aget tuple 0) attr (aget tuple 1))))))
      (doseq [[original eid] entities]
        (if exact?
          (when-let [^List tuples
                     (db/probe-tuples database (assoc search-pattern 0 eid))]
            (dotimes [i (.size tuples)]
              (.add rows (inl/array
                           (if (some? original) original
                               (aget ^objects (.get tuples i) 0))
                           attr value))))
          (doseq [datom (key-candidates database (assoc search-pattern 0 eid))
                  :when (QueryKey/equals resolved-value (:v datom))]
            (.add rows (inl/array
                         (if (some? original) original (:e datom))
                         (:a datom) value))))))
    (r/relation! (pattern-columns pattern) rows)))

(defn- lookup-same-entity-value
  "A repeated variable is an equality check, even when a previous producer
  supplied several possible entities. Keep the original binding for joins."
  [db e attr entity-values]
  (if entity-values
    (let [input (FastList.)
          fidx  (if (db/ref? db attr) 1 0)]
      (doseq [[original eid] (resolve-entity-pairs db entity-values)]
        (.add input (inl/array original eid)))
      (r/relation! {e 0}
                   (db/-eav-scan-v-list
                     db input 1 [[attr {:skip? true :fidx fidx}]])))
    (let [tuples (db/-search-tuples db [nil attr nil])]
      (r/relation! {e 0}
                   (when tuples
                     (r/select-tuples
                       (fn [^objects t] (QueryKey/equiv (aget t 0) (aget t 1)))
                       tuples))))))

(defn- lookup-value-postings
  "Restore the attribute column omitted by each fixed AVE lookup."
  [db pattern attrs value]
  (let [schema (db/-schema db)
        rows   (FastList.)
        bound? (shape/binding-var? (nth pattern 2))]
    (scan/visit-ave-postings
      (store-lmdb (:store db)) attrs identity
      (fn [attr]
        (let [props (schema attr)]
          (b/indexable nil (:db/aid props) value (:db/valueType props) c/g0)))
      timeout/assert-time-left
      (fn [attr eid]
        (.add rows (if bound?
                     (inl/array eid attr value)
                     (inl/array eid attr)))))
    (r/relation! (pattern-columns pattern) rows)))

(defn lookup-pattern-db
  [context db pattern]
  (let [[e a v]           pattern
        ;; Only the original pattern has syntax. A bound symbol is data.
        search-pattern    (delay
                            (resolve-pattern-lookup-refs
                              db (mapv (fn [term]
                                         (if (or (shape/free-var? term)
                                                 (= term '_))
                                           (substitute-constant context term)
                                           term))
                                       pattern)))
        bound-value       (when (shape/binding-var? v)
                            (substitute-constant context v))
        entity-values     (when (and (shape/binding-var? e)
                                     (keyword? a))
                            (bound-values context e))
        value-values      (when (and (shape/binding-var? e)
                                     (shape/binding-var? v)
                                     (not= e v)
                                     (keyword? a))
                            (bound-values context v))
        unindexed?        (get-in (db/-schema db) [a :db/noindex])

        ;; An unindexed attribute is readable only from an EAV-bound entity.
        ;; Validate bound attribute variables too, before a generic wildcard
        ;; lookup could turn them into an unrestricted scan.
        _
        (when (and (nil? entity-values)
                   (nil? (first @search-pattern)))
          (if (shape/binding-var? a)
            (when-let [rel (rel-with-attr context a)]
              (doseq [tuple (:tuples rel)]
                (vld/validate-indexed-attr
                  (db/-schema db) (nth tuple ((:attrs rel) a)))))
            (vld/validate-indexed-attr (db/-schema db) a)))

        value-attrs       (when (and (not (keyword? a))
                                     (nil? (first @search-pattern))
                                     (nil? (second @search-pattern))
                                     (some? (nth @search-pattern 2 nil)))
                            (lookup/value-attributes db @search-pattern
                                                     (bound-values context a)))
        use-bounded-both? (and entity-values
                               value-values)
        range-first       (:range-first-bound-pattern context)
        range-domain?     (and use-bounded-both?
                               (identical? db (:source range-first))
                               (= pattern (:pattern range-first))
                               (<= merged-eav-lookup-threshold
                                   (.size ^Set entity-values)))]
    (cond
      value-attrs
      (lookup-value-postings db pattern value-attrs (nth @search-pattern 2))

      (some? bound-value)
      (lookup-bound-value
        context db pattern @search-pattern entity-values bound-value)

      (not (db/native-tuples? db))
      (lookup-overlay context db pattern entity-values)

      (and (= e v)
           (shape/binding-var? e))
      (if (keyword? a)
        (lookup-same-entity-value db e a entity-values)
        (lookup-overlay context db pattern entity-values))

      use-bounded-both?
      (r/relation! {e 0, v 1}
                   ((cond
                      unindexed? lookup-pattern-domain-filtered-entity
                      range-domain?
                      (mc/prefer :range-domain
                                 lookup-pattern-domain-filtered-entity
                                 lookup-pattern-bounded-both)
                      :else lookup-pattern-bounded-both)
                    db pattern entity-values value-values))

      (and entity-values
           (or unindexed?
               (lookup/probe? db @search-pattern (.size ^Set entity-values))))
      (let [resolved-pattern (resolve-pattern-lookup-refs db pattern)
            entity-pairs     (vec (resolve-entity-pairs db entity-values))
            v-resolved       (nth resolved-pattern 2 nil)
            v-is-var?        (and (or (nil? v-resolved)
                                      (shape/free-var? v-resolved)
                                      (= v-resolved '_))
                                  (not (shape/placeholder? v-resolved)))
            attrs            (if (shape/binding-var? v)
                               {e 0, v 1}
                               {e 0})]
        (r/relation! attrs
                     (lookup-pattern-multi-entity
                       db resolved-pattern entity-pairs v-is-var?)))

      (and value-values
           (not unindexed?)
           (lookup/probe? db @search-pattern (.size ^Set value-values)))
      (let [e-is-var? (shape/binding-var? e)
            attrs     (if e-is-var?
                        {e 0, v 1}
                        {v 0})]
        (r/relation! attrs
                     (lookup-pattern-multi-value
                       db pattern value-values e-is-var?)))

      ;; A plain hash join compares the original integer representations.
      ;; Use the same resolved keys as indexed probes when a scan is cheaper.
      (and value-values
           (= :db.type/bigint (get-in (db/-schema db) [a :db/valueType])))
      (let [pairs  (vec (resolve-value-pairs db a value-values))
            values (pairs-by-resolved pairs)
            tuples (db/-search-tuples db [nil a nil])]
        (r/relation! {e 0, v 1}
                     (collect-domain-matches! (FastList.) tuples nil values)))

      :else
      (let [search-pattern @search-pattern]
        (r/relation! (let [idxs (volatile! {})
                           i    (volatile! 0)]
                       (mapv (fn [p sp]
                               (when (nil? sp)
                                 (when (shape/binding-var? p)
                                   (vswap! idxs assoc p @i))
                                 (vswap! i u/long-inc)))
                             pattern search-pattern)
                       @idxs)
                     (db/-search-tuples db search-pattern))))))

(defn- integer-tuple-column?
  [^List tuples ^long idx]
  (let [n (.size tuples)]
    (loop [i (long 0)]
      (or (== i n)
          (and (integer? (aget ^objects (.get tuples (int i)) idx))
               (recur (u/long-inc i)))))))

(defn filter-bound-entity-presence
  "Apply `[?e :attr _]` directly to the relation that binds `?e`. This is an
  indexed semi-join: it preserves every matching input tuple without building
  and joining a separate one-column relation."
  [context db pattern]
  (let [[e a v]        pattern
        presence-only? (and (= 3 (count pattern))
                            (or (= v '_) (shape/placeholder? v)))
        rel            (when (shape/binding-var? e) (rel-with-attr context e))
        ^List tuples   (when (and presence-only?
                                  rel
                                  (keyword? a)
                                  (contains? (db/-schema db) a))
                         (:tuples rel))
        eid-idx        (when tuples (long ((:attrs rel) e)))
        bound-count    (when tuples (.size tuples))]
    (when (and bound-count
               (db/native-tuples? db)
               (> ^long bound-count 1)
               (integer-tuple-column? tuples eid-idx)
               (or (get-in (db/-schema db) [a :db/noindex])
                   (lookup/probe? db [nil a nil] (long bound-count))))
      (let [tuples   (db/-eav-filter-presence-list db tuples eid-idx a)
            filtered (assoc rel :tuples tuples)]
        (assoc context :rels
               (mapv #(if (identical? % rel) filtered %)
                     (:rels context)))))))

(defn matches-pattern?
  [pattern tuple]
  (let [n (min (count pattern) (count tuple))]
    (loop [i 0]
      (if (< i n)
        (let [t (nth tuple i)
              p (nth pattern i)]
          (cond
            (= p '_) (recur (unchecked-inc i))
            (shape/free-var? p)
            (let [first-idx (.indexOf ^List pattern p)]
              (if (or (= first-idx i)
                      (QueryKey/equiv t (nth tuple first-idx)))
                (recur (unchecked-inc i))
                false))
            (QueryKey/equiv t p) (recur (unchecked-inc i))
            :else false))
        true))))

(defn lookup-pattern-coll
  [coll pattern]
  (r/relation! (into {}
                     (filter (fn [[s _]] (shape/binding-var? s)))
                     (map vector pattern (range)))
               (u/map-fl to-array
                         (filterv #(matches-pattern? pattern %) coll))))

(defn lookup-pattern-coll-controlled
  "Match already owned collection rows with explicit cancellation and output
  admission. Project only declared positions, keeping duplicate witnesses and
  the ordinary collection matcher's repeated-variable/constant equality.
  literal-values escapes parser constants that look like pattern syntax.
  key-values and key-equalities select exact required-input partitions of a
  rule relation after ordinary predicate matching."
  [coll pattern {:keys [check! admit-row! invalid! columns positions
                        literal-values key-values key-equalities]}]
  (let [indexes  (int-array positions)
        last-idx (long (reduce max -1 positions))
        rows     (FastList.)]
    (doseq [tuple coll]
      (check!)
      (when (and (matches-pattern? pattern tuple)
                 (every?
                   (fn [[^long index constant]]
                     (check!)
                     (or (>= index (count tuple))
                         (QueryKey/equiv constant (nth tuple index))))
                   literal-values)
                 (every?
                   (fn [[^long index constant]]
                     (check!)
                     (and (< index (count tuple))
                          (QueryKey/equals constant (nth tuple index))))
                   key-values)
                 (every?
                   (fn [[^long a ^long b]]
                     (check!)
                     (and (< a (count tuple))
                          (< b (count tuple))
                          (QueryKey/equals (nth tuple a) (nth tuple b))))
                   key-equalities))
        (when (>= last-idx (count tuple)) (invalid!))
        (admit-row!)
        (.add rows (r/project-tuple tuple indexes))))
    (r/relation! (zipmap columns (range)) rows)))

(defn lookup-pattern
  [context source pattern]
  (if (db/-searchable? source)
    (lookup-pattern-db context source pattern)
    (lookup-pattern-coll source pattern)))

(defn dynamic-lookup-attrs
  [source pattern]
  (let [[e a v] pattern]
    (cond-> #{}
      (shape/binding-var? e)   (conj e)
      (and (shape/binding-var? v)
           (not (shape/binding-var? a))
           (db/ref? source a)) (conj v))))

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
   [datalevin.constants :as c]
   [datalevin.datom :as datom]
   [datalevin.db :as db]
   [datalevin.index :as index]
   [datalevin.inline :refer [assoc]]
   [datalevin.query.shape :as shape]
   [datalevin.query.predicate :as qpred]
   [datalevin.query.resolve.context :refer [rel-with-attr]]
   [datalevin.relation :as r]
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

(defn- check-domain-deadline!
  [^long i]
  (when (zero? (bit-and i 255))
    (timeout/assert-time-left)))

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
            (check-domain-deadline! i)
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
      (check-domain-deadline! i)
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

;; Guardrail against pathological per-key work. Within this limit, the cost
;; comparison below chooses between indexed probes and a full scan.

(def ^:const ^long multi-lookup-safety-limit 1000000)

;; Amortize cursor setup over medium and large entity domains. Smaller domains
;; still use point probes to avoid sorting and projecting an input batch.

(def ^:const ^long merged-eav-lookup-threshold 256)

(def ^:dynamic *range-first-domain-filter?*
  "Apply the bound value filter during a scan driven by an indexed range."
  true)

(defn- estimate-multi-lookup-output
  ^long [^long bound-count ^long scan-count]
  (long
    (min scan-count
         (Math/ceil (* (double bound-count)
                       (double c/magic-link-ratio))))))

(defn- estimate-multi-lookup-cost
  ^double [^long bound-count ^long output-count]
  (let [bound  (double bound-count)
        output (double output-count)]
    (+ (* bound (double c/magic-cost-link-probe))
       (* output (double c/magic-cost-link-retrieval))
       (* (+ bound output) (double c/magic-cost-hash-join)))))

(defn- estimate-full-lookup-cost
  ^double [^long bound-count ^long scan-count]
  (let [bound (double bound-count)
        scan  (double scan-count)]
    (+ (* scan (double c/magic-cost-init-scan-e))
       (* (+ bound scan) (double c/magic-cost-hash-join)))))

(defn multi-lookup-cheaper?
  [^long bound-count ^long scan-count]
  (and (pos? bound-count)
       (<= bound-count multi-lookup-safety-limit)
       (< (estimate-multi-lookup-cost
            bound-count
            (estimate-multi-lookup-output bound-count scan-count))
          (estimate-full-lookup-cost bound-count scan-count))))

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
          (.add input (object-array [e eid])))
        (when-let [^List matches
                   (db/-eav-filter-presence-list db input 1 a')]
          (dotimes [i (.size matches)]
            (let [^objects tuple (.get matches i)]
              (.add acc (object-array [(aget tuple 0)]))))))

      (and v-is-var?
           (<= merged-eav-lookup-threshold (count entity-pairs)))
      (let [input (FastList. (count entity-pairs))]
        ;; Keep the original value beside its resolved eid. EAV appends the
        ;; attribute value, after which the resolved eid is projected away.
        ;; This preserves lookup refs (and aliases resolving to the same eid).
        (doseq [[e eid] entity-pairs]
          (.add input (object-array [e eid])))
        (when-let [^List matches
                   (db/-eav-scan-v-list
                     db input 1 [[a' {:skip? false}]])]
          (dotimes [i (.size matches)]
            (let [^objects tuple (.get matches i)]
              (.add acc (object-array [(aget tuple 0) (aget tuple 2)]))))))

      :else
      (doseq [[e eid] entity-pairs]
        (let [tuples (db/-search-tuples db [eid a' v'])]
          (when tuples
            (let [^List ts tuples
                  n        (.size ts)]
              (if v-is-var?
                (dotimes [i n]
                  (let [^objects t (.get ts i)
                        result     (object-array 2)]
                    (aset result 0 e)
                    (aset result 1 (aget t 0))
                    (.add acc result)))
                (when (pos? n)
                  (.add acc (object-array [e])))))))))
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
  (and (not (number? value))
       (case value-type
         (:db.type/long :db.type/ref :db.type/double :db.type/float) true
         false)))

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
      (distinct (mapcat #(db/-search database (assoc pattern 2 %))
                        (integer-representations v)))

      (scan/content-scan? vt v)
      (db/-search database (assoc pattern 2 nil))

      (and (nil? e)
           a
           (some? v))
      (do
        (vld/validate-indexed-attr schema a)
        ;; AV entity probes echo the requested value. Decode the candidate
        ;; range so key checks see the stored value, including normalization.
        (db/-range-datoms database :ave
                          (datom/datom c/e0 a v) (datom/datom c/emax a v)))

      :else (db/-search database pattern))))

(defn- exact-index-key?
  "Whether an indexed probe preserves this bound key without decoding it.
  Keep representation-sensitive and generic values on the checked path."
  [value-type value]
  (case value-type
    (:db.type/long :db.type/ref) (int? value)
    :db.type/boolean (instance? Boolean value)
    false))

(defn- lookup-pattern-multi-value
  "Perform multiple AV lookups for bound value variable.
   More efficient than full table scan when value is bound to multiple values.
   Returns tuples in format [e v] or [e] depending on pattern."
  [db pattern value-set e-is-var?]
  (let [[_ a _]    pattern
        value-type (get-in (db/-schema db) [a :db/valueType])
        ref-attr?  (identical? :db.type/ref value-type)
        native?    (not (db/pending-tx-cache? db))
        acc        (FastList.)]
    (doseq [v value-set]
      (when-some [v' (if (and ref-attr?
                              (or (shape/lookup-ref? v) (keyword? v)))
                       (db/entid db v)
                       v)]
        (if (and native?
                 (exact-index-key? value-type v'))
          (let [^List tuples (db/-search-tuples db [nil a v'])]
            (dotimes [i (.size tuples)]
              (.add acc (object-array
                          (if e-is-var?
                            [(aget ^objects (.get tuples i) 0) v]
                            [v])))))
          (doseq [datom (key-candidates db [nil a v'])
                  :when (QueryKey/equals v' (:v datom))]
            (.add acc (object-array (if e-is-var? [(:e datom) v] [v])))))))
    acc))

(defn- resolve-value-pairs
  [db attr values]
  (let [value-type (get-in (db/-schema db) [attr :db/valueType])
        ref-attr?  (and (keyword? attr)
                        (db/ref? db attr))]
    (keep-indexed
      (fn [i value]
        (check-domain-deadline! i)
        (cond
          (and ref-attr?
               (or (shape/lookup-ref? value) (keyword? value)))
          (when-some [resolved (db/entid db value)]
            [value resolved])
          (incompatible-numeric-key? value-type value) nil
          :else [value value]))
      values)))

(defn- pairs-by-resolved
  [pairs]
  ;; These buckets replace a hash join, so use its Java key equality. A
  ;; Clojure map conflates decimal scales and other distinct numeric keys.
  ;; Build once, then publish read-only to the domain-filtered scan workers.
  (let [buckets (QueryKey$KeyMap.)]
    (dotimes [i (count pairs)]
      (check-domain-deadline! i)
      (let [[original resolved] (nth pairs i)]
        (.put buckets resolved
              (conj (or (.get buckets resolved) []) original))))
    buckets))

(defn- bounded-side-cost
  "The lookup cost, or a lower bound already above the competing cost."
  ^double [db patterns ^long probes ^double competing-cost]
  (loop [remaining (seq patterns)
         total     (long 0)]
    (timeout/assert-time-left)
    (let [cost (estimate-multi-lookup-cost probes total)]
      (if (and remaining
               (< total Long/MAX_VALUE)
               (<= cost competing-cost))
        (let [n (long (db/-count db (first remaining)))]
          (recur (next remaining) (+ total (min n (- Long/MAX_VALUE total)))))
        cost))))

(defn- bounded-both-strategy
  [db attr entity-pairs value-pairs]
  (timeout/assert-time-left)
  (let [entity-count  (long (count entity-pairs))
        value-count   (long (count value-pairs))
        scan-count    (long (db/-count db [nil attr nil]))
        scan-cost     (estimate-full-lookup-cost
                        (+ entity-count value-count) scan-count)
        entity-cost
        (when (<= entity-count multi-lookup-safety-limit)
          (if (identical? :db.cardinality/many
                          (get-in (db/-schema db) [attr :db/cardinality]))
            (bounded-side-cost db
                               (map (fn [[_ e]] [e attr nil]) entity-pairs)
                               entity-count scan-cost)
            ;; Cardinality-one EAV lookups emit at most one value per entity.
            (estimate-multi-lookup-cost entity-count entity-count)))
        entity-wins?  (and entity-cost (<= (double entity-cost) scan-cost))
        best-cost     (if entity-wins? (double entity-cost) scan-cost)
        value-cost
        (when (<= value-count multi-lookup-safety-limit)
          (bounded-side-cost db
                             (map (fn [[_ v]] [nil attr v]) value-pairs)
                             value-count best-cost))]
    (timeout/assert-time-left)
    ;; Keep the existing tie preference for value, then entity, then scan.
    (cond
      (and value-cost (<= (double value-cost) best-cost)) :value
      entity-wins? :entity
      :else :full)))

(defn- pair-input-list
  [pairs]
  (let [input (FastList. (count pairs))]
    (doseq [[_ resolved] pairs]
      (.add input (object-array [resolved])))
    input))

(defn- add-bounded-match!
  [^List acc entity-originals value-originals]
  (doseq [entity entity-originals
          value  value-originals]
    (.add acc (object-array [entity value])))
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
          (.add input (object-array [entity eid])))
        (when-let [^List matches
                   (db/-eav-scan-v-list
                     db input 1 [[attr {:skip? false :pred pred}]])]
          (dotimes [i (.size matches)]
            (let [^objects tuple (.get matches i)
                  entity         (aget tuple 0)
                  value          (aget tuple 2)]
              (doseq [original (get values value)]
                (.add acc (object-array [entity original])))))))
      (doseq [[entity eid] entity-pairs]
        (when-let [^List tuples (db/-search-tuples db [eid attr nil])]
          (dotimes [i (.size tuples)]
            (let [value (aget ^objects (.get tuples i) 0)]
              (doseq [original (get values value)]
                (.add acc (object-array [entity original]))))))))
    acc))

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
      (when-let [^List tuples
                 (db/-eav-scan-v-list
                   db (pair-input-list entity-pairs) 0
                   [[attr {:skip? false}]])]
        (dotimes [i (.size tuples)]
          (let [^objects tuple   (.get tuples i)
                entity-originals (get entities (aget tuple 0))
                value-originals  (get values (aget tuple 1))]
            (when (and entity-originals
                       value-originals)
              (add-bounded-match! acc entity-originals value-originals)))))

      :value
      (when-let [^List tuples
                 (lookup-pattern-multi-value db pattern value-values true)]
        (dotimes [i (.size tuples)]
          (let [^objects tuple   (.get tuples i)
                entity-originals (get entities (aget tuple 0))]
            (when entity-originals
              (add-bounded-match! acc entity-originals [(aget tuple 1)])))))

      :full
      (when-let [^List tuples (db/-search-tuples db [nil attr nil])]
        (dotimes [i (.size tuples)]
          (let [^objects tuple   (.get tuples i)
                entity-originals (get entities (aget tuple 0))
                value-originals  (get values (aget tuple 1))]
            (when (and entity-originals
                       value-originals)
              (add-bounded-match! acc entity-originals value-originals))))))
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

(defn- lookup-bound-value
  "Use the index for candidates, then check the stored value as a join key.
  An index can normalize a bound value (for example signed floating zero);
  removing its column without checking would lose the binding's equality."
  [context database pattern search-pattern entity-values value]
  (let [[_ attr resolved-value] search-pattern
        original-entity         (first pattern)
        bound-entity            (substitute-constant context original-entity)
        entities                (if entity-values
                                  (resolve-entity-pairs database entity-values)
                                  [[bound-entity (first search-pattern)]])
        exact?
        (and (not (db/pending-tx-cache? database))
             (exact-index-key?
               (get-in (db/-schema database) [attr :db/valueType])
               resolved-value))
        rows                    (FastList.)]
    (if (and entity-values
             (keyword? attr)
             (not (db/pending-tx-cache? database)))
      ;; A scalar value is a one-element domain. Retain the bounded-side cost
      ;; choice instead of issuing one EAV probe for every input entity.
      (let [^List tuples ((if (get-in (db/-schema database) [attr :db/noindex])
                            lookup-pattern-domain-filtered-entity
                            lookup-pattern-bounded-both)
                          database [original-entity attr (nth pattern 2)]
                          entity-values [value])]
        (dotimes [i (.size tuples)]
          (let [^objects tuple (.get tuples i)]
            (.add rows (object-array [(aget tuple 0) attr (aget tuple 1)])))))
      (doseq [[original eid] entities]
        (if exact?
          (when-let [^List tuples
                     (db/-search-tuples database (assoc search-pattern 0 eid))]
            (dotimes [i (.size tuples)]
              (.add rows (object-array
                           [(if (some? original) original
                                (aget ^objects (.get tuples i) 0))
                            attr value]))))
          (doseq [datom (key-candidates database (assoc search-pattern 0 eid))
                  :when (QueryKey/equals resolved-value (:v datom))]
            (.add rows (object-array
                         [(if (some? original) original (:e datom))
                          (:a datom) value]))))))
    (r/relation! (into {}
                       (keep-indexed #(when (shape/binding-var? %2) [%2 %1]))
                       pattern)
                 rows)))

(defn- lookup-same-entity-value
  "A repeated variable is an equality check, even when a previous producer
  supplied several possible entities. Keep the original binding for joins."
  [db e attr entity-values]
  (if entity-values
    (let [input (FastList.)
          fidx  (if (db/ref? db attr) 1 0)]
      (doseq [[original eid] (resolve-entity-pairs db entity-values)]
        (.add input (object-array [original eid])))
      (r/relation! {e 0}
                   (db/-eav-scan-v-list
                     db input 1 [[attr {:skip? true :fidx fidx}]])))
    (let [tuples (db/-search-tuples db [nil attr nil])]
      (r/relation! {e 0}
                   (when tuples
                     (r/select-tuples
                       (fn [^objects t] (QueryKey/equiv (aget t 0) (aget t 1)))
                       tuples))))))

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
        scan-count        (delay (long (db/-count db @search-pattern)))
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

        use-bounded-both? (and entity-values
                               value-values)
        range-first       (:range-first-bound-pattern context)
        range-domain?     (and *range-first-domain-filter?*
                               use-bounded-both?
                               (identical? db (:source range-first))
                               (= pattern (:pattern range-first))
                               (<= merged-eav-lookup-threshold
                                   (.size ^Set entity-values)))
        use-entity-multi? (and (not use-bounded-both?)
                               entity-values
                               (not= e v)
                               (or unindexed?
                                   (multi-lookup-cheaper?
                                     (long (.size ^Set entity-values))
                                     @scan-count)))
        use-value-multi?  (and (not use-bounded-both?)
                               (not unindexed?)
                               value-values
                               (multi-lookup-cheaper?
                                 (long (.size ^Set value-values))
                                 @scan-count))]
    (cond
      (some? bound-value)
      (lookup-bound-value
        context db pattern @search-pattern entity-values bound-value)

      (db/pending-tx-cache? db)
      (lookup-overlay context db pattern entity-values)

      (and (= e v)
           (shape/binding-var? e))
      (if (keyword? a)
        (lookup-same-entity-value db e a entity-values)
        (lookup-overlay context db pattern entity-values))

      use-bounded-both?
      (r/relation! {e 0, v 1}
                   ((if (or unindexed? range-domain?)
                      lookup-pattern-domain-filtered-entity
                      lookup-pattern-bounded-both)
                    db pattern entity-values value-values))

      use-entity-multi?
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

      use-value-multi?
      (let [e-is-var? (shape/binding-var? e)
            attrs     (if e-is-var?
                        {e 0, v 1}
                        {v 0})]
        (r/relation! attrs
                     (lookup-pattern-multi-value
                       db pattern value-values e-is-var?)))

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
               (not (db/pending-tx-cache? db))
               (> ^long bound-count 1)
               (integer-tuple-column? tuples eid-idx)
               (or (get-in (db/-schema db) [a :db/noindex])
                   (multi-lookup-cheaper?
                     (long bound-count)
                     (long (db/-count db [nil a nil])))))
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
  (let [rows (FastList.)]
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
        (when (some #(>= (long %) (count tuple)) positions) (invalid!))
        (admit-row!)
        (.add rows (object-array (mapv #(nth tuple %) positions)))))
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

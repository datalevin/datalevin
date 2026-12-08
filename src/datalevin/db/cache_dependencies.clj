;;
;; Copyright (c) Huahai Yang. All rights reserved.
;; The use and distribution terms for this software are covered by the
;; Eclipse Public License 2.0 (https://opensource.org/license/epl-2-0)
;; which can be found in the file LICENSE at the root of this distribution.
;; By using this software in any fashion, you are agreeing to be bound by
;; the terms of this license.
;; You must not remove this notice, or any other, from this software.
;;
(ns ^:no-doc datalevin.db.cache-dependencies
  "Select cached reads affected by a committed set of datoms."
  (:require
   [datalevin.datom :as d]
   [datalevin.db.range-cache :as range-cache]
   [datalevin.interface :refer [schema]]
   [datalevin.query.shape :as shape]
   [datalevin.storage])
  (:import
   [datalevin.datom Datom]
   [datalevin.storage Store]
   [datalevin.utl LRUCache]))

(defn cache-key-pattern
  [k]
  (or (:datalevin.db/index-pattern (meta k)) k))

(defn tx-touch-summary
  ([tx-data] (tx-touch-summary tx-data true true nil))
  ([tx-data ^LRUCache cache]
   ;; The caller holds the cache monitor through dependency inspection,
   ;; summarization and removal, excluding newly published dependencies.
   (tx-touch-summary
     tx-data (.hasDependency cache :datalevin.db/all-values)
     (or (.hasDependencyGroup cache :datalevin.db/attribute-value)
         (.hasDependencyGroup cache :datalevin.db/value-filter))
     cache))
  ([tx-data all-values? attribute-values? ^LRUCache cache]
   (loop [datoms         (seq tx-data)
          eids           (transient #{})
          attrs          (transient #{})
          values         (when all-values? (LRUCache/dependencySet))
          values-by-attr nil]
     (if-let [^Datom datom (first datoms)]
       (let [e (.-e datom)
             a (.-a datom)
             v (.-v datom)
             bucket
             (when attribute-values?
               (or (get values-by-attr a)
                   ;; Consult the dependency index once per new touched
                   ;; attribute. Needed buckets still deduplicate eagerly.
                   (when (and (not (contains? attrs a))
                              (or (nil? cache)
                                  (.hasDependencyGroup
                                    cache :datalevin.db/attribute-value a)
                                  (.hasDependencyGroup
                                    cache :datalevin.db/value-filter a)))
                     (LRUCache/dependencySet))))]
         (when values (.add ^java.util.Set values v))
         (recur (next datoms) (conj! eids e) (conj! attrs a)
                values
                (if bucket
                  (do
                    (.add ^java.util.Set bucket v)
                    (assoc! (or values-by-attr (transient {})) a bucket))
                  values-by-attr)))
       {:eids   (persistent! eids)
        :attrs  (persistent! attrs)
        :values (or values #{})
        :values-by-attr
        (if values-by-attr
          (persistent! values-by-attr)
          {})}))))

(defn- tx-affects-pattern?
  [{:keys [eids attrs values values-by-attr]} e a v]
  (and (or (nil? e) (contains? eids e))
       (or (nil? a) (contains? attrs a))
       (or (nil? v)
           (let [vs (if (nil? a) values (get values-by-attr a #{}))]
             ;; Stored datoms decode fresh arrays, so identity-based set
             ;; membership cannot invalidate a cached byte-value lookup.
             (if (bytes? v)
               (boolean (some #(d/value-equal? v %) vs))
               (contains? vs v))))))

(defn- unresolved-entid? [x] (or (shape/lookup-ref? x) (keyword? x)))

(defn- unresolved-pattern?
  [e v]
  (or (unresolved-entid? e)
      (unresolved-entid? v)))

(defn- index-components->pattern
  [index c1 c2 c3]
  (case index
    :eav [c1 c2 c3]
    :ave [c3 c1 c2]
    nil))

(defn- tx-affects-attrs-v?
  [{:keys [attrs]} attrs-v]
  (boolean
    (some
      (fn [av]
        (if (sequential? av)
          (contains? attrs (first av))
          (contains? attrs av)))
      attrs-v)))

(defn- exact-cache-value?
  "Whether an exact pattern value can own a value-level dependency bucket.
   Immutable values have stable equality and hashing; ranges, lookup refs and
   mutable containers stay on their broader attribute bucket."
  [v]
  (or (string? v)
      (number? v)
      (boolean? v)
      (symbol? v)
      (uuid? v)
      (and (vector? v)
           (every? exact-cache-value? v))))

(defn- pattern-cache-dependencies
  ([e a v] (pattern-cache-dependencies e a v true))
  ([e a v exact?]
   (let [unresolved?   (unresolved-pattern? e v)
         value-bucket? (and (not unresolved?)
                            (nil? e)
                            exact?
                            (some? a)
                            (exact-cache-value? v))
         deps          (cond
                         unresolved? [:datalevin.db/all]
                         (some? e) [[:datalevin.db/entity e]]
                         value-bucket? [[:datalevin.db/attribute-value a v]]
                         (some? a) [[:datalevin.db/attribute a]]
                         :else [:datalevin.db/all])]
     ;; These tokens describe precise-filter requirements, not candidates.
     ;; Entity and mutable-value buckets also need values for exact matching.
     (if (and exact?
              (not unresolved?)
              (some? v))
       (if (some? a)
         (if value-bucket?
           deps
           (conj deps [:datalevin.db/value-filter a nil]))
         (conj deps :datalevin.db/all-values))
       deps))))

(defn cache-key-dependencies
  "Candidate buckets, computed once when a key enters the LRU. Exact immutable
  patterns bucket by attribute and value; ranges, unresolved patterns and
  mutable values stay on their coarser attribute/entity/all bucket. Exact
  invalidation still checks the key. Fixed-entity native ranges use the entity
  index locally; remote range invalidation and broader ranges stay
  conservative."
  [k]
  (if (and (vector? k)
           (keyword? (first k)))
    (case (first k)
      (:search :search-tuples :first :count)
      (let [[_ e a v] k] (pattern-cache-dependencies e a v))

      (:populated? :datoms)
      (let [[_ index c1 c2 c3] k]
        (if-some [[e a v] (index-components->pattern index c1 c2 c3)]
          (pattern-cache-dependencies e a v)
          [:datalevin.db/all]))

      ;; Seek ranges start at the given components; any later value for the
      ;; attribute can enter the window, so they stay attribute-wide.
      (:seek :rseek)
      (let [[_ index c1 c2 c3] k]
        (if-some [[e a v] (index-components->pattern index c1 c2 c3)]
          (pattern-cache-dependencies e a v false)
          [:datalevin.db/all]))

      :e-datoms
      (pattern-cache-dependencies (get k 1) nil nil)

      :av-datoms
      (pattern-cache-dependencies nil (get k 1) (get k 2))

      :range-datoms
      (let [[_ index low high] k]
        (if (and (#{:eav :ave} index)
                 (instance? Datom low)
                 (instance? Datom high)
                 (= (.-e ^Datom low) (.-e ^Datom high)))
          [:datalevin.db/native-range [:datalevin.db/entity (.-e ^Datom low)]]
          [:datalevin.db/all]))

      (:init-tuples :sample-init-tuples :e-sample :default-ratio :cardinality
       :string-cache-capacity)
      [[:datalevin.db/attribute (get k 1)]]

      (:val-eq-scan-e :val-eq-filter-e)
      [[:datalevin.db/attribute (get k 3)]]

      :eav-scan-v
      (mapv (fn [av] [:datalevin.db/attribute (if (sequential? av) (first av)
                                                av)])
            (get k 3))

      :query-result
      (let [deps (get k 1)]
        (if (and (map? deps)
                 (not (:all? deps)))
          (mapv (fn [a] [:datalevin.db/attribute a]) (:attrs deps))
          [:datalevin.db/all]))

      [:datalevin.db/all])
    [:datalevin.db/all]))

(defn cache-invalidation-dependencies
  [{:keys [eids attrs values-by-attr]} local?]
  (let [deps (reduce
               (fn [deps e] (conj! deps [:datalevin.db/entity e]))
               (transient (if local?
                            [:datalevin.db/all]
                            [:datalevin.db/all :datalevin.db/native-range]))
               eids)
        deps (reduce
               (fn [deps a] (conj! deps [:datalevin.db/attribute a]))
               deps attrs)]
    (persistent!
      (reduce-kv
        (fn [deps a vs]
          (reduce
            (fn [deps v]
              (if (exact-cache-value? v)
                (conj! deps [:datalevin.db/attribute-value a v])
                deps)) deps vs))
        deps values-by-attr))))

(defn tx-affects-cache-key?
  [touches k]
  (if (and (vector? k)
           (keyword? (first k)))
    (let [{:keys [attrs]} touches
          tag             (first k)]
      (case tag
        :init-tuples
        (let [[_ a] k]
          (contains? attrs a))

        :sample-init-tuples
        (let [[_ a] k]
          (contains? attrs a))

        :e-sample
        (let [[_ a] k]
          (contains? attrs a))

        :default-ratio
        (let [[_ a] k]
          (contains? attrs a))

        :eav-scan-v
        (let [[_ _ _ attrs-v] k]
          (tx-affects-attrs-v? touches attrs-v))

        :val-eq-scan-e
        (let [[_ _ _ a] k]
          (contains? attrs a))

        :val-eq-filter-e
        (let [[_ _ _ a] k]
          (contains? attrs a))

        :search
        (let [[_ e a v] k]
          (or (unresolved-pattern? e v)
              (tx-affects-pattern? touches e a v)))

        :search-tuples
        (let [[_ e a v] k]
          (or (unresolved-pattern? e v)
              (tx-affects-pattern? touches e a v)))

        :first
        (let [[_ e a v] k]
          (or (unresolved-pattern? e v)
              (tx-affects-pattern? touches e a v)))

        :count
        (let [[_ e a v] k]
          (or (unresolved-pattern? e v)
              (tx-affects-pattern? touches e a v)))

        :populated?
        (let [[_ index c1 c2 c3] k]
          (if-some [[e a v] (index-components->pattern index c1 c2 c3)]
            (or (unresolved-pattern? e v)
                (tx-affects-pattern? touches e a v))
            true))

        :datoms
        (let [[_ index c1 c2 c3] k]
          (if-some [[e a v] (index-components->pattern index c1 c2 c3)]
            (or (unresolved-pattern? e v)
                (tx-affects-pattern? touches e a v))
            true))

        :e-datoms
        (let [[_ e] k]
          (or (unresolved-entid? e)
              (tx-affects-pattern? touches e nil nil)))

        :av-datoms
        (let [[_ a v] k]
          (or (unresolved-entid? v)
              (tx-affects-pattern? touches nil a v)))

        :range-datoms
        true

        :seek
        (let [[_ index c1 c2 c3] k]
          (if-some [[_ a _] (index-components->pattern index c1 c2 c3)]
            (let [[e* _ v*] (index-components->pattern index c1 c2 c3)]
              (or (unresolved-pattern? e* v*)
                  (tx-affects-pattern? touches e* a nil)))
            true))

        :rseek
        (let [[_ index c1 c2 c3] k]
          (if-some [[_ a _] (index-components->pattern index c1 c2 c3)]
            (let [[e* _ v*] (index-components->pattern index c1 c2 c3)]
              (or (unresolved-pattern? e* v*)
                  (tx-affects-pattern? touches e* a nil)))
            true))

        (:cardinality :string-cache-capacity)
        (let [[_ a] k]
          (contains? attrs a))

        (:index-range :index-range-size)
        (let [[_ a start end] k]
          (or (unresolved-pattern? nil start)
              (unresolved-pattern? nil end)
              (contains? attrs a)))

        :query-result
        (let [[_ deps] k]
          (if (map? deps)
            (or (:all? deps)
                (boolean (some attrs (:attrs deps))))
            true))

        true))
    true))

(defn remove-affected-cache-entries!
  [store ^LRUCache cache touches tx-data]
  (let [ranges (delay (range-cache/context
                        (when (instance? Store store) (schema store)) tx-data))]
    (doseq [k     (.candidateKeys cache (cache-invalidation-dependencies
                                          touches (instance? Store store)))
            :let  [pattern (cache-key-pattern k)]
            :when (if (and (instance? Store store)
                           (range-cache/range-key? pattern))
                    (range-cache/affected? @ranges pattern)
                    (tx-affects-cache-key? touches pattern))]
      (.remove cache k))))

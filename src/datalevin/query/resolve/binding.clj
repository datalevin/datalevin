;;
;; Copyright (c) Huahai Yang, Nikita Prokopov. All rights reserved.
;; The use and distribution terms for this software are covered by the
;; Eclipse Public License 2.0 (https://opensource.org/license/epl-2-0)
;; which can be found in the file LICENSE at the root of this distribution.
;; By using this software in any fashion, you are agreeing to be bound by
;; the terms of this license.
;; You must not remove this notice, or any other, from this software.
;;
(ns ^:no-doc datalevin.query.resolve.binding
  "Tuple conversion and compiled products for input and function bindings."
  (:refer-clojure :exclude [assoc])
  (:require
   [datalevin.inline :refer [assoc]]
   [datalevin.parser :as dp]
   [datalevin.relation :as r]
   [datalevin.timeout :as timeout]
   [datalevin.util :as u :refer [raise]])
  (:import
   [datalevin.utl QueryKey]
   [java.util List RandomAccess]
   [datalevin.relation Relation]
   [org.eclipse.collections.impl.list.mutable FastList]))

(defn empty-rel
  (^Relation [binding] (empty-rel binding timeout/*deadline*))
  (^Relation [binding deadline]
   (let [vars (->> (dp/collect-vars-distinct binding)
                   (map :symbol))]
     (r/relation! (zipmap vars (range)) (FastList.) deadline))))

(defn check-tuple-value!
  "Validate a single row against its tuple binding before projection."
  [binding value ^long width]
  (let [array? (u/array? value)
        tuple? (or array? (u/seqable? value))]
    (when-not (and tuple?
                   (<= width (count value)))
      (let [source (dp/source binding)
            data   {:error :query/binding :value value :binding source}]
        (if tuple?
          (raise "Not enough elements in a collection "
                 (if array? (vec value) value) " to bind tuple " source data)
          (raise "Cannot bind value " value " to tuple " source data))))))

(def ^:private objects-class (class (object-array 0)))

(defn- reusable-rows?
  "Only a list of full-width object arrays can back a relation directly."
  [binding ^List tuples ^long width]
  (let [size (.size tuples)]
    (loop [i 0]
      (if (== i size)
        true
        (let [row (.get tuples i)]
          (when (instance? objects-class row)
            (check-tuple-value! binding row width)
            (recur (inc i))))))))

(defn tuple-list->rel
  "Convert function-result rows to a relation. Materialize sequential lists
  once before indexing. Aggregate subqueries commonly return lazy sequences."
  [binding ^List tuples
   {:keys [attrs source-attrs needed source-width output-width]} deadline]
  (let [^List tuples (if (instance? RandomAccess tuples) tuples (vec tuples))
        size         (.size tuples)
        item-binding (:binding binding)
        source-width (long source-width)
        output-width (long output-width)]
    (cond
      (zero? size)
      (empty-rel binding deadline)

      (reusable-rows? item-binding tuples source-width)
      (r/relation! source-attrs tuples deadline)

      :else
      (let [^ints src-idxs (or needed (int-array (range source-width)))
            res            (FastList. size)]
        (dotimes [i size]
          (let [row (.get tuples i)]
            (check-tuple-value! item-binding row source-width)
            (let [tuple (object-array output-width)]
              (dotimes [j output-width]
                (aset tuple j (nth row (aget src-idxs j))))
              (.add res tuple))))
        (r/relation! attrs res deadline)))))

(defn attach-needed-meta
  "Attach :tuple-needed metadata to resolved arguments, or append a metadata
  map.
   Returns the modified args vector."
  [args ^ints needed]
  (let [v        (vec args)
        n        (count v)
        last-arg (when (pos? n) (peek v))
        meta-map (with-meta {} {:tuple-needed needed})]
    (cond
      (zero? n)
      [meta-map]

      (nil? last-arg)
      (assoc v (dec n) meta-map)

      (instance? clojure.lang.IObj last-arg)
      (assoc v (dec n) (with-meta last-arg
                        (assoc (meta last-arg) :tuple-needed needed)))

      :else
      (conj v meta-map))))

(defn bind-scalar-tuples
  [production out-var tuple-fn]
  (let [attrs        (:attrs production)
        attr-keys    (vec (keys attrs))
        n            (count attr-keys)
        ^ints idxs   (int-array (map attrs attr-keys))
        contiguous?  (loop [i 0]
                       (or (== i n)
                           (and (== i (aget idxs i))
                                (recur (unchecked-inc-int i)))))
        ^List tuples (:tuples production)
        size         (.size tuples)
        res          (FastList. size)]
    (dotimes [i size]
      (let [^objects tuple (.get tuples i)
            val            (tuple-fn tuple)]
        (when-not (nil? val)
          (let [^objects out (object-array (unchecked-inc n))]
            (if contiguous?
              (System/arraycopy tuple 0 out 0 n)
              (dotimes [j n]
                (aset out j (aget tuple (aget idxs j)))))
            (aset out n val)
            (.add res out)))))
    (r/with-unique-keys-from
      (r/relation! (zipmap (conj attr-keys out-var) (range)) res)
      production)))

(defn compile-tuple-product
  [left-attrs right-attrs]
  (let [left-vars      (vec (keys left-attrs))
        right-vars     (vec (keys right-attrs))
        common-vars    (into [] (filter #(contains? right-attrs %))
                             left-vars)
        new-right-vars (into [] (remove #(contains? left-attrs %))
                             right-vars)]
    (object-array
      [right-attrs
       (zipmap (u/concatv left-vars new-right-vars) (range))
       (int-array (map left-attrs left-vars))
       (int-array (map right-attrs new-right-vars))
       (int-array (map left-attrs common-vars))
       (int-array (map right-attrs common-vars))])))

(defn- compile-flat-tuple-product
  [left-attrs {:keys [cols source-attrs source-width]}]
  (let [left-vars      (vec (keys left-attrs))
        common-vars    (into [] (filter #(contains? left-attrs %)) cols)
        new-right-vars (into [] (remove #(contains? left-attrs %)) cols)]
    (object-array
      [(zipmap (u/concatv left-vars new-right-vars) (range))
       (int-array (map left-attrs left-vars))
       (int-array (map left-attrs common-vars))
       (int-array (map source-attrs common-vars))
       (int-array (map source-attrs new-right-vars))
       (long source-width)])))

(defn- flat-tuple-product-match?
  [^objects left-tuple value ^objects product-plan]
  (let [^ints left-idxs   (aget product-plan 2)
        ^ints source-idxs (aget product-plan 3)
        n                 (alength left-idxs)]
    (loop [i 0]
      (or (== i n)
          (and (QueryKey/equiv (aget left-tuple (aget left-idxs i))
                  (nth value (aget source-idxs i)))
               (recur (unchecked-inc-int i)))))))

(defn- append-flat-tuple-product!
  [^List res ^objects left-tuple value ^objects product-plan]
  (when (flat-tuple-product-match? left-tuple value product-plan)
    (let [^ints left-idxs   (aget product-plan 1)
          ^ints source-idxs (aget product-plan 4)
          left-size         (alength left-idxs)
          source-size       (alength source-idxs)
          ^objects out      (object-array (+ left-size source-size))]
      (dotimes [i left-size]
        (aset out i (aget left-tuple (aget left-idxs i))))
      (dotimes [i source-size]
        (aset out (+ left-size i) (nth value (aget source-idxs i))))
      (.add res out))))

(defn bind-flat-tuple-tuples
  "Bind a flat tuple-valued function directly into each production tuple.
  This avoids constructing and hash-joining a pair of temporary relations for
  every function result. Duplicate or nested tuple bindings keep using the
  general binding path because `tuple-binding-projection` rejects them."
  [production binding projection tuple-fn]
  (let [^List tuples (:tuples production)
        size         (.size tuples)
        res          (FastList. size)
        product-plan (compile-flat-tuple-product
                       (:attrs production) projection)
        source-width (long (aget ^objects product-plan 5))]
    (dotimes [i size]
      (let [^objects tuple (.get tuples i)
            value          (tuple-fn tuple)]
        (when-not (nil? value)
          (check-tuple-value! binding value source-width)
          (append-flat-tuple-product! res tuple value product-plan))))
    (r/with-unique-keys-from
      (r/relation! (aget ^objects product-plan 0) res) production)))

(defn- tuple-product-match?
  [^objects left-tuple ^objects right-tuple ^objects product-plan]
  (let [^ints left-idxs  (aget product-plan 4)
        ^ints right-idxs (aget product-plan 5)
        n                (alength left-idxs)]
    (loop [i 0]
      (or (== i n)
          (and (QueryKey/equiv (aget left-tuple (aget left-idxs i))
                  (aget right-tuple (aget right-idxs i)))
               (recur (unchecked-inc-int i)))))))

(defn append-tuple-product!
  [^List res ^objects left-tuple bound-rel ^objects product-plan]
  (let [^List right-tuples (:tuples bound-rel)
        ^ints left-idxs    (aget product-plan 2)
        ^ints right-idxs   (aget product-plan 3)
        size               (.size right-tuples)]
    (dotimes [i size]
      (let [^objects right-tuple (.get right-tuples i)]
        (when (tuple-product-match? left-tuple right-tuple product-plan)
          (.add res (r/join-tuples left-tuple left-idxs
                                   right-tuple right-idxs)))))))

(defn project-row!
  "Run filters and scalar assignments in order on a borrowed row. A nil
  binding drops the row, while false is a valid scalar value."
  [^objects operations ^objects row]
  (let [n (alength operations)]
    (loop [i 0]
      (if (= i n)
        true
        (let [[index call] (aget operations i)
              value        (call row)]
          (if (nil? index)
            (when value (recur (inc i)))
            (when-not (nil? value)
              (aset row (int index) value)
              (recur (inc i)))))))))

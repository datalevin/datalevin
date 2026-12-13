;;
;; Copyright (c) Huahai Yang. All rights reserved.
;; The use and distribution terms for this software are covered by the
;; Eclipse Public License 2.0 (https://opensource.org/license/epl-2.0)
;; which can be found in the file LICENSE at the root of this distribution.
;; By using this software in any fashion, you are agreeing to be bound by
;; the terms of this license.
;; You must not remove this notice, or any other, from this software.
;;
(ns ^:no-doc datalevin.query.execute.factored-count
  "Count pairs of independent many-valued attributes by entity."
  (:require
   [datalevin.constants :as c]
   [datalevin.db :as db]
   [datalevin.interface :as i]
   [datalevin.kv :as kv]
   [datalevin.lmdb :as lmdb]
   [datalevin.parser :as dp]
   [datalevin.query.optimizer.aggregate :as aggregate]
   [datalevin.query.parallel :as parallel]
   [datalevin.storage.metadata :as metadata]
   [datalevin.storage.scan :as scan])
  (:import
   [datalevin.binding.cpp CppLMDB]
   [datalevin.db DB]
   [datalevin.parser FindRel Pattern PlainSymbol Variable]
   [java.nio ByteBuffer]
   [org.eclipse.collections.impl.map.mutable.primitive LongLongHashMap]))

(def ^:dynamic *enabled?* true)

(defn- branch? [{:keys [source pattern] :as clause}]
  (let [[e a v] pattern]
    (and (instance? Pattern clause)
         (= '$ (or (:symbol source) '$))
         (= 3 (count pattern))
         (instance? Variable e)
         (keyword? (:value a))
         (instance? Variable v))))

(defn- layout
  "A stored pair has one proof per (entity, left, right). Dropping even
  the entity from the aggregate basis can collapse two such proofs."
  [{:keys [qwhere qfind qwith]}]
  (when (every? branch? qwhere)
    (let [[[e a x] [other b y]] (map :pattern qwhere)
          elements              (dp/find-elements qfind)
          grouped?              (= 2 (count elements))
          first-group?          (instance? Variable (first elements))
          [agg group]           (if first-group? (reverse elements) elements)
          basis                 (into (set (dp/find-vars qfind))
                                      (map :symbol) qwith)]
      (when (and (= e other)
                 (distinct? e x y)
                 (= basis (set (map :symbol [e x y])))
                 (or (= 1 (count elements))
                     (and grouped?
                          (instance? FindRel qfind)
                          (= group e)))
                 (dp/aggregate? agg)
                 (instance? PlainSymbol (:fn agg))
                 (= 'count (get-in agg [:fn :symbol]))
                 (= 1 (count (:args agg)))
                 (instance? Variable (first (:args agg))))
        {:attrs [(:value a) (:value b)]
         :grouped? grouped? :entity-first? first-group?}))))

(defn- indexed-many? [props]
  (and (integer? (:db/aid props))
       (not (:db/noindex props))
       (= :db.cardinality/many (:db/cardinality props))
       (aggregate/exact-count-types (:db/valueType props))))

(defn- price-plan
  "Build counters on the smaller index. Avoid scanning a much larger
  second index when the conventional plan can probe it selectively."
  [store schema {:keys [attrs] :as spec}]
  (let [[a b] attrs
        na    (long (i/a-size store a))
        nb    (if (= a b) na (long (i/a-size store b)))
        n     (min na nb)
        heap  (.maxMemory (Runtime/getRuntime))]
    ;; Both primitive maps have at most n keys. Budget 192 bytes per
    ;; possible entity for the two maps, including growth during rehash.
    (when (and (pos? n)
               (<= (max na nb) (* 32 n))
               (<= n (quot heap (* 8 192))))
      (assoc spec
             :branches (mapv schema (if (< nb na) [b a] attrs))
             :summary {:operator :factored-count
                       :attributes attrs
                       :branch-sizes [na nb]}))))

(defn plan
  "Require a standalone reader with nested snapshot reuse for both scans."
  [{:keys [parsed-q sources rules rels late-clauses access-plans]}]
  (when (and *enabled?*
             (seq (:qwith parsed-q))
             (= 2 (count (:qwhere parsed-q)))
             (= 1 (count (:qin parsed-q)))
             (= 1 (count sources))
             (empty? rels)
             (empty? rules)
             (empty? late-clauses)
             (empty? access-plans)
             (instance? DB (sources '$))
             (not (.isVirtual (Thread/currentThread))))
    (when-let [{:keys [attrs] :as spec} (layout parsed-q)]
      (let [^DB database (sources '$)
            lmdb         (db/standalone-local-kv database)]
        (when (and lmdb
                   (instance? CppLMDB (kv/raw-lmdb lmdb))
                   (not (db/pending-tx-cache? database)))
          (let [store                     (.-store database)
                {:keys [schema revision]} (i/schema-snapshot store)]
            (when (every? #(indexed-many? (schema %)) attrs)
              (when-let [choice (price-plan store schema spec)]
                (assoc choice :database database :lmdb lmdb
                       :schema-revision revision)))))))))

(def ^:private all-values [[[:closed c/v0] [:closed c/vmax]]])

(defn- counts
  "Each AVE entry contributes one, or the number of matching left values.
  Read only the entity ID, even for giant values."
  ^LongLongHashMap [lmdb {:keys [db/aid db/valueType]} ^LongLongHashMap left]
  (let [out     (LongLongHashMap.)
        visited (long-array 1)]
    (scan/ave-tuples-scan*
      lmdb aid valueType all-values nil
      (fn [entry]
        (let [pos (aget visited 0)
              e   (.getLong ^ByteBuffer (lmdb/v entry) 0)
              n   (if left (.get left e) 1)]
          (when (zero? (bit-and pos 4095)) (parallel/check!))
          (aset-long visited 0 (inc pos))
          (when (pos? n)
            (.put out e (Math/addExact (.get out e) n))))))
    out))

(defn- reduce-counts
  [^LongLongHashMap totals square? {:keys [grouped? entity-first?]}]
  (let [ids (.longIterator (.keySet totals))]
    (loop [rows  (transient [])
           total 0
           i     0]
      (when (zero? (bit-and i 4095)) (parallel/check!))
      (if (.hasNext ids)
        (let [e (.next ids)
              m (.get totals e)
              n (if square? (Math/multiplyExact m m) m)]
          (recur (if grouped?
                   (conj! rows (if entity-first? [e n] [n e]))
                   rows)
                 (Math/addExact total n)
                 (inc i)))
        {:input-tuples total
         :rows (cond
                 grouped? (persistent! rows)
                 (pos? total) [[total]]
                 :else [])}))))

(defn execute
  "Pin both AVE scans to the same reader. Replan on a schema change."
  [context {:keys [lmdb schema-revision branches summary] :as choice}]
  (let [rtx (i/get-rtx lmdb)]
    (try
      (when (= (long schema-revision) (metadata/schema-revision lmdb))
        (let [[a b]   branches
              square? (= a b)
              left    (counts lmdb a nil)
              totals  (if square? left (counts lmdb b left))
              result  (reduce-counts totals square? choice)]
          (assoc context :rels [] :late-clauses []
                 :fused-aggregation result
                 :fused-aggregation-plan
                 (assoc summary :entities (.size totals)
                        :input-tuples (:input-tuples result)))))
      (finally (i/return-rtx lmdb rtx)))))

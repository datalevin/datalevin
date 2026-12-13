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
   [datalevin.bits :as bits]
   [datalevin.constants :as c]
   [datalevin.custom-data :as custom]
   [datalevin.db :as db]
   [datalevin.interface :as i]
   [datalevin.kv :as kv]
   [datalevin.lmdb :as lmdb]
   [datalevin.parser :as dp]
   [datalevin.query.optimizer.aggregate :as aggregate]
   [datalevin.query.parallel :as parallel]
   [datalevin.scan :as cursor]
   [datalevin.storage.metadata :as metadata]
   [datalevin.storage.scan :as scan])
  (:import
   [datalevin.binding.cpp CppLMDB]
   [datalevin.db DB]
   [datalevin.parser Constant FindRel Pattern PlainSymbol Variable]
   [java.lang AutoCloseable]
   [java.nio ByteBuffer]
   [org.eclipse.collections.impl.list.mutable.primitive LongArrayList]
   [org.eclipse.collections.impl.map.mutable.primitive LongLongHashMap]))

(def ^:dynamic *enabled?* true)

(def ^:dynamic *filter-access*
  "Force :probe or :scan for comparisons on filtered counts."
  nil)

(defn- entity-pattern? [{:keys [source pattern] :as clause}]
  (let [[e a v] pattern]
    (and (instance? Pattern clause)
         (= '$ (or (:symbol source) '$))
         (= 3 (count pattern))
         (instance? Variable e)
         (keyword? (:value a))
         (or (instance? Variable v)
             (instance? Constant v)))))

(defn- layout
  "A stored pair has one proof per (entity, left, right). Dropping even
  the entity from the aggregate basis can collapse two such proofs."
  [{:keys [qwhere qfind qwith]}]
  (when (every? entity-pattern? qwhere)
    (let [patterns     (map :pattern qwhere)
          branches     (filter #(instance? Variable (nth % 2)) patterns)
          [[e a x] [other b y]] branches
          selector     (some #(when (instance? Constant (nth % 2)) %)
                             patterns)
          [owner k v]  selector
          elements     (dp/find-elements qfind)
          grouped?     (= 2 (count elements))
          first-group? (instance? Variable (first elements))
          [agg group]  (if first-group? (reverse elements) elements)
          basis        (into (set (dp/find-vars qfind)) (map :symbol) qwith)]
      (when (and (= 2 (count branches))
                 (= e other)
                 (or (nil? selector)
                     (and (= owner e)
                          (not= k a)
                          (not= k b)))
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
         :selector (when selector [(:value k) (:value v)])
         :grouped? grouped? :entity-first? first-group?}))))

(defn- exact-index? [props]
  (and (integer? (:db/aid props))
       (not (:db/noindex props))
       (aggregate/exact-count-types (:db/valueType props))))

(defn- supported? [schema {:keys [attrs selector]}]
  (and (every? #(let [props (schema %)]
                  (and (exact-index? props)
                       (= :db.cardinality/many (:db/cardinality props))))
               attrs)
       (or (nil? selector)
           (let [[k v] selector
                 props (schema k)]
             (and (exact-index? props)
                  (not= c/v0 v)
                  (not= c/vmax v)
                  (bits/valid-data? v (:db/valueType props)))))))

(defn- price-plan
  "Build counters on the smaller index. Avoid scanning a much larger
  second index when the conventional plan can probe it selectively."
  [store schema {:keys [attrs selector] :as spec}]
  (let [[a b] attrs
        na    (long (i/a-size store a))
        nb    (if (= a b) na (long (i/a-size store b)))
        n     (min na nb)
        [k v] selector
        size  (when selector (long (i/av-size store k v)))
        heap  (.maxMemory (Runtime/getRuntime))
        cap   (quot heap (* 8 (if selector 256 192)))]
    ;; Filtered counters contain only selected entities. Include room for
    ;; the filter domain and map growth during rehash.
    (when (and (pos? n)
               (if selector
                 (<= (long size) cap)
                 (and (<= (max na nb) (* 32 n))
                      (<= n cap))))
      (assoc spec
             :branches (mapv schema (if (< nb na) [b a] attrs))
             :filter-props (when selector (schema k))
             :summary (cond-> {:operator :factored-count
                               :attributes attrs
                               :branch-sizes [na nb]}
                        selector (assoc :filter-attribute k
                                        :filter-size size))))))

(defn- plan-at
  "Read just the two or three schema records and their revision together."
  [^DB database lmdb {:keys [attrs selector] :as spec}]
  (let [rtx (i/get-rtx lmdb)]
    (try
      (let [keys   (cond-> (set attrs) selector (conj (first selector)))
            schema (into {} (for [k keys]
                              [k (custom/metadata-value-at
                                   lmdb rtx c/schema k :attr)]))]
        (when (supported? schema spec)
          (when-let [choice (price-plan (.-store database) schema spec)]
            (assoc choice :database database :lmdb lmdb
                   :schema-revision (metadata/schema-revision lmdb)))))
      (finally (i/return-rtx lmdb rtx)))))

(defn plan
  "Require a standalone reader with nested snapshot reuse for both scans."
  [{:keys [parsed-q sources rules rels late-clauses access-plans]}]
  (when (and *enabled?*
             (seq (:qwith parsed-q))
             (<= 2 (count (:qwhere parsed-q)) 3)
             (= 1 (count (:qin parsed-q)))
             (= 1 (count sources))
             (empty? rels)
             (empty? rules)
             (empty? late-clauses)
             (empty? access-plans)
             (instance? DB (sources '$))
             (not (.isVirtual (Thread/currentThread))))
    (when-let [spec (layout parsed-q)]
      (let [^DB database (sources '$)
            lmdb         (db/standalone-local-kv database)]
        (when (and lmdb
                   (instance? CppLMDB (kv/raw-lmdb lmdb))
                   (not (db/pending-tx-cache? database)))
          (plan-at database lmdb spec))))))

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

(defn- selected-ids
  "Read one exact AVE posting list under the aggregate's snapshot."
  ^LongArrayList [lmdb {:keys [db/aid db/valueType]} v]
  (let [ids (LongArrayList.)]
    (scan/ave-tuples-scan*
      lmdb aid valueType [[[:closed v] [:closed v]]] nil
      (fn [entry]
        (when (zero? (bit-and (.size ids) 4095)) (parallel/check!))
        (.add ids (.getLong ^ByteBuffer (lmdb/v entry) 0))))
    ids))

(defn- probe-count
  "Count both attributes in one walk of an entity's sorted EAV entries."
  ^long [iter ^long eid ^long a ^long b]
  (loop [more? (lmdb/seek-key iter eid :id)
         na    0
         nb    0
         seen  0]
    (if more?
      (let [aid (.getInt ^ByteBuffer (lmdb/next-val iter) 0)]
        (when (= 4095 (bit-and seen 4095)) (parallel/check!))
        (if (> aid (max a b))
          (Math/multiplyExact na nb)
          (recur (lmdb/has-next-val iter)
                 (if (= aid a) (inc na) na)
                 (if (= aid b) (inc nb) nb)
                 (inc seen))))
      (Math/multiplyExact na nb))))

(defn- probe-totals
  ^LongLongHashMap [lmdb ^LongArrayList ids a b]
  (let [out (LongLongHashMap.)
        aid (long (:db/aid a))
        bid (long (:db/aid b))]
    (cursor/scan lmdb c/eav
      (with-open [^AutoCloseable iter
                  (lmdb/val-iterator (lmdb/iterate-list-val-full dbi rtx cur))]
        (dotimes [j (.size ids)]
          (when (zero? (bit-and j 255)) (parallel/check!))
          (let [e (.get ids j)
                n (probe-count iter e aid bid)]
            (when (pos? n) (.put out e n)))))
      (throw e))
    out))

(defn- domain [^LongArrayList ids]
  (when ids
    (let [weights (LongLongHashMap. (.size ids))]
      (dotimes [j (.size ids)]
        (when (zero? (bit-and j 4095)) (parallel/check!))
        (.put weights (.get ids j) 1))
      weights)))

(defn- probe-work
  "Estimate work in AVE entries. A seek costs about four counter updates.
  Checking the attribute ID in an EAV duplicate costs about a sixth of
  an update. Sample the selected entities so unrelated attributes count."
  ^long [lmdb ^LongArrayList ids]
  (let [n (.size ids)
        k (min n 8)]
    (loop [j   0
           sum 0]
      (if (< j k)
        (let [e (.get ids (quot (* j n) k))
              m (long (i/list-count lmdb c/eav e :id))]
          (recur (inc j) (+ sum m)))
        (+ (* 4 n) (quot (* n sum) (* 6 (max 1 k))))))))

(defn- filtered-access [lmdb ids scan-size]
  (let [work (probe-work lmdb ids)]
    {:access     (or *filter-access* (if (<= work scan-size) :probe :scan))
     :selected   (.size ^LongArrayList ids)
     :probe-work work
     :scan-work  scan-size}))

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
  "Pin selection and counting to one reader. Replan on a schema change."
  [context {:keys [lmdb schema-revision branches summary] :as choice}]
  (let [rtx (i/get-rtx lmdb)]
    (try
      (when (= (long schema-revision) (metadata/schema-revision lmdb))
        (let [[a b]    branches
              [na nb]  (:branch-sizes summary)
              ids      (when-let [[_ v] (:selector choice)]
                         (selected-ids lmdb (:filter-props choice) v))
              access   (when ids
                         (filtered-access lmdb ids (if (= a b) na (+ na nb))))
              probe?   (= (:access access) :probe)
              square?  (and (not probe?)
                            (= a b))
              totals   (if probe?
                         (probe-totals lmdb ids a b)
                         (let [left (counts lmdb a (domain ids))]
                           (if square? left (counts lmdb b left))))
              result   (reduce-counts totals square? choice)
              summary  (assoc (if access (merge summary access) summary)
                              :entities (.size totals)
                              :input-tuples (:input-tuples result))]
          (assoc context :rels [] :late-clauses []
                 :fused-aggregation result
                 :fused-aggregation-plan summary)))
      (finally (i/return-rtx lmdb rtx)))))

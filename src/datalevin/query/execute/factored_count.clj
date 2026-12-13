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
   [datalevin.parser Constant FindRel Pattern PlainSymbol Predicate Variable]
   [java.lang AutoCloseable]
   [java.nio ByteBuffer]
   [java.util Date]
   [org.eclipse.collections.impl.list.mutable.primitive LongArrayList]
   [org.eclipse.collections.impl.map.mutable.primitive LongLongHashMap]
   [org.eclipse.collections.impl.set.mutable.primitive LongHashSet]))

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
         :selector (when selector {:attr (:value k) :value (:value v)})
         :grouped? grouped? :entity-first? first-group?}))))

(defn- comparison?
  "Only inequalities on the same variable can be discharged by one range."
  [variable {:keys [args] :as clause}]
  (and (instance? Predicate clause)
       (instance? PlainSymbol (:fn clause))
       (#{'< '<= '> '>=} (get-in clause [:fn :symbol]))
       (or (= 2 (count args))
           (and (= 3 (count args))
                (= variable (second args))))
       (= [variable] (remove #(instance? Constant %) args))))

(defn- range-layout
  "Reuse a fully pushed range. Its variable must be absent from both
  counted branches and from the aggregate identity."
  [{:keys [qwhere] :as parsed} graph]
  (let [patterns (filterv #(instance? Pattern %) qwhere)
        tests    (remove #(instance? Pattern %) qwhere)]
    (when (and (= 3 (count patterns))
               (every? entity-pattern? patterns)
               (seq tests))
      (let [variable (some #(when (instance? Variable %) %)
                           (:args (first tests)))
            matches? #(= variable (nth (:pattern %) 2))
            [e a]    (:pattern (first (filter matches? patterns)))
            branches (remove matches? patterns)
            field    (some #(when (and (= (:attr %) (:value a))
                                       (= (:var %) (:symbol variable))) %)
                           (get-in graph ['$ (:symbol e) :free]))
            ranges   (:range field)
            bounds   (remove #{variable} (mapcat :args tests))]
        (when (and variable
                   (= 2 (count branches))
                   (not= e variable)
                   (every? #(= e (first (:pattern %))) branches)
                   (every? #(comparison? variable %) tests)
                   (nil? (:pred field))
                   (sequential? ranges)
                   (= 1 (count ranges)))
          (when-let [spec (layout (assoc parsed :qwhere branches))]
            (when (and (nil? (:selector spec))
                       (not-any? #{(:value a)} (:attrs spec)))
              (assoc spec :selector
                     {:attr (:value a)
                      :window (first ranges)
                      :bounds (mapv :value bounds)}))))))))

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
           (let [{:keys [attr value window bounds]} selector
                 props (schema attr)
                 vt    (:db/valueType props)]
             (and (exact-index? props)
                  (if window
                    (case vt
                      :db.type/long (every? int? bounds)
                      :db.type/instant (every? #(= Date (class %)) bounds)
                      false)
                    (and (not= c/v0 value)
                         (not= c/vmax value)
                         (bits/valid-data? value vt))))))))

(defn- filter-size
  [store lmdb {:keys [db/aid db/valueType]} {:keys [attr value window]}]
  (if window
    (i/key-range-list-count lmdb c/ave
                            (scan/ave-key-range aid valueType window) :avg)
    (i/av-size store attr value)))

(defn- price-plan
  "Build counters on the smaller index. Avoid scanning a much larger
  second index when the conventional plan can probe it selectively."
  [store lmdb schema {:keys [attrs selector] :as spec}]
  (let [[a b] attrs
        na    (long (i/a-size store a))
        nb    (if (= a b) na (long (i/a-size store b)))
        n     (min na nb)
        props (when selector (schema (:attr selector)))
        size  (when selector (filter-size store lmdb props selector))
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
             :filter-props props
             :summary (cond-> {:operator :factored-count
                               :attributes attrs
                               :branch-sizes [na nb]}
                        selector (assoc :filter-attribute (:attr selector)
                                        :filter-size size)
                        (:window selector)
                        (assoc :filter-range (:window selector)))))))

(defn- plan-at
  "Read just the two or three schema records and their revision together."
  [^DB database lmdb {:keys [attrs selector] :as spec}]
  (let [rtx (i/get-rtx lmdb)]
    (try
      (let [keys   (cond-> (set attrs) selector (conj (:attr selector)))
            schema (into {} (for [k keys]
                              [k (custom/metadata-value-at
                                   lmdb rtx c/schema k :attr)]))]
        (when (supported? schema spec)
          (when-let [choice (price-plan (.-store database) lmdb schema spec)]
            (assoc choice :database database :lmdb lmdb
                   :schema-revision (metadata/schema-revision lmdb)))))
      (finally (i/return-rtx lmdb rtx)))))

(defn plan
  "Require a standalone reader with nested snapshot reuse for both scans."
  [{:keys [parsed-q graph sources rules rels late-clauses access-plans]}]
  (when (and *enabled?*
             (seq (:qwith parsed-q))
             (<= 2 (count (:qwhere parsed-q)) 5)
             (= 1 (count (:qin parsed-q)))
             (= 1 (count sources))
             (empty? rels)
             (empty? rules)
             (empty? late-clauses)
             (empty? access-plans)
             (instance? DB (sources '$))
             (not (.isVirtual (Thread/currentThread))))
    (when-let [spec (if (> (count (:qwhere parsed-q)) 3)
                      (range-layout parsed-q graph)
                      (layout parsed-q))]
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
  "A matching filter value is evidence of membership, never a weight.
  Only ranges over many-valued attributes can visit an entity twice."
  ^LongArrayList [lmdb {:keys [db/aid db/valueType db/cardinality]}
                  {:keys [window value]}]
  (let [ids     (LongArrayList.)
        seen    (when (and window
                           (= cardinality :db.cardinality/many))
                  (LongHashSet.))
        visited (long-array 1)
        bounds  (or window [[:closed value] [:closed value]])]
    (scan/ave-tuples-scan*
      lmdb aid valueType [bounds] nil
      (fn [entry]
        (let [pos (aget visited 0)
              eid (.getLong ^ByteBuffer (lmdb/v entry) 0)]
          (when (zero? (bit-and pos 4095)) (parallel/check!))
          (aset-long visited 0 (inc pos))
          (when (or (nil? seen) (.add seen eid))
            (.add ids eid)))))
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
              ids      (when-let [selector (:selector choice)]
                         (selected-ids lmdb (:filter-props choice) selector))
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

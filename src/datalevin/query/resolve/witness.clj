;;
;; Copyright (c) Huahai Yang. All rights reserved.
;; The use and distribution terms for this software are covered by the
;; Eclipse Public License 2.0 (https://opensource.org/license/epl-2-0)
;; which can be found in the file LICENSE at the root of this distribution.
;; By using this software in any fashion, you are agreeing to be bound by
;; the terms of this license.
;; You must not remove this notice, or any other, from this software.
;;
(ns ^:no-doc datalevin.query.resolve.witness
  "Index probes and grouped witnesses for existence bodies."
  (:require
   [clojure.set :as set]
   [datalevin.built-ins :as built-ins]
   [datalevin.constants :as c]
   [datalevin.db :as db]
   [datalevin.interface :as i]
   [datalevin.join :as join]
   [datalevin.lmdb :as lmdb]
   [datalevin.query.explain :as qe]
   [datalevin.query.optimizer.bound-projection :as bound]
   [datalevin.query.optimizer.existence :as existence]
   [datalevin.query.optimizer.lookup :as lookup]
   [datalevin.query.optimizer.parallel :as parallel-plan]
   [datalevin.query.parallel :as parallel]
   [datalevin.query.resolve.context :refer [limit-context]]
   [datalevin.query.shape :as shape]
   [datalevin.query-util :as qu]
   [datalevin.relation :as r]
   [datalevin.storage :as storage]
   [datalevin.storage.scan :as scan]
   [datalevin.timeout :as timeout])
  (:import
   [java.util List Map]
   [datalevin.storage Store]
   [datalevin.utl QueryKey QueryKey$KeyMap]
   [org.eclipse.collections.impl.list.mutable FastList]))

(def ^:dynamic *enabled?* true)
(def ^:dynamic *cost-pair-anchors?* true)
(def ^:private ^:const ^long batch-size 256)

(defn- native-read?
  [context database]
  (and (db/db? database)
       (instance? Store (:store database))
       (not (db/writing? database))
       (not (db/pending-tx-cache? database))
       (nil? (:delta-bound-values context))))

(def ^:private objects-class (class (object-array 0)))

(defn- entity-id? [v]
  (and (int? v)
       (not (neg? (long v)))))

(defn- literal-access
  [database outer key-var attr value props]
  (let [idx          (get (:attrs outer) key-var)
        ^List tuples (:tuples outer)]
    ;; A complete posting can include keys outside the outer domain.
    ;; Subtraction is safe only when the input needs no ID resolution.
    (when (and (not (:db/noindex props))
               (not= c/v0 value)
               (not= c/vmax value)
               (bound/exact-key? props value)
               (int? idx)
               (pos? (.size tuples))
               (loop [i 0]
                 (or (= i (.size tuples))
                     (let [row (.get tuples i)]
                       (and (instance? objects-class row)
                            (entity-id? (aget ^objects row (int idx)))
                            (recur (inc i)))))))
      (lookup/literal-witness database attr value (.size tuples)))))

(defn- posting-witness [database key-var attr value]
  (let [rows (db/-search-tuples database [nil attr value])]
    (when qe/*explain*
      (vswap! qe/*explain* update :existence-witness-plans (fnil conj [])
              {:strategy :posting :attribute attr
               :correlation-vars [key-var] :posting-size (count rows)}))
    (r/relation! {key-var 0} rows)))

(defn resolve-single-pattern
  "Find exclusion keys by reading a fixed posting or probing once per
  distinct input key. Leave equality between pattern positions, lookup
  refs and unsupported value domains to the resolver."
  [context outer vars clauses]
  (when (and *enabled?*
             (= 1 (count clauses))
             (= 1 (count vars)))
    (let [clause   (first clauses)
          source   (when (vector? clause) (shape/clause-source clause))
          database (if source (get (:sources context) source)
                     qu/*implicit-source*)
          pattern  (shape/pattern-form clause)
          key-var  (first vars)]
      (when (and (shape/eav-pattern? pattern)
                 (native-read? context database))
        (let [[entity attr value]
              pattern

              props  (get (db/-schema database) attr)
              local? #(or (and (shape/binding-var? %)
                               (not= key-var %))
                          (= '_ %) (shape/placeholder? %))
              index  (when (:db/aid props)
                       (cond
                         (and (= entity key-var)
                              (local? value)) :eav
                         (and (= value key-var)
                              (local? entity)
                              (not (:db/noindex props))
                              (#{:db.type/long :db.type/ref :db.type/string}
                                (:db/valueType props))) :ave
                         (= entity key-var)
                         (literal-access database outer key-var attr value
                                         props)))]
          (case index
            nil nil
            :posting (posting-witness database key-var attr value)
            (let [keys         (r/project-distinct outer vars)
                  ^List tuples (:tuples keys)
                  key-idx      (int ((:attrs keys) key-var))
                  valid?       (case index
                                 :probe nil
                                 :eav entity-id?
                                 (if (= :db.type/string (:db/valueType props))
                                   string?
                                   int?))]
              ;; Check the entire domain before taking the specialized path.
              (when (or (nil? valid?)
                        (every? #(valid? (aget ^objects % key-idx)) tuples))
                (let [matches (FastList.)
                      store   (:store database)]
                  (doseq [^objects tuple tuples]
                    (timeout/assert-time-left)
                    (let [key (aget tuple key-idx)]
                      (when (case index
                              :eav (db/-ea-populated? database key attr)
                              :ave (some? (i/av-first-e store attr key))
                              :probe (db/-populated? database :eav key attr
                                                     value))
                        (.add matches tuple))))
                  (when qe/*explain*
                    (vswap! qe/*explain* update
                            :existence-witness-plans (fnil conj [])
                            {:strategy         :index-presence
                             :index            index
                             :attribute        attr
                             :correlation-vars vars
                             :input-keys       (.size tuples)
                             :probes           (.size tuples)
                             :matched-keys     (.size matches)}))
                  (r/relation! (:attrs keys) matches))))))))))

(defn- value-kind
  [value-type]
  (case value-type
    (:db.type/long :db.type/ref :db.type/double :db.type/float) :number
    :db.type/string                                             :string
    :db.type/instant                                            :instant
    :db.type/boolean                                            :boolean
    nil))

(defn- operand-kind
  [types arg]
  (if (shape/binding-var? arg)
    (get types arg)
    (cond (number? arg)                  :number
          (string? arg)                  :string
          (instance? java.util.Date arg) :instant)))

(defn- compatible-constant?
  [value-type value]
  (case value-type
    (:db.type/long :db.type/ref) (integer? value)
    :db.type/double              (instance? Double value)
    :db.type/float               (instance? Float value)
    :db.type/string              (string? value)
    :db.type/boolean             (instance? Boolean value)
    :db.type/instant             (= java.util.Date (class value))
    false))

(defn- safe-comparison?
  [types clause]
  (or (contains? '#{= not=} (ffirst clause))
      (let [kinds (mapv #(operand-kind types %) (rest (first clause)))]
        (and (seq kinds)
             (every? #{:number :string :instant} kinds)
             (apply = kinds)))))

(defn- pattern-kind
  [schema entity types [e attr term]]
  (when (= entity e)
    (let [props (schema attr)
          vt    (:db/valueType props)
          kind  (value-kind vt)]
      (when (and kind
                 (:db/aid props)
                 (not= :db.cardinality/many (:db/cardinality props))
                 (if (shape/binding-var? term)
                   (= kind (get types term kind))
                   (or (= term '_) (shape/placeholder? term)
                       (compatible-constant? vt term))))
        kind))))

(defn- shape
  [database vars clauses]
  (let [[entity anchor-attr anchor-var :as anchor]
        (some #(when (shape/entity-var-eav-pattern? %) %) clauses)
        bound (set vars)]
    (when (and anchor
               (contains? bound anchor-var)
               (not (contains? bound entity)))
      (let [schema (db/-schema database)
            props  (schema anchor-attr)]
        (when (and (#{:db.type/long :db.type/ref} (:db/valueType props))
                   (not (:db/noindex props)))
          (loop [remaining   (seq clauses)
                 known       bound
                 types       {entity :number}
                 patterns    []
                 predicates  []
                 multi-attr? false]
            (if-let [[clause & more] remaining]
              (if (shape/entity-var-eav-pattern? clause)
                (when-let [kind (pattern-kind schema entity types clause)]
                  (let [[_ attr term] clause
                        variable?     (shape/binding-var? term)]
                    (recur more (cond-> (conj known entity) variable?
                                  (conj term))
                           (if variable? (assoc types term kind) types)
                           (conj patterns clause) predicates
                           (or multi-attr? (not= attr anchor-attr)))))
                (when (and (shape/scalar-comparison-predicate? clause)
                           (= 3 (count (first clause)))
                           (set/subset? (shape/collect-vars clause) known))
                  (recur more known types patterns (conj predicates clause)
                         multi-attr?)))
              (when (and multi-attr?
                         (every? #(safe-comparison? types %)
                                 predicates))
                {:entity entity :anchor anchor :schema schema
                 :patterns patterns :predicates predicates}))))))))

(defn- prepare
  [shape vars]
  (let [{:keys [entity anchor schema patterns]}
        shape
        [_ anchor-attr anchor-var]
        anchor

        width      (count vars)
        attributes (->> patterns
                        (map second)
                        distinct
                        (remove #{anchor-attr})
                        (sort-by #(get-in schema [% :db/aid]))
                        vec)
        slots      (zipmap attributes
                           (range (inc width)
                                  (+ (inc width) (count attributes))))
        initial    (assoc (zipmap vars (range)) entity width)
        state
        (reduce
          (fn [{:keys [attrs] :as state} [_ attr term]]
            (let [slot (if (= attr anchor-attr)
                         (attrs anchor-var)
                         (slots attr))]
              (cond
                (or (= term '_) (shape/placeholder? term)) state
                (shape/binding-var? term)
                (if-some [previous (get attrs term)]
                  (if (== (long slot) (long previous)) state
                      (update state :checks conj [slot previous]))
                  (assoc state :attrs (assoc attrs term slot)))
                :else
                (update state :checks conj [slot term :constant]))))
          {:attrs initial :checks []} patterns)
        attrs-v    (mapv #(vector % {:skip? false}) attributes)]
    (assoc shape :attributes attributes :attrs-v attrs-v :width width
           :reader (storage/prepare-eav-scan-v-list schema attrs-v)
           :relation (r/relation! (:attrs state) nil) :checks (:checks state))))

(defn- partition-matcher
  [{:keys [relation checks predicates]} compile-predicate context]
  ;; Compiled predicates can reuse mutable argument arrays within a worker.
  (let [preds (mapv #(compile-predicate context relation (ffirst %)
                                        (rest (first %)))
                    predicates)]
    (fn [^objects row]
      (and (every? (fn [[slot value constant?]]
                     (QueryKey/equiv (aget row (int slot))
                                     (if constant? value
                                       (aget row (int value)))))
                   checks)
           (every? #(% row) preds)))))

(defn- execute-partition
  [database outer-keys plan matches?]
  (let [{:keys [anchor schema width attributes attrs-v reader]}
        plan

        [_ attr anchor-var] anchor
        width               (long width)
        props               (schema attr)
        anchor-idx          (int ((:attrs outer-keys) anchor-var))
        ^List tuples        (:tuples outer-keys)]
    ;; A mismatched input domain stays on the ordinary resolver path.
    (when (every? #(int? (aget ^objects % anchor-idx)) tuples)
      (let [^Map active   (QueryKey$KeyMap.)
            keys          (FastList.)
            matches       (FastList.)
            buffer        (FastList.)
            ;; visited, grouped-read inputs, groups, maximum buffer, matches
            ^longs counts (long-array 5)
            row           (object-array (+ width 1 (count attributes)))]
        (doseq [^objects key tuples]
          (timeout/assert-time-left)
          (let [value        (aget key anchor-idx)
                ^List bucket (or (.get active value)
                                 (let [bucket (FastList.)]
                                   (.put active value bucket)
                                   (.add keys (object-array [value]))
                                   bucket))]
            (.add bucket key)))
        (let [flush!
              (fn []
                (when-not (.isEmpty buffer)
                  (parallel/check!)
                  (aset-long counts 1 (+ (aget counts 1) (.size buffer)))
                  (aset-long counts 2 (inc (aget counts 2)))
                  (let [^List rows
                        (if reader
                          (db/-eav-scan-v-list database buffer 1 attrs-v reader)
                          buffer)]
                    (dotimes [i (.size rows)]
                      (timeout/assert-time-left)
                      (let [^objects witness (.get rows i)
                            value            (aget witness 0)
                            ^List bucket     (.get active value)]
                        (when (and bucket
                                   (not (.isEmpty bucket)))
                          (System/arraycopy
                            witness 1 row width (inc (count attributes)))
                          (let [iterator (.iterator bucket)]
                            (loop []
                              (when (.hasNext iterator)
                                (timeout/assert-time-left)
                                (let [key (.next iterator)]
                                  (System/arraycopy key 0 row 0 width)
                                  (when (matches? row)
                                    (.add matches key)
                                    (.remove iterator)
                                    (aset-long counts 4 (inc (aget counts 4)))))
                                (recur))))
                          (when (.isEmpty bucket) (.remove active value))))))
                  (.clear buffer)))
              visit!
              (fn [value eid]
                (aset-long counts 0 (inc (aget counts 0)))
                (when (zero? (bit-and (aget counts 0) 4095)) (parallel/check!))
                (if (.containsKey active value)
                  (do (.add buffer (object-array [value eid]))
                      (aset-long counts 3 (max (aget counts 3) (.size buffer)))
                      (when (<= batch-size (.size buffer)) (flush!))
                      (when-not (.containsKey active value)
                        :datalevin/terminate-visit))
                  :datalevin/terminate-visit))]
          (scan/visit-ave-entities
            (.-lmdb ^Store (:store database)) (:db/aid props)
            (:db/valueType props) keys timeout/assert-time-left visit!)
          (flush!)
          {:statistics {:strategy               :grouped-witness
                        :anchor-attribute       attr
                        :attributes             attributes
                        :input-keys             (.size tuples)
                        :anchor-keys            (.size keys)
                        :visited-witnesses      (aget counts 0)
                        :grouped-read-witnesses (aget counts 1)
                        :read-batches           (aget counts 2)
                        :max-buffered-witnesses (aget counts 3)
                        :matched-keys           (aget counts 4)}
           :relation   (r/relation! (:attrs outer-keys) matches)})))))

(defn- partition-keys
  [outer-keys anchor-var participants]
  (let [column (int ((:attrs outer-keys) anchor-var))
        parts  (mapv (fn [_] (FastList.)) (range participants))]
    (doseq [^objects tuple (:tuples outer-keys)]
      (.add ^FastList (nth parts (mod (hash (aget tuple column)) participants))
            tuple))
    (mapv #(r/relation! (:attrs outer-keys) %)
          (remove #(.isEmpty ^FastList %) parts))))

(defn- execute
  [database outer vars shape compile-predicate context]
  (let [outer-keys   (r/project-distinct outer vars)
        shape        (if *cost-pair-anchors?*
                       (existence/choose-pair-anchor
                         database outer-keys vars shape)
                       shape)
        anchor-var   (nth (:anchor shape) 2)
        participants (parallel-plan/participants
                       (.size ^List (:tuples outer-keys))
                       parallel-plan/*witness-keys-per-worker*)
        lmdb         (.-lmdb ^Store (:store database))
        plan         (prepare shape vars)
        run          (fn [keys]
                       (binding [storage/*parallel-list-scan?* false]
                         (execute-partition
                           database keys plan
                           (partition-matcher plan compile-predicate context))))
        parts        (when (< 1 participants)
                       (partition-keys outer-keys anchor-var participants))
        results      (when (< 1 (count parts))
                       (lmdb/with-read-txn [rtx lmdb :reader]
                         (parallel/map-read
                           lmdb (parallel/snapshot-id rtx) run parts)))
        results      (if (and (seq results)
                              (every? some? results))
                       results
                       [(run outer-keys)])]
    (when (every? some? results)
      (when qe/*explain*
        (let [statistics (mapv :statistics results)
              combined
              (reduce
                (fn [a b]
                  (reduce
                    (fn [a k] (update a k + (long (b k)))) a
                    [:input-keys :anchor-keys :visited-witnesses
                     :grouped-read-witnesses :read-batches :matched-keys]))
                (first statistics) (rest statistics))]
          (vswap! qe/*explain* update :existence-witness-plans (fnil conj [])
                  (assoc combined :correlation-vars vars
                         :partitions (count results)
                         :partition-key anchor-var
                         :max-buffered-witnesses
                         (reduce
                           max
                           (map :max-buffered-witnesses statistics))))))
      (if (= 1 (count results))
        (:relation (first results))
        (let [tuples (FastList.)]
          (doseq [result results]
            (.addAll tuples ^List (get-in result [:relation :tuples])))
          (r/relation! (:attrs outer-keys) tuples))))))

(defn resolve-existence
  "Return the exclusion keys needed for subtraction. A fixed posting may
  include keys absent from the input. Overlays use the ordinary resolver."
  [context outer vars clauses compile-predicate]
  (let [database qu/*implicit-source*]
    (or (resolve-single-pattern context outer vars clauses)
        (when (and *enabled?*
                   (native-read? context database))
          (when-let [shape (shape database vars clauses)]
            (execute database outer vars shape compile-predicate context))))))

(def ^:private ^:const ^long min-keys-per-group 16)

(defn- ordered-number-predicate
  [value-type]
  (case value-type
    :db.type/long int?
    :db.type/double #(and (instance? Double %) (not (Double/isNaN (double %))))
    :db.type/float #(and (instance? Float %) (not (Float/isNaN (float %))))))

(defn- extremum-rows
  [rel {:keys [keys witness minimum?]} ordered-number?]
  (let [^List tuples (:tuples rel)
        key-fn       (join/tuple-key-fn (:attrs rel) keys)
        column       (int (get (:attrs rel) witness))
        extrema      (QueryKey$KeyMap.)
        better?      (if minimum? built-ins/< built-ins/>)
        deadline     timeout/*deadline*]
    (loop [i 0]
      (if (< i (.size tuples))
        (let [^objects row (.get tuples i)
              value        (aget row column)]
          (when (zero? (bit-and i 4095)) (timeout/assert-time-left deadline))
          ;; Restrict extrema to a consistent ordering, including on old data.
          (when (ordered-number? value)
            (let [key               (key-fn row)
                  ^objects previous (.get extrema key)]
              (when (or (nil? previous) (better? value (aget previous column)))
                (.put extrema key row)))
            (recur (unchecked-inc-int i))))
        (r/relation! (:attrs rel) (FastList. (.values extrema)))))))

(defn resolve-ordered-witness
  "Resolve the body on distinct group keys, then compare each outer
  threshold with the group's extremum. Return matched correlation keys."
  [context outer vars clauses resolve-clause filter-by-pred]
  (let [database qu/*implicit-source*]
    (when (and *enabled?*
               (<= min-keys-per-group (.size ^List (:tuples outer)))
               (nil? (:prepare-call context))
               (nil? (:datalevin.rules/distinct-projection-vars context))
               (native-read? context database))
      (when-let [{:keys [keys threshold witness value-type body comparison]
                  :as plan}
                 (existence/ordered-witness database vars clauses)]
        (let [outer-keys      (r/project-distinct outer vars)
              groups          (r/project-distinct outer-keys keys)
              nkeys           (.size ^List (:tuples outer-keys))
              ngroups         (.size ^List (:tuples groups))
              ordered?        (ordered-number-predicate value-type)
              threshold-index (int (get (:attrs outer-keys) threshold))]
          (when (and (<= (* min-keys-per-group (long ngroups)) nkeys)
                     ;; Preserve the ordinary resolver's handling of lookup
                     ;; refs.
                     (every? (fn [^objects row] (every? int? row))
                             (:tuples groups))
                     (every? #(ordered? (aget ^objects % threshold-index))
                             (:tuples outer-keys)))
            (let [resolved (reduce resolve-clause (assoc context :rels [groups])
                                   body)
                  rows     (reduce join/hash-join
                                   (:rels
                                     (limit-context resolved
                                                    (conj (set keys) witness))))
                  extrema  (if (r/rel-empty rows) rows
                             (extremum-rows rows plan ordered?))]
              (when extrema
                (let [matches (if (r/rel-empty extrema)
                                (r/relation! (:attrs outer-keys) (FastList.))
                                (let [joined (join/hash-join outer-keys extrema)
                                      result (filter-by-pred
                                               (assoc context :rels [joined])
                                               comparison)]
                                  (r/project-distinct (first (:rels result))
                                                      vars)))]
                  (when qe/*explain*
                    (vswap! qe/*explain* update :existence-witness-plans
                            (fnil conj [])
                            {:strategy :grouped-extremum
                             :correlation-vars vars :group-vars keys
                             :input-keys nkeys :groups ngroups
                             :witnesses (count (:tuples rows))
                             :extrema (count (:tuples extrema))
                             :matched-keys (count (:tuples matches))}))
                  matches)))))))))

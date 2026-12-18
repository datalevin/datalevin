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
  "Aggregate products of independent many-valued attributes by entity."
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
   [datalevin.query.optimizer.properties :as props]
   [datalevin.query.optimizer.requirements :as req]
   [datalevin.query.parallel :as parallel]
   [datalevin.query.plan :as qplan]
   [datalevin.scan :as cursor]
   [datalevin.storage.metadata :as metadata]
   [datalevin.storage.scan :as scan])
  (:import
   [clojure.lang LazilyPersistentVector]
   [datalevin.binding.cpp CppLMDB]
   [datalevin.db DB]
   [datalevin.parser Constant FindRel Pattern PlainSymbol Predicate Variable]
   [java.lang AutoCloseable]
   [java.nio ByteBuffer]
   [java.util ArrayList Arrays Date]
   [org.eclipse.collections.api.block.procedure.primitive LongObjectProcedure]
   [org.eclipse.collections.impl.list.mutable.primitive LongArrayList]
   [org.eclipse.collections.impl.map.mutable.primitive LongObjectHashMap]
   [org.eclipse.collections.impl.set.mutable.primitive LongHashSet]))

(def ^:dynamic *enabled?* true)

(def ^:dynamic *filter-access*
  "Force :probe or :scan for comparisons on filtered aggregates."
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

(defn- column [entity sources element]
  (if (= entity element)
    [:entity :db/id]
    (let [op   (get-in element [:fn :symbol])
          args (:args element)
          attr (sources (first args))]
      (when (and (dp/aggregate? element)
                 (instance? PlainSymbol (:fn element))
                 (= 1 (count args))
                 attr
                 (#{'count 'count-distinct 'sum 'avg 'min 'max} op))
        [op attr]))))

(defn- layout
  "Discharge independence structurally before asking what each branch
  must contribute. A shared value or a residual test can couple branches."
  [{:keys [qwhere qfind] :as parsed}]
  (when (and (every? entity-pattern? qwhere)
             (apply = (map #(first (:pattern %)) qwhere)))
    (let [patterns (mapv :pattern qwhere)
          [e]      (first patterns)
          branches (filterv #(instance? Variable (nth % 2)) patterns)
          values   (mapv #(nth % 2) branches)
          attrs    (mapv #(-> % second :value) branches)
          sources  (assoc (zipmap values attrs) e :db/id)
          filters  (remove #(instance? Variable (nth % 2)) patterns)
          [_ k v]  (first filters)
          elements (dp/find-elements qfind)
          groups   (filter #(instance? Variable %) elements)
          grouped? (boolean (seq groups))]
      (when (and (<= 2 (count branches))
                 (or (empty? filters)
                     (and (= 1 (count filters))
                          (not-any? #{(:value k)} attrs)))
                 (or (not grouped?)
                     (and (instance? FindRel qfind)
                          (= [e] groups))))
        (let [columns  (mapv #(column e sources %) elements)
              aggs     (filterv #(not= :entity (first %)) columns)
              consumer (req/result parsed)]
          (when (and (every? some? columns)
                     (seq aggs))
            (when-let [factors (req/independent-branches
                                 consumer (:symbol e)
                                 (mapv (fn [v a] {:var (:symbol v) :attr a})
                                       values attrs))]
              {:attrs attrs :columns columns :aggregates aggs
               :consumer consumer :factors factors
               :selector (when k {:attr (:value k) :value (:value v)})
               :grouped? grouped?})))))))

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
  "Reuse a fully pushed range. Its variable must be absent from all
  counted branches and from the aggregate identity."
  [{:keys [qwhere] :as parsed} graph]
  (let [patterns (filterv #(instance? Pattern %) qwhere)
        tests    (remove #(instance? Pattern %) qwhere)]
    (when (and (<= 3 (count patterns))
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
                   (= (inc (count branches)) (count patterns))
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

(defn- supported? [schema {:keys [attrs selector numeric]}]
  (and (every? #(#{:db.type/long :db.type/ref} (:db/valueType (schema %)))
               numeric)
       (every? #(let [props (schema %)]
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

(defn- branch-layout
  "Assign one count slot per physical attribute. Numeric inputs also
  keep positive and negative sums and both extrema."
  [attrs numeric]
  (loop [offset 0
         todo   (seq attrs)
         slots  {}]
    (if-let [a (first todo)]
      (recur (+ offset (if (numeric a) 5 1))
             (next todo) (assoc slots a offset))
      {:width offset :slots slots})))

(defn- numeric-input [{:keys [needs attr]}]
  (when (some needs [:sum :min :max]) attr))

(defn- delivery [numeric {:keys [attr] :as factor}]
  (assoc factor :delivers (if (numeric attr)
                            #{:multiplicity :sum :min :max}
                            #{:multiplicity})))

(defn- price-plan
  "Start with the smallest index. Limit the size of the entity table
  and avoid full scans of disproportionately large branches."
  [store lmdb schema
   {:keys [attrs selector numeric aggregates weights] :as spec}]
  (let [sizes  (into {} (map (fn [a] [a (i/a-size store a)]))
                     (distinct attrs))
        order  (sort-by sizes (keys sizes))
        n      (long (sizes (first order)))
        props  (when selector (schema (:attr selector)))
        size   (when selector (filter-size store lmdb props selector))
        heap   (.maxMemory (Runtime/getRuntime))
        layout (branch-layout order numeric)
        bytes  (+ (if selector 256 192) (* 8 (long (:width layout))))
        cap    (quot heap (* 8 bytes))
        [op a] (first aggregates)
        general?
        (or (< (count weights) (count attrs)) (< 1 (count aggregates)))]
    (when (and (pos? n)
               (if selector
                 (<= (long size) cap)
                 (and (<= (long (sizes (last order))) (* 32 n))
                      (<= n cap))))
      (assoc spec
             :initial-size (min 65536 n)
             :width (:width layout)
             :checks (long-array (map (:slots layout) order))
             :offsets (long-array (map (:slots layout) weights))
             :columns (mapv (fn [[f attr]]
                              [f (get (:slots layout) attr -1)])
                            (:columns spec))
             :branches (mapv #(assoc (schema %)
                                     :offset ((:slots layout) %)
                                     :numeric? (boolean (numeric %)))
                             order)
             :scan-size (reduce + (vals sizes))
             :sizes sizes
             :smallest n
             :filter-props props
             :summary
             (cond-> {:operator (if general?
                                  :factored-aggregate
                                  (keyword (str "factored-" op)))
                      :attributes attrs
                      :branch-sizes (mapv sizes attrs)}
               general? (assoc :aggregates aggregates)
               (and (not general?)
                    (= op 'sum)) (assoc :sum-attribute a)
               selector (assoc :filter-attribute (:attr selector)
                               :filter-size size)
               (:window selector)
               (assoc :filter-range (:window selector)))))))

(defn- plan-at
  "Read the relevant schema records and their revision together."
  [^DB database lmdb {:keys [attrs selector] :as spec}]
  (let [rtx (i/get-rtx lmdb)]
    (try
      (let [keys   (cond-> (set attrs) selector (conj (:attr selector)))
            schema (into {} (for [k keys]
                              [k (custom/metadata-value-at
                                   lmdb rtx c/schema k :attr)]))]
        (when (and (supported? schema spec)
                   (every? #(req/supplies? (:needs %) (:delivers %))
                           (:factors spec)))
          (when-let [choice (price-plan (.-store database) lmdb schema spec)]
            (assoc choice :database database :lmdb lmdb
                   :schema-revision (metadata/schema-revision lmdb)))))
      (finally (i/return-rtx lmdb rtx)))))

(defn- candidate [^DB database {:keys [factors] :as spec}]
  (let [weights (into [] (keep #(when (:multiplicity (:needs %)) (:attr %)))
                      factors)]
    ;; With no multiplicative inputs, ordinary existence checks suffice.
    (when (seq weights)
      (let [lmdb    (db/standalone-local-kv database)
            numeric (into #{} (keep numeric-input) factors)]
        (when (and lmdb
                   (instance? CppLMDB (kv/raw-lmdb lmdb))
                   (not (db/pending-tx-cache? database)))
          (plan-at database lmdb
                   (assoc spec :numeric numeric :weights weights
                          :factors (mapv #(delivery numeric %) factors))))))))

(defn plan-memo
  "Offer a factored alternative only on a standalone reader with nested
  snapshot reuse across all scans."
  [{:keys [parsed-q graph sources rules rels late-clauses access-plans]
    :as   context}]
  (when (and *enabled?*
             (<= 2 (count (:qwhere parsed-q)))
             (some dp/aggregate? (dp/find-elements (:qfind parsed-q)))
             (= 1 (count (:qin parsed-q)))
             (= 1 (count sources))
             (empty? rels)
             (empty? rules)
             (empty? late-clauses)
             (empty? access-plans)
             (instance? DB (sources '$))
             (not (.isVirtual (Thread/currentThread))))
    (when-let [spec (if (some #(instance? Predicate %) (:qwhere parsed-q))
                      (range-layout parsed-q graph)
                      (layout parsed-q))]
      (let [names   (::req/original-vars context)
            spec    (if (and qplan/*explain*
                             (seq names))
                      (update spec :factors
                              (fn [fs]
                                (mapv #(update % :var (fn [v] (get names v v)))
                                      fs)))
                      spec)
            product (candidate (sources '$) spec)
            memo    (when product (props/aggregate-memo context product))]
        (when qplan/*explain*
          (vswap! qplan/*explain* assoc-in
                  [:consumer-requirements :branches]
                  (:factors (or (get-in memo [:selected :plan]) spec))))
        memo))))

(def ^:private all-values [[[:closed c/v0] [:closed c/vmax]]])

(defn- add-number!
  "Mark overflow with -1 in the nonnegative subtotal. Only a sum or
  average of a complete group needs to check this marker."
  [^longs state ^long offset ^ByteBuffer buffer]
  (let [x      (long (bits/avg->inline-value buffer))
        first? (= 1 (aget state offset))
        hi     (inc offset)
        i      (if (neg? x) (+ offset 2) hi)
        lo     (+ offset 3)
        up     (+ offset 4)]
    (when-not (neg? (aget state hi))
      (try
        (aset state i (Math/addExact (aget state i) x))
        (catch ArithmeticException _
          (aset state hi -1))))
    (when (or first? (< x (aget state lo))) (aset state lo x))
    (when (or first? (> x (aget state up))) (aset state up x))
    nil))

(defn- scan-branches
  "Allocate state only for the smallest index or selected entities.
  A repeated attribute shares its count and numeric slots."
  [lmdb ^LongArrayList ids ^LongObjectHashMap table branches width]
  (when ids
    (dotimes [j (.size ids)]
      (when (zero? (bit-and j 4095)) (parallel/check!))
      (.put table (.get ids j) (long-array width))))
  (doseq [{:keys [db/aid db/valueType offset numeric?]} branches]
    (let [visited (long-array 1)
          slot    (long offset)
          first?  (and (nil? ids)
                       (zero? slot))]
      (scan/ave-tuples-scan*
        lmdb aid valueType all-values nil
        (fn [entry]
          (let [pos (aget visited 0)
                e   (.getLong ^ByteBuffer (lmdb/v entry) 0)]
            (when (zero? (bit-and pos 4095)) (parallel/check!))
            (aset-long visited 0 (inc pos))
            (when-let [^longs state
                       (or (.get table e)
                           (when first?
                             (let [v (long-array width)]
                               (.put table e v)
                               v)))]
              (aset state slot (inc (aget state slot)))
              (when numeric? (add-number! state slot (lmdb/k entry))))))))))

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

(defn- entity-reader
  "Merge sorted branch IDs with each entity's sorted EAV entries.
  The reducer consumes the result before the next seek."
  [branches width]
  (let [state   (long-array width)
        order   (sort-by :db/aid branches)
        aids    (long-array (map :db/aid order))
        slots   (long-array (map :offset order))
        numeric (boolean-array (map :numeric? order))
        last-i  (dec (alength aids))]
    (fn [iter ^long e]
      (Arrays/fill state (long 0))
      (loop [more? (lmdb/seek-key iter e :id)
             i     0
             seen  0]
        (when more?
          (let [^ByteBuffer value (lmdb/next-val iter)
                aid               (.getInt value 0)
                k                 (if (> aid (aget aids i)) (inc i) i)]
            (when (= 4095 (bit-and seen 4095)) (parallel/check!))
            ;; Stop if we passed a required attribute without seeing it.
            (when (and (<= k last-i)
                       (or (= k i)
                           (pos? (aget state (aget slots i)))))
              (when (= aid (aget aids k))
                (let [slot (aget slots k)]
                  (aset state slot (inc (aget state slot)))
                  (when (aget numeric k)
                    (add-number! state slot value))))
              (recur (lmdb/has-next-val iter) k (inc seen))))))
      state)))

(defn- probe-branches
  [lmdb ^LongArrayList ids ^LongObjectProcedure emit! branches width]
  (let [read! (entity-reader branches width)]
    (cursor/scan lmdb c/eav
      (with-open [^AutoCloseable iter
                  (lmdb/val-iterator (lmdb/iterate-list-val-full dbi rtx cur))]
        (dotimes [j (.size ids)]
          (when (zero? (bit-and j 255)) (parallel/check!))
          (let [e (.get ids j)]
            (.value emit! e (read! iter e)))))
      (throw e))))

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
    {:access     (or *filter-access*
                     (if (<= work (long scan-size)) :probe :scan))
     :selected   (.size ^LongArrayList ids)
     :probe-work work
     :scan-work  scan-size}))

(defn- multiplicity
  "Every attribute must be present. Multiply only retained witnesses,
  including repeated occurrences of the same attribute."
  ^long [^longs state ^longs checks ^longs offsets]
  (let [n (alength offsets)]
    (loop [i 0]
      (cond
        (= i (alength checks))
        (loop [j 0
               m 1]
          (if (< j n)
            (recur (inc j) (Math/multiplyExact m (aget state (aget offsets j))))
            m))
        (zero? (aget state (aget checks i))) 0
        :else (recur (inc i))))))

(defn- weighted-sum!
  "Keep both signs separate across entities as well as within a branch."
  ^long [^longs state ^long offset ^long n ^longs group]
  (let [pos (aget state (inc offset))
        neg (aget state (+ offset 2))]
    (when (neg? pos) (throw (ArithmeticException.)))
    (let [weight (quot n (aget state offset))
          hi     (Math/multiplyExact pos weight)
          lo     (Math/multiplyExact neg weight)]
      (if group
        (do (aset group 0 (Math/addExact (aget group 0) hi))
            (aset group 1 (Math/addExact (aget group 1) lo))
            (+ (aget group 0) (aget group 1)))
        (+ hi lo)))))

(defn- output-column
  "Read a per-entity statistic, optionally accumulating across entities.
  The global row is finalized after the last entity."
  [grouped? [op slot]]
  (let [offset (long slot)
        group  (when-not grouped? (long-array 2))]
    (case op
      :entity (fn [_ e _] e)
      count (fn [_ _ n] n)
      count-distinct
      (if (neg? offset)
        (fn [state _ _]
          (if group
            (if state
              (aset group 0 (inc (aget group 0)))
              (aget group 0))
            1))
        (fn [^longs state _ _] (aget state offset)))
      (sum avg)
      (fn [^longs state ^long e ^long n]
        (let [v (cond
                  (nil? state) (+ (aget group 0) (aget group 1))
                  (neg? offset)
                  (let [x (Math/multiplyExact e n)]
                    (if group
                      (aset group 0 (Math/addExact (aget group 0) x))
                      x))
                  :else (weighted-sum! state offset n group))]
          (if (and (= op 'avg)
                   (or grouped? (nil? state)))
            ;; Divide exactly before converting, as in aggregate-avg.
            (double (/ (long v) n))
            v)))
      (min max)
      (let [min? (= 'min op)
            i    (+ offset (if min? 3 4))]
        (fn [^longs state ^long e _]
          (if state
            (let [v (if (neg? offset) e (aget state i))]
              (when (and group
                         (or (zero? (aget group 1))
                             (if min?
                               (< v (aget group 0))
                               (> v (aget group 0)))))
                (aset group 0 v)
                (aset group 1 1))
              v)
            (aget group 0)))))))

(defn- output-row [^objects ops state ^long e ^long n]
  (let [row (object-array (alength ops))]
    (dotimes [i (alength ops)]
      (aset row i ((aget ops i) state e n)))
    (LazilyPersistentVector/createOwning row)))

(defn- reduce-branches
  "Both access paths deliver one state per entity. Probes reuse their
  state as soon as the reducer has consumed it."
  [{:keys [lmdb branches width grouped? columns checks offsets initial-size]}
   ids access]
  (let [ops    (object-array (map #(output-column grouped? %) columns))
        rows   (ArrayList.)
        totals (long-array 3)
        emit!
        (reify LongObjectProcedure
          (value [_ e state]
            (let [i (aget totals 2)
                  n (multiplicity state checks offsets)]
              (when (zero? (bit-and i 4095)) (parallel/check!))
              (aset totals 2 (inc i))
              (when (pos? n)
                (aset totals 0 (Math/addExact (aget totals 0) n))
                (aset totals 1 (inc (aget totals 1)))
                (if grouped?
                  (.add rows (output-row ops state e n))
                  (dotimes [j (alength ops)]
                    ((aget ops j) state e n)))))))]
    (if (= (:access access) :probe)
      (probe-branches lmdb ids emit! branches width)
      (let [size  (if ids (.size ^LongArrayList ids) initial-size)
            table (LongObjectHashMap. (int size))]
        (scan-branches lmdb ids table branches width)
        (.forEachKeyValue table emit!)))
    (let [n (aget totals 0)]
      {:input-tuples n
       :entities (aget totals 1)
       :rows (cond
               grouped? (vec rows)
               (zero? n) []
               :else [(output-row ops nil 0 n)])})))

(defn execute
  "Pin selection and counting to one reader. Replan on a schema change."
  [context {:keys [lmdb schema-revision summary scan-size] :as choice}]
  (let [rtx (i/get-rtx lmdb)]
    (try
      (when (= (long schema-revision) (metadata/schema-revision lmdb))
        (let [ids    (when-let [selector (:selector choice)]
                       (selected-ids lmdb (:filter-props choice) selector))
              access (when ids (filtered-access lmdb ids scan-size))]
          (try
            (let [result (reduce-branches choice ids access)]
              (assoc context :rels [] :late-clauses []
                     :fused-aggregation result
                     :fused-aggregation-plan
                     (merge summary access (dissoc result :rows))))
            (catch ArithmeticException err
              ;; Replay before publishing any groups. Another order may
              ;; still produce a representable sum.
              (if (some #(#{'sum 'avg} (first %)) (:aggregates choice))
                {:fallback :sum-overflow-risk}
                (throw err))))))
      (finally (i/return-rtx lmdb rtx)))))

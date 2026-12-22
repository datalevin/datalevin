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
   [datalevin.interface :as i]
   [datalevin.lmdb :as lmdb]
   [datalevin.query.optimizer.factored :as planner]
   [datalevin.query.parallel :as parallel]
   [datalevin.scan :as cursor]
   [datalevin.storage.metadata :as metadata]
   [datalevin.storage.scan :as scan])
  (:import
   [clojure.lang LazilyPersistentVector]
   [java.lang AutoCloseable]
   [java.nio ByteBuffer]
   [java.util ArrayList Arrays]
   [org.eclipse.collections.api.block.procedure.primitive LongObjectProcedure]
   [org.eclipse.collections.impl.list.mutable.primitive LongArrayList]
   [org.eclipse.collections.impl.map.mutable.primitive LongObjectHashMap]
   [org.eclipse.collections.impl.set.mutable.primitive LongHashSet]))

(def ^:dynamic *enabled?* true)

(def ^:dynamic *filter-access*
  "Force :probe or :scan for comparisons on filtered aggregates."
  nil)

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
  [context {:keys [lmdb schema-revision summary] :as choice}]
  (let [rtx (i/get-rtx lmdb)]
    (try
      (when (and (= (long schema-revision) (metadata/schema-revision lmdb))
                 (planner/state-fits? choice rtx))
        (let [ids    (when-let [selector (:selector choice)]
                       (selected-ids lmdb (:filter-props choice) selector))
              access (when ids
                       (planner/filtered-access
                         choice ids rtx *filter-access*))]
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

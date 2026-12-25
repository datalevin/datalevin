;;
;; Copyright (c) Huahai Yang. All rights reserved.
;; The use and distribution terms for this software are covered by the
;; Eclipse Public License 2.0 (https://opensource.org/license/epl-2-0)
;; which can be found in the file LICENSE at the root of this distribution.
;; By using this software in any fashion, you are agreeing to be bound by
;; the terms of this license.
;; You must not remove this notice, or any other, from this software.
;;
(ns ^:no-doc datalevin.db.tx.compile.prepared
  "Bind prepared scalar and blind rows to compiler-owned operands."
  (:require
   [datalevin.db.tx.compile.blind
    :refer [collect-blind-unique-value! compile-blind-attribute!
            finish-blind-plan lower-literal-blind-template]]
   [datalevin.db.tx.compile.scalar
    :refer [append-scalar-candidate! correct-scalar-candidates!
            prepare-scalar-entity-read scalar-entity-operand
            scalar-update-entity-reads]]
   [datalevin.db.tx.compile.shared
    :refer [apply-conversion ctx-attr-info literal-tempid-key operand-decline
            positive-literal-id? snapshot-request value-conversion]]
   [datalevin.db.tx.plan :as plan]
   [datalevin.prepare
    :refer [canonical-scalar-value? inert-scalar-value?]]
   [datalevin.validate :as vld])
  (:import
   [datalevin.db.tx.plan AttrInfo BlindEntity BlindField BlindRows
    BlindTemplate ScalarEntityRead ScalarSequence]
   [java.util HashMap HashSet]
   [org.eclipse.collections.impl.set.mutable.primitive LongHashSet]
   [org.eclipse.collections.impl.list.mutable FastList]))

(defn prepared-write-attribute
  "Bind reusable addition metadata without consulting parameter values."
  [ctx infos attr strategy]
  (when (and (keyword? attr)
             (pos? (count (name attr))))
    (let [^AttrInfo info (ctx-attr-info ctx infos attr)]
      (when (case strategy
              :scalar (and (.-literal-scalar-with-refs? info)
                           (not (identical? :db.type/ref (.-value-type info))))
              :scalar-program (.-scalar-program? info)
              :blind (some? (.-blind-kinds info))
              :mixed (.-insert? info)
              false)
        info))))

(defn prepared-scalar-match?
  "Prove a scalar match operand without correction. CAS compares its original
  expected value; native retractions require a canonical storage operand."
  [ctx ^AttrInfo info value cas?]
  (or (nil? value)
      (and (inert-scalar-value? value)
           (or cas? (canonical-scalar-value? (:validate-data? (:opts ctx))
                                            (.-value-type info) value)))))

(defn prepared-program-entity
  "Keep existing IDs and canonical lookup operands symbolic until the writer.
  Transaction IDs, tempids and opaque lookup values retain demanded execution."
  [ctx value]
  (when-not (identical? :db/current-tx value)
    (scalar-entity-operand ctx value true)))

(defn prepared-program-reference
  "Keep canonical reference IDs and lookups. Other numeric representations
  retain ordinary CAS diagnostics and correction through the demanded route."
  [ctx value]
  (when (or (instance? Long value) (keyword? value)
            (identical? clojure.lang.PersistentVector (class value)))
    (prepared-program-entity ctx value)))

(defn prepared-scalar-value
  "Fill a final operand. Failures and host values retain the ordinary writer
  rejection checkpoint."
  [ctx ^AttrInfo info value]
  (if info
    (let [validate? (:validate-data? (:opts ctx))]
      (apply-conversion
        validate? (value-conversion validate? (.-value-type info) value) value))
    operand-decline))

(defn append-prepared-scalar!
  "Bind a program instruction that still requires correction scratch.
  All proofs are value-specific; this worker invokes no runtime callbacks."
  [ctx ^AttrInfo info candidates seen raw-e attr value]
  (let [conversion (if info
                     (value-conversion (:validate-data? (:opts ctx))
                                       (.-value-type info) value)
                     operand-decline)]
    (when-not (identical? operand-decline conversion)
      (when-let [e (scalar-entity-operand ctx raw-e true)]
        (or (append-scalar-candidate! candidates seen e attr value conversion)
            ;; A typed replacement chain can use execution-local value slots.
            ;; Aliases are excluded by the template binder before selection.
            (when (.-typed? info)
              (append-scalar-candidate! candidates nil e attr value conversion)
              :datalevin.db.tx.compile/dependent-scalar))))))

(defn correct-prepared-scalars!
  "Correct a fully proven prepared binding, preserving ordinary rejection."
  [ctx candidates]
  (let [validate? (:validate-data? (:opts ctx))]
    (correct-scalar-candidates! candidates
                                #(apply-conversion validate? %1 %2))))

(defn bind-prepared-scalar-rows
  "Bind scalar programs into their final entries in one input walk. Pure
  corrections fill those entries directly; fixed dependency/read layouts are
  retained and aliases remain unresolved until the existing writer."
  [template rows]
  (let [ctx          (:ctx template)
        fixed        (:fixed-layout template)
        operations   (:operations template)
        row-count    (count rows)
        op-count     (count operations)
        explicit?    (:explicit? template)
        seen         (when-not fixed (HashMap.))
        entries      (volatile! (transient []))
        required-eid (long-array 1)
        aliases?     (volatile! false)
        dependent?   (volatile! (boolean (:dependent? fixed)))
        bind-op!
        (fn [op row]
          (let [e  (scalar-entity-operand ctx ((:entity op) row) true)
                tx (when-let [f (:tx op)] (f row))]
            (when (and e
                       (or (nil? tx) (positive-literal-id? tx)))
              (if (instance? Long e)
                (aset required-eid 0 (max (aget required-eid 0)
                                          (.longValue ^Long e)))
                (vreset! aliases? true))
              (let [fields (:fields op)]
                (loop [i 0]
                  (if (< i (count fields))
                    (let [[attr value ^AttrInfo info]
                          (nth fields i)
                          value (prepared-scalar-value ctx info (value row))]
                      (when (and (not (identical? operand-decline value))
                                 (or (append-scalar-candidate!
                                       nil seen e attr value nil)
                                     (when (.-typed? info)
                                       (vreset! dependent? true))))
                        (vswap! entries conj!
                                (if explicit?
                                  (cond-> [e attr value (some-> tx long)]
                                    (:annotations op) (conj (:annotations op)))
                                  [e attr value]))
                        (recur (unchecked-inc i))))
                    true))))))]
    (when
        (and
          (not (:auto-entity-time? (:opts ctx)))
          (loop [row-index 0
                 op-index  0]
            (if (< row-index row-count)
              (when (bind-op! (nth operations op-index) (nth rows row-index))
                (if (= (unchecked-inc op-index) op-count)
                  (recur (unchecked-inc row-index) 0)
                  (recur row-index (unchecked-inc op-index))))
              true))
          (not (and @dependent?
                    (or @aliases? (not (:typed-scalar? template))))))
      (let [entries (persistent! @entries)
            sequence
            (when @dependent?
              (if fixed
                (let [^ScalarSequence layout (:sequence-layout fixed)]
                  (ScalarSequence.
                    entries (.-slots layout) (.-slot-count layout)))
                (plan/scalar-sequence entries)))]
        (when (seq entries)
          (cond->
              (plan/->TxPlan
                ctx
                (cond sequence :scalar-sequence
                      @aliases? :scalar-aliases
                      :else :scalar)
                (or sequence entries)
                (when-not (or @aliases? sequence (:single-attribute? template))
                  (if fixed
                    (:entity-reads fixed)
                    (scalar-update-entity-reads
                      #(.-props ^AttrInfo (get (:infos template) %)) entries))))
            (not @aliases?)               (plan/with-scalar-eid-bound
                                            (aget required-eid 0))
            explicit?                     (assoc :explicit-tx? true)
            (:single-attribute? template) (assoc :single-attribute? true)))))))

(defn canonical-binding-fields?
  "Whether retained fields admit direct scalar-value binding. Collection,
  reference and untyped operands keep the general preparation checkpoint."
  [fields]
  (and (seq fields)
       (every?
         (fn [[_ _ ^AttrInfo info]]
           (and info
                (.-typed? info)
                (not (#{:db.type/ref :db.type/tuple} (.-value-type info)))
                (not (identical? :db.cardinality/many
                                 (:db/cardinality (.-props info))))))
         fields)))

(defn scalar-map-layout
  "Compile the permutation from EAV scan order to report field order."
  [schema attributes]
  (when-let [^ScalarEntityRead layout
             (prepare-scalar-entity-read schema attributes)]
    (let [names (.-names layout)
          slots (zipmap attributes (range))]
      (ScalarEntityRead. names (.-aids layout) (int-array (map slots names))))))

(defn- inline-column?
  [[_ _ ^AttrInfo info]]
  (let [props (.-props info)]
    (and (.-fuse-blind? info)
         (:db/aid props)
         (not (vld/definition? props))
         (#{:db.type/string :db.type/long :db.type/boolean :db.type/uuid
            :db.type/float :db.type/double} (.-storage-type info)))))

(defn- blind-field
  "Compile the canonical case once. Only a sufficient type proof can skip
  prepared-scalar-value. All corrections and rejections still go through it."
  [[attr read ^AttrInfo info]]
  (let [guard (case (.-value-type info)
                :db.type/long    Long
                :db.type/string  String
                :db.type/keyword clojure.lang.Keyword
                :db.type/boolean Boolean
                :db.type/uuid    java.util.UUID
                :db.type/bytes   (class (byte-array 0))
                nil)]
    (BlindField. attr read info guard (some? (:db/unique (.-props info)))
                 (:db/aid (.-props info)))))

(defn canonical-blind-layout
  "Prove a fixed row's identity and read layout once, independently of values.
  Every execution still checks its actual unique AVs and current writer state."
  [ctx fields]
  (when (and (not (:auto-entity-time? (:opts ctx)))
             (canonical-binding-fields? fields)
             ;; The upsert reader may hold a cursor across scalar comparisons.
             (every? (fn [[_ _ ^AttrInfo info]]
                       (contains? plan/ordinary-scalar-types
                                  (.-value-type info)))
                     fields))
    (let [unique-fields
          (filter (fn [[_ _ ^AttrInfo info]] (:db/unique (.-props info)))
                  fields)
          identity-attr
          (when (= 1 (count unique-fields))
            (let [[attr _ ^AttrInfo info] (first unique-fields)]
              (when (identical? :db.unique/identity (:db/unique (.-props info)))
                attr)))]
      {:fields        (object-array (map blind-field fields))
       :inline?       (and identity-attr
                           (every? inline-column? fields))
       :identity-attr identity-attr
       :upsert-columns
       (when identity-attr
         (int-array (keep-indexed (fn [i [a]]
                                    (when (not= a identity-attr) i))
                                  fields)))
       :entity-read
       (when identity-attr
         (scalar-map-layout
           (:schema ctx)
           (into [] (comp (map first) (remove #{identity-attr})) fields)))})))

(defn- bound-blind-attrs
  [ctx row ^objects fields avs fuse? flat]
  (let [size            (alength fields)
        ^FastList attrs (or flat (FastList. (int (* 2 size))))]
    (loop [i 0]
      (if (< i size)
        (let [^BlindField field (aget fields i)
              attr               (.-attr field)
              info               (.-info field)
              ^Class guard       (.-guard field)
              raw                ((.-read field) row)
              value              (if (and guard
                                          (.isInstance guard raw))
                                   raw
                                   (prepared-scalar-value ctx info raw))]
          (when (and (not (identical? operand-decline value))
                     (or (not (.-unique? field))
                         (collect-blind-unique-value!
                           avs nil 0 fuse? info attr value)))
            (when-not flat (.add attrs attr))
            (.add attrs value)
            (recur (unchecked-inc i))))
        attrs))))

(defn bind-flat-blind-rows
  "Bind fixed-shape inserts into one value list per batch. Keep explicit
  tempids in row order after checking each normalized key for duplicates."
  [template rows layout match-row?]
  (let [ctx       (:ctx template)
        op        (first (:operations template))
        fields    (first (:fields layout))
        entity    (:entity op)
        explicit? (contains? (:source op) :db/id)
        tempids   (when explicit? (HashSet.))
        n         (count rows)
        ;; Reserve two slots for storage metadata after the encoded rows.
        cells     (* n (alength ^objects fields))
        flat      (when (and (>= n 8)
                             (<= cells (- Integer/MAX_VALUE 2)))
                    (FastList. (int cells)))
        ids       (when (and flat
                             explicit?)
                    (FastList. n))
        entities  (when-not flat (FastList. n))
        avs       (if (and flat
                           (:identity-attrs layout))
                    (FastList. n) (FastList.))
        fuse?     (volatile! (:fuse? template))]
    (when (reduce
            (fn [_ row]
              (if (or (nil? match-row?) (match-row? row))
                (let [e     (when explicit? (entity row))
                      attrs (when (or (not explicit?)
                                      (when-let [key (literal-tempid-key e)]
                                        (.add tempids key)))
                              (bound-blind-attrs ctx row fields avs
                                                 fuse? flat))]
                  (if attrs
                    (if flat
                      (do (when ids (.add ^FastList ids e)) true)
                      (.add ^FastList entities (BlindEntity. e attrs)))
                    (reduced false)))
                (reduced false)))
            true rows)
      (finish-blind-plan
        ctx (:infos template)
        (if flat
          (BlindRows. fields flat n ids (boolean (:inline? layout))
                      (:upsert-columns layout))
          entities)
        (when-not (.isEmpty avs) avs) false @fuse? layout))))

(defn bind-prepared-blind-rows
  "Fill final blind operands for a compiled flat, typed program. Multiple
  operations and pure corrections need no BlindSource or triple lowering."
  [template rows layout]
  (let [ctx        (:ctx template)
        operations (:operations template)
        fields     (:fields layout)
        row-count  (count rows)
        op-count   (count operations)
        entities   (FastList. (int (* row-count op-count)))
        avs        (FastList.)
        tempids    (HashSet.)
        fuse?      (volatile! (:fuse? template))]
    (when
        (loop [row-index 0]
          (if (< row-index row-count)
            (let [row (nth rows row-index)]
              (when (loop [op-index 0]
                      (if (< op-index op-count)
                        (let [operation (nth operations op-index)
                              explicit? (contains? (:source operation) :db/id)
                              e         (when explicit?
                                          ((:entity operation) row))
                              key       (when explicit?
                                          (literal-tempid-key e))]
                          (when-let [attrs (when (or (not explicit?)
                                                     (and key
                                                          (.add tempids key)))
                                             (bound-blind-attrs
                                               ctx row (nth fields op-index)
                                               avs fuse? nil))]
                            (.add entities (BlindEntity. e attrs))
                            (recur (unchecked-inc op-index))))
                        true))
                (recur (unchecked-inc row-index))))
            true))
      (finish-blind-plan
        ctx (:infos template) entities
        (when-not (.isEmpty avs) avs) false @fuse? layout))))

(defn bind-scalar-operations
  "Reuse immutable operation vectors, replacing only pure corrected operands."
  [ctx forms ^AttrInfo info match-row?]
  (when (and info
             (.-update? info)
             (.-typed? info)
             (not (:auto-entity-time? (:opts ctx))))
    (let [forms (snapshot-request forms)
          size  (count forms)
          seen  (when (> size 1) (LongHashSet.))]
      (when (pos? size)
        (loop [index        0
               bound        forms
               dependent?   false
               required-eid 0]
          (if (< index size)
            (let [row (nth forms index)]
              (when (match-row? row)
                (let [e (nth row 1)]
                  (when (and (instance? Long e)
                             (pos? (.longValue ^Long e)))
                    (let [e     (.longValue ^Long e)
                          raw   (nth row 3)
                          value (prepared-scalar-value ctx info raw)]
                      (when-not (identical? operand-decline value)
                        (recur (unchecked-inc index)
                               (if (identical? raw value) bound
                                   (assoc bound index (assoc row 3 value)))
                               (or dependent?
                                   (and seen
                                        (not (.add ^LongHashSet seen e))))
                               (max required-eid e))))))))
            (plan/with-scalar-eid-bound
              (if dependent?
                (plan/->TxPlan
                  ctx :scalar-sequence
                  (plan/scalar-sequence (mapv #(subvec % 1) bound)) nil)
                (assoc (plan/->TxPlan ctx :scalar-operations bound nil)
                       :single-attribute? true))
              required-eid)))))))

(defn prepared-literal?
  "Prove a definition's scalar map key without invoking a host method."
  [value]
  (inert-scalar-value? value))

(defn append-prepared-blind!
  "Collect one parameter value with the existing blind proof/expansion rule."
  [ctx attrs info attr value]
  (compile-blind-attribute! ctx attrs info attr value false nil))

(defn finish-prepared-blind
  "Lower fresh, fully proven private operands with the shared uniqueness rules.
  Sources have distinct inert tempids and no runtime correction instructions."
  [ctx entries infos identity? fuse?]
  (lower-literal-blind-template
    (BlindTemplate. ctx entries infos identity? fuse?) true))

;;
;; Copyright (c) Nikita Prokopov, Huahai Yang. All rights reserved.
;; The use and distribution terms for this software are covered by the
;; Eclipse Public License 2.0 (https://opensource.org/license/epl-2-0)
;; which can be found in the file LICENSE at the root of this distribution.
;; By using this software in any fashion, you are agreeing to be bound by
;; the terms of this license.
;; You must not remove this notice, or any other, from this software.
;;
(ns ^:no-doc datalevin.db.tx.execute
  "Execute normalized scalar, blind and patch operands against the current writer.
  Raw-form binding lives in tx.bind; ordered/dynamic attempts live in tx.dynamic."
  (:require
   [datalevin.constants :as c]
   [datalevin.datom :as d :refer [datom]]
   [datalevin.db.tx.compile :as compile]
   [datalevin.db.tx.common :as txcommon]
   [datalevin.db.tx.prepare :as txprep]
   [datalevin.db.tx.plan :as plan]
   [datalevin.storage :as s]
   [datalevin.idoc :as idoc]
   [datalevin.index :as idx]
   [datalevin.interface :refer [opts]]
   [datalevin.prepare :as coreprep]
   [datalevin.validate :as vld])
  (:import
   [datalevin.datom Datom]
   [datalevin.db.tx.plan BlindEntity ScalarEidBound ScalarEntityRead ScalarMapRows ScalarSequence]
   [datalevin.utl QueryKey$EquivSet]
   [clojure.lang LazilyPersistentVector]
   [org.eclipse.collections.impl.list.mutable FastList]
   [org.eclipse.collections.impl.map.mutable.primitive LongObjectHashMap]
   [org.eclipse.collections.impl.set.sorted.mutable TreeSortedSet]
   [java.util Arrays HashMap HashSet List]))

(defn- select-scalar-rows
  [store ids ^ScalarEntityRead layout]
  (s/select-entities store ids (.-names layout) (.-aids layout)
                     false idx/avg-buffer->prepared-value))

(defn read-scalar-entity
  [store eid layout]
  (first (select-scalar-rows store [eid] layout)))

(defn- projection-overlay
  "Return a reader for projected pending values when the active index has data.
  A present key with a nil value denotes a pending retraction."
  [db]
  (if-let [^LongObjectHashMap index (txcommon/scalar-pending-index)]
    (when-not (.isEmpty index)
      (fn [eid names]
        (when-let [^java.util.HashMap pending (.get index (long eid))]
          (reduce (fn [values attr]
                    (if-let [^Datom d (.get pending attr)]
                      (assoc values attr (when (d/datom-added d) (.-v d)))
                      values))
                  nil names))))
    (when (txcommon/resolver-index-active? db)
      (let [^TreeSortedSet index (:eavt db)]
        (when-not (.isEmpty index)
          (fn [eid names]
            (when-not (.isEmpty (.subSet index (datom eid nil nil c/tx0)
                                         (datom eid nil nil c/txmax)))
              (reduce (fn [values attr]
                        (let [pending (.subSet index (datom eid attr nil c/tx0)
                                               (datom eid attr nil c/txmax))]
                          (if (.isEmpty pending) values
                              (assoc values attr (:v (txcommon/first-added-datom pending))))))
                      nil names))))))))

(defn- read-overlay-rows
  "Return rows aligned with ids. Share a cursor among rows needing the same
  stored columns, and omit reads for columns supplied by the pending overlay."
  [read-stored ids ^ScalarEntityRead layout overlay]
  (let [^objects names (.-names layout)
        ^longs aids (.-aids layout)
        pending (mapv #(when % (overlay % names)) ids)]
    (if-not (some some? pending)
      (read-stored ids layout)
      (let [groups
            (reduce-kv
              (fn [groups i values]
                (if (or (nil? (nth ids i)) (= (count values) (alength names)))
                  groups
                  (let [missing (when values
                                  (filterv #(not (contains? values (aget names %)))
                                           (range (alength names))))]
                    (update groups missing (fnil conj []) i))))
              {} pending)]
        (persistent!
          (reduce-kv
            (fn [out missing positions]
              (let [layout (if missing
                             (ScalarEntityRead.
                               (object-array (map #(aget names %) missing))
                               (long-array (map #(aget aids %) missing)) nil)
                             layout)
                    stored (read-stored (mapv #(nth ids %) positions) layout)]
                (reduce-kv (fn [out j i]
                             (assoc! out i (merge (nth stored j) (nth pending i))))
                           out positions)))
            (transient pending) groups))))))

(defn- projection-reader [db]
  (let [read-stored (partial select-scalar-rows (:store db))]
    (if-let [overlay (projection-overlay db)]
      (fn [ids layout] (read-overlay-rows read-stored ids layout overlay))
      read-stored)))

(defn- layout-attributes [^ScalarEntityRead layout]
  (Arrays/asList (.-names layout)))

(defn- reduce-projected-rows
  "Call append for each EID and its selected row, sharing a read across
  equivalent projections. Raw upsert shapes are prepared once per group."
  [read-rows layouts layout-key prepare-layout append init]
  (let [read-group
        (fn [out group]
          (let [ids (mapv key group)
                layout (prepare-layout (val (first group)))
                rows (read-rows ids layout)]
            (reduce-kv (fn [out i entry]
                         (append out (key entry) (val entry) (nth rows i)))
                       out group)))]
    (if (= 1 (count layouts))
      (read-group init [(first layouts)])
      (reduce read-group init (vals (group-by (comp layout-key val) layouts))))))

(def ^:private projected-absent (Object.))

(defn- projected-value [row attr]
  (let [v (get row attr)]
    (if (nil? v) projected-absent v)))

(defn- projected-operand-values
  [db entries layouts attr-offset]
  (when (seq layouts)
    (let [^objects out (object-array (count entries))
          unindexed
          (reduce-projected-rows
            (projection-reader db) layouts layout-attributes identity
            (fn [unindexed eid ^ScalarEntityRead layout row]
              (if-let [^ints slots (.-operand-slots layout)]
                (let [^objects names (.-names layout)]
                  (dotimes [j (alength slots)]
                    (aset out (int (aget slots j)) (projected-value row (aget names j))))
                  unindexed)
                (assoc unindexed eid (or row {}))))
            nil)]
      ;; A caller can also supply a standalone projection without operand slots.
      (when unindexed
        (dotimes [i (count entries)]
          (let [entry (nth entries i)]
            (when-let [row (get unindexed (nth entry (dec (long attr-offset))))]
              (aset out i (projected-value row (nth entry attr-offset)))))))
      out)))

(defn- scalar-update-datoms
  [db entries tx-id entry-offset]
  (let [entry-offset (long entry-offset)
        n            (count entries)
        attr-offset  (inc entry-offset)
        value-offset (+ 2 entry-offset)]
    (if (= n 1)
      (let [entry     (nth entries 0)
            e         (nth entry entry-offset)
            attr      (nth entry attr-offset)
            value     (nth entry value-offset)
            old-value (txcommon/preparation-first-v db e attr)]
        (txcommon/emit-transition conj [] e attr old-value value tx-id))
      (let [preparation txcommon/*batch-prepare*
            read-old    (txcommon/scalar-value-reader db preparation)]
        (if-let [^objects buffer
                 (when (and (<= n 16)
                            (instance? datalevin.db.tx.common.ScalarDatomBuffer
                                       preparation))
                   (txcommon/acquire-scalar-datom-buffer! preparation (* 2 n)))]
          (try
            (let [append (fn [out datom]
                           (let [out (long out)]
                             (aset buffer out datom)
                             (unchecked-inc out)))]
              (loop [i 0 out 0]
                (if (< i n)
                  (let [entry     (nth entries i)
                        e         (nth entry entry-offset)
                        attr      (nth entry attr-offset)
                        value     (nth entry value-offset)
                        old-value (read-old db e attr)]
                    (recur (unchecked-inc i)
                           (long (txcommon/emit-transition
                                   append out e attr old-value value tx-id))))
                  ;; The final tail is owned by this request. Never publish the
                  ;; scratch array: later stamps reuse it, including after abort.
                  (if (zero? out) []
                      (LazilyPersistentVector/createOwning
                        (Arrays/copyOf buffer (int out)))))))
            (finally
              (Arrays/fill buffer (int 0) (int (* 2 n)) nil)
              (txcommon/release-scalar-datom-buffer! preparation buffer)))
          (loop [i 0 out (transient [])]
            (if (< i n)
              (let [entry     (nth entries i)
                    e         (nth entry entry-offset)
                    attr      (nth entry attr-offset)
                    value     (nth entry value-offset)
                    old-value (read-old db e attr)]
                (recur (unchecked-inc i)
                       (txcommon/emit-transition
                         conj! out e attr old-value value tx-id)))
              (persistent! out))))))))

(defn scalar-entities-within-bound?
  "Check the current writer's allocation floor before scalar execution."
  ([entries max-eid] (scalar-entities-within-bound? entries max-eid 0))
  ([entries ^long max-eid entry-offset]
   (loop [i 0]
     (or (= i (count entries))
         (and (<= (long (nth (nth entries i) entry-offset)) max-eid)
              (recur (unchecked-inc i)))))))

(defn scalar-plan-within-bound?
  "Check scalar instructions against the active allocation floor. Ad hoc plans
  and replaced operands use the ordinary per-entry check."
  [plan ^long max-eid]
  (let [operands (:entries plan)
        strategy (:strategy plan)
        ^ScalarEidBound bound (:eid-bound plan)]
    (if (and bound (identical? operands (.-operands bound))
             (identical? strategy (.-strategy bound)))
      (<= (.-required-eid bound) max-eid)
      (scalar-entities-within-bound?
        (if (instance? ScalarSequence operands) (.-entries ^ScalarSequence operands) operands)
        max-eid (if (identical? strategy :scalar-operations) 1 0)))))

(defn execute-scalar-region
  "Read current values and emit one owned logical datom vector. Caller supplies
  validated distinct E/A operands and owns the writer or simulation scope."
  ([db entries layouts tx-id specialize?]
   (execute-scalar-region db entries layouts tx-id specialize? 0))
  ([db entries layouts tx-id specialize? entry-offset]
   (let [entry-offset (long entry-offset)
         n            (count entries)
         attr-offset  (inc entry-offset)
         value-offset (+ 2 entry-offset)]
     (if (and specialize? (nil? layouts))
       (scalar-update-datoms db entries tx-id entry-offset)
       (let [^objects old-values (projected-operand-values db entries layouts attr-offset)
             read-old (if (and (< 1 n) (nil? old-values))
                        (txcommon/scalar-value-reader db)
                        txcommon/preparation-first-v)]
         (loop [i 0, out (transient [])]
           (if (< i n)
             (let [entry       (nth entries i)
                   e           (nth entry entry-offset)
                   attr        (nth entry attr-offset)
                   value       (nth entry value-offset)
                   ;; Explicit additions select this loop and retain their
                   ;; supplied transaction ID in the next operand slot.
                   tx-id       (long (or (nth entry (inc value-offset) nil)
                                         tx-id))
                   annotations (nth entry (+ value-offset 2) nil)
                   old-value   (if-some [v (when old-values (aget old-values i))]
                                 (when-not (identical? v projected-absent) v)
                                 (read-old db e attr))]
               (recur (unchecked-inc i)
                      (txcommon/emit-transition
                        conj! out e attr old-value value tx-id annotations)))
             (persistent! out))))))))

(defn execute-scalar-sequence
  "Execute a typed, concrete-EID replacement chain. Slots forward the prepared
  value between dependent operations; the existing pending view seeds each slot.
  No callbacks, refs, uniqueness or tuple effects enter this region. Every
  logical transition is retained, and no shared pending state is mutated here."
  ([report ^ScalarSequence operands tx-id]
   (execute-scalar-sequence
     report operands tx-id
     (if (< 1 (count (.-entries operands)))
       (txcommon/scalar-value-reader (:db-after report))
       txcommon/preparation-first-v)))
  ([report ^ScalarSequence operands tx-id read-old]
   (let [entries     (.-entries operands)
         ^ints slots (.-slots operands)
         values      (object-array (int (.-slot-count operands)))
         initialized (boolean-array (alength values)) db (:db-after report)]
     (loop [i 0 out (transient [])]
       (if (< i (count entries))
         (let [entry  (nth entries i)
               e      (nth entry 0)
               attr   (nth entry 1)
               value  (nth entry 2)
               slot   (aget slots i)
               old    (if (aget initialized slot) (aget values slot)
                          (read-old db e attr))
               before (count out)
               out
               (txcommon/emit-transition
                 conj! out e attr old value
                 (long (or (nth entry 3 nil) tx-id)) (nth entry 4 nil))]
           ;; Retain physical old-value references on a redundant addition.
           (aset values slot (if (= before (count out)) old value))
           (aset-boolean initialized slot true)
           (recur (unchecked-inc i) out))
         (assoc report :db-after (assoc db :max-tx tx-id)
                :tx-data (persistent! out)
                :tempids {:db/current-tx tx-id}))))))

(defn execute-scalar-program
  "Execute typed add/CAS/retract instructions through owned E/A datom slots.
  Initial reads honor the writer's pending view. Forwarded datoms preserve CAS
  diagnostics, giant retraction references and redundant-addition semantics."
  ([report ^ScalarSequence operands tx-id]
   (execute-scalar-program
     report operands tx-id
     (if (< 1 (count (.-entries operands)))
       (txcommon/scalar-datom-reader (:db-after report))
       txcommon/preparation-first-datom)))
  ([report ^ScalarSequence operands tx-id read-old]
   (let [entries     (.-entries operands)
         ^ints slots (.-slots operands)
         values      (object-array (int (.-slot-count operands)))
         initialized (boolean-array (alength values))
         db          (:db-after report)]
     (loop [i 0 out (transient [])]
       (if (< i (count entries))
         (let [[e attr opcode match value tx annotations raw-value]
               (nth entries i)
               slot       (aget slots i)
               ^Datom old (if (aget initialized slot)
                            (aget values slot)
                            (read-old db e attr))
               old-value  (idx/datom-prepared-value old)
               addition?  (#{:add :cas} opcode)

               _ (when (= :cas opcode)
                   (vld/validate-cas-value
                     false e attr match raw-value (when old [old])))

               before   (count out)
               out
               (if addition?
                 (txcommon/emit-transition
                   conj! out e attr old-value value (long (or tx tx-id))
                   annotations)
                 (if (and old
                          (or (= :clear opcode)
                              (nil? match)
                              (zero? (long (d/compare-index-values (.-v old)
                                                                   match)))))
                   (conj! out (idx/retraction e attr old-value tx-id)) out))
               changed? (not= before (count out))]
           (aset values slot (if changed?
                               (when addition? (nth out (dec (count out))))
                               old))
           (aset-boolean initialized slot true)
           (recur (unchecked-inc i) out))
         (assoc report :db-after (assoc db :max-tx tx-id)
                :tx-data (persistent! out)
                :tempids {:db/current-tx tx-id}))))))

(defn execute-scalar-report
  "Emit already-bound scalar operands into a fresh adapter-owned report.
  Caller retains epoch, ID-bound and alias admission, transaction ID binding
  and read-layout selection. A nonempty attempt declines before old-value reads."
  ([report entries layouts tx-id specialize?]
   (execute-scalar-report report entries layouts tx-id specialize? 0))
  ([report entries layouts tx-id specialize? entry-offset]
   (when (and (empty? (:tx-data report)) (empty? (:tempids report)))
     (let [db      (:db-after report)
           tx-data (execute-scalar-region
                     db entries layouts tx-id specialize? entry-offset)]
       (assoc report :db-after (assoc db :max-tx tx-id) :tx-data tx-data
              :tempids {:db/current-tx tx-id})))))

(defn execute-scalar-map-report
  "Stamp homogeneous map rows in input order with one shared read layout."
  [report ^ScalarMapRows operands tx-id]
  (let [db (:db-after report)]
    (when (and (empty? (:tx-data report)) (empty? (:tempids report))
               (<= (.-max-eid operands) (long (:max-eid db))))
      (let [rows        (.-rows operands)
            ^longs eids (.-eids operands)
            layout      (.-read-layout operands)
            size        (count rows)
            ^ints first-rows (.-first-rows operands)
            forwarded   (when first-rows (object-array size))
            projected   (when layout
                          ((projection-reader db) (.-read-ids operands) layout))
            read-old    (if (and (< 1 size) (nil? projected))
                          (txcommon/scalar-value-reader db)
                          txcommon/preparation-first-v)
            tx-data
            (loop [index 0 out (transient [])]
              (if (< index size)
                (let [e (aget eids index)
                      slot (if first-rows (dec (aget first-rows index)) -1)
                      prior (when (>= slot 0) (aget forwarded slot))
                      ^HashMap next-values
                      (or prior (when (= slot index)
                                  (aset forwarded slot (HashMap.))))
                      old-values (or prior (when projected (or (nth projected index) {})))]
                  (recur
                    (unchecked-inc index)
                    (reduce-kv
                      (fn [out attr value]
                        (if (identical? :db/id attr)
                          out
                          (let [old (if old-values (get old-values attr)
                                        (read-old db e attr))
                                before (when next-values (count out))
                                out (txcommon/emit-transition
                                      conj! out e attr old value tx-id)]
                            ;; Redundant additions retain a stored giant's reference.
                            (when next-values
                              (.put next-values attr (if (= before (count out)) old value)))
                            out)))
                      out (nth rows index))))
                (persistent! out)))]
        (assoc report :db-after (assoc db :max-tx tx-id) :tx-data tx-data
               :tempids {:db/current-tx tx-id})))))

(defn execute-blind-inserts
  "Bind normalized new-entity operands and emit datoms without reading raw forms.
  The caller owns the writer, current allocation maxima and epoch validation."
  [report ^FastList entities auto-entity-time?]
  (when (and (empty? (:tx-data report)) (empty? (:tempids report)))
    (let [db           (:db-after report)
          tx-id        (inc (long (:max-tx db)))
          tx-time      (when auto-entity-time? (System/currentTimeMillis))
          entity-count (.size entities)
          [tx-data tempids max-eid]
          (loop [i        0
                 tx-data  (transient [])
                 tempids  (transient {})
                 next-eid (long (:max-eid db))]
            (if (< i entity-count)
              (let [^BlindEntity entity (.get entities i)
                    eid                 (unchecked-inc next-eid)
                    tempid              (.-tempid entity)
                    ^FastList attrs     (.-attrs entity)
                    attr-count          (.size attrs)
                    tx-data
                    (cond-> tx-data
                      auto-entity-time?
                      (conj! (Datom. eid :db/created-at tx-time tx-id 0 nil))

                      auto-entity-time?
                      (conj! (Datom. eid :db/updated-at tx-time tx-id 0 nil)))
                    tx-data
                    (loop [j       0
                           tx-data tx-data]
                      (if (< j attr-count)
                        (recur (+ j 2)
                               (conj! tx-data
                                      (Datom. eid
                                              (.get attrs j)
                                              (.get attrs (unchecked-inc j))
                                              tx-id 0 nil)))
                        tx-data))
                    tempids (if (and tempid (not (txprep/auto-tempid? tempid)))
                              (assoc! tempids tempid eid)
                              tempids)]
                (recur (unchecked-inc i) tx-data tempids eid))
              [(persistent! tx-data) (persistent! tempids) next-eid]))
          tempids  (assoc tempids :db/current-tx tx-id)
          db-after (-> db
                       (assoc :max-eid max-eid)
                       (assoc :max-tx tx-id))
          result   (assoc report :db-after db-after
                          :tx-data tx-data :tempids tempids)]
      result)))

(deftype ^:private BlindOwnerHit [db avs ^long row ^long eid])

(defn first-blind-owner
  "Return the first owner visible to this writer. Earlier keys have no owner
  in this view. Consume the result before any writes or changes to pending state."
  [db ^List avs]
  (when avs
    (let [n          (.size avs)
          read-owner (if (< 1 n) (txcommon/av-owner-reader db) txcommon/av-first-e)]
      (loop [i 0]
        (when (< i n)
          (let [[a v] (.get avs i)]
            (if-some [eid (read-owner db a v)]
              (BlindOwnerHit. db avs i (long eid))
              (recur (unchecked-inc i)))))))))

(defn blind-unique-values-absent?
  "Require distinct normalized unique AVs before probing the current view."
  ([db avs] (blind-unique-values-absent? db avs nil))
  ([db avs proof]
   (and (compile/blind-unique-avs-distinct? avs proof)
        (nil? (first-blind-owner db avs)))))

(defn- append-blind-identity-upsert!
  [db ^BlindEntity entity identity-attr eid tx-id old-values tx-data]
  (let [^FastList attrs (.-attrs entity)]
    (loop [i 0 tx-data tx-data]
      (if (< i (.size attrs))
        (let [attr  (.get attrs i)
              value (.get attrs (unchecked-inc i))]
          (if (= attr identity-attr)
            (recur (+ i 2) tx-data)
            (let [old-value (if old-values
                              (get old-values attr)
                              (txcommon/preparation-first-v db eid attr))]
              (recur (+ i 2)
                     (txcommon/emit-transition
                       conj! tx-data eid attr old-value value tx-id)))))
        tx-data))))

(defn execute-blind-identity-upsert
  "Emit one bound identity upsert into a fresh adapter-owned report. Pending
  batches retain point reads; other callers may supply the existing read layout."
  [report ^BlindEntity entity identity-attr eid layout]
  (when (and (empty? (:tx-data report)) (empty? (:tempids report)))
    (let [db         (:db-after report)
          tx-id      (inc (long (:max-tx db)))
          old-values (when (and layout (not (txcommon/resolver-index-active? db)))
                       (or (read-scalar-entity (:store db) eid layout) {}))
          tx-data  (persistent!
                     (append-blind-identity-upsert!
                       db entity identity-attr eid tx-id old-values (transient [])))
          tempid   (.-tempid entity)
          tempids  (cond-> {:db/current-tx tx-id}
                     (and tempid (not (txprep/auto-tempid? tempid)))
                     (assoc tempid eid))
          db-after (cond-> (assoc db :max-tx tx-id)
                     (> (long eid) (long (:max-eid db))) (assoc :max-eid eid))]
      (assoc report :db-after db-after :tx-data tx-data :tempids tempids))))

(defn- blind-upsert-projections
  "Read only confirmed owners. A fixed layout repeats with its template's
  operation count. Raw programs derive layouts from the actual stored rows."
  [db ^FastList entities ^FastList resolutions store-schema layouts]
  (when (and (instance? datalevin.storage.Store (:store db))
             (or (nil? layouts) (seq layouts)))
    (if (= 1 (count layouts))
      (let [ids (mapv (fn [[_ eid stored?]] (when stored? eid)) resolutions)]
        (when (some some? ids)
          (let [rows ((projection-reader db) ids (first layouts))]
            (fn [i _] (or (nth rows i) {})))))
      (let [entity-layouts
            (loop [i 0 out (transient {})]
              (if (< i (.size entities))
                (let [[attr eid stored?] (.get resolutions i)
                      layout (when stored?
                               (if layouts
                                 (nth layouts (mod i (count layouts)))
                                 (compile/blind-projection-attrs (.get entities i) attr)))]
                  (recur (inc i) (if layout (assoc! out eid layout) out)))
                (persistent! out)))]
        (when (seq entity-layouts)
          (let [values
                (persistent!
                  (reduce-projected-rows
                    (projection-reader db) entity-layouts (if layouts layout-attributes identity)
                    (if layouts identity #(compile/prepare-scalar-entity-read store-schema %))
                    (fn [out eid _ row] (assoc! out eid (or row {})))
                    (transient {})))]
            (fn [_ eid] (get values eid))))))))

(defn execute-blind-upserts
  "Bind every independent identity owner before old-value reads or emission.
  Consume shared normalized operands and optional preproven identity AVs. Return
  an updated fresh report, or nil for ambiguous AVs/owners without changing state."
  ([report entities identity-avs store-schema]
   (execute-blind-upserts report entities identity-avs store-schema nil))
  ([report entities identity-avs store-schema layouts]
   (execute-blind-upserts report entities identity-avs store-schema layouts nil))
  ([report entities identity-avs store-schema layouts proof]
   (execute-blind-upserts report entities identity-avs store-schema layouts proof nil))
  ([report ^FastList entities ^List identity-avs store-schema layouts proof ^BlindOwnerHit first-owner]
   (when (and (empty? (:tx-data report)) (empty? (:tempids report)))
     (let [db                    (:db-after report)
           seen-avs              (when-not (compile/proven-unique-avs? identity-avs proof)
                                   (QueryKey$EquivSet.))
           ;; Only immutable, row-aligned AVs can reuse the absence scan.
           hit-row               (if (and first-owner (nil? seen-avs)
                                          (identical? db (.-db first-owner))
                                          (identical? identity-avs (.-avs first-owner)))
                                   (.-row first-owner) -1)
           seen-eids             (HashSet.)
           ^FastList resolutions (FastList. (.size entities))
           read-owner            (if (and identity-avs (< 1 (.size entities)))
                                   (txcommon/av-owner-reader db)
                                   txcommon/av-first-e)
           max-eid
           (loop [i 0 max-eid (long (:max-eid db))]
             (if (< i (.size entities))
               (when-let [[a v :as av]
                          (if identity-avs
                            (.get identity-avs i)
                            (compile/blind-identity-upsert-av
                              store-schema (.get entities i)))]
                 (when (or (nil? seen-avs) (.add seen-avs (plan/unique-av-key av)))
                   (let [stored-eid (cond
                                      (> i hit-row) (read-owner db a v)
                                      (= i hit-row) (.-eid first-owner))
                         eid        (if stored-eid
                                      (long stored-eid)
                                      (inc max-eid))]
                     (when (.add seen-eids eid)
                       (.add resolutions [a eid (some? stored-eid)])
                       (recur (inc i) (if stored-eid max-eid eid))))))
               max-eid))]
       (when max-eid
         (let [tx-id (inc (long (:max-tx db)))
               projected (blind-upsert-projections db entities resolutions store-schema layouts)
               [tx-data tempids]
               (loop [i 0 tx-data (transient []) tempids (transient {})]
                 (if (< i (.size entities))
                   (let [^BlindEntity entity         (.get entities i)
                         [identity-attr eid stored?] (.get resolutions i)
                         ^FastList attrs             (.-attrs entity)
                         tx-data
                         (if stored?
                           (append-blind-identity-upsert!
                             db entity identity-attr eid tx-id
                             (when projected (projected i eid)) tx-data)
                           (loop [j 0 tx-data tx-data]
                             (if (< j (.size attrs))
                               (recur (+ j 2)
                                      (conj! tx-data
                                             (d/datom eid (.get attrs j)
                                                      (.get attrs (inc j)) tx-id)))
                               tx-data)))
                         tempid                      (.-tempid entity)]
                     (recur (inc i) tx-data
                            (if (and tempid (not (txprep/auto-tempid? tempid)))
                              (assoc! tempids tempid eid) tempids)))
                   [(persistent! tx-data)
                    (assoc! tempids :db/current-tx tx-id)]))]
           (assoc report :db-after (assoc db :max-eid max-eid :max-tx tx-id)
                  :tx-data tx-data :tempids (persistent! tempids))))))))

(defn prepare-patch-addition
  "Apply one eligible nonempty patch to its known old document. Return the
  validated, corrected addition with patch-path metadata, without document reads
  or publication. A nil source retains dynamic addition-form error context.
  The standalone adapter retains its live-options checkpoint after patch demand."
  ([ctx entry old-doc tx-id]
   (prepare-patch-addition ctx entry old-doc tx-id nil))
  ([ctx [e attr operations source] old-doc tx-id store]
   (let [{raw-doc :doc paths :paths}
         (idoc/apply-patch (or (idx/logical-value old-doc) {}) operations)
         annotations {:idoc/patch {:paths paths}}
         entity      (or source
                         (with-meta [:db/add e attr raw-doc] annotations))]
     (vld/validate-val raw-doc entity)
     (with-meta
       (datom e attr (coreprep/correct-value-with-props
                       (if store (opts store) (:opts ctx))
                       (get (:schema ctx) attr) attr raw-doc) tx-id)
       annotations))))

(defn- execute-patch-document
  [initial-report prepared e old-doc]
  (let [db           (:db-after initial-report)
        entry        (assoc (first (:entries prepared)) 0 e)
        [_ attr ops] entry
        tx-id        (inc (long (:max-tx db)))
        base-report  (assoc initial-report
                            :db-after (assoc db :max-tx tx-id)
                            :tx-data [] :tempids {:db/current-tx tx-id})]
    (if (empty? ops)
      base-report
      (let [add      (prepare-patch-addition
                       (:ctx prepared) entry old-doc tx-id (:store db))
            db-after (cond-> (:db-after base-report)
                       (nil? old-doc)
                       (assoc :max-eid
                              (max (long (:max-eid db)) (long e))))
            tx-data
            (cond
              (nil? old-doc)       [add]
              (= (idx/logical-value old-doc)
                 (.-v ^Datom add)) []
              :else                [(idx/retraction e attr old-doc tx-id) add])]
        (assoc base-report :db-after db-after :tx-data tx-data)))))

(defn execute-patch-region
  "Execute a single-document patch plan under the current writer. Empty patches
  keep their no-read behavior; report metadata and logical patch paths survive."
  [initial-report prepared]
  (let [db (:db-after initial-report)
        [eid attr ops] (first (:entries prepared))
        e (txcommon/entid-strict db eid)
        before (when-not (empty? ops)
                 (idx/datom-prepared-value (txcommon/ea-first-datom db e attr)))]
    (execute-patch-document initial-report prepared e before)))

(defn clear-tx-cache
  "Clear request-owned resolver overlays outside collected preparation."
  [db]
  (when-not txcommon/*batch-prepare*
    (.clear ^TreeSortedSet (:eavt db))
    (.clear ^TreeSortedSet (:avet db)))
  db)

(defn staged-resolver-trace?
  "Evidence from the completed attempt is valid only for its trace, resolver
  indexes and preparation owner, up to the immediate staging/commit boundary."
  [report]
  (when-let [[trace db preparation] (::staged-resolver-trace report)]
    (and (identical? trace (:tx-data report))
         (identical? db (:db-after report))
         (identical? preparation txcommon/*batch-prepare*)
         (nil? (txcommon/scalar-pending-index)))))

(defn stage-compiled-report!
  "Make the finalized datoms visible in the request-local EAV/AVE indexes.
  A completed ordered attempt may already have staged this exact trace."
  ([report] (stage-compiled-report! report false))
  ([report preserve-overlays?]
   (when-not (staged-resolver-trace? report)
     (let [db (:db-after report)]
       (when-not preserve-overlays? (clear-tx-cache db))
       (txcommon/stage-batch-datoms! db (:tx-data report) txcommon/*batch-prepare*)))
   report))

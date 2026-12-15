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
  "Execute normalized scalar, blind and patch operands against the current
  writer.
  Raw-form binding lives in tx.bind; ordered/dynamic attempts live in
  tx.dynamic."
  (:require
   [datalevin.bits :as b]
   [datalevin.buffer :as bf]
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
   [datalevin.lmdb :as lmdb]
   [datalevin.prepare :as coreprep]
   [datalevin.validate :as vld])
  (:import
   [datalevin.datom Datom]
   [datalevin.db.tx.plan AttrInfo BlindEntity BlindField BlindRows
    ScalarEidBound ScalarEntityRead
    ScalarMapRows ScalarSequence]
   [datalevin.storage Store]
   [datalevin.utl QueryKey$EquivSet]
   [clojure.lang LazilyPersistentVector]
   [org.eclipse.collections.impl.list.mutable FastList]
   [org.eclipse.collections.impl.map.mutable.primitive LongObjectHashMap]
   [org.eclipse.collections.impl.set.sorted.mutable TreeSortedSet]
   [java.util Arrays HashSet List]))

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
                              (assoc values attr (:v (txcommon/first-added-datom
                                                       pending))))))
                      nil names))))))))

(defn- read-overlay-rows
  "Return rows aligned with ids. Share a cursor among rows needing the same
  stored columns, and omit reads for columns supplied by the pending overlay."
  [read-stored ids ^ScalarEntityRead layout overlay]
  (let [^objects names (.-names layout)
        ^longs aids    (.-aids layout)
        pending        (mapv #(when % (overlay % names)) ids)]
    (if-not (some some? pending)
      (read-stored ids layout)
      (let [groups
            (reduce-kv
              (fn [groups i values]
                (if (or (nil? (nth ids i)) (= (count values) (alength names)))
                  groups
                  (let [missing (when values
                                  (filterv
                                    #(not (contains? values (aget names %)))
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
                             (assoc! out i
                                     (merge (nth stored j) (nth pending i))))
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
          (let [ids    (mapv key group)
                layout (prepare-layout (val (first group)))
                rows   (read-rows ids layout)]
            (reduce-kv (fn [out i entry]
                         (append out (key entry) (val entry) (nth rows i)))
                       out group)))]
    (if (= 1 (count layouts))
      (read-group init [(first layouts)])
      (reduce read-group init
              (vals (group-by (comp layout-key val) layouts))))))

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
                    (aset out (int (aget slots j))
                          (projected-value row (aget names j))))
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

(def ^:private unread-scalar-slot (Object.))

(defn- scalar-slots
  ^objects [size]
  (let [slots (object-array (int size))]
    (Arrays/fill slots unread-scalar-slot)
    slots))

(defmacro ^:private scalar-loop
  "Inline the step in the loop so the operand and output layouts need no
  per-row callback. A scratch cursor is primitive; vector state is not."
  [[index start out initial] size & step]
  `(loop [~index ~start
          ~out   ~initial]
     (if (< ~index ~size)
       (recur (unchecked-inc ~index) (do ~@step))
       ~out)))

(defmacro ^:private stamp-scalar
  "Read, emit and optionally forward one scalar transition. The program
  variant carries Datoms for CAS diagnostics and physical retractions."
  [append out [e attr value tx-id annotations] read-old
   {:keys [slots slot forward? instruction] :or {forward? true}}]
  (let [slot-index (gensym "slot")
        old        (gensym "old")
        old-value  (gensym "old-value")
        add?       (gensym "add?")
        before     (gensym "before")
        result     (gensym "result")
        datom      (with-meta old {:tag 'datalevin.datom.Datom})
        slots      (when slots (with-meta slots {:tag 'objects}))
        [opcode match raw-value default-tx]
        instruction
        emit       `(txcommon/emit-scalar ~append ~out ~e ~attr ~old-value
                                          ~value ~tx-id nil ~annotations)]
    `(let [~slot-index
           ~(when slots `(int ~slot))
           ~old    ~(if slots
                      `(let [saved# (if ~forward? (aget ~slots ~slot-index)
                                      unread-scalar-slot)]
                         (if (identical? saved# unread-scalar-slot) ~read-old
                           saved#))
                      read-old)
           ~old-value
           ~(if instruction `(idx/datom-prepared-value ~datom) old)
           ~add?   ~(if instruction `(case ~opcode (:add :cas) true false) true)
           ~before ~(when slots `(when ~forward? (count ~out)))
           ~result
           ~(if instruction
              `(do
                 (when (identical? :cas ~opcode)
                   (vld/validate-cas-value
                     false ~e ~attr ~match ~raw-value (when ~old [~old])))
                 (if ~add?
                   ~emit
                   (if (and ~old
                            (or (identical? :clear ~opcode)
                                (nil? ~match)
                                (zero? (long (d/compare-index-values
                                               (.-v ~datom) ~match)))))
                     (~append ~out (idx/retraction ~e ~attr ~old-value
                                                   ~default-tx))
                     ~out)))
              emit)]
       ~(when slots
          `(when ~forward?
             ;; A redundant add keeps the stored reference, including giants.
             (aset ~slots ~slot-index
                   (if (= ~before (count ~result))
                     ~old
                     ~(if instruction
                        `(when ~add? (nth ~result (dec (count ~result))))
                        value)))))
       ~result)))

(defmacro ^:private stamp-scalar-entry
  "Read vector operands with compile-time choices for stamps and forwarding."
  [append out db entry [entry-offset attr-offset value-offset] tx-id read-old
   stamps? projection index forwarding]
  (let [entry-sym   (gensym "entry")
        e           (gensym "e")
        attr        (gensym "attr")
        annotations (gensym "annotations")]
    `(let [~entry-sym   ~entry
           ~e           (nth ~entry-sym ~entry-offset)
           ~attr        (nth ~entry-sym ~attr-offset)
           value#       (nth ~entry-sym ~value-offset)
           tx#
           ~(if stamps? `(long (or (nth ~entry-sym (inc ~value-offset) nil)
                                   ~tx-id)) tx-id)
           ~annotations ~(when stamps? `(nth ~entry-sym (+ ~value-offset 2)
                                             nil))]
       (stamp-scalar
         ~append ~out [~e ~attr value# tx# ~(when stamps? annotations)]
         ~(if projection
            `(if-some [v# (when ~projection
                            (aget ~(with-meta projection {:tag 'objects})
                                  ~index))]
               (when-not (identical? v# projected-absent) v#)
               (~read-old ~db ~e ~attr))
            `(~read-old ~db ~e ~attr))
         ~forwarding))))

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
  (let [operands              (:entries plan)
        strategy              (:strategy plan)
        ^ScalarEidBound bound (:eid-bound plan)]
    (if (and bound
             (identical? operands (.-operands bound))
             (identical? strategy (.-strategy bound)))
      (<= (.-required-eid bound) max-eid)
      (scalar-entities-within-bound?
        (if (instance? ScalarSequence operands)
          (.-entries ^ScalarSequence operands) operands)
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
         value-offset (+ 2 entry-offset)
         specialize?  (and specialize?
                           (nil? layouts))]
     (if (and specialize?
              (= n 1))
       (stamp-scalar-entry conj [] db (nth entries 0)
         [entry-offset attr-offset value-offset] tx-id
         txcommon/preparation-first-v false nil nil nil)
       (let [preparation        txcommon/*batch-prepare*
             ^objects projected (projected-operand-values db entries layouts
                                                          attr-offset)
             read-old           (if (and (< 1 n)
                                         (nil? projected))
                                  (txcommon/scalar-value-reader db preparation)
                                  txcommon/preparation-first-v)]
         (if specialize?
           (if-let [^objects buffer
                    (when (and (<= n 16)
                               (instance?
                                 datalevin.db.tx.common.ScalarDatomBuffer
                                 preparation))
                      (txcommon/acquire-scalar-datom-buffer!
                        preparation (* 2 n)))]
             (try
               (let [append (fn [out datom]
                              (let [out (long out)]
                                (aset buffer out datom)
                                (unchecked-inc out)))
                     used   (long
                              (scalar-loop [i 0 out 0] n
                                (long (stamp-scalar-entry append out db
                                                          (nth entries i)
                                        [entry-offset attr-offset value-offset]
                                                          tx-id
                                        read-old false nil nil nil))))]
                 ;; The batch buffer is borrowed, including on retry or abort.
                 (if (zero? used) []
                     (LazilyPersistentVector/createOwning
                       (Arrays/copyOf buffer (int used)))))
               (finally
                 (Arrays/fill buffer (int 0) (int (* 2 n)) nil)
                 (txcommon/release-scalar-datom-buffer! preparation buffer)))
             (persistent!
               (scalar-loop [i 0 out (transient [])] n
                 (stamp-scalar-entry conj! out db (nth entries i)
                   [entry-offset attr-offset value-offset] tx-id read-old false
                                     nil nil nil))))
           (persistent!
             (scalar-loop [i 0 out (transient [])] n
               (stamp-scalar-entry conj! out db (nth entries i)
                 [entry-offset attr-offset value-offset] tx-id read-old true
                                   projected i nil)))))))))

(defmacro ^:private slotted-scalar-datoms
  [db operands tx-id read-old program?]
  (let [entries (gensym "entries")
        indices (with-meta (gensym "indices") {:tag 'ints})
        slots   (gensym "slots")
        i       (gensym "i")
        out     (gensym "out")]
    `(let [operands# ~operands
           ~entries  (.-entries ^ScalarSequence operands#)
           ~indices  (.-slots ^ScalarSequence operands#)
           ~slots    (scalar-slots (.-slot-count ^ScalarSequence operands#))
           n#        (count ~entries)]
       (persistent!
         (scalar-loop [~i 0 ~out (transient [])] n#
           ~(if program?
              `(let [[e# attr# opcode# match# value# tx# annotations#
                      raw-value#]
                     (nth ~entries ~i)]
                 (stamp-scalar conj! ~out [e# attr# value#
                                           (long (or tx# ~tx-id)) annotations#]
                   (~read-old ~db e# attr#)
                   {:slots ~slots :slot (aget ~indices ~i)
                    :instruction [opcode# match# raw-value# ~tx-id]}))
              `(stamp-scalar-entry conj! ~out ~db (nth ~entries ~i)
                 [0 1 2] ~tx-id ~read-old true nil nil
                 {:slots ~slots :slot (aget ~indices ~i)})))))))

(defn execute-scalar-sequence
  "Run an add-only sequence, forwarding values without mutating the pending
  view."
  ([report ^ScalarSequence operands tx-id]
   (execute-scalar-sequence report operands tx-id
     (if (< 1 (count (.-entries operands)))
       (txcommon/scalar-value-reader (:db-after report))
       txcommon/preparation-first-v)))
  ([report ^ScalarSequence operands tx-id read-old]
   (let [db (:db-after report)]
     (txcommon/stamped-report report db tx-id
       (slotted-scalar-datoms db operands tx-id read-old false)))))

(defn execute-scalar-program
  "Run add, CAS and retract instructions, forwarding Datoms for retractions."
  ([report ^ScalarSequence operands tx-id]
   (execute-scalar-program report operands tx-id
     (if (< 1 (count (.-entries operands)))
       (txcommon/scalar-datom-reader (:db-after report))
       txcommon/preparation-first-datom)))
  ([report ^ScalarSequence operands tx-id read-old]
   (let [db (:db-after report)]
     (txcommon/stamped-report report db tx-id
       (slotted-scalar-datoms db operands tx-id read-old true)))))

(defn execute-scalar-report
  "Emit already-bound scalar operands into a fresh adapter-owned report.
  Caller retains epoch, ID-bound and alias admission, transaction ID binding
  and read-layout selection. A nonempty attempt declines before old-value
  reads."
  ([report entries layouts tx-id specialize?]
   (execute-scalar-report report entries layouts tx-id specialize? 0))
  ([report entries layouts tx-id specialize? entry-offset]
   (when (txcommon/fresh-report? report)
     (let [db (:db-after report)]
       (txcommon/stamped-report report db tx-id
         (execute-scalar-region db entries layouts tx-id specialize?
                                entry-offset))))))

(defmacro ^:private scalar-map-datoms
  [db rows eids attributes size projected read-old tx-id slots bases]
  (let [row-index (gensym "row-index")
        column    (gensym "column")
        base      (gensym "base")]
    ;; Keep the row and column cursors in one loop. A nested loop used as
    ;; a recur argument compiles to a fresh closure for each map row.
    `(let [width# (alength ~attributes)]
       (loop [~row-index 0
              ~column    (long width#)
              row#       nil
              e#         0
              projected# nil
              ~base      -1
              out#       (transient [])]
         (if (== ~column width#)
           (if (< ~row-index ~size)
             (recur (unchecked-inc ~row-index) 0
                    (nth ~rows ~row-index) (aget ~eids ~row-index)
                    (when ~projected (or (nth ~projected ~row-index) {}))
                    ~(if bases `(dec (aget ~bases ~row-index)) -1)
                    out#)
             (persistent! out#))
           (let [attr#  (aget ~attributes ~column)
                 value# (.valAt ^clojure.lang.ILookup row# attr#)]
             (recur ~row-index (unchecked-inc ~column) row# e# projected# ~base
                    (stamp-scalar conj! out# [e# attr# value# ~tx-id nil]
                      (if projected#
                        (if (instance? clojure.lang.ILookup projected#)
                          (.valAt ^clojure.lang.ILookup projected# attr#)
                          (aget ^"[Ljava.lang.Object;" projected# ~column))
                        (~read-old ~db e# attr#))
                      ~(when slots
                         `{:slots ~slots :slot (+ ~base ~column)
                           :forward? (>= ~base 0)})))))))))

(defn- scalar-map-projection
  "Use the compiled column positions for direct reads. Pending changes
  require the overlay reader to merge missing and forwarded attributes."
  [db ids ^ScalarEntityRead layout]
  (let [store (:store db)]
    (if-let [overlay (projection-overlay db)]
      (read-overlay-rows (partial select-scalar-rows store) ids layout overlay)
      (s/select-entities store ids (.-names layout) (.-aids layout) false
                         idx/avg-buffer->prepared-value
                         (.-operand-slots layout)))))

(defn- scalar-point-reader
  "Reuse the writer cursor within a callback-free scalar region."
  [db]
  (let [store (:store db)]
    (txcommon/scalar-value-reader
      db txcommon/*batch-prepare*
      (when (instance? Store store)
        (s/ea-first-v-reader store idx/avg-buffer->prepared-value)))))

(defn execute-scalar-map-report
  "Stamp homogeneous map rows using their field order and shared read layout."
  [report ^ScalarMapRows operands tx-id]
  (let [db (:db-after report)]
    (when (and (txcommon/fresh-report? report)
               (<= (.-max-eid operands) (long (:max-eid db))))
      (let [rows        (.-rows operands)
            ^longs eids (.-eids operands)
            ^objects attributes
            (.-attributes operands)
            size        (count rows)
            layout      (.-read-layout operands)
            projected   (when layout
                          (scalar-map-projection db (.-read-ids operands)
                                                 layout))
            read-old
            (if (and (< 1 size)
                     (nil? projected))
              (scalar-point-reader db)
              txcommon/preparation-first-v)
            ^ints bases (.-slot-bases operands)]
        (txcommon/stamped-report report db tx-id
          (if bases
            (let [slots (scalar-slots (.-slot-count operands))]
              (scalar-map-datoms db rows eids attributes size projected read-old
                                 tx-id slots bases))
            (scalar-map-datoms db rows eids attributes size projected read-old
                               tx-id nil nil)))))))

(defn- insert-tempids
  "Map retained literal tempids to the writer's contiguous allocation."
  [^FastList ids ^long base ^long tx-id]
  (if ids
    (loop [i   0
           out (transient {:db/current-tx tx-id})]
      (if (< i (.size ids))
        (recur (unchecked-inc i)
               (assoc! out (.get ids i) (+ base i 1)))
        (persistent! out)))
    {:db/current-tx tx-id}))

(defn execute-flat-inserts
  "Stamp corrected values directly into report datoms. Only proven layouts
  with native uniqueness enforcement also build index rows. A giant drops
  the partial index plan while report emission continues."
  [report ^BlindRows rows schema]
  (let [db               (:db-after report)
        base             (long (:max-eid db))
        tx-id            (inc (long (:max-tx db)))
        ^objects fields  (.-fields rows)
        width            (alength fields)
        ^FastList values (.-values rows)
        n                (.size values)
        buffer           (when (and schema
                                    (.-inline? rows))
                           (bf/get-array-buffer))
        context          (when (and buffer
                                    (>= n 32))
                           (object-array 1))]
    (try
      (loop [i             0
             col           0
             eid           (unchecked-inc base)
             out           (transient [])
             ^FastList txs (when buffer (FastList. (int (+ n 2))))]
        (if (< i n)
          (let [^BlindField field (aget fields col)
                v                 (.get values i)
                end?              (== width (unchecked-inc col))
                txs
                (when txs
                  (let [^AttrInfo info (.-info field)
                        avg
                        (b/encode-storage-avg (.-aid field) v
                                              (.-storage-type info)
                                              buffer context)]
                    (when (bytes? avg)
                      (.add txs (lmdb/datom-kv-tx
                                  eid avg true (.-unique? field) false))
                      txs)))]
            (recur (unchecked-inc i) (if end? 0 (unchecked-inc col))
                   (if end? (unchecked-inc eid) eid)
                   (conj! out (Datom. eid (.-attr field) v tx-id 0 nil))
                   txs))
          (let [datoms  (persistent! out)
                after   (assoc db :max-eid (unchecked-dec eid))
                tempids (insert-tempids (.-tempids rows) base tx-id)
                stamped (txcommon/stamped-report
                          report after tx-id datoms tempids)]
            (cond-> stamped
              txs (assoc ::encoded-inserts
                         (s/->EncodedInserts schema datoms txs))))))
      (finally (when buffer (bf/return-array-buffer buffer))))))

(defn execute-blind-inserts
  "Bind normalized new-entity operands and emit datoms without reading raw
  forms.
  The caller owns the writer, current allocation maxima and epoch validation."
  [report ^FastList entities auto-entity-time?]
  (when (txcommon/fresh-report? report)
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
              (let [^BlindEntity entity
                    (.get entities i)
                    eid             (unchecked-inc next-eid)
                    tempid          (.-tempid entity)
                    ^FastList attrs (.-attrs entity)
                    attr-count      (.size attrs)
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
                    tempids         (if (and tempid
                                             (not (txprep/auto-tempid? tempid)))
                                      (assoc! tempids tempid eid)
                                      tempids)]
                (recur (unchecked-inc i) tx-data tempids eid))
              [(persistent! tx-data) (persistent! tempids) next-eid]))]
      (txcommon/stamped-report report (assoc db :max-eid max-eid) tx-id
                               tx-data (assoc tempids :db/current-tx tx-id)))))

(deftype ^:private BlindOwnerHit [db avs ^long row ^long eid])

(defn first-blind-owner
  "Return the first owner visible to this writer. Earlier keys have no owner
  in this view. Consume the result before any writes or changes to pending
  state."
  [db ^List avs]
  (when avs
    (let [n          (.size avs)
          read-owner (if (< 1 n) (txcommon/av-owner-reader db)
                       txcommon/av-first-e)]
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
    (loop [i       0
           tx-data tx-data]
      (if (< i (.size attrs))
        (let [attr  (.get attrs i)
              value (.get attrs (unchecked-inc i))]
          (if (= attr identity-attr)
            (recur (+ i 2) tx-data)
            (let [old-value (if old-values
                              (get old-values attr)
                              (txcommon/preparation-first-v db eid attr))]
              (recur (+ i 2)
                     (txcommon/emit-scalar
                       conj! tx-data eid attr old-value value tx-id nil nil)))))
        tx-data))))

(defn execute-blind-identity-upsert
  "Emit one bound identity upsert into a fresh adapter-owned report. Pending
  batches retain point reads; other callers may supply the existing read
  layout."
  [report ^BlindEntity entity identity-attr eid layout]
  (when (txcommon/fresh-report? report)
    (let [db      (:db-after report)
          tx-id   (inc (long (:max-tx db)))
          old-values
          (when
            (and layout
                 (not (txcommon/resolver-index-active? db)))
            (or (read-scalar-entity (:store db) eid layout) {}))
          tx-data (persistent!
                    (append-blind-identity-upsert!
                      db entity identity-attr eid tx-id old-values
                      (transient [])))
          tempid  (.-tempid entity)
          tempids (cond-> {:db/current-tx tx-id}
                    (and tempid
                         (not (txprep/auto-tempid? tempid)))
                    (assoc tempid eid))
          db      (cond-> db
                    (> (long eid) (long (:max-eid db))) (assoc :max-eid eid))]
      (txcommon/stamped-report report db tx-id tx-data tempids))))

(deftype ^:private IdentityOwner [attr ^long eid ^boolean stored?])

(defn- stored-owner-ids
  "Preserve row alignment while omitting native reads for new entities."
  [resolutions]
  (mapv (fn [^IdentityOwner owner]
          (when (.-stored? owner) (.-eid owner)))
        resolutions))

(defn- blind-upsert-projections
  "Read only confirmed owners. A fixed layout repeats with its template's
  operation count. Raw programs derive layouts from the actual stored rows."
  [db ^FastList entities ^FastList resolutions store-schema layouts]
  (when (and (instance? datalevin.storage.Store (:store db))
             (or (nil? layouts) (seq layouts)))
    (if (= 1 (count layouts))
      (let [ids (stored-owner-ids resolutions)]
        (when (some some? ids)
          (let [rows ((projection-reader db) ids (first layouts))]
            (fn [i _] (or (nth rows i) {})))))
      (let [entity-layouts
            (loop [i   0
                   out (transient {})]
              (if (< i (.size entities))
                (let [^IdentityOwner owner (.get resolutions i)
                      eid                  (.-eid owner)
                      layout
                      (when (.-stored? owner)
                        (if layouts
                          (nth layouts (mod i (count layouts)))
                          (compile/blind-projection-attrs
                            (.get entities i) (.-attr owner))))]
                  (recur (inc i) (if layout (assoc! out eid layout) out)))
                (persistent! out)))]
        (when (seq entity-layouts)
          (let [values
                (persistent!
                  (reduce-projected-rows
                    (projection-reader db) entity-layouts
                    (if layouts layout-attributes identity)
                    (if layouts identity #(compile/prepare-scalar-entity-read
                                           store-schema %))
                    (fn [out eid _ row] (assoc! out eid (or row {})))
                    (transient {})))]
            (fn [_ eid] (get values eid))))))))

(defn- emit-entity-upserts
  [db ^FastList entities ^FastList resolutions projected tx-id]
  (loop [i       0
         tx-data (transient [])
         tempids (transient {})]
    (if (< i (.size entities))
      (let [^BlindEntity entity  (.get entities i)
            ^IdentityOwner owner (.get resolutions i)
            eid                  (.-eid owner)
            ^FastList attrs      (.-attrs entity)
            tx-data
            (if (.-stored? owner)
              (append-blind-identity-upsert!
                db entity (.-attr owner) eid tx-id
                (when projected (projected i eid)) tx-data)
              (loop [j       0
                     tx-data tx-data]
                (if (< j (.size attrs))
                  (recur (+ j 2)
                         (conj! tx-data
                                (d/datom eid (.get attrs j)
                                         (.get attrs (inc j))
                                         tx-id)))
                  tx-data)))
            tempid               (.-tempid entity)]
        (recur (inc i) tx-data
               (if (and tempid
                        (not (txprep/auto-tempid? tempid)))
                 (assoc! tempids tempid eid) tempids)))
      [(persistent! tx-data)
       (assoc! tempids :db/current-tx tx-id)])))

(defn- append-flat-upsert!
  "Consume one normalized row using the template's non-identity offsets.
  New owners emit every column in input order, including the identity."
  [db ^BlindRows rows i ^IdentityOwner owner row read-old tx-id out]
  (let [^objects fields  (.-fields rows)
        ^FastList values (.-values rows)
        ^ints columns    (.-upsert-columns rows)
        width            (alength fields)
        base             (* width (long i))
        eid              (.-eid owner)
        tx-id            (long tx-id)]
    (if (.-stored? owner)
      (loop [j   0
             out out]
        (if (< j (alength columns))
          (let [slot  (aget columns j)
                attr  (.-attr ^BlindField (aget fields slot))
                value (.get values (+ base slot))
                old   (cond
                        (nil? row) (read-old db eid attr)
                        (instance? clojure.lang.ILookup row)
                        (.valAt ^clojure.lang.ILookup row attr)
                        :else (aget ^objects row j))]
            (recur (unchecked-inc j)
                   (txcommon/emit-scalar
                     conj! out eid attr old value tx-id nil nil)))
          out))
      (loop [j   0
             out out]
        (if (< j width)
          (let [attr  (.-attr ^BlindField (aget fields j))
                value (.get values (+ base j))]
            (recur (unchecked-inc j)
                   (conj! out (Datom. eid attr value tx-id 0 nil))))
          out)))))

(defn- emit-flat-upserts
  [db ^BlindRows rows ^FastList resolutions layouts tx-id]
  (let [^FastList ids (.-tempids rows)
        store         (:store db)
        projected
        (when (and (first layouts)
                   (instance? Store store))
          (scalar-map-projection db (stored-owner-ids resolutions)
                                 (first layouts)))
        read-old
        (when (and (nil? projected)
                   (pos? (alength ^ints (.-upsert-columns rows))))
          (scalar-point-reader db))]
    (loop [i       0
           out     (transient [])
           tempids (transient {})]
      (if (< i (.size resolutions))
        (let [^IdentityOwner owner (.get resolutions i)
              row                  (when projected (or (nth projected i) {}))]
          (recur (unchecked-inc i)
                 (append-flat-upsert! db rows i owner row read-old tx-id out)
                 (if ids (assoc! tempids (.get ids i) (.-eid owner)) tempids)))
        [(persistent! out) (assoc! tempids :db/current-tx tx-id)]))))

(defn- resolve-upsert-owners!
  "Fill row-aligned owners and return the allocation frontier. Reject a
  repeated identity or owner before reading any old attribute values."
  [db entities ^List identity-avs store-schema proof ^BlindOwnerHit first-owner
   ^FastList resolutions]
  (let [n         (count entities)
        seen-avs  (when-not (compile/proven-unique-avs? identity-avs proof)
                    (QueryKey$EquivSet.))
        ;; Only immutable, row-aligned AVs can reuse the absence scan.
        hit-row   (if (and first-owner
                           (nil? seen-avs)
                           (identical? db (.-db first-owner))
                           (identical? identity-avs (.-avs first-owner)))
                    (.-row first-owner) -1)
        seen-eids (HashSet.)
        read-owner
        (if (and identity-avs
                 (< 1 n))
          (txcommon/av-owner-reader db)
          txcommon/av-first-e)]
    (loop [i       0
           max-eid (long (:max-eid db))]
      (if (< i n)
        (when-let [[a v :as av]
                   (if identity-avs
                     (.get identity-avs i)
                     (compile/blind-identity-upsert-av
                       store-schema (.get ^FastList entities i)))]
          (when (or (nil? seen-avs)
                    (.add seen-avs (plan/unique-av-key av)))
            (let [stored-eid (cond
                               (> i hit-row) (read-owner db a v)
                               (= i hit-row) (.-eid first-owner))
                  eid        (if stored-eid (long stored-eid) (inc max-eid))]
              (when (.add seen-eids eid)
                (.add resolutions (IdentityOwner. a eid (some? stored-eid)))
                (recur (inc i) (if stored-eid max-eid eid))))))
        max-eid))))

(defn execute-blind-upserts
  "Bind every independent identity owner before old-value reads or emission.
  Consume shared normalized operands and optional preproven identity AVs. Return
  an updated fresh report, or nil for ambiguous AVs/owners without changing
  state."
  ([report entities identity-avs store-schema]
   (execute-blind-upserts report entities identity-avs store-schema nil))
  ([report entities identity-avs store-schema layouts]
   (execute-blind-upserts report entities identity-avs store-schema layouts
                          nil))
  ([report entities identity-avs store-schema layouts proof]
   (execute-blind-upserts report entities identity-avs store-schema layouts
                          proof nil))
  ([report entities ^List identity-avs store-schema layouts proof
    ^BlindOwnerHit first-owner]
   (when (txcommon/fresh-report? report)
     (let [db          (:db-after report)
           flat?       (instance? BlindRows entities)
           n           (count entities)
           resolutions (FastList. (int n))]
       (when (or (not flat?)
                 (and (.-upsert-columns ^BlindRows entities)
                      identity-avs
                      (= n (.size identity-avs))))
         (when-let [max-eid (resolve-upsert-owners!
                              db entities identity-avs store-schema proof
                              first-owner resolutions)]
           ;; Only new owners advance the allocation frontier.
           (if (and flat?
                    (== n (- (long max-eid) (long (:max-eid db)))))
             (execute-flat-inserts report entities nil)
             (let [tx-id (inc (long (:max-tx db)))
                   [tx-data tempids]
                   (if flat?
                     (emit-flat-upserts db entities resolutions layouts tx-id)
                     (let [projected
                           (blind-upsert-projections
                             db entities resolutions store-schema layouts)]
                       (emit-entity-upserts
                         db entities resolutions projected tx-id)))]
               (txcommon/stamped-report
                 report (assoc db :max-eid max-eid) tx-id
                 tx-data (persistent! tempids))))))))))

(defn prepare-patch-addition
  "Apply one eligible nonempty patch to its known old document. Return the
  validated, corrected addition with patch-path metadata, without document reads
  or publication. A nil source retains dynamic addition-form error context.
  The standalone adapter retains its live-options checkpoint after patch
  demand."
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
        base-report  (txcommon/stamped-report initial-report db tx-id [])]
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
  (let [db             (:db-after initial-report)
        [eid attr ops] (first (:entries prepared))
        e              (txcommon/entid-strict db eid)
        before         (when-not (empty? ops)
                         (idx/datom-prepared-value (txcommon/ea-first-datom
                                                     db e attr)))]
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
       (txcommon/stage-batch-datoms! db (:tx-data report)
                                     txcommon/*batch-prepare*)))
   report))

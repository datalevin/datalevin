;;
;; Copyright (c) Huahai Yang. All rights reserved.
;; The use and distribution terms for this software are covered by the
;; Eclipse Public License 2.0 (https://opensource.org/license/epl-2-0)
;; which can be found in the file LICENSE at the root of this distribution.
;; By using this software in any fashion, you are agreeing to be bound by
;; the terms of this license.
;; You must not remove this notice, or any other, from this software.
;;
(ns ^:no-doc datalevin.db.tx.add
  "Prepare independent ordinary additions from normalized compiler operands."
  (:require
   [datalevin.datom :refer [datom]]
   [datalevin.db.tx.common :as common]
   [datalevin.db.tx.compile.mixed :as mixed]
   [datalevin.db.tx.compile.shared :as shared]
   [datalevin.db.tx.plan :as plan]
   [datalevin.interface :as i]
   [datalevin.index :as idx]
   [datalevin.prepare :as prepare]
   [datalevin.storage :as storage])
  (:import
   [datalevin.datom Datom]
   [datalevin.db.tx.plan AttrInfo MixedInsert MixedOperands MixedUpdate TxPlan]
   [java.util ArrayList HashMap HashSet SortedSet]
   [org.eclipse.collections.impl.map.mutable.primitive LongObjectHashMap]))

(defn- resolved-ref
  [tempids value]
  (if (and (integer? value)
           (not (neg? (long value))))
    value
    (get tempids value)))

(defn- resolved-value?
  [props tempids v]
  (and (some? v)
       (case (:db/valueType props)
         :db.type/ref (some? (resolved-ref tempids v))
         :db.type/tuple
         (and (vector? v)
              (every? (fn [[t x]]
                        (or (not= :db.type/ref t)
                            (and (integer? x)
                                 (not (neg? (long x))))))
                      (map vector (or (:db/tupleTypes props)
                                      (repeat (:db/tupleType props))) v)))
         true)))

(defn- append-new-attribute!
  [^ArrayList additions tempids eid tx values a v ^AttrInfo info]
  (let [props (.-props info)]
    (when (and (.-insert? info)
               (resolved-value? props tempids v))
      (let [value (if (= :db.type/ref (:db/valueType props))
                    (resolved-ref tempids v) v)]
        (.add additions (datom eid a value tx))
        (if (.-tuples info) (assoc values a value) values)))))

(defn- append-derived-tuples!
  [^ArrayList additions ^HashMap infos options eid tx values]
  (when values
    ;; Build each new tuple once from normalized sources. Identity tuples
    ;; and predicates use the dynamic executor's ordered resolution path.
    (when (seq values)
      (let [tuples (reduce-kv
                     (fn [tuples a _]
                       (let [^AttrInfo info (.get infos a)]
                         (reduce-kv
                           (fn [tuples tuple _] (assoc tuples tuple true))
                           tuples (.-tuples info))))
                     {} values)]
        (reduce-kv
          (fn [_ a _]
            (let [^AttrInfo info (.get infos a)
                  props          (.-props info)]
              (.add additions
                    (with-meta
                      (datom eid a
                             (prepare/correct-value-with-props
                               options props a
                               (mapv values (:db/tupleAttrs props))) tx)
                      {:datalevin.db.tx.execute/internal true}))))
          nil tuples)))
    true))

(defn- append-mixed-entity!
  "Bind canonical attributes and emit their resolved logical additions."
  [^ArrayList additions ^HashMap infos options tempids eid tx ^objects attrs]
  (loop [offset 0
         values {}]
    (if (< offset (alength attrs))
      (when-let [values (append-new-attribute!
                         additions tempids eid tx values
                         (aget attrs offset) (aget attrs (inc offset))
                         (aget attrs (+ offset 2)))]
        (recur (+ offset 3) values))
      (append-derived-tuples! additions infos options eid tx values))))

(defn- append-mixed-update!
  "Emit one canonical replacement from the compiler plan."
  [^ArrayList additions tx ^MixedUpdate entry]
  (let [a     (.-attr entry)
        value (.-value entry)]
    (.add additions
          (datom (.-e entry) a value tx))))

(defn- pending-values?
  [db]
  (and (common/resolver-index-active? db)
       (if-let [^LongObjectHashMap pending (common/scalar-pending-index)]
         (not (.isEmpty pending))
         (not (.isEmpty ^SortedSet (:eavt db))))))

(defn- bind-mixed-additions
  "Bind indexed compiler operands and emit their resolved logical additions."
  [^MixedOperands operands ctx max-eid tx ^HashMap infos]
  (let [^ArrayList entries (.-entries operands)
        options            (:opts ctx)
        additions          (ArrayList.)]
    (loop [index   0
           eid     (long max-eid)
           tempids {}]
      (if (< index (.size entries))
        (let [entry (.get entries index)]
          (if (instance? MixedInsert entry)
            (let [^MixedInsert entry
                  entry
                  tempid   (.-tempid entry)
                  next-eid (inc eid)
                  tempids' (cond-> tempids tempid (assoc tempid next-eid))]
              (when (append-mixed-entity! additions infos options tempids'
                      next-eid tx (.-attrs entry))
                (recur (unchecked-inc index) next-eid tempids')))
            (do
              (append-mixed-update! additions tx entry)
              (recur (unchecked-inc index) eid tempids))))
        (cond-> {:additions additions :max-eid eid :tempids tempids
                 :infos infos}
          (.-prepare-reader? operands) (assoc :prepare-reader? true))))))

(defn- unique-additions-available?
  "Validate unique additions before preparing any old-value reads. Neither
  request duplicates nor native/pending owners can enter the mixed report."
  [db ^ArrayList additions ^HashMap infos]
  (or (not (shared/ordinary-unique-attrs-present? infos))
      (loop [index 0
             seen  nil]
        (if (< index (.size additions))
          (let [^Datom addition (.get additions index)
                a               (.-a addition)
                ^AttrInfo info  (.get infos a)]
            (if (:db/unique (.-props info))
              (let [v             (.-v addition)
                    ^HashSet seen (or seen (HashSet.))]
                (when (and (.add seen (plan/unique-av-key [a v]))
                           (nil? (common/av-first-e db a v)))
                  (recur (unchecked-inc index) seen)))
              (recur (unchecked-inc index) seen)))
          true))))

(defn- finish-mixed-report
  [report db store before tx plan]
  (let [before               (long before)
        tx                   (long tx)
        ^ArrayList additions (:additions plan)]
    (when (unique-additions-available? db additions (:infos plan))
      (let [read-old (when (:prepare-reader? plan)
                       (storage/ea-first-v-reader
                         store idx/avg-buffer->prepared-value))
            pending? (and read-old
                          (pending-values? db))
            datoms
            (loop [index 0
                   out   (transient [])]
              (if (< index (.size additions))
                (let [^Datom addition (.get additions index)
                      e               (.-e addition)
                      a               (.-a addition)
                      old
                      (when (<= e before)
                        (if (and read-old
                                 (not pending?))
                          (read-old e a)
                          (common/preparation-first-v db e a read-old)))]
                  (recur (unchecked-inc index)
                         (common/emit-transition conj! out old addition)))
                (persistent! out)))]
        (common/stamped-report report (assoc db :max-eid (:max-eid plan)) tx
                               datoms (assoc (:tempids plan) :db/current-tx
                                             tx))))))

(defn- emit-insert!
  "Stamp the normalized attributes of one independent new entity."
  [out ^long eid ^long tx ^MixedInsert entry]
  (let [^objects attrs (.-attrs entry)]
    (loop [offset 0
           out    out]
      (if (< offset (alength attrs))
        (recur (+ offset 3)
               (conj! out (Datom. eid (aget attrs offset)
                                  (aget attrs (inc offset)) tx 0 nil)))
        out))))

(defn- execute-direct-mixed
  "Compile scalar transitions into the operand loop. Updates address only
  existing entities, so inserts need neither old-value reads nor staging."
  [report db before tx ^MixedOperands operands]
  (let [^ArrayList entries (.-entries operands)
        tx                 (long tx)
        read-old           (when (.-prepare-reader? operands)
                             (storage/ea-first-v-reader
                               (:store db) idx/avg-buffer->prepared-value))
        pending?           (and read-old
                                (pending-values? db))]
    (loop [i       0
           eid     (long before)
           tempids (transient {})
           out     (transient [])]
      (if (< i (.size entries))
        (let [entry (.get entries i)]
          (if (instance? MixedInsert entry)
            (let [id  (.-tempid ^MixedInsert entry)
                  eid (inc eid)]
              (recur (unchecked-inc i) eid
                     (if id (assoc! tempids id eid) tempids)
                     (emit-insert! out eid tx entry)))
            (let [^MixedUpdate update entry
                  e                   (.-e update)
                  a                   (.-attr update)
                  value               (.-value update)
                  old                 (if (and read-old
                                               (not pending?))
                                        (read-old e a)
                                        (common/preparation-first-v
                                          db e a read-old))]
              (recur (unchecked-inc i) eid tempids
                     (common/emit-scalar conj! out e a old value tx nil nil)))))
        (common/stamped-report
          report (assoc db :max-eid eid) tx (persistent! out)
          (persistent! (assoc! tempids :db/current-tx tx)))))))

(defn execute-current-additions
  "Execute mixed operands after the caller has established the plan epoch."
  [report plan owned-max-eid]
  (when (common/fresh-report? report)
    (let [db                      (:db-after report)
          store                   (:store db)
          ^MixedOperands operands (:entries plan)
          before                  (max (long (:max-eid db))
                                       (long (or owned-max-eid
                                                 (i/init-max-eid store))))
          tx                      (inc (long (:max-tx db)))]
      (when (<= (.-required-eid operands) before)
        (if (mixed/direct-mixed? operands)
          (execute-direct-mixed report db before tx operands)
          (when-let [bound (bind-mixed-additions
                             operands (:ctx plan) before tx (.-infos operands))]
            (finish-mixed-report report db store before tx bound)))))))

(defn execute-additions
  "Validate a compiler mixed plan supplied directly to the executor."
  ([report plan] (execute-additions report plan nil))
  ([report plan owned-max-eid]
   (when (and (instance? TxPlan plan)
              (identical? :mixed (:strategy plan))
              (common/fresh-report? report))
     (let [store (:store (:db-after report))]
       (when (plan/current? (:ctx plan) (i/schema store) (i/opts store))
         (execute-current-additions report plan owned-max-eid))))))

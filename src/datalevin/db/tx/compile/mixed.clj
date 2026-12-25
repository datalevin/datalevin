;;
;; Copyright (c) Huahai Yang. All rights reserved.
;; The use and distribution terms for this software are covered by the
;; Eclipse Public License 2.0 (https://opensource.org/license/epl-2-0)
;; which can be found in the file LICENSE at the root of this distribution.
;; By using this software in any fashion, you are agreeing to be bound by
;; the terms of this license.
;; You must not remove this notice, or any other, from this software.
;;
(ns ^:no-doc datalevin.db.tx.compile.mixed
  "Compile mixed insert and update streams under one metadata snapshot."
  (:require
   [datalevin.db.tx.compile.shared
    :refer [apply-conversion attribute-info! ctx-attr-info
            forget-component-props! literal-tempid-key mixed-tuple-ready?
            operand-decline ordinary-nonnegative-id?
            ordinary-unique-attrs-present? positive-literal-id?
            value-conversion]]
   [datalevin.db.tx.plan :as plan])
  (:import
   [datalevin.db.tx.plan AttrInfo MixedInsert MixedOperands MixedUpdate]
   [java.util ArrayList HashMap HashSet]))

(defn distinct-mixed-update?
  "Prove canonical distinct E/A keys in request-owned scratch. Values are not
  hashed; both compiled operands and legacy mixed preflight use this proof."
  [^HashSet updates e attr]
  (and (instance? Long e)
       (pos? (.longValue ^Long e))
       (keyword? attr)
       (.add updates [e attr])))

(def ^:private ^:const unsupported-preflight
  :datalevin.db.tx.compile/unsupported-mixed-preflight)

(defn mixed-preflight-checker
  "Build a shape/attribute checker over captured metadata and owned scratch.
  Each call checks one already-demanded plain form, without correcting values
  or proving writer eligibility. Opaque values are never inspected or hashed.
  Unsupported containers, keys and numeric tempids return unsupported-preflight
  before scratch mutation, preserving validation and callback order. No input
  sequence is consumed."
  [ctx ^HashMap infos ^HashSet updates]
  (let [schema    (:schema ctx)
        sources   (:db/attrTuples (:rschema ctx))
        enabled?  (not (:auto-entity-time? (:opts ctx)))
        safe-key? (fn [_ attr _]
                    (if (and (keyword? attr)
                             (pos? (count (name attr))))
                      true (reduced false)))
        insert?
        (fn [_ attr _]
          (if (identical? attr :db/id)
            true
            (if (.-insert? ^AttrInfo (attribute-info! infos schema sources
                                                      attr))
              true
              (reduced false))))]
    (fn [entity kind]
      (if (identical? kind :insert)
        (if (and (plan/plain-map? entity)
                 (reduce-kv safe-key? true entity))
          (let [explicit? (contains? entity :db/id)
                tempid    (:db/id entity)]
            (if (and (number? tempid)
                     (not (instance? Long tempid)))
              unsupported-preflight
              (boolean
                (and (nil? (meta entity))
                     enabled?
                     (or (not explicit?) (string? tempid)
                         (and (instance? Long tempid)
                              (neg? (.longValue ^Long tempid))))
                     (> (count entity) (if explicit? 1 0))
                     (reduce-kv insert? true entity)))))
          unsupported-preflight)
        (if (identical? clojure.lang.PersistentVector (class entity))
          (let [op   (nth entity 0 nil)
                attr (nth entity 2 nil)]
            (if (and (= 4 (count entity))
                     (or (not (keyword? op))
                         (and (keyword? attr)
                              (zero? (count (name attr))))))
              unsupported-preflight
              (boolean
                (and (nil? (meta entity))
                     enabled?
                     (= 4 (count entity))
                     (identical? :db/add op)
                     (let [[_ e attr value] entity]
                       (and (instance? Long e)
                            (pos? (.longValue ^Long e))
                            (keyword? attr)
                            (some? value)
                            (.-update? ^AttrInfo (attribute-info!
                                                   infos schema sources attr))
                            (distinct-mixed-update? updates e attr)))))))
          unsupported-preflight)))))

(defn- mixed-scalar-ready?
  [validate? vt value corrections?]
  (let [conversion (value-conversion validate? vt value)]
    (when-not (identical? operand-decline conversion)
      (when conversion (vreset! corrections? true))
      true)))

(defn- mixed-value-ready?
  [validate? ^AttrInfo info ^HashSet tempids value corrections?]
  (case (.-value-type info)
    :db.type/tuple (mixed-tuple-ready? info value)
    :db.type/ref
    (or (and (instance? Long value)
             (not (neg? (.longValue ^Long value))))
        (when-let [key (literal-tempid-key value)] (.contains tempids key))
        (and (ordinary-nonnegative-id? value)
             (do (vreset! corrections? true) true)))
    (mixed-scalar-ready? validate? (.-value-type info) value corrections?)))

(defn- correct-mixed-value
  [validate? props value]
  (let [vt (:db/valueType props)
        corrected
        (case vt
          :db.type/tuple value
          ;; Self/back tempids stay symbolic until writer binding. Concrete
          ;; references can include zero, unlike ordinary scalar references.
          :db.type/ref
          (if (or (instance? Long value) (literal-tempid-key value))
            value
            (apply-conversion validate? vt value))
          (apply-conversion validate? (value-conversion validate? vt value)
                            value))]
    (when-not (identical? operand-decline corrected)
      corrected)))

(defn- correct-mixed-entries!
  "Normalize only the fully proven request-owned operand stream. Nothing has
  escaped to a writer; correction failure discards it and retains original
  input."
  [validate? ^HashMap infos ^ArrayList entries]
  (loop [index 0]
    (if (< index (.size entries))
      (let [entry (.get entries index)]
        (when
            (if (instance? MixedInsert entry)
              (let [^objects attrs (.-attrs ^MixedInsert entry)]
                (loop [offset 0]
                  (if (< offset (alength attrs))
                    (let [^AttrInfo info (aget attrs (+ offset 2))]
                      (when-some [value (correct-mixed-value
                                          validate? (.-props info)
                                          (aget attrs (inc offset)))]
                        (aset attrs (inc offset) value)
                        (recur (+ offset 3))))
                    true)))
              (let [^MixedUpdate entry entry
                    ^AttrInfo info     (.get infos (.-attr entry))]
                (when-some [value (correct-mixed-value
                                    validate? (.-props info) (.-value entry))]
                  (when-not (identical? value (.-value entry))
                    (.set entries index
                          (MixedUpdate. (.-e entry) (.-attr entry) value)))
                  true)))
          (recur (unchecked-inc index))))
      true)))

(defn mixed-insert-operands
  "Assemble symbolic insert attributes from one plain map and captured metadata.
  Values stay untouched: this grants no value/ownership proof, performs no
  correction and binds no persistent IDs. Runtime adapters may normalize these
  operands in order; compilation must additionally prove value eligibility."
  [ctx ^HashMap infos entity]
  (when (and (plan/plain-map? entity)
             (nil? (meta entity))
             (not (:auto-entity-time? (:opts ctx))))
    (let [explicit? (contains? entity :db/id)
          tempid    (:db/id entity)
          size      (- (count entity) (if explicit? 1 0))]
      (when (and (pos? size)
                 (or (not explicit?)
                     (literal-tempid-key tempid)))
        (let [attrs (object-array (* 3 size))
              end
              (reduce-kv
                (fn [offset a value]
                  (if (identical? :db/id a)
                    offset
                    (if (and (keyword? a)
                             (pos? (count (name a))))
                      (let [^AttrInfo info (ctx-attr-info ctx infos a)]
                        (if (.-insert? info)
                          (do (aset attrs offset a)
                              (aset attrs (inc (long offset)) value)
                              (aset attrs (+ (long offset) 2) info)
                              (+ (long offset) 3))
                          (reduced nil)))
                      (reduced nil))))
                0 entity)]
          (when end (MixedInsert. tempid attrs)))))))

(defn mixed-insert-values-ready?
  "Prove prepared insert values against captured metadata and the ordered
  self/back-tempid set. Corrections remain deferred until the whole plan
  passes."
  [ctx ^objects attrs tempids corrections?]
  (loop [offset 0]
    (if (< offset (alength attrs))
      (let [^AttrInfo info (aget attrs (+ offset 2))]
        (when (and (.-insert? info)
                   (mixed-value-ready?
                     (:validate-data? (:opts ctx)) info
                     tempids (aget attrs (inc offset)) corrections?))
          (recur (+ offset 3))))
      true)))

(defn- compile-mixed-insert
  [ctx ^HashMap infos ^HashSet tempids entity corrections?]
  (let [explicit? (contains? entity :db/id)
        tempid    (:db/id entity)]
    (when (or (not explicit?)
              (when-let [key (literal-tempid-key tempid)] (.add tempids key)))
      (when-let [^MixedInsert entry (mixed-insert-operands ctx infos entity)]
        (when (mixed-insert-values-ready?
                ctx (.-attrs entry) tempids corrections?)
          entry)))))

(defn mixed-update-operand
  "Assemble one raw replacement over captured metadata. The Long ID
  stays unbound and values remain opaque; this proves neither writer bounds,
  E/A distinctness nor value readiness. Compilation can additionally admit
  inert positive references and independent explicit tuple attributes. Raw
  legacy callers retain their earlier roles. Scratch remains request-owned."
  ([ctx infos e attr value]
   (mixed-update-operand ctx infos e attr value false))
  ([ctx ^HashMap infos e attr value allow-extended?]
   (when (and (instance? Long e)
              (pos? (.longValue ^Long e))
              (keyword? attr)
              (pos? (count (name attr)))
              (some? value)
              (not (:auto-entity-time? (:opts ctx))))
     (let [^AttrInfo info (ctx-attr-info ctx infos attr)]
       (when (or (.-update? info)
                 (and allow-extended?
                      (.-ordinary? info)
                      (case (:db/valueType (.-props info))
                        :db.type/ref
                        (and (.-literal-scalar-with-refs? info)
                             (positive-literal-id? value))
                        :db.type/tuple
                        (.-independent-tuple? info)
                        false)))
         (MixedUpdate. e attr value))))))

(defn append-mixed-update!
  "Append one proven replacement using the compiler-owned metadata table.
  Both raw compilation and prepared binding share value and distinctness rules."
  [ctx ^HashMap infos ^HashSet updates ^ArrayList entries e attr value
   corrections?]
  (when-let [entry (mixed-update-operand ctx infos e attr value true)]
    (let [^AttrInfo info (.get infos attr)]
      (when (and (if (identical? :db.type/tuple (:db/valueType (.-props info)))
                   (mixed-tuple-ready? info value)
                   (mixed-scalar-ready?
                     (:validate-data? (:opts ctx))
                     (:db/valueType (.-props info)) value corrections?))
                 (distinct-mixed-update? updates e attr))
        (.add entries entry)
        info))))

(defn direct-mixed?
  "Independent scalar updates and inserts can emit into the same report.
  The update proof excludes references, tuples, tuple sources and unique
  attributes. Other plans must finish resolving additions before reads."
  [^MixedOperands operands]
  (let [^HashMap infos (.-infos operands)]
    (and (pos? (.-required-eid operands))
         (not (ordinary-unique-attrs-present? infos))
         (let [it (.iterator (.values infos))]
           (loop []
             (if (.hasNext it)
               (let [info (.next it)]
                 (and (instance? AttrInfo info)
                      (.-typed? ^AttrInfo info)
                      (.-update? ^AttrInfo info)
                      (recur)))
               true))))))

(defn finish-mixed-plan
  "Finish one owned mixed stream after all eligibility checks. The same
  correction and read/storage decisions serve raw and reusable programs."
  [ctx ^HashMap infos ^HashSet updates ^ArrayList entries corrections?
   inserts? required-eid typed?]
  (when (and (or inserts?
                 (some
                   (fn [^MixedUpdate entry]
                     (identical? :db.type/tuple
                                 (.-value-type
                                   ^AttrInfo (.get infos (.-attr entry)))))
                   entries))
             (or (not @corrections?)
                 (correct-mixed-entries!
                   (:validate-data? (:opts ctx)) infos entries)))
    (forget-component-props! infos)
    (plan/->TxPlan ctx :mixed
                   (MixedOperands. entries infos required-eid
                                   (and typed?
                                        (> (.size updates) 1))
                                   (>= (.size infos) 8)) nil)))

(defn compile-mixed-region
  "Build one owned mixed operand stream, then correct it after full eligibility.
  Writer bounds, uniqueness and old values remain runtime work."
  ([ctx forms] (compile-mixed-region ctx forms nil))
  ([ctx forms infos]
   (when (and (identical? clojure.lang.PersistentVector (class forms))
              (nil? (meta forms))
              (pos? (count forms))
              (not (:auto-entity-time? (:opts ctx))))
     (let [infos        (or infos (HashMap.))
           tempids      (HashSet.)
           updates      (HashSet.)
           entries      (ArrayList.)
           corrections? (volatile! false)]
       (loop [index        0
              inserts?     false
              required-eid 0
              typed?       true]
         (if (< index (count forms))
           (let [form (nth forms index)]
             (cond
               (and (plan/plain-map? form)
                    (nil? (meta form)))
               (if (positive-literal-id? (:db/id form))
                 (let [e (long (:db/id form))
                       typed
                       (when (> (count form) 1)
                         (reduce-kv
                           (fn [typed attr value]
                             (if (identical? :db/id attr)
                               typed
                               (if-let [^AttrInfo info
                                        (append-mixed-update!
                                          ctx infos updates entries
                                          e attr value corrections?)]
                                 (and typed
                                      (.-typed? info))
                                 (reduced nil))))
                           typed? form))]
                   (when (some? typed)
                     (recur (unchecked-inc index)
                            inserts?
                            (max required-eid e)
                            typed)))
                 (when-let [entry (compile-mixed-insert
                                    ctx infos tempids form corrections?)]
                   (.add entries entry)
                   (recur (unchecked-inc index) true required-eid typed?)))

               (and (identical? clojure.lang.PersistentVector (class form))
                    (nil? (meta form))
                    (= 4 (count form))
                    (identical? :db/add (nth form 0)))
               (let [[_ e a v] form]
                 (when (positive-literal-id? e)
                   (let [e (long e)]
                     (when-let [^AttrInfo info
                                (append-mixed-update!
                                  ctx infos updates entries e
                                  a v corrections?)]
                       (recur (unchecked-inc index) inserts?
                              (max required-eid e)
                              (and typed?
                                   (.-typed? info)))))))
               :else nil))
           (finish-mixed-plan
             ctx infos updates entries corrections? inserts?
             required-eid typed?)))))))

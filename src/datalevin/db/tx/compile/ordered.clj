;;
;; Copyright (c) Huahai Yang. All rights reserved.
;; The use and distribution terms for this software are covered by the
;; Eclipse Public License 2.0 (https://opensource.org/license/epl-2-0)
;; which can be found in the file LICENSE at the root of this distribution.
;; By using this software in any fashion, you are agreeing to be bound by
;; the terms of this license.
;; You must not remove this notice, or any other, from this software.
;;
(ns ^:no-doc datalevin.db.tx.compile.ordered
  "Prove ordered writes and select independent scalar prefixes."
  (:require
   [datalevin.datom :as d]
   [datalevin.db.tx.compile.scalar :as scalar]
   [datalevin.db.tx.compile.shared
    :refer [application-add-metadata? classify-ordinary-form ctx-attr-info
            literal-long-id? literal-many-values? literal-scalar-info
            operand-decline ordinary-unique-types ordinary-value-flags
            plain-tuple? positive-literal-id? prepared-write-metadata?
            tuple-components-ready? value-conversion]]
   [datalevin.db.tx.compile.upsert
    :refer [active-upserts begin-upsert-form! decline-late-upserts!
            end-upsert-form! extend-upserts! finish-late-upserts
            late-upsert-analysis note-upsert-identity! note-upsert-reference!
            upsert-field-state]]
   [datalevin.db.tx.plan :as plan]
   [datalevin.prepare
    :refer [canonical-scalar-value? inert-scalar-value?]])
  (:import
   [datalevin.datom Datom]
   [datalevin.db.tx.plan AttrInfo]
   [java.util HashMap HashSet]))

(defn- datom-operation-form
  [^Datom form]
  (if (d/datom-added form)
    [:db/add (.-e form) (.-a form) (.-v form) (d/datom-tx form)]
    [:db/retract (.-e form) (.-a form) (.-v form)]))

(declare ordered-tuple-value?)

(defn- ordered-lookup?
  [ctx infos value]
  (when (and (identical? clojure.lang.PersistentVector (class value))
             (nil? (meta value))
             (= 2 (count value))
             (keyword? (nth value 0)))
    (let [^AttrInfo info (ctx-attr-info ctx infos (nth value 0))
          vt             (.-value-type info)]
      (and (#{:db.unique/identity :db.unique/value} (:db/unique (.-props info)))
           (if (.-tuple? info)
             (ordered-tuple-value? ctx infos info (nth value 1) nil)
             (and (contains? ordinary-unique-types vt)
                  (canonical-scalar-value?
                    (:validate-data? (:opts ctx)) vt (nth value 1))))))))

(defn- ordered-entity?
  [ctx infos e]
  (or (literal-long-id? e)
      (string? e) (keyword? e)
      (ordered-lookup? ctx infos e)))

(defn- ordered-attribute-info
  [ctx infos attr]
  (when (keyword? attr)
    (let [^AttrInfo info (ctx-attr-info ctx infos attr)]
      (when (.-ordered? info) info))))

(defn- ordered-tuple-value?
  [ctx infos ^AttrInfo info value upserts]
  (when (and (plain-tuple? value)
             (<= (count value) 8))
    (when-let [types (.-ordered-tuple-types info)]
      (tuple-components-ready?
        types (.-ordered-homogeneous-tuple? info) value
        (fn [ref]
          (or (nil? ref)
              (when (and (not (coll? ref))
                         (ordered-entity? ctx infos ref))
                (when (active-upserts upserts)
                  (note-upsert-reference! upserts ref))
                true)))
        (fn [type component]
          (or (nil? component)
              (and (inert-scalar-value? component)
                   (canonical-scalar-value? true type component))))))))

(defn- ordered-value?
  ([ctx infos info value] (ordered-value? ctx infos info value nil nil nil))
  ([ctx infos ^AttrInfo info value upserts kind attr]
   (let [vt (.-value-type info)]
     (cond
       (.-tuple? info)
       (ordered-tuple-value? ctx infos info value upserts)

       (identical? vt :db.type/ref)
       (when (ordered-entity? ctx infos value)
         (when (active-upserts upserts)
           (note-upsert-reference! upserts value))
         true)

       :else
       (let [upserts    (active-upserts upserts)
             canonical? (when upserts (canonical-scalar-value? true vt value))]
         (when upserts
           (if canonical?
             (when (identical? :identity kind)
               (note-upsert-identity! upserts attr value))
             (decline-late-upserts! upserts)))
         ;; Ordered execution validates when it demands the operand.
         (or canonical?
             (not (identical? operand-decline
                              (value-conversion false vt value)))))))))

(declare check-ordered-map)

(defn- ordered-map-field?
  [ctx infos ^AttrInfo info value depth flat? upserts kind attr]
  (if (and (identical? :db.type/ref (.-value-type info))
           (plan/plain-map? value))
    (do (decline-late-upserts! upserts)
        (when-not flat?
          (check-ordered-map ctx infos value (inc (long depth)) false false nil
                             nil)))
    (ordered-value? ctx infos info value upserts kind attr)))

(defn- check-ordered-map
  "With retain-decline?, the rejected field can also disqualify ordinary
  preflight. Nested maps use boolean eligibility at their parent field."
  [ctx infos form depth retain-decline? flat? upserts layout]
  (and (< (long depth) 64)
       (plan/plain-map? form)
       (or (nil? (meta form))
           (and (application-add-metadata? (meta form))
                (or (positive-literal-id? (:db/id form))
                    (ordered-lookup? ctx infos (:db/id form)))))
       (or (not (contains? form :db/id))
           (let [e (:db/id form)]
             (and (not (keyword? e))
                  (ordered-entity? ctx infos e))))
       (let [upserts (active-upserts upserts)

             _       (when upserts
                       (if (nil? (meta form))
                         (begin-upsert-form!
                           upserts (:db/id form) (not (contains? form :db/id)))
                         (decline-late-upserts! upserts)))

             result
             (reduce-kv
               (fn [_ attr value]
                 (if (identical? attr :db/id)
                   true
                   (if (and (keyword? attr)
                            (pos? (count (name attr))))
                     (let [reverse? (plan/reverse-ref-attr? attr)
                           straight
                           (if reverse?
                             (some
                               (fn [a]
                                 (when (and (= (namespace a) (namespace attr))
                                            (= (name a) (subs (name attr) 1)))
                                   a))
                               (keys (:schema ctx)))
                             attr)
                           ^AttrInfo info
                           (ordered-attribute-info ctx infos straight)
                           lookup?  (ordered-lookup? ctx infos value)
                           multi?   (and
                                      (or reverse?
                                          (and info
                                               (.-many? info)))
                                      (literal-many-values? value)
                                      (not lookup?))
                           kind     (when (and info
                                               (active-upserts upserts))
                                      (if flat?
                                        (get layout attr)
                                        (when-not reverse?
                                          (.-ordered-upsert-kind info))))
                           upserts  (upsert-field-state upserts kind)]
                       (if (and info
                                (or (not reverse?)
                                    (identical? :db.type/ref
                                                (.-value-type info)))
                                (if multi?
                                  (do
                                    (when upserts
                                      (if (identical?
                                            clojure.lang.PersistentVector
                                            (class value))
                                        (extend-upserts! upserts)
                                        (decline-late-upserts! upserts)))
                                    (every?
                                      #(ordered-map-field?
                                         ctx infos info % depth flat?
                                         upserts kind attr)
                                      value))
                                  (ordered-map-field?
                                    ctx infos info value depth flat? upserts
                                    kind attr)))
                         true
                         (reduced
                           (when (and retain-decline?
                                      (nil? (ordinary-value-flags
                                              ctx infos attr value true)))
                             :dynamic-non-ordinary))))
                     (reduced (when retain-decline? :dynamic-non-ordinary)))))
               true form)]
         (when (true? result) (end-upsert-form! upserts))
         result)))

(def ^:private ordered-schema-proof-marker (Object.))

(defn- ordered-schema-proof?
  "Prove cascade eligibility once in the existing compilation-owned metadata
  table. No schema-wide proof or table is rebuilt for each operation."
  [ctx ^HashMap infos]
  (if-some [proof (.get infos ordered-schema-proof-marker)]
    proof
    (let [proof (boolean (every?
                           (fn [[a _]]
                             (or (= "db" (namespace a))
                                 (ordered-attribute-info ctx infos a)))
                           (:schema ctx)))]
      (.put infos ordered-schema-proof-marker proof)
      proof)))

(defn- ordered-form?
  [ctx infos form upserts]
  (let [form (if (identical? Datom (class form))
               (do (decline-late-upserts! upserts)
                   (datom-operation-form form))
               form)]
    (when (and (identical? clojure.lang.PersistentVector (class form))
               (or (nil? (meta form))
                   (application-add-metadata? (meta form))))
      (let [[op e attr value extra] form
            n                       (count form)]
        (when-let [^objects upserts (active-upserts upserts)]
          (if (and (identical? op :db/add)
                   (= n 4)
                   (nil? (meta form)))
            (do (begin-upsert-form! upserts e false)
                (extend-upserts! upserts))
            (decline-late-upserts! upserts)))
        (and (ordered-entity? ctx infos e)
             (case op
               (:db.fn/retractEntity :db/retractEntity)
               ;; Cascades may visit any attribute. Unknown/custom decoding and
               ;; predicates remain outside this declarative proof.
               (and (= n 2)
                    (ordered-schema-proof? ctx infos))
               (:db/add :db/retract :db.fn/cas :db/cas :db.fn/retractAttribute)
               (when-let [^AttrInfo info
                          (ordered-attribute-info ctx infos attr)]
                 (and
                   (or (not (.-component? info))
                       (ordered-schema-proof? ctx infos))
                   (case op
                     :db/add
                     (and
                       (<= 4 n 5)
                       (let [kind (when (active-upserts upserts)
                                    (.-ordered-upsert-kind info))]
                         (when (and (ordered-value?
                                      ctx infos info value
                                      (upsert-field-state upserts kind)
                                      kind attr)
                                    (or (= n 4) (nil? extra)
                                        (positive-literal-id? extra)))
                           (end-upsert-form! upserts)
                           true)))
                     :db/retract
                     (and (<= 3 n 4)
                          (or (nil? value)
                              (ordered-value? ctx infos info value)))
                     :db.fn/retractAttribute (= n 3)
                     (:db.fn/cas :db/cas)
                     (and (= n 5)
                          (or (nil? value)
                              (ordered-value? ctx infos info value))
                          (ordered-value? ctx infos info extra)))))
               false))))))

(defn prepared-ordered-operation
  "Capture the ordinary ordered worker's attribute/cascade proof once. Values
  and lookup ownership remain specific to each invocation and live operation."
  [ctx infos opcode attr]
  (when (and (not (:auto-entity-time? (:opts ctx)))
             (#{:db/add :db/retract :db/cas :db.fn/cas :db.fn/retractAttribute
                :db/retractEntity :db.fn/retractEntity} opcode))
    (let [entity? (#{:db/retractEntity :db.fn/retractEntity} opcode)
          ^AttrInfo info
          (when-not entity? (ordered-attribute-info ctx infos attr))]
      (when (and (or entity? info)
                 (or (not (or entity? (.-component? info)))
                     (ordered-schema-proof? ctx infos)))
        {:opcode opcode :attr attr
         :info   info
         :upsert-kind (when (identical? :db/add opcode)
                        (.-ordered-upsert-kind info))}))))

(defn prepared-ordered-operands?
  "Check inert bound operands with the existing ordered value rules. No
  correction, lookup, allocation, pending mutation or host methods occur."
  [ctx infos {:keys [opcode attr info upsert-kind]} e value extra upserts]
  (and (ordered-entity? ctx infos e)
       ;; Invalid tempid operations retain their original diagnostic form.
       (or (identical? opcode :db/add)
           (not (or (string? e) (and (integer? e)
                                     (neg? (long e))))))
       (if (#{:db/retractEntity :db.fn/retractEntity} opcode)
         true
         (case opcode
           :db/add
           (do
             (when-let [^objects upserts
                        (upsert-field-state upserts upsert-kind)]
               (begin-upsert-form! upserts e false)
               (extend-upserts! upserts))
             (and (ordered-value?
                    ctx infos info value (active-upserts upserts)
                    upsert-kind attr)
                  (or (nil? extra) (positive-literal-id? extra))
                  (do (end-upsert-form! upserts) true)))
           :db/retract
           (or (nil? value) (ordered-value? ctx infos info value))
           :db.fn/retractAttribute true
           (:db/cas :db.fn/cas)
           (and (or (nil? value) (ordered-value? ctx infos info value))
                (ordered-value? ctx infos info extra))))))

(defn prepared-ordered-map
  "Capture flat map attribute proofs without inspecting parameter markers.
  Map allocation and identity ownership remain writer-attempt operations."
  [ctx infos source]
  (when (and (plan/plain-map? source)
             (not (:auto-entity-time? (:opts ctx)))
             (prepared-write-metadata? (meta source))
             (every? #(or (identical? :db/id %)
                          (ordered-attribute-info ctx infos %))
                     (keys source)))
    (let [implicit? (not (contains? source :db/id))
          fields
          (when (nil? (meta source))
            (into {}
                  (keep
                    (fn [a]
                      (when-not (identical? :db/id a)
                        [a (.-ordered-upsert-kind ^AttrInfo
                                                  (.get ^HashMap infos a))])))
                  (keys source)))]
      (cond-> {:implicit? implicit?}
        (and fields
             (every? some? (vals fields)))
        (assoc :upsert-fields fields
               :upsert-identity?
               (and (not implicit?)
                    (some #{:identity} (vals fields)))
               :upsert-many?
               (boolean
                 (some #(.-many? ^AttrInfo (.get ^HashMap infos %))
                       (keys fields))))))))

(defn prepared-ordered-map-operands?
  "Check flat value containers with the shared ordered map rules. Nested
  entity expansion retains ordinary preprocessing and private-ID assignment."
  [ctx infos entity definition upserts]
  (check-ordered-map
    ctx infos entity 0 false true upserts (:upsert-fields definition)))

(defn- ordered-independent-prefix
  "Select a bounded, existing-EID scalar prefix. These operands cannot be a
  future value-tempid target, queue tuples or require redundant-add evidence."
  [ctx infos forms]
  (let [seen (HashSet.)
        prefix
        (into []
              (take-while
                (fn [form]
                  (and
                    (identical? clojure.lang.PersistentVector (class form))
                    (nil? (meta form))
                    (= 4 (count form))
                    (identical? :db/add (nth form 0))
                    (instance? Long (nth form 1))
                    (pos? (long (nth form 1)))
                    (when-let [^AttrInfo info
                               (literal-scalar-info
                                 (:schema ctx) (:db/attrTuples (:rschema ctx))
                                 (nth form 2) (nth form 3) true infos)]
                      (and (.-typed? info)
                           (not (identical? :db.type/ref (.-value-type info)))
                           (canonical-scalar-value?
                             true (.-value-type info) (nth form 3))
                           (.add seen [(nth form 1) (nth form 2)]))))))
              (take 8 forms))]
    (when (>= (count prefix) 2)
      (when-let [prepared (scalar/compile-scalar-plan
                            ctx prefix :scalar true false false nil infos)]
        (when (instance? datalevin.db.tx.plan.TxPlan prepared)
          {:prefix-plan prepared :prefix-count (count prefix)})))))

(defn- ordered-form-shape
  [ctx infos form retain-decline? upserts]
  (if (plan/plain-map? form)
    (let [result (check-ordered-map
                   ctx infos form 0 retain-decline? false upserts nil)]
      (cond
        (true? result)                            :ordered
        (identical? :dynamic-non-ordinary result) result
        (and retain-decline?
             (or (some? (meta form))
                 (keyword? (:db/id form))
                 (vector? (:db/id form))))
        :dynamic-non-ordinary))
    (if (ordered-form? ctx infos form upserts)
      :ordered
      (when (and retain-decline?
                 (identical? :dynamic-non-ordinary
                             (classify-ordinary-form
                               ctx infos form)))
        :dynamic-non-ordinary))))

(defn compile-ordered-region
  "Return an ordered plan with an optional independent prefix, or nil to
  decline. When requested, return :dynamic-non-ordinary for a form that
  also rules out ordinary execution."
  [ctx forms infos dynamic-fallback?]
  (when (and (identical? clojure.lang.PersistentVector (class forms))
             (nil? (meta forms))
             (seq forms)
             (not (:auto-entity-time? (:opts ctx))))
    (let [infos   (or infos (HashMap.))
          rschema (:rschema ctx)
          upserts
          (when (some #(not= "db" (namespace %)) (:db.unique/identity rschema))
            (late-upsert-analysis (seq (:db.type/tuple rschema))))
          shape
          (reduce
            (fn [_ form]
              (let [shape (ordered-form-shape
                            ctx infos form dynamic-fallback? upserts)]
                (if (identical? :ordered shape)
                  shape
                  (reduced shape))))
            :ordered forms)]
      (if (identical? :ordered shape)
        (merge (plan/->TxPlan ctx :ordered forms nil)
               (ordered-independent-prefix ctx infos forms)
               (when-let [candidates (finish-late-upserts upserts)]
                 {:late-upsert-candidates candidates}))
        shape))))

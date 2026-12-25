;;
;; Copyright (c) Huahai Yang. All rights reserved.
;; The use and distribution terms for this software are covered by the
;; Eclipse Public License 2.0 (https://opensource.org/license/epl-2-0)
;; which can be found in the file LICENSE at the root of this distribution.
;; By using this software in any fashion, you are agreeing to be bound by
;; the terms of this license.
;; You must not remove this notice, or any other, from this software.
;;
(ns ^:no-doc datalevin.db.tx.compile.shared
  "Shared attribute bindings, literal checks and value conversion for writes."
  (:require
   [datalevin.bits :as b]
   [datalevin.custom-datalog :as cd]
   [datalevin.db.tx.plan :as plan]
   [datalevin.index :as idx]
   [datalevin.prepare :as prepare
    :refer [canonical-scalar-value? inert-scalar-value?]])
  (:import
   [datalevin.datom Datom]
   [datalevin.db.tx.plan AttrInfo]
   [java.util HashMap]
   [org.eclipse.collections.impl.list.mutable FastList]))

(def operand-decline
  "Private binding result, distinct from every possible user value."
  (Object.))

(def ordinary-unique-types
  #{:db.type/boolean :db.type/instant :db.type/keyword :db.type/long
    :db.type/string :db.type/symbol :db.type/uuid :db.type/ref})

(def ^:private ordinary-tuple-types
  (conj (disj plan/ordinary-scalar-types nil :db.type/bytes) :db.type/ref))

(defn- tuple-types-ready?
  [types bytes?]
  (and (seq types)
       (every? #(and (keyword? %)
                     (or (contains? ordinary-tuple-types %)
                         (and bytes?
                              (identical? :db.type/bytes %)))) types)))

(def ^:private ordinary-unique-attr-marker (Object.))
(def ^:private tuple-component-props-marker (Object.))

(def ^:private blind-unique-types
  #{:db.type/boolean :db.type/instant :db.type/keyword :db.type/long
    :db.type/string :db.type/symbol :db.type/uuid})

(defn- remember-component-props!
  [^HashMap infos attr props]
  (.put infos tuple-component-props-marker
        (assoc (.get infos tuple-component-props-marker) attr props))
  props)

(defn- component-props!
  "Read a tuple component's schema before its dependent proofs are available."
  [^HashMap infos schema attr]
  (if-let [^AttrInfo info (.get infos attr)]
    (.-props info)
    (if-let [entry (find (.get infos tuple-component-props-marker) attr)]
      (val entry)
      (remember-component-props! infos attr (schema attr)))))

(declare attribute-info!)

(defn- make-attribute-info
  [infos schema sources attr props]
  (let [vt             (:db/valueType props)
        aid            (:db/aid props)
        unique         (:db/unique props)
        many?          (identical? :db.cardinality/many (:db/cardinality props))
        component?     (boolean (:db/isComponent props))
        preds          (:db.attr/preds props)
        fulltext?      (:db/fulltext props)
        embedding?     (:db/embedding props)
        vector-index?  (:db/vector props)
        tuple-attrs    (:db/tupleAttrs props)
        tuple-types    (:db/tupleTypes props)
        tuple-type     (:db/tupleType props)
        tuple?         (or (identical? :db.type/tuple vt)
                           tuple-types tuple-type tuple-attrs)
        source-tuples  (get sources attr)
        source?        (contains? sources attr)
        infos          (or infos (when (or (seq source-tuples) tuple-attrs)
                                   (HashMap.)))
        ;; Read component types without following the reverse links to this
        ;; tuple. A later binding reuses the raw props already in the table.
        component-types
        (when tuple-attrs
          (mapv #(:db/valueType (component-props! infos schema %)) tuple-attrs))
        mixed-types    (or tuple-types (when tuple-type [tuple-type]))
        ordered-types  (or tuple-types component-types mixed-types)
        ordered-types  (when (tuple-types-ready? ordered-types true)
                         ordered-types)
        data-attr?     (and (keyword? attr)
                            (not= "db" (namespace attr)))
        forward?       (and data-attr?
                            (pos? (count (name attr)))
                            (not (plan/reverse-ref-attr? attr))
                            (not preds))
        scalar-type?   (contains? plan/ordinary-scalar-types vt)
        ref?           (identical? :db.type/ref vt)
        ordinary-add?  (and forward?
                            (not (identical? :db.unique/identity unique))
                            (or scalar-type? ref?))
        ordinary?      (and props
                            forward?
                            (not many?)
                            (not (identical? :db.unique/identity unique))
                            (or scalar-type? ref?
                                (identical? :db.type/tuple vt))
                            (or (nil? unique)
                                (contains? ordinary-unique-types vt)
                                (and (identical? :db.type/tuple vt)
                                     (every? ordinary-unique-types
                                             (or component-types tuple-types
                                                 [tuple-type])))))
        scalar?        (and data-attr?
                            (some? aid)
                            (not source?)
                            (or scalar-type? ref?)
                            (not many?)
                            (nil? unique)
                            (nil? tuple-attrs)
                            (not (contains? props :db/tupleType))
                            (nil? tuple-types)
                            (nil? preds))
        literal-with-refs?
        (and scalar?
             (not embedding?)
             (not vector-index?)
             (or (not fulltext?) (identical? :db.type/string vt)))
        ordered-type?  (and (not preds)
                            (not embedding?)
                            (not vector-index?))
        ordered-tuple? (and ordered-type?
                            ordered-types
                            (or (nil? vt) (identical? :db.type/tuple vt)))
        ordered?       (and forward?
                            ordered-type?
                            (or scalar-type? ref?
                                (identical? :db.type/tuple vt))
                            (if tuple? ordered-types (some? vt)))
        eligibility    (bit-or (if ordinary? 1 0) (if ordered? 2 0))
        eligibility
        (if (and (pos? eligibility)
                 (seq source-tuples))
          (do
            (remember-component-props! infos attr props)
            (reduce-kv
              (fn [flags tuple _]
                (let [^AttrInfo info (attribute-info! infos schema sources
                                                      tuple)
                      flags          (cond-> (long flags)
                                       (not (.-ordinary? info)) (bit-clear 0)
                                       (not (.-ordered-derived-tuple? info))
                                       (bit-clear 1))]
                  (if (zero? (long flags)) (reduced flags) flags)))
              eligibility source-tuples))
          eligibility)
        insert?        (and (bit-test eligibility 0)
                            (not tuple-attrs))]
    (AttrInfo.
      props vt (idx/value-type props) source-tuples (boolean ordinary?)
      insert?
      (boolean (and ordinary?
                    scalar-type?
                    (nil? unique)
                    (not tuple-attrs)
                    (not source-tuples)))
      (some? vt) many? component?
      (when (and props
                 forward?
                 (not source?)
                 (or (nil? unique)
                     (and (#{:db.unique/value :db.unique/identity} unique)
                          (contains? blind-unique-types vt)))
                 (not (identical? :db.type/tuple vt))
                 (not (contains? props :db/tupleAttrs))
                 (not (contains? props :db/tupleType))
                 (not (contains? props :db/tupleTypes)))
        (bit-or (if unique 1 0) (if many? 2 0)))
      (not (or fulltext? embedding? (:db/noindex props)
               (map? vt) (#{:db.type/vec :db.type/idoc :data} vt)))
      (boolean (#{:db.type/string :db.type/keyword :db.type/symbol} vt))
      (not (or (cd/custom-type? vt) (map? vt)
               (identical? vt :db.type/idoc) (identical? vt :db.type/tuple)))
      (boolean scalar?)
      (boolean (and literal-with-refs?
                    (not fulltext?)
                    (not ref?)))
      (boolean literal-with-refs?)
      (boolean (and literal-with-refs?
                    (some? vt)
                    (not component?)))
      (and (keyword? attr)
           (identical? :db.type/idoc vt)
           (not many?)
           (nil? unique)
           (not preds))
      (when ordinary-add? (if unique 1 0))
      (bit-test eligibility 1)
      (boolean ordered-tuple?)
      (when (and (bit-test eligibility 1)
                 (not tuple-attrs)
                 (not source-tuples))
        (case unique
          :db.unique/value nil
          :db.unique/identity
          (when (and (not many?)
                     (#{:db.type/string :db.type/long :db.type/keyword
                        :db.type/uuid} vt))
            :identity)
          (cond ref? :ref tuple? :tuple vt :scalar)))
      (boolean tuple?)
      (and insert?
           (identical? :db.type/tuple vt)
           (nil? source-tuples)
           (nil? unique))
      (when (and (vector? mixed-types)
                 (tuple-types-ready? mixed-types false))
        mixed-types)
      ordered-types
      (boolean (and tuple-type
                    (nil? tuple-types)
                    (nil? tuple-attrs))))))

(defn attribute-info!
  "Bind an attribute once in the plan's owned metadata table. Single-attribute
  probes can supply nil and bind directly. No value work."
  [^HashMap infos schema sources attr]
  (if infos
    (or (.get infos attr)
        (let [props
              (if-let [entry (find (.get infos tuple-component-props-marker)
                                 attr)]
                (val entry)
                (schema attr))
              info (make-attribute-info infos schema sources attr props)]
          (when (:db/unique props) (.put infos ordinary-unique-attr-marker
                                         true))
          (.put infos attr info)
          info))
    (make-attribute-info nil schema sources attr (schema attr))))

(definline ctx-attr-info
  [ctx infos attr]
  `(let [ctx# ~ctx]
     (attribute-info! ~infos (:schema ctx#) (:db/attrTuples (:rschema ctx#))
                      ~attr)))

(defn ordinary-unique-attrs-present?
  "Whether these request-owned bindings contain a unique attribute."
  [^HashMap infos]
  (.containsKey infos ordinary-unique-attr-marker))

(defn forget-component-props!
  [^HashMap infos]
  (.remove infos tuple-component-props-marker))

(defn scalar-value-info
  [^AttrInfo info value literal?]
  (when (and (some? value)
             (if literal?
               (if (identical? literal? :references)
                 (.-literal-scalar-with-refs? info)
                 (.-literal-scalar? info))
               (.-scalar? info))
             (or (not (identical? :db.type/ref (.-value-type info)))
                 (plan/resolved-positive-ref? value)))
    info))

(defn scalar-attribute-info
  "Return the shared binding after scalar eligibility, without entity
  resolution."
  ([schema sources attr value]
   (scalar-attribute-info schema sources attr value false nil))
  ([schema sources attr value literal?]
   (scalar-attribute-info schema sources attr value literal? nil))
  ([schema sources attr value literal? infos]
   (when (keyword? attr)
     (scalar-value-info (attribute-info! infos schema sources attr)
                        value literal?))))

(def ^:private inert-id-classes
  #{Long Integer Short Byte clojure.lang.BigInt java.math.BigInteger})

(defn positive-literal-id?
  "Prove an inert supplied transaction or concrete entity ID."
  [e]
  (if (instance? Long e)
    (pos? (.longValue ^Long e))
    (and (contains? inert-id-classes (class e))
         (inert-scalar-value? e)
         (plan/resolved-positive-ref? e))))

(defn ordinary-analysis-enabled?
  "Whether the captured context permits ordinary-addition analysis."
  [ctx]
  (and (not (:auto-entity-time? (:opts ctx)))
       (empty? (:db.type/tuple (:rschema ctx)))))

(defn ordinary-nonnegative-id?
  [value]
  (and (inert-scalar-value? value)
       (integer? value)
       (try (not (neg? (long value)))
            (catch IllegalArgumentException _ false))))

(defn ordinary-value-flags
  [ctx infos attr value map-field?]
  (when (and (keyword? attr)
             (pos? (count (name attr)))
             (inert-scalar-value? value))
    (let [^AttrInfo info (ctx-attr-info ctx infos attr)]
      (when (and (some? (.-ordinary-add-flags info))
                 (not (and map-field?
                           (.-many? info)))
                 (or (not (identical? :db.type/ref (.-value-type info)))
                     (ordinary-nonnegative-id? value)))
        (.-ordinary-add-flags info)))))

(defn ordinary-addition-flags
  "Analyze one already-demanded plain form without correction or store reads.
  Bit zero marks uniqueness, bit one an implicit ID. The runtime may supply a
  private-ID proof for an AutoTempid it has already allocated; no allocator or
  callback enters this worker. Root sequence demand remains runtime-owned."
  ([ctx entity] (ordinary-addition-flags ctx nil entity false false))
  ([ctx entity implicit-ids? private-tempid?]
   (ordinary-addition-flags ctx nil entity implicit-ids? private-tempid?))
  ([ctx infos entity implicit-ids? private-tempid?]
   (when (and (or (plan/plain-map? entity)
                  (identical? clojure.lang.PersistentVector (class entity)))
              (nil? (meta entity)))
     (if (map? entity)
       (let [e         (:db/id entity)
             implicit? (and implicit-ids?
                            (not (contains? entity :db/id)))]
         (when (or implicit? private-tempid?
                   (and (inert-scalar-value? e)
                        (or (string? e) (ordinary-nonnegative-id? e)
                            (and (number? e)
                                 (try
                                   (neg? (long e))
                                   (catch IllegalArgumentException _
                                     false))))))
           (reduce-kv
             (fn [flags attr value]
               (if (identical? :db/id attr)
                 flags
                 (if-some [attr-flags (ordinary-value-flags
                                       ctx infos attr value true)]
                   (bit-or (long flags) (long attr-flags))
                   (reduced nil))))
             (if implicit? 2 0) entity)))
       (let [[op e attr value tx] entity]
         (when (and (identical? :db/add op)
                    (<= 4 (count entity) 5)
                    (ordinary-nonnegative-id? e)
                    (or (nil? tx) (and (inert-scalar-value? tx)
                                       (integer? tx))))
           (ordinary-value-flags ctx infos attr value false)))))))

(defn classify-ordinary-form
  "Classify an already inspected form for raw-vector preflight. An opaque
  form's metadata and a private map tempid belong to the runtime."
  [ctx infos form]
  (if (some? (ordinary-addition-flags ctx infos form true false))
    :ordinary
    (when (or (identical? clojure.lang.PersistentVector (class form))
              (identical? Datom (class form))
              (not (instance? clojure.lang.IMeta form))
              (and (plan/plain-map? form)
                   (let [e (:db/id form)]
                     (or (nil? e) (inert-scalar-value? e) (vector? e)))))
      :dynamic-non-ordinary)))

(defn ordinary-addition-proof
  "Attach compiler eligibility flags to demanded input and its resolver-staging
  decision in the dynamic executor."
  [entities flags stage-resolver?]
  (cond-> {:entities entities :has-unique? (bit-test flags 0)
           :stage-resolver? stage-resolver?}
    (bit-test flags 1) (assoc :implicit-ids? true)))

(defn- date-conversion?
  "Date formatting can invoke a user-supplied default TimeZone."
  [vt value]
  (and (instance? java.util.Date value)
       (some? vt)
       (not (identical? :db.type/instant vt))))

(defn literal-scalar-info
  [store-schema tuple-source-attrs attr value allow-references? infos]
  ;; Structural analysis proved the ID; inspect only inert values before any
  ;; hashing or correction. Attribute and value eligibility stays
  ;; compiler-owned.
  (when (and (keyword? attr)
             (pos? (count (name attr)))
             (not (plan/reverse-ref-attr? attr))
             (inert-scalar-value? value))
    (when-let [^AttrInfo info (scalar-attribute-info
                              store-schema tuple-source-attrs attr value
                              (if allow-references? :references true) infos)]
      (when-not (date-conversion? (.-value-type info) value)
        info))))

(defn- scalar-validation-rejection?
  "Recognize a provisional rejection without formatting or coercing the value."
  [validate? vt value]
  (and validate?
       (try (not (b/valid-data? value (or vt :data)))
            (catch IllegalArgumentException _ true)
            (catch ClassCastException _ true)
            (catch ArithmeticException _ true))))

(defn literal-tempid-key
  "Return the scratch key for a string tempid or an inert negative integer
  within the long range. Operands retain the caller's tempid object."
  [value]
  (cond
    (string? value) value
    (instance? Long value) (when (neg? (.longValue ^Long value)) value)
    (and (contains? inert-id-classes (class value))
         (inert-scalar-value? value))
    (try
      (let [id (long value)] (when (neg? id) id))
      (catch IllegalArgumentException _ nil))))

(defn- pure-scalar-coercion?
  "Recognize conversions with no host callbacks, interning or default-zone work.
  The caller has already proved the exact input value class is inert."
  [vt value]
  (case vt
    (:db.type/long :db.type/float :db.type/double
     :db.type/bigint :db.type/bigdec) (number? value)
    :db.type/ref (plan/resolved-positive-ref? value)
    :db.type/string (or (number? value) (boolean? value) (keyword? value)
                        (symbol? value) (uuid? value)
                        (identical? java.time.Instant (class value)))
    :db.type/boolean true
    :db.type/instant (or (integer? value)
                         (identical? java.time.Instant (class value)))
    :db.type/uuid (string? value)
    false))

(def validation-decline (Object.))

(defn value-conversion
  "Return nil for a canonical value, the target type for a pure correction,
  or operand-decline. Literal probes can retain a validation rejection to
  preserve their existing fallback and error order."
  ([validate? vt value]
   (value-conversion validate? vt value nil))
  ([validate? vt value checkpoint]
   (cond
     (canonical-scalar-value? validate? vt value) nil
     (or (not (inert-scalar-value? value)) (date-conversion? vt value))
     operand-decline
     (scalar-validation-rejection? validate? vt value)
     (if (or (identical? checkpoint :scalar)
             (and (identical? checkpoint :blind)
                  (pure-scalar-coercion? vt value)))
       validation-decline
       operand-decline)
     (pure-scalar-coercion? vt value) vt
     :else operand-decline)))

(defn apply-conversion
  "Apply a proven correction to compiler-owned operands. A failed trial leaves
  the caller's original value available to the demanded path."
  [validate? conversion value]
  (cond
    (nil? conversion) value
    (or (identical? operand-decline conversion)
        (identical? validation-decline conversion)) operand-decline
    :else
    (try
      (if-some [corrected (prepare/correct-scalar-value validate? conversion
                                                        value)]
        corrected operand-decline)
      (catch Exception _ operand-decline))))

(defn literal-many-values?
  [value]
  (or (identical? clojure.lang.PersistentVector (class value))
      (identical? clojure.lang.PersistentHashSet (class value))))

(defn plain-tuple? [value]
  (and (identical? clojure.lang.PersistentVector (class value))
       (nil? (meta value))
       (pos? (count value))))

(defn tuple-components-ready?
  "Check arity and visit each component using the route's value proofs."
  [types homogeneous? value ref-ready? scalar-ready?]
  (let [size (count value)]
    (when (or homogeneous? (= (count types) size))
      (loop [remaining (seq types)
             i         0]
        (if (< i size)
          (let [type      (first remaining)
                component (nth value i)]
            (when (if (identical? :db.type/ref type)
                    (ref-ready? component)
                    (scalar-ready? type component))
              (recur (if homogeneous? remaining (next remaining))
                     (unchecked-inc i))))
          true)))))

(defn mixed-tuple-ready?
  "Prove tuple components can retain their original representation."
  [^AttrInfo info value]
  (when-let [types (.-mixed-tuple-types info)]
    (when (plain-tuple? value)
      (let [homogeneous? (= 1 (count types))
            unique?      (:db/unique (.-props info))]
        (try
          (tuple-components-ready?
            types homogeneous? value
            (fn [ref]
              (and (int? ref)
                   (not (neg? (long ref)))
                   (or (not unique?) (instance? Long ref))))
            (fn [type component]
              (if (nil? component)
                (not homogeneous?)
                (and (inert-scalar-value? component)
                     (b/valid-data? component type)
                     ;; Unique AV scratch needs equivalent Java keys.
                     (or (not unique?)
                         (case type
                           :db.type/long (instance? Long component)
                           :db.type/instant
                           (identical? java.util.Date (class component))
                           true))))))
          (catch Exception _ false))))))

(defn literal-scalar-alias?
  [value]
  (or (keyword? value)
      (and (identical? clojure.lang.PersistentVector (class value))
           (nil? (meta value))
           (= 2 (count value))
           (keyword? (nth value 0))
           (inert-scalar-value? (nth value 1)))))

(defn application-add-metadata?
  "Prove keyword-keyed application annotations without inspecting values.
  Custom maps and reserved engine/control namespaces retain their old route."
  [metadata]
  (and (plan/plain-map? metadata)
       (reduce-kv
         (fn [_ key _value]
           (if (and (keyword? key)
                    (let [n (namespace key)]
                      (not (and n
                                (or (= n "db") (= n "db.fn") (= n "idoc")
                                    (= n "datalevin")
                                    (.startsWith ^String n "datalevin."))))))
             true (reduced false)))
         true metadata)))

(defn literal-long-id? [value]
  (or (int? value)
      (and (integer? value)
           (inert-scalar-value? value)
           (<= Long/MIN_VALUE value Long/MAX_VALUE))))

(defn prepared-write-metadata?
  "Whether annotations can retain the pure additive preparation route."
  [annotations]
  (or (nil? annotations) (application-add-metadata? annotations)))

(defn snapshot-request
  "Snapshot an exact FastList for planning without inspecting its elements.
  Custom and lazy containers retain their original identity and demand order."
  [forms]
  (if (identical? FastList (class forms)) (vec forms) forms))

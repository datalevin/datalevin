;;
;; Copyright (c) Huahai Yang. All rights reserved.
;; The use and distribution terms for this software are covered by the
;; Eclipse Public License 2.0 (https://opensource.org/license/epl-2-0)
;; which can be found in the file LICENSE at the root of this distribution.
;; By using this software in any fashion, you are agreeing to be bound by
;; the terms of this license.
;; You must not remove this notice, or any other, from this software.
;;
(ns ^:no-doc datalevin.prepare
  "Prepare phase of transaction processing."
  (:require
   [datalevin.interface :as i
    :refer [schema opts]]
   [datalevin.index :as idx]
   [datalevin.custom-datalog :as cd]
   [datalevin.datom :as d]
   [datalevin.db.tx.plan :as plan]
   [datalevin.util :refer [raise instant?]]
   [datalevin.bits :as b])
  (:import
   [datalevin.datom Datom]
   [java.util Date]))

;; ---- Interpreter schema snapshot ----

(defrecord PrepareCtx [schema rschema opts])

(defn make-prepare-ctx
  "Capture the schema and options shared by one interpreter attempt."
  [db]
  (let [store (:store db)]
    (->PrepareCtx (schema store) (i/rschema store) (opts store))))

;; ---- Type coercion and value correction ----

(defn coerce-inst
  "Coerce a value to java.util.Date."
  [v]
  (cond
    (instance? java.time.Instant v) (Date. (long (inst-ms v)))
    (instant? v) v ; java.sql.Date and java.sql.Timestamp are java.util.Date
    (integer? v) (Date. (long v))
    :else        (raise "Expect java.util.Date" {:input v})))

(defn coerce-uuid
  "Coerce a value to java.util.UUID."
  [v]
  (cond
    (uuid? v)   v
    (string? v) (if-let [u (parse-uuid v)]
                  u
                  (raise "Unable to parse string to UUID" {:input v}))
    :else       (raise "Expect java.util.UUID" {:input v})))

(defn type-coercion
  "Coerce a value to the appropriate type based on value type."
  [vt v]
  (case vt
    :db.type/string              (if (string? v) v (str v))
    :db.type/bigint              (biginteger v)
    :db.type/bigdec              (bigdec v)
    (:db.type/long :db.type/ref) (if (instance? Long v) v (long v))
    :db.type/float               (if (instance? Float v) v (float v))
    :db.type/double              (if (instance? Double v) v (double v))
    (:db.type/bytes :bytes)      (if (bytes? v) v (byte-array v))
    (:db.type/keyword :keyword)  (keyword v)
    (:db.type/symbol :symbol)    (symbol v)
    (:db.type/boolean :boolean)  (boolean v)
    (:db.type/instant :instant)  (coerce-inst v)
    (:db.type/uuid :uuid)        (coerce-uuid v)
    :db.type/tuple               (vec v)
    v))

(defn inert-scalar-value?
  "Reject host numeric subclasses, including ones wrapped by a Clojure number."
  [value]
  (or (instance? Long value) (string? value)
      (and (plan/inert-scalar-class? value)
           (cond
             (identical? clojure.lang.BigInt (class value))
             (identical? java.math.BigInteger
                         (class (.toBigInteger ^clojure.lang.BigInt value)))

             (identical? clojure.lang.Ratio (class value))
             (and (identical? java.math.BigInteger
                              (class (.-numerator ^clojure.lang.Ratio value)))
                  (identical? java.math.BigInteger
                              (class (.-denominator ^clojure.lang.Ratio
                                                    value))))

             (identical? java.math.BigDecimal (class value))
             (identical? java.math.BigInteger
                         (class (.unscaledValue ^java.math.BigDecimal value)))

             :else true))))

(defn canonical-scalar-value?
  "Prove an inert value is already in its storage representation."
  [validate? vt value]
  (if (identical? vt :db.type/long)
    (instance? Long value)
    (case vt
      (nil :data) (inert-scalar-value? value)
      :db.type/string (string? value)
      :db.type/ref (and (instance? Long value)
                        (pos? (long value)))
      :db.type/keyword (keyword? value)
      :db.type/symbol (identical? clojure.lang.Symbol (class value))
      :db.type/boolean (boolean? value)
      :db.type/uuid (uuid? value)
      :db.type/instant (and (instance? Date value)
                            (inert-scalar-value? value))
      :db.type/bytes (bytes? value)
      :db.type/bigint (and (identical? java.math.BigInteger (class value))
                           (or (not validate?) (b/valid-data? value vt)))
      :db.type/bigdec (and (instance? java.math.BigDecimal value)
                           (inert-scalar-value? value)
                           (or (not validate?) (b/valid-data? value vt)))
      :db.type/float (and (instance? Float value)
                          (or (not validate?) (Float/isFinite (float value))))
      :db.type/double (and (instance? Double value)
                           (or (not validate?)
                               (Double/isFinite (double value))))
      false)))

(defn- valid-prepared-value?
  "Fast-path canonical primitive values; validate other input before coercion."
  [v vt]
  (case vt
    (:db.type/string :db.type/long :db.type/ref :db.type/float :db.type/double)
    (or (canonical-scalar-value? true vt v) (b/valid-data? v vt))
    (b/valid-data? v vt)))

(defn correct-datom*
  "Reuse a datom whose corrected value is identical; otherwise reconstruct it."
  [^Datom datom v]
  (if (identical? (.-v datom) v)
    datom
    (d/datom (.-e datom) (.-a datom) v
             (d/datom-tx datom) (d/datom-added datom))))

(declare correct-value)

(defn correct-datom
  "Correct value in datom via type validation and coercion."
  [store ^Datom datom]
  (correct-datom* datom (correct-value store (.-a datom) (.-v datom))))

(def ^:private parse-idoc-value
  (delay (requiring-resolve 'datalevin.idoc/parse-value)))

(defn ^:no-doc correct-value-with-props
  "Validate and coerce a value using already-fetched store options and
  attribute properties."
  [store-opts props a v]
  (let [vt (idx/value-type props)]
    (when (and (contains? props :db/tupleType)
               (some? v)
               (seqable? v)
               (empty? v))
      (raise "Cannot store an empty homogeneous tuple for attribute " a
               {:error      :transact/syntax
                :attribute  a
                :value      v
                :tuple-type (:db/tupleType props)}))
    (if (identical? vt :db.type/idoc)
      (@parse-idoc-value a props store-opts v)
      (do
        (or (not (store-opts :validate-data?))
            (cd/custom-type? vt)
            (valid-prepared-value? v vt)
            (raise "Invalid data, expecting" vt " got " v {:input v}))
        (type-coercion vt v)))))

(defn ^:no-doc correct-scalar-value
  "Validate and coerce a non-nil value after preparation has excluded
  tuples, unresolved references, idoc and custom types. `vt` is the built-in
  type
  or nil for untyped attributes; value-dependent validation is never cached."
  [validate? vt v]
  (let [vt (or vt :data)]
    (or (not validate?)
        (valid-prepared-value? v vt)
        (raise "Invalid data, expecting" vt " got " v {:input v}))
    (type-coercion vt v)))

(defn correct-value
  "Validate type and coerce value for an attribute."
  [store a v]
  (correct-value-with-props (opts store) ((schema store) a) a v))

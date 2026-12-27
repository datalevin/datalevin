;;
;; Copyright (c) Nikita Prokopov, Huahai Yang. All rights reserved.
;; The use and distribution terms for this software are covered by the
;; Eclipse Public License 2.0 (https://opensource.org/license/epl-2-0)
;; which can be found in the file LICENSE at the root of this distribution.
;; By using this software in any fashion, you are agreeing to be bound by
;; the terms of this license.
;; You must not remove this notice, or any other, from this software.
;;
(ns ^:no-doc datalevin.db.tx.plan
  "Write templates retain field accessors and layout proofs for a schema and
  options snapshot. TxPlans carry one request's operands and dependency proofs.
  The writer checks the snapshot and resolves outstanding identities."
  (:require
   [datalevin.datom :as datom]
   [datalevin.util :as u])
  (:import
   [java.util HashMap]
   [org.eclipse.collections.impl.list.mutable FastList]))

(def ordinary-scalar-types
  "Built-in scalar types eligible for ordinary writes, including untyped
  attributes."
  #{nil :db.type/long :db.type/string :db.type/keyword :db.type/symbol
    :db.type/float :db.type/double :db.type/boolean :db.type/instant
    :db.type/uuid :db.type/bytes :db.type/bigint :db.type/bigdec})

(def ^:private inert-value-classes
  #{String Long Integer Short Byte Double Float Boolean
    clojure.lang.Keyword clojure.lang.Symbol clojure.lang.BigInt
    clojure.lang.Ratio java.math.BigInteger java.math.BigDecimal
    java.util.UUID java.util.Date java.sql.Date java.sql.Timestamp
    java.time.Instant (class (byte-array 0))})

(defn inert-scalar-class?
  "Check the outer class without inspecting the value."
  [value]
  (contains? inert-value-classes (class value)))

(definline plain-map?
  "Recognize built-in hash and array maps by their exact classes."
  [value]
  `(let [class# (class ~value)]
     (or (identical? clojure.lang.PersistentArrayMap class#)
         (identical? clojure.lang.PersistentHashMap class#))))

(definline plain-vector?
  "Recognize the exact PersistentVector class, regardless of metadata."
  [value]
  `(identical? clojure.lang.PersistentVector (class ~value)))

(defn literal-vector?
  "Literal data and prepared definitions also admit built-in subvectors."
  [value]
  (or (plain-vector? value)
      (identical? clojure.lang.APersistentVector$SubVector (class value))))

(definline plain-forms?
  "Recognize a nonempty, unannotated vector without inspecting its elements."
  [forms]
  `(let [forms# ~forms]
     (and (plain-vector? forms#)
          (nil? (meta forms#))
          (pos? (count forms#)))))

(definline plain-add-form?
  "Recognize an unannotated four-element :db/add before checking operands."
  [form]
  `(let [form# ~form]
     (and (plain-vector? form#)
          (nil? (meta form#))
          (= 4 (count form#))
          (identical? :db/add (nth form# 0)))))

(definline current?
  "Compare a captured preparation context with the current schema and options."
  [captured schema opts]
  `(let [ctx# ~captured]
     (and (identical? (:schema ctx#) ~schema)
          (identical? (:opts ctx#) ~opts))))

(defrecord TxPlan [ctx strategy entries entity-reads])

(deftype ScalarEidBound [operands strategy ^long required-eid])

(defn with-scalar-eid-bound
  "Attach the maximum concrete EID to the operands and interpretation that
  proved it. Replacing either invalidates the shortcut."
  [plan ^long required-eid]
  (assoc plan :eid-bound (ScalarEidBound. (:entries plan) (:strategy plan)
                                          required-eid)))

(deftype TxParam [key])

;; Proof metadata has a fixed layout. Construct each immutable plan once,
;; without assembling an extension map through repeated record updates.
(defrecord WriteOp
  [ctx source expression params kind entity fields tx annotations
   opcode match program? program-fields references? ordered-definition
   ordered-map-definition ordered-infos mixed? mixed-fields mixed-infos])

(defrecord WriteTemplate
  [ctx operations params batch? strategy explicit? metadata
   infos fixed-layout reference-attrs mixed-infos ordered-infos
   ordered-blind-fallback? single-attribute? identity? fuse?])

(declare operation-form)

(deftype BoundOperation [opcode entity attr value extra info ^long arity
                         annotations]
  ;; Indexed operands feed the existing ordered workers without source-vector
  ;; construction. Seq/printing are diagnostic or demanded rewrite adapters.
  clojure.lang.Indexed
  (nth [_ index]
    (if (< -1 index arity)
      (case (int index) 0 opcode 1 entity 2 attr 3 value 4 extra)
      (throw (IndexOutOfBoundsException.))))
  (nth [this index not-found]
    (if (< -1 index arity) (.nth this index) not-found))
  clojure.lang.Counted
  (count [_] (int arity))
  clojure.lang.IMeta
  (meta [_] annotations)
  clojure.lang.Seqable
  (seq [this] (seq (operation-form this)))
  Object
  (toString [this] (pr-str (operation-form this))))

(defn operation-form
  "Materialize a bound instruction only for diagnostics or a demanded rewrite.
  Existing raw forms retain their identity. Execution consumes its fields."
  [operation]
  (if (instance? BoundOperation operation)
    (let [^BoundOperation operation operation]
      (with-meta (mapv #(nth operation %) (range (.-arity operation)))
        (.-annotations operation)))
    operation))

(defmethod print-method BoundOperation [operation writer]
  (print-method (operation-form operation) writer))

(deftype BoundMap [data ^boolean regular? resolution ^boolean syntax-checked?])

(deftype PreparedTxInput [forms])

(defn request-forms
  "Materialize a prepared request only when ordinary preparation is required.
  The delayed result is a vector, preserving materialized-input semantics."
  [input]
  (if (instance? PreparedTxInput input)
    (force (.-forms ^PreparedTxInput input)) input))

;; Each physical column may have a destination in an instruction vector
;; or, for homogeneous map updates, in one row's field array.
(deftype ScalarEntityRead [^objects names ^longs aids ^ints operand-slots])

;; Repeated entities share a contiguous range of slots in field order.
;; A row carries its slot base plus one, or zero when it is independent.
(deftype ScalarMapRows [rows ^longs eids ^long max-eid ^objects attributes
                        ^ScalarEntityRead read-layout read-ids
                        ^ints slot-bases ^long slot-count])

(deftype ScalarSequence [entries ^ints slots ^long slot-count])

(defn scalar-sequence
  "Assign each E/A one ordered execution slot. Entity operands must already
  have their final identity when different aliases can name the same entity."
  [entries]
  (let [positions (HashMap.)
        slots     (int-array (count entries))]
    (dotimes [i (count entries)]
      (let [entry (nth entries i)
            key   [(nth entry 0) (nth entry 1)]
            slot  (u/get-or-put! positions key (.size positions))]
        (aset slots i (int slot))))
    (ScalarSequence. entries slots (.size positions))))

(deftype BlindEntity [tempid ^FastList attrs])

;; Templates cannot enter the executor as TxPlans. Their triples still contain
;; raw values and correction instructions; only lowering produces BlindEntity.
(deftype BlindSource [source ^FastList attrs])

(deftype BlindTemplate
  [ctx ^FastList entries infos ^boolean identity? ^boolean fuse?])

(deftype AttrInfo
    ;; One immutable logical binding; schema props remain the authoritative
    ;; payload.
    ;; Eligibility is compiler-owned. Physical storage tables copy encoding
    ;; fields.
    [props value-type storage-type tuples
     ^boolean ordinary? ^boolean insert? ^boolean update? ^boolean typed?
     ^boolean many? ^boolean component? blind-kinds ^boolean fuse-blind?
     ^boolean textual?
     ^boolean scalar-correction? ^boolean scalar? ^boolean literal-scalar?
     ^boolean literal-scalar-with-refs? ^boolean scalar-program? ^boolean patch?
     ordinary-add-flags ^boolean ordered? ^boolean ordered-derived-tuple?
     ordered-upsert-kind
     ^boolean tuple? ^boolean independent-tuple? mixed-tuple-types
     ordered-tuple-types
     ^boolean ordered-homogeneous-tuple?])

(deftype BlindField [attr read info ^Class guard ^boolean unique? aid])

;; Single-operation batches share field descriptors. Corrected values and
;; optional explicit tempids belong to the request, never the template.
(deftype BlindRows
    [^objects fields ^FastList values ^long size ^FastList tempids
     ^boolean inline? ^ints upsert-columns]
  clojure.lang.Counted
  (count [_] (int size)))

(deftype MixedInsert [tempid ^objects attrs])

(deftype MixedUpdate [^long e attr value])

(deftype MixedOperands
  [entries infos ^long required-eid ^boolean prepare-reader? ^boolean storage?])

(defn patch-plan
  "Own one normalized patch entry; source is diagnostic context only."
  [ctx source e attr operations]
  (->TxPlan ctx :patch [[e attr operations source]] nil))

(defn unique-av-key
  "Canonicalize unique keys with the pending indexes' scalar/tuple equivalence.
  Date-backed instants use storage milliseconds and decimals ignore scale."
  [[attr value :as av]]
  (let [key (datom/storage-value-key value)]
    (if (identical? key value) av [attr key])))

(defn scalar-candidate-entries
  "Project owned E/A/value/type scratch into scalar operands. No correction,
  hashing, entity binding or input traversal; values retain their identity."
  [^FastList candidates]
  (loop [i       0
         entries (transient [])]
    (if (< i (.size candidates))
      (let [e     (.get candidates i)
            attr  (.get candidates (+ i 1))
            value (.get candidates (+ i 2))
            entry [e attr value]]
        (recur (+ i 4) (conj! entries entry)))
      (persistent! entries))))

(defn resolved-positive-ref?
  "Recognize positive literal IDs within the signed long range."
  [value]
  (and (integer? value)
       (try (pos? (long value))
            (catch IllegalArgumentException _ false))))

(defn reverse-ref-attr?
  "Recognize a reverse-reference keyword. Attribute validation stays in
  runtime."
  [attr]
  (= \_ (nth (name attr) 0)))

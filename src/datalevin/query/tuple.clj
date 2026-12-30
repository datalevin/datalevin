;;
;; Copyright (c) Huahai Yang. All rights reserved.
;; The use and distribution terms for this software are covered by the
;; Eclipse Public License 2.0 (https://opensource.org/license/epl-2-0)
;; which can be found in the file LICENSE at the root of this distribution.
;; By using this software in any fashion, you are agreeing to be bound by
;; the terms of this license.
;; You must not remove this notice, or any other, from this software.
;;
(ns ^:no-doc datalevin.query.tuple
  "Projection and emission of tuples produced by query access methods."
  (:require
   [datalevin.datom :as dd]
   [datalevin.index :as idx]
   [datalevin.inline :as inl]
   [datalevin.parser])
  (:import
   [datalevin.parser BindIgnore BindScalar BindTuple]))

(defrecord TupleProjection
    [cols attrs source-attrs needed source-width output-width])

(defn tuple-binding-projection
  "Compile a flat tuple binding into the physical and compact schemas used by
  tuple-producing query functions. Returns nil for nested bindings or duplicate
  variables, which require the general relation-binding path."
  [^BindTuple binding]
  (loop [source-i     0
         output-i     0
         bindings     (:bindings binding)
         cols         []
         attrs        {}
         source-attrs {}]
    (if-some [b (first bindings)]
      (cond
        (instance? BindScalar b)
        (let [sym (get-in b [:variable :symbol])]
          (when-not (contains? attrs sym)
            (recur (unchecked-inc-int source-i)
                   (unchecked-inc-int output-i)
                   (next bindings)
                   (conj cols sym)
                   (assoc attrs sym output-i)
                   (assoc source-attrs sym source-i))))

        (instance? BindIgnore b)
        (recur (unchecked-inc-int source-i)
               output-i
               (next bindings)
               cols
               attrs
               source-attrs)

        :else nil)
      (let [needed (when (< output-i source-i)
                     (int-array (map source-attrs cols)))]
        (->TupleProjection cols attrs source-attrs needed
                           source-i output-i)))))

(defn needed-indices
  "Return the physical tuple indices retained by a tuple binding, or nil when
  every column is retained."
  ^ints [^BindTuple binding]
  (:needed (tuple-binding-projection binding)))

(defn giant-doc-ref?
  [doc-ref]
  (and (vector? doc-ref)
       (identical? :g (nth doc-ref 0 nil))))

(defn rich-giant-doc-ref?
  [doc-ref]
  (and (giant-doc-ref? doc-ref)
       (< 3 (count doc-ref))))

(defn doc-ref->eav
  "Decode a document reference directly into a fresh EAV tuple."
  ^objects [lmdb aid->attr doc-ref]
  (if (giant-doc-ref? doc-ref)
    (let [d (idx/gt->datom lmdb (second doc-ref))]
      (inl/array (dd/datom-e d) (dd/datom-a d) (dd/datom-v d)))
    (inl/array (nth doc-ref 0) (aid->attr (nth doc-ref 1)) (peek doc-ref))))

(defn- extra-column
  "The result stores one document reference in place of three EAV columns."
  [result ^long column]
  (nth result (- column 2) nil))

(defn- make-projected-emitter
  "Write EAV and any search columns directly into one compact tuple.
  Search results wrap the reference in column zero. Bare references can
  also receive a value supplied by the caller."
  [lmdb aid->attr ^ints needed ^long extra-n]
  (let [^ints cols   (or needed (int-array (range (+ 3 extra-n))))
        n            (alength cols)
        needs-ref?   (some #(< (long %) 2) cols)
        needs-value? (some #{2} cols)]
    (letfn [(emit [doc-ref result value-provided? value]
              (let [giant? (giant-doc-ref? doc-ref)
                    rich?  (and giant?
                                needed
                                (rich-giant-doc-ref? doc-ref))
                    datom  (when (and giant?
                                      (or (and needs-ref? (not rich?))
                                          (and needs-value?
                                               (not value-provided?))))
                             (idx/gt->datom lmdb (second doc-ref)))
                    arr    (object-array n)]
                (dotimes [j n]
                  (let [i (aget cols j)]
                    (aset arr j
                          (case i
                            0 (cond
                                rich?  (nth doc-ref 2)
                                giant? (dd/datom-e datom)
                                :else  (nth doc-ref 0))
                            1 (cond
                                rich?  (aid->attr (nth doc-ref 3))
                                giant? (dd/datom-a datom)
                                :else  (aid->attr (nth doc-ref 1)))
                            2 (cond
                                value-provided? value
                                giant?          (dd/datom-v datom)
                                :else           (peek doc-ref))
                            (extra-column result i)))))
                arr))]
      (cond
        (zero? extra-n)
        (fn
          ([doc-ref] (emit doc-ref nil false nil))
          ([doc-ref value] (emit doc-ref nil true value)))

        (or needs-ref? needs-value?)
        (fn [result] (emit (nth result 0) result false nil))

        ;; Metadata alone never needs the document, even for giant values.
        :else
        (fn [result]
          (let [arr (object-array n)]
            (dotimes [j n]
              (aset arr j (extra-column result (aget cols j))))
            arr))))))

(defn make-datom-emitter
  "Build an emitter for access-method document references. The optional
  `needed` array contains source tuple indices, allowing ignored bindings to be
  omitted without decoding unused giant values."
  [lmdb aid->attr ^ints needed]
  (if needed
    (make-projected-emitter lmdb aid->attr needed 0)
    (fn
      ([doc-ref]
       (doc-ref->eav lmdb aid->attr doc-ref))
      ([doc-ref value]
       (if (rich-giant-doc-ref? doc-ref)
         (inl/array (nth doc-ref 2)
                    (aid->attr (nth doc-ref 3))
                    value)
         (doc-ref->eav lmdb aid->attr doc-ref))))))

(defn make-fulltext-emitter
  "Build an emitter for full-text results, preserving optional score, text, or
  offsets columns while compacting ignored reference columns."
  [lmdb aid->attr display ^ints needed]
  (if (= :refs display)
    (make-datom-emitter lmdb aid->attr needed)
    (make-projected-emitter lmdb aid->attr needed
                            (if (= :texts+offsets display) 2 1))))

(defn make-vector-emitter
  "Build an emitter for vector-search results, preserving the optional
  distance column while compacting ignored reference columns."
  [lmdb aid->attr display ^ints needed]
  (if (= :refs+dists display)
    (make-projected-emitter lmdb aid->attr needed 1)
    (make-datom-emitter lmdb aid->attr needed)))

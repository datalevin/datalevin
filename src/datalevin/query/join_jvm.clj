;;
;; Copyright (c) Huahai Yang. All rights reserved.
;; The use and distribution terms for this software are covered by the
;; Eclipse Public License 2.0 (https://opensource.org/license/epl-2-0)
;; which can be found in the file LICENSE at the root of this distribution.
;; By using this software in any fashion, you are agreeing to be bound by
;; the terms of this license.
;; You must not remove this notice, or any other, from this software.
;;
(ns ^:no-doc datalevin.query.join-jvm
  "Compile distinct projections over single and duplicate buckets."
  (:require
   [datalevin.query.jvm :as jvm :refer [argument local]])
  (:import
   [clojure.asm ClassWriter Type]
   [clojure.asm.commons GeneratorAdapter Method]
   [clojure.lang IFn]
   [datalevin.utl QueryKey$RowSet]
   [java.util List]
   [java.util.function BiConsumer]))

(def ^:private object-type (Type/getType Object))
(def ^:private array-type (Type/getType (class (object-array 0))))
(def ^:private list-type (Type/getType List))
(def ^:private set-type (Type/getType QueryKey$RowSet))
(def ^:private fn-type (Type/getType IFn))
(def ^:private add (Method. "add" "(Ljava/lang/Object;)Z"))

(defn- emit-matches
  "Visit the single tuple or each element of a duplicate bucket."
  [^GeneratorAdapter gen bucket many? skip emit]
  (if-not many?
    (emit bucket skip)
    (let [single (.newLabel gen)
          next   (.newLabel gen)
          i      (.newLocal gen Type/INT_TYPE)]
      (.loadLocal gen (int bucket))
      (.instanceOf gen array-type)
      (.ifZCmp gen GeneratorAdapter/NE single)
      (.loadLocal gen (int bucket))
      (.checkCast gen list-type)
      (let [rows (local gen list-type)]
        (.push gen (int 0))
        (.storeLocal gen i)
        (let [top (.mark gen)]
          (.loadLocal gen i)
          (.loadLocal gen (int rows))
          (.invokeInterface gen list-type (Method. "size" "()I"))
          (.ifICmp gen GeneratorAdapter/GE skip)
          (jvm/load-tuple gen rows i)
          (emit (local gen array-type) next)
          (.mark gen next)
          (.iinc gen i 1)
          (.goTo gen top)))
      (.mark gen single)
      (emit bucket skip))))

(defn- emit-loop
  [^ClassWriter writer plan build-side many?]
  (let [gen    (jvm/batch-method writer)
        probe  (argument gen 0 fn-type)
        seen   (argument gen 1 set-type)
        output (argument gen 2 list-type)
        row    (.newLocal gen array-type)]
    (.push gen (int (count plan)))
    (.newArray gen object-type)
    (.storeLocal gen row)
    (jvm/emit-scan
      gen nil
      (fn [scan skip]
        (.loadLocal gen (int probe))
        (.loadLocal gen (int scan))
        (.invokeInterface gen fn-type
                          (Method. "invoke"
                                   "(Ljava/lang/Object;)Ljava/lang/Object;"))
        (let [bucket (local gen object-type)]
          (.loadLocal gen (int bucket))
          (.ifNull gen skip)
          (emit-matches
            gen bucket many? skip
            (fn [match next]
              (doseq [[j [side idx]] (map-indexed vector plan)]
                (.loadLocal gen row)
                (.push gen (int j))
                (if (= side build-side)
                  (do (.loadLocal gen (int match))
                      (.checkCast gen array-type))
                  (.loadLocal gen (int scan)))
                (.push gen (int idx))
                (.arrayLoad gen object-type)
                (.arrayStore gen object-type))
              (.loadLocal gen (int seen))
              (.loadLocal gen row)
              (.invokeVirtual gen set-type
                              (Method. "add" "([Ljava/lang/Object;)Z"))
              (.ifZCmp gen GeneratorAdapter/EQ next)
              (.loadLocal gen (int output))
              (.loadLocal gen row)
              (.invokeInterface gen list-type add)
              (.pop gen)
              ;; The set and the result share this row. Only misses reuse it.
              (.push gen (int (count plan)))
              (.newArray gen object-type)
              (.storeLocal gen row))))))))

(defn project!
  "Compile the physical column layout and emit each distinct match once."
  [^List rows probe plan build-side output & [many?]]
  (let [loop-fn (jvm/implementation
                  BiConsumer #(emit-loop % plan build-side many?))
        seen    (QueryKey$RowSet. (int (min 262144 (.size rows))))]
    (.accept ^BiConsumer loop-fn rows (object-array [probe seen output]))))

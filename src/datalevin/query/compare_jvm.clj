;;
;; Copyright (c) Huahai Yang. All rights reserved.
;; The use and distribution terms for this software are covered by the
;; Eclipse Public License 2.0 (https://opensource.org/license/epl-2-0)
;; which can be found in the file LICENSE at the root of this distribution.
;; By using this software in any fashion, you are agreeing to be bound by
;; the terms of this license.
;; You must not remove this notice, or any other, from this software.
;;
(ns ^:no-doc datalevin.query.compare-jvm
  "Emit fixed-column comparisons for primitive paths and ordered results."
  (:require
   [datalevin.query.jvm :as jvm])
  (:import
   [clojure.asm ClassWriter Opcodes Type]
   [clojure.asm.commons GeneratorAdapter Method]
   [clojure.lang RT Util]
   [java.util Comparator]
   [java.util.function Predicate]))

(def ^:private reject
  (assoc jvm/reject-when '= GeneratorAdapter/NE 'not= GeneratorAdapter/EQ))

(defn- emit-path [^ClassWriter writer columns checks]
  (let [test (Method. "test" "(Ljava/lang/Object;)Z")
        gen  (GeneratorAdapter. Opcodes/ACC_PUBLIC test nil nil writer)
        fail (.newLabel gen)]
    (.visitCode gen)
    (.loadArg gen 0)
    (.checkCast gen (Type/getType (class (long-array 0))))
    (.storeArg gen 0)
    (doseq [[[op a b]] checks]
      (doseq [x [a b]]
        (if (symbol? x)
          (do (.loadArg gen 0)
              (.push gen (int (columns x)))
              (.arrayLoad gen Type/LONG_TYPE))
          (.push gen (long x))))
      (.visitInsn gen Opcodes/LCMP)
      (.ifZCmp gen (int (reject op)) fail))
    (.push gen true)
    (.returnValue gen)
    (.mark gen fail)
    (.push gen false)
    (.returnValue gen)
    (.endMethod gen)))

(defn path-predicate
  "Compile binary comparisons over primitive vertex IDs and long constants."
  [columns checks]
  (when (and (<= 1 (count checks) 32)
             (every? (fn [[[op & args]]]
                       (and (reject op)
                            (= 2 (count args))
                            (every? #(or (contains? columns %)
                                         (instance? Long %)) args)))
                     checks))
    (jvm/implementation Predicate #(emit-path % columns checks))))

(def ^:private object-type (Type/getType Object))
(def ^:private array-type (Type/getType (class (object-array 0))))
(def ^:private args "(Ljava/lang/Object;Ljava/lang/Object;)")

(defn- emit-compare
  "Use primitive order for two longs. All other pairs use core compare,
  including nil, mixed numeric types, NaN and signed zeros."
  [^GeneratorAdapter gen method]
  (let [right (jvm/local gen object-type)
        left  (jvm/local gen object-type)
        other (.newLabel gen)
        done  (.newLabel gen)]
    (doseq [i [left right]]
      (.loadLocal gen (int i))
      (.instanceOf gen (Type/getType Long))
      (.ifZCmp gen GeneratorAdapter/EQ other))
    (doseq [i [left right]]
      (.loadLocal gen (int i))
      (.unbox gen Type/LONG_TYPE))
    (.visitInsn gen Opcodes/LCMP)
    (.goTo gen done)
    (.mark gen other)
    (.loadLocal gen (int left))
    (.loadLocal gen (int right))
    (.invokeStatic gen (Type/getType Util) method)
    (.mark gen done)))

(defn- emit-comparator [^ClassWriter writer arrays? idxs asc]
  (let [method (Method. "compare" (str args "I"))
        gen    (GeneratorAdapter. Opcodes/ACC_PUBLIC method nil nil writer)]
    (.visitCode gen)
    (doseq [[idx up?] (map vector idxs asc)]
      (doseq [side (if up? [0 1] [1 0])]
        (.loadArg gen (int side))
        (if arrays?
          (do (.checkCast gen array-type)
              (.push gen (int idx))
              (.arrayLoad gen object-type))
          (do (.push gen (long idx))
              (.valueOf gen Type/LONG_TYPE)
              (.invokeStatic gen (Type/getType RT)
                             (Method. "get" (str args "Ljava/lang/Object;"))))))
      (emit-compare gen method)
      (let [tie (.newLabel gen)]
        (.dup gen)
        (.ifZCmp gen GeneratorAdapter/EQ tie)
        (.returnValue gen)
        (.mark gen tie)
        (.pop gen)))
    (.push gen (int 0))
    (.returnValue gen)
    (.endMethod gen)))

(defn ordering
  "Compile the sort columns and direction of each comparison."
  [arrays? idxs asc]
  (jvm/implementation Comparator #(emit-comparator % arrays? idxs asc)))

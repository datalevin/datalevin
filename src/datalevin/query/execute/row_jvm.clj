;;
;; Copyright (c) Huahai Yang. All rights reserved.
;; The use and distribution terms for this software are covered by the
;; Eclipse Public License 2.0 (https://opensource.org/license/epl-2-0)
;; which can be found in the file LICENSE at the root of this distribution.
;; By using this software in any fashion, you are agreeing to be bound by
;; the terms of this license.
;; You must not remove this notice, or any other, from this software.
;;
(ns ^:no-doc datalevin.query.execute.row-jvm
  "Specialize scheduled filters and arithmetic on the scan's borrowed row."
  (:require
   [datalevin.query.jvm :as jvm]
   [datalevin.query.shape :as shape])
  (:import
   [clojure.asm ClassWriter Opcodes Type]
   [clojure.asm.commons GeneratorAdapter Method]
   [clojure.lang Numbers Util]
   [datalevin.cpp EavProjection$DoubleCell]
   [datalevin.utl GroupedAggregate GroupedAggregate$Group]
   [java.util.function ToIntBiFunction ToIntFunction]))

(def ^:private arithmetic {'+ "add" '- "minus" '* "multiply"})
(def ^:private primitive {:long Type/LONG_TYPE :double Type/DOUBLE_TYPE})
(def ^:private boxed {:long Long :double Double :string String})
(def ^:private object-type (Type/getType Object))

(defn- expression
  "Return a typed operand or nil for any unsupported subtree."
  [env x]
  (cond
    (symbol? x) (get env x)
    (instance? Long x) [:long :literal x]
    (instance? Double x) [:double :literal x]
    (and (string? x)
         (<= (count x) 256)) [:string :literal x]
    (and (list? x)
         (= 2 (count x))
         (#{'inc 'dec} (first x)))
    (expression env (list (if (= 'inc (first x)) '+ '-) (second x) 1))
    (and (list? x)
         (shape/numeric-choice? (first x) (rest x)))
    (let [[_ table [op a b]] x
          left  (expression env a)
          right (expression env b)]
      (when (and (primitive (first left))
                 (primitive (first right)))
        [(if (double? (get table true)) :double :long)
         :choice [op left right] table]))
    (and (list? x)
         (= 3 (count x))
         (contains? arithmetic (first x)))
    (let [[op a b] x
          left     (expression env a)
          right    (expression env b)]
      (when (and (primitive (first left))
                 (primitive (first right)))
        [(if (= :long (first left) (first right)) :long :double)
         op left right]))))

(defn- lower [env forms]
  (loop [env   env
         forms (seq forms)
         ops   []]
    (if-let [[out index [op & args :as call]] (first forms)]
      (if out
        (when-let [expr (expression env call)]
          (recur (assoc env out [(first expr) :slot index])
                 (next forms) (conj ops [:store index expr])))
        (when (and (jvm/reject-when op)
                   (= 2 (count args)))
          (let [[a b] (mapv #(expression env %) args)]
            (when (and a
                       (or (= (first a) (first b))
                           (and (primitive (first a))
                                (primitive (first b)))))
              (recur env (next forms) (conj ops [:filter op a b]))))))
      ops)))

(defn- load-slot [^GeneratorAdapter gen index]
  (.loadArg gen 0)
  (.push gen (int index))
  (.arrayLoad gen object-type))

(declare emit-filter)

(defn- emit-expr
  [^GeneratorAdapter gen locals [kind op x y] box?]
  (let [^Type t (primitive kind)]
    (case op
      :choice
      (let [[cmp left right] x
            other (.newLabel gen)
            done  (.newLabel gen)]
        (emit-filter gen locals cmp left right other)
        (emit-expr gen locals [kind :literal (get y true)] box?)
        (.goTo gen done)
        (.mark gen other)
        (emit-expr gen locals [kind :literal (get y false)] box?)
        (.mark gen done))
      :slot
      (if-some [slot (get locals x)]
        (do (.loadLocal gen (int slot))
            (when box? (.valueOf gen t)))
        (do (load-slot gen x)
            (when-not box? (.unbox gen t))))
      :literal
      (do (case kind
            :long   (.push gen (long x))
            :double (.push gen (double x))
            :string (.push gen ^String x))
          (when (and t
                     box?) (.valueOf gen t)))
      (do
        (emit-expr gen locals x false)
        (emit-expr gen locals y false)
        (let [signature (str "(" (primitive (first x))
                             (primitive (first y)) ")" t)]
          (.invokeStatic gen (Type/getType Numbers)
                         (Method. ^String (arithmetic op) signature)))
        (when box? (.valueOf gen t))))))

(defn- emit-filter
  [^GeneratorAdapter gen locals op a b reject]
  (if (and jvm/*primitive-comparisons?*
           (primitive (first a)))
    (let [kind (if (= :long (first a) (first b)) :long :double)]
      (doseq [arg [a b]]
        (emit-expr gen locals arg false)
        (when (and (= kind :double)
                   (= :long (first arg)))
          (.cast gen Type/LONG_TYPE Type/DOUBLE_TYPE)))
      (jvm/emit-order gen kind op))
    (do
      (emit-expr gen locals a true)
      (emit-expr gen locals b true)
      (.invokeStatic
        gen (Type/getType Util)
        (Method. "compare" "(Ljava/lang/Object;Ljava/lang/Object;)I"))))
  (.ifZCmp gen (int (jvm/reject-when op)) reject))

(defn- return-code [^GeneratorAdapter gen n]
  (.push gen (int n))
  (.returnValue gen))

(defn- updates
  "Unroll a bounded set of numeric sums with at least one computed input.
   Keys must be available before any computed value is materialized."
  [env ops {:keys [aggregate-columns aggregate-operations]}]
  (when (and aggregate-columns
             (<= (count aggregate-columns) 32))
    (let [computed (into {} (for [[action index expr] ops
                                  :when (= :store action)]
                              [index (first expr)]))
          kinds    (into computed (for [[kind _ index] (vals env)]
                                    [index kind]))
          pairs    (map vector aggregate-columns aggregate-operations)
          adds     (keep-indexed
                     (fn [i [col op]]
                       (when (or (= op GroupedAggregate/SUM)
                                 (= op GroupedAggregate/AVG))
                         [i col (kinds col)]))
                     pairs)]
      (when (and (some #(contains? computed (second %)) adds)
                 (every? #(primitive (last %)) adds)
                 (not-any? (fn [[col op]]
                             (and (= op GroupedAggregate/KEY)
                                  (contains? computed col)))
                           pairs))
        adds))))

(defn- emit-updates [^GeneratorAdapter gen locals adds]
  (let [acc   (Type/getType GroupedAggregate)
        group (Type/getType GroupedAggregate$Group)]
    (.loadArg gen 1)
    (.checkCast gen acc)
    (.loadArg gen 0)
    (.invokeVirtual gen acc
                    (Method. "beginRow" (str "([Ljava/lang/Object;)" group)))
    (doseq [[i col kind] adds]
      (.dup gen)
      (.push gen (int i))
      (emit-expr gen locals [kind :slot col] (= kind :long))
      (.invokeVirtual gen group
                      (if (= kind :double)
                        (Method. "addDouble" "(ID)V")
                        (Method. "addValue" "(ILjava/lang/Object;)V"))))
    (.pop gen)))

(defn- emit-program [^ClassWriter writer guards ops adds inputs]
  (let [method (Method. "applyAsInt" (if adds
                                      "(Ljava/lang/Object;Ljava/lang/Object;)I"
                                      "(Ljava/lang/Object;)I"))
        gen    (GeneratorAdapter. Opcodes/ACC_PUBLIC method nil nil writer)
        miss   (.newLabel gen)
        reject (.newLabel gen)
        array  (Type/getType (class (object-array 0)))
        cell   (Type/getType EavProjection$DoubleCell)
        locals (when adds
                 (into {}
                       (concat
                         (for [col inputs]
                           [col (.newLocal gen Type/DOUBLE_TYPE)])
                         (for [[action index expr] ops
                               :when (= :store action)]
                           [index (.newLocal gen (primitive (first expr)))]))))]
    (.visitCode gen)
    (.loadArg gen 0)
    (.checkCast gen array)
    (.storeArg gen 0)
    ;; Validate all operands before changing any scratch cells. A miss
    ;; runs the ordinary program once on this row.
    (doseq [[kind _ index] guards]
      (load-slot gen index)
      (.instanceOf gen (if (contains? inputs index)
                         cell (Type/getType ^Class (boxed kind))))
      (.ifZCmp gen GeneratorAdapter/EQ miss))
    (doseq [col inputs]
      (load-slot gen col)
      (.checkCast gen cell)
      (.getField gen cell "value" Type/DOUBLE_TYPE)
      (.storeLocal gen (int (locals col))))
    (doseq [[action target a b] ops]
      (if (= action :store)
        (if adds
          (do (emit-expr gen locals a false)
              (.storeLocal gen (int (locals target))))
          (do (.loadArg gen 0)
              (.push gen (int target))
              (emit-expr gen locals a true)
              (.arrayStore gen object-type)))
        (emit-filter gen locals target a b reject)))
    ;; No group is touched until every guard and filter has passed.
    (when adds (emit-updates gen locals adds))
    (return-code gen 1)
    (.mark gen reject)
    (return-code gen 0)
    (.mark gen miss)
    (return-code gen -1)
    (.endMethod gen)))

(defn compile-program
  "Compile a bounded program once for all partitions. Only fixed engine
   methods are emitted. A unary program writes tuple slots. A binary
   program consumes the row directly into its second argument."
  [columns types forms & [plan]]
  (when (<= (count (take 129 (tree-seq sequential? seq forms))) 128)
    (let [env (into {} (keep (fn [[sym index]]
                               (when-let [kind (get types sym)]
                                 [sym [kind :slot index]])))
                    columns)]
      (when-let [ops (lower env forms)]
        (let [used   (into #{} (filter symbol?)
                           (tree-seq sequential? seq forms))
              adds   (updates env ops plan)
              inputs (when adds (:double-inputs plan))
              ;; Also guard SUM/AVG inputs outside the expressions.
              slots  (into #{} (map second) adds)
              guards (for [[sym [_ _ col :as input]] env
                           :when (or (used sym)
                                     (slots col)
                                     (contains? inputs col))]
                       input)]
          (jvm/implementation
            (if adds ToIntBiFunction ToIntFunction)
            #(emit-program % guards ops adds inputs)))))))

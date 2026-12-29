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
   [datalevin.query.jvm :as jvm :refer [array-type object-type]]
   [datalevin.query.plan.physical-ir :as ir])
  (:import
   [clojure.asm ClassWriter Opcodes Type]
   [clojure.asm.commons GeneratorAdapter Method]
   [clojure.lang Numbers Util]
   [datalevin.cpp ColumnAggregate ColumnAggregate$Loop ColumnBuild
    ColumnInput$Batch ColumnInput$Block EavProjection$DoubleCell
    EavProjection$NumericLoop]
   [datalevin.utl GroupedAggregate GroupedAggregate$Group]
   [java.nio LongBuffer]
   [java.util.function ToIntBiFunction ToIntFunction]))

(def ^:private arithmetic {'+ "add" '- "minus" '* "multiply"})
(def ^:private primitive {:long Type/LONG_TYPE :double Type/DOUBLE_TYPE})
(def ^:private boxed {:long Long :double Double :string String})

(defn- load-slot [^GeneratorAdapter gen index]
  (.loadArg gen 0)
  (.push gen (int index))
  (.arrayLoad gen object-type))

(declare emit-filter)

(defn- emit-expr
  [^GeneratorAdapter gen locals [kind op x y] box?]
  (let [^Type t (primitive kind)]
    (case op
      :subs
      (let [string-type (Type/getType String)
            [start end] y
            signature   (if end
                          "(II)Ljava/lang/String;"
                          "(I)Ljava/lang/String;")]
        (load-slot gen x)
        (.checkCast gen string-type)
        (.push gen (int start))
        (when end (.push gen (int end)))
        (.invokeVirtual gen string-type
                        (Method. "substring" ^String signature)))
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
  (if (primitive (first a))
    (let [kind (ir/numeric-type a b)]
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

(defn- emit-adds [^GeneratorAdapter gen locals adds]
  (let [group (Type/getType GroupedAggregate$Group)]
    (doseq [[i col kind] adds]
      (.dup gen)
      (.push gen (int i))
      (emit-expr gen locals [kind :slot col] (= kind :long))
      (.invokeVirtual gen group
                      (if (= kind :double)
                        (Method. "addDouble" "(ID)V")
                        (Method. "addValue" "(ILjava/lang/Object;)V"))))
    (.pop gen)))

(defn- emit-updates [^GeneratorAdapter gen locals adds]
  (let [acc   (Type/getType GroupedAggregate)
        group (Type/getType GroupedAggregate$Group)]
    (.loadArg gen 1)
    (.checkCast gen acc)
    (.loadArg gen 0)
    (.invokeVirtual gen acc
                    (Method. "beginRow" (str "([Ljava/lang/Object;)" group)))
    (emit-adds gen locals adds)))

(defn- emit-program [^ClassWriter writer guards ops adds inputs]
  (let [method (Method. "applyAsInt" (if adds
                                      "(Ljava/lang/Object;Ljava/lang/Object;)I"
                                      "(Ljava/lang/Object;)I"))
        gen    (GeneratorAdapter. Opcodes/ACC_PUBLIC method nil nil writer)
        miss   (.newLabel gen)
        reject (.newLabel gen)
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
    (.checkCast gen array-type)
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

(declare emit-numeric-loop)

(defn compile-row
  "Compile the row fallback once, shared by all workers that need it."
  [{:keys [guards ops adds double-inputs numeric-batch]}]
  (jvm/implementation
    (cond numeric-batch EavProjection$NumericLoop
          adds ToIntBiFunction
          :else ToIntFunction)
    (fn [writer]
      (emit-program writer guards ops adds double-inputs)
      (when numeric-batch (emit-numeric-loop writer numeric-batch adds)))))

(defn compile-program
  "A unary program writes tuple slots. A binary program consumes the row
  directly into its second argument."
  [columns types forms & [plan]]
  (some-> (ir/row-plan columns types forms plan) compile-row))

(defn- emit-probe
  "Probe before evaluating any arithmetic. Keep the borrowed payload for
  grouping and unbox it only if the expressions need it."
  [^GeneratorAdapter gen block data row key skip]
  (.loadArg gen 1)
  (.loadLocal gen (int data))
  (.push gen (int key))
  (.loadLocal gen (int row))
  (.invokeVirtual gen block (Method. "longValue" "(II)J"))
  (.invokeVirtual gen (Type/getType ColumnAggregate)
                  (Method. "probe" "(J)Ljava/lang/Long;"))
  (let [value (jvm/local gen (Type/getType Long))]
    (.loadLocal gen (int value))
    (.ifNull gen skip)
    value))

(defn- emit-inputs
  [^GeneratorAdapter gen {:keys [loads physical probe use-payload? build-slots]}
   block data row value build hit]
  (let [initial (if use-payload?
                  (do (.loadLocal gen (int value))
                      (.unbox gen Type/LONG_TYPE)
                      {(:slot probe) (jvm/local gen Type/LONG_TYPE)})
                  {})]
    (into initial
          (for [{:keys [slot type]} loads]
            (let [column (build-slots slot)]
              (.loadLocal gen (int (if column build data)))
              (.push gen (int (or column (physical slot))))
              (.loadLocal gen (int (if column hit row)))
              (.invokeVirtual
                gen (if column (Type/getType ColumnBuild) block)
                (if (= type :double)
                  (Method. "doubleValue" "(II)D")
                  (Method. "longValue" "(II)J")))
              [slot (jvm/local gen (primitive type))])))))

(defn- emit-steps
  [^GeneratorAdapter gen inputs steps skip]
  (reduce (fn [locals {:keys [op slot expr comparison left right]}]
            (case op
              :compute
              (do (emit-expr gen locals expr false)
                  (assoc locals slot (jvm/local gen (primitive (first expr)))))
              :filter
              (do (emit-filter gen locals comparison left right skip)
                  locals)))
          inputs steps))

(defn- emit-numeric-input
  [^GeneratorAdapter gen index {:keys [slot type]}]
  (.loadArg gen 2)
  (.loadArg gen 3)
  (.push gen (int slot))
  (.math gen GeneratorAdapter/MUL Type/INT_TYPE)
  (.loadLocal gen (int index))
  (.math gen GeneratorAdapter/ADD Type/INT_TYPE)
  (.invokeVirtual gen (Type/getType LongBuffer) (Method. "get" "(I)J"))
  (when (= type :double)
    (.invokeStatic gen (Type/getType Double)
                   (Method. "longBitsToDouble" "(J)D")))
  [slot (jvm/local gen (primitive type))])

(defn- emit-numeric-loop
  "Read the native buffer directly. Word zero is the row count. Only
  group keys need boxed row slots after predicates have passed."
  [^ClassWriter writer {:keys [loads groups steps]} adds]
  (let [buffer (Type/getType LongBuffer)
        acc    (Type/getType GroupedAggregate)
        sig    (Method. "reduce" (str "(" array-type acc buffer "II)V"))
        gen    (GeneratorAdapter. Opcodes/ACC_PUBLIC sig nil nil writer)
        done   (.newLabel gen)
        skip   (.newLabel gen)]
    (.visitCode gen)
    (.push gen (int 1))
    (let [i   (jvm/local gen Type/INT_TYPE)
          top (.mark gen)]
      (.loadLocal gen i)
      (.loadArg gen 4)
      (.ifICmp gen GeneratorAdapter/GT done)
      (let [inputs (into {} (map #(emit-numeric-input gen i %)) loads)
            locals (emit-steps gen inputs steps skip)]
        (doseq [[slot kind] groups]
          (.loadArg gen 0)
          (.push gen (int slot))
          (emit-expr gen locals [kind :slot slot] true)
          (.arrayStore gen object-type))
        (emit-updates gen locals adds))
      (.mark gen skip)
      (.iinc gen i 1)
      (.goTo gen top))
    (.mark gen done)
    (.returnValue gen)
    (.endMethod gen)))

(defn- emit-group
  [^GeneratorAdapter gen locals {:keys [long-key probe weight adds]}
   state group block data row value]
  (.loadArg gen 1)
  (if long-key
    (do (if (= long-key (:slot probe))
          (.loadLocal gen (int value))
          (emit-expr gen locals [:long :slot long-key] true))
        (.invokeVirtual gen state
                        (Method. "beginKey" (str "(Ljava/lang/Long;)" group))))
    (do (.loadLocal gen (int data))
        (.loadLocal gen (int row))
        (.invokeVirtual gen state
                        (Method. "begin" (str "(" block "I)" group)))))
  (if weight
    (do (.loadLocal gen (int value))
        (.unbox gen Type/LONG_TYPE)
        (.invokeVirtual gen group (Method. "countMatches" "(J)V")))
    (emit-adds gen locals adds)))

(defn- emit-flat
  "Accumulate each distinct sum once, including shared sum/avg inputs."
  [^GeneratorAdapter gen locals state block data row totals slots]
  (.loadArg gen 1)
  (.loadLocal gen (int data))
  (.loadLocal gen (int row))
  (.push gen (int (inc (count slots))))
  (.invokeVirtual gen state (Method. "offset" (str "(" block "II)I")))
  (let [base (jvm/local gen Type/INT_TYPE)]
    (doseq [[i slot] (map-indexed vector slots)]
      (.loadLocal gen (int totals))
      (.loadLocal gen (int base))
      (.push gen (int (inc (long i))))
      (.math gen GeneratorAdapter/ADD Type/INT_TYPE)
      (.dup2 gen)
      (.arrayLoad gen Type/DOUBLE_TYPE)
      (.loadLocal gen (int (locals slot)))
      (.math gen GeneratorAdapter/ADD Type/DOUBLE_TYPE)
      (.arrayStore gen Type/DOUBLE_TYPE))))

(defn- emit-loop
  "Generate a counted loop over selected offsets, loading only live inputs."
  [^ClassWriter writer
   {:keys [probe expand physical steps flat] :as pipeline}]
  (let [batch (Type/getType ColumnInput$Batch)
        block (Type/getType ColumnInput$Block)
        state (Type/getType ColumnAggregate)
        group (Type/getType GroupedAggregate$Group)
        sig   (Method. "reduce" (str "(" batch state ")V"))
        gen   (GeneratorAdapter. Opcodes/ACC_PUBLIC sig nil nil writer)
        field (fn [name t]
                (.loadArg gen 0)
                (.invokeVirtual gen batch (Method. name (str "()" t)))
                (jvm/local gen t))]
    (.visitCode gen)
    (let [data    (field "block" block)
          offsets (field "rows" (Type/getType "[I"))
          size    (field "size" Type/INT_TYPE)
          totals  (when flat
                    (.loadArg gen 1)
                    (.invokeVirtual gen state (Method. "totals" "()[D"))
                    (jvm/local gen (Type/getType "[D")))
          build   (when expand (field "build" (Type/getType ColumnBuild)))
          hits    (when expand (field "hits" (Type/getType "[I")))
          i       (.newLocal gen Type/INT_TYPE)
          done    (.newLabel gen)]
      (.push gen (int 0))
      (.storeLocal gen i)
      (let [top  (.mark gen)
            skip (.newLabel gen)]
        (.loadLocal gen i)
        (.loadLocal gen (int size))
        (.ifICmp gen GeneratorAdapter/GE done)
        (.loadLocal gen (int offsets))
        (.loadLocal gen i)
        (.arrayLoad gen Type/INT_TYPE)
        (let [row    (jvm/local gen Type/INT_TYPE)
              value  (when probe
                       (emit-probe gen block data row
                                   (physical (:key probe)) skip))
              hit    (when expand
                       (.loadLocal gen (int hits))
                       (.loadLocal gen i)
                       (.arrayLoad gen Type/INT_TYPE)
                       (jvm/local gen Type/INT_TYPE))
              inputs (emit-inputs gen pipeline block data row value build hit)
              locals (emit-steps gen inputs steps skip)]
          (if flat
            (emit-flat gen locals state block data row totals flat)
            (emit-group gen locals pipeline state group block data row value)))
        (.mark gen skip)
        (.iinc gen i 1)
        (.goTo gen top))
      (.mark gen done)
      (.returnValue gen)
      (.endMethod gen))))

(defn compile-block
  "Specialize a validated pipeline for the current lease's physical slots."
  [pipeline]
  (jvm/implementation ColumnAggregate$Loop #(emit-loop % pipeline)))

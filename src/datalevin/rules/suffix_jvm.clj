;;
;; Copyright (c) Huahai Yang. All rights reserved.
;; The use and distribution terms for this software are covered by the
;; Eclipse Public License 2.0 (https://opensource.org/license/epl-2-0)
;; which can be found in the file LICENSE at the root of this distribution.
;; By using this software in any fashion, you are agreeing to be bound by
;; the terms of this license.
;; You must not remove this notice, or any other, from this software.
;;
(ns ^:no-doc datalevin.rules.suffix-jvm
  "Emit a loop over joined rule tuples. User symbols name local slots only."
  (:require
   [datalevin.built-ins :as built-ins]
   [datalevin.query.jvm :as jvm])
  (:import
   [clojure.asm ClassWriter Opcodes Type]
   [clojure.asm.commons GeneratorAdapter Method]
   [clojure.lang IFn]
   [datalevin.utl GroupedAggregate]
   [java.util List]
   [java.util.function BiConsumer]))

(def ^:private object-type (Type/getType Object))
(def ^:private array-type (Type/getType (class (object-array 0))))
(def ^:private list-type (Type/getType List))
(def ^:private fn-type (Type/getType IFn))
(def ^:private sink-type (Type/getType GroupedAggregate))
(def ^:private invoke
  (Method. "invoke" "(Ljava/lang/Object;)Ljava/lang/Object;"))
(def ^:private binary
  (Method. "invoke" "(Ljava/lang/Object;Ljava/lang/Object;)Ljava/lang/Object;"))

(def ^:private arithmetic
  {'+ GeneratorAdapter/ADD '- GeneratorAdapter/SUB '* GeneratorAdapter/MUL})

(defn- numeric-inputs
  "Require a double at the first arithmetic step of each call. Later
  arguments are folded left. Never coerce integer-only operations."
  [columns ^objects sample forms]
  (let [types (update-vals columns #(class (aget sample (int %))))]
    (loop [types types
           used  #{}
           more  forms]
      (if-let [[[op & args] out] (first more)]
        (if (arithmetic op)
          (let [kinds (mapv #(if (symbol? %) (types %) (class %)) args)]
            (when (and (<= 2 (count kinds) 8)
                       (some #{Double} (take 2 kinds))
                       (every? #{Long Integer Double} kinds))
              (recur (assoc types out Double)
                     (into used (filter columns) args) (next more))))
          (when (and (#{'< '<= '> '>= 'get} op)
                     (= 2 (count args)))
            (recur types used (next more))))
        (when (seq used) (select-keys types used))))))

(defn- local [^GeneratorAdapter gen ^Type t]
  (let [slot (.newLocal gen t)]
    (.storeLocal gen slot)
    slot))

(defn- argument [^GeneratorAdapter gen i ^Type t]
  (.loadArg gen 1)
  (.push gen (int i))
  (.arrayLoad gen object-type)
  (.checkCast gen t)
  (local gen t))

(defn- input-slots
  "Join order can change every round. Load column positions once per batch."
  [^GeneratorAdapter gen inputs]
  (let [offsets (argument gen 3 (Type/getType (class (int-array 0))))]
    (reduce-kv
      (fn [slots i var]
        (.loadLocal gen (int offsets))
        (.push gen (int i))
        (.arrayLoad gen Type/INT_TYPE)
        (assoc slots var [:input (local gen Type/INT_TYPE)]))
      {} inputs)))

(defn- load-value [^GeneratorAdapter gen tuple slots arg primitive?]
  (let [[kind index] (slots arg)]
    (if (= kind :input)
      (do (.loadLocal gen (int tuple))
          (.loadLocal gen (int index))
          (.arrayLoad gen object-type))
      (.loadLocal gen (int index)))
    (if primitive?
      (when-not (= kind :double) (.unbox gen Type/DOUBLE_TYPE))
      (when (= kind :double) (.valueOf gen Type/DOUBLE_TYPE)))))

(defn- emit-call
  "Keep intermediate doubles unboxed. Use the engine's comparison and map
  lookup functions to preserve ordering, ties and missing bindings."
  [^GeneratorAdapter gen tuple slots [op & args]]
  (if-let [opcode (arithmetic op)]
    (do
      (load-value gen tuple slots (first args) true)
      (doseq [arg (rest args)]
        (load-value gen tuple slots arg true)
        (.math gen (int opcode) Type/DOUBLE_TYPE))
      [:double (local gen Type/DOUBLE_TYPE)])
    (do
      (load-value gen tuple slots op false)
      (doseq [arg args] (load-value gen tuple slots arg false))
      (.invokeInterface gen fn-type binary)
      [:local (local gen object-type)])))

(defn- guard-inputs
  "Test every speculative type before evaluating a binding. A miss sends
  only the current tuple through the ordinary program and the same reducer."
  [^GeneratorAdapter gen tuple slots guards fallback]
  (doseq [[arg t] guards]
    (load-value gen tuple slots arg false)
    (.instanceOf gen (Type/getType ^Class t))
    (.ifZCmp gen GeneratorAdapter/EQ fallback)))

(defn- emit-loop
  [^ClassWriter writer inputs forms outputs constants guards]
  (let [method (Method. "accept" "(Ljava/lang/Object;Ljava/lang/Object;)V")
        gen    (GeneratorAdapter. Opcodes/ACC_PUBLIC method nil nil writer)
        done   (.newLabel gen)
        miss   (.newLabel gen)
        skip   (.newLabel gen)]
    (.visitCode gen)
    (.loadArg gen 1)
    (.checkCast gen array-type)
    (.storeArg gen 1)
    (.loadArg gen 0)
    (.checkCast gen list-type)
    (let [rows   (local gen list-type)
          check  (argument gen 0 fn-type)
          sink   (argument gen 1 sink-type)
          slow   (argument gen 2 fn-type)
          slots  (reduce-kv
                   (fn [s i x]
                     (let [t (if (symbol? x) fn-type object-type)]
                       (assoc s x [:local (argument gen (+ 4 i) t)])))
                   (input-slots gen inputs) constants)
          output (.newLocal gen array-type)
          index  (.newLocal gen Type/INT_TYPE)]
      (.push gen (int (count outputs)))
      (.newArray gen object-type)
      (.storeLocal gen output)
      (.push gen (int 0))
      (.storeLocal gen index)
      (let [top (.mark gen)]
        (.loadLocal gen index)
        (.loadLocal gen rows)
        (.invokeInterface gen list-type (Method. "size" "()I"))
        (.ifICmp gen GeneratorAdapter/GE done)
        (.loadLocal gen check)
        (.invokeInterface gen fn-type (Method. "invoke" "()Ljava/lang/Object;"))
        (.pop gen)
        (.loadLocal gen rows)
        (.loadLocal gen index)
        (.invokeInterface gen list-type (Method. "get" "(I)Ljava/lang/Object;"))
        (.checkCast gen array-type)
        (let [tuple (local gen array-type)
              _     (guard-inputs gen tuple slots guards miss)
              bound
              (reduce
                (fn [env [call out]]
                  (let [[_ slot :as dest] (emit-call gen tuple env call)]
                    (when (= 'get (first call))
                      (.loadLocal gen (int slot))
                      (.ifNull gen skip))
                    (assoc env out dest)))
                slots forms)]
          (doseq [[i var] (map-indexed vector outputs)]
            (.loadLocal gen output)
            (.push gen (int i))
            (load-value gen tuple bound var false)
            (.arrayStore gen object-type))
          (.loadLocal gen sink)
          (.loadLocal gen output)
          (.invokeVirtual gen sink-type
                          (Method. "add" "([Ljava/lang/Object;)V"))
          (.goTo gen skip)
          (.mark gen miss)
          (.loadLocal gen slow)
          (.loadLocal gen tuple)
          (.invokeInterface gen fn-type invoke)
          (.pop gen))
        (.mark gen skip)
        (.iinc gen index 1)
        (.goTo gen top)))
    (.mark gen done)
    (.returnValue gen)
    (.endMethod gen)))

(defn compile-loop
  "Compile a validated suffix. Constants live in the invocation, outside
  the generated class. Only fixed engine methods are emitted."
  [columns forms outputs sample]
  (when-let [guards (numeric-inputs columns sample forms)]
    ;; Lift each literal separately to preserve its numeric type.
    (let [inputs (vec (keys columns))
          args   (volatile! [])
          bind   (fn [key value]
                   (vswap! args conj [key value])
                   key)
          lift   (fn [x] (if (symbol? x) x (bind (Object.) x)))
          calls  (mapv (fn [[[op & xs] out]]
                         (when-not (arithmetic op)
                           (bind op (built-ins/query-fns op)))
                         [(into [op] (map lift xs)) out])
                       forms)
          keys   (mapv first @args)
          values (mapv second @args)
          runner (jvm/implementation
                   BiConsumer
                   #(emit-loop % inputs calls outputs keys guards))]
      (fn [tuples attrs check sink slow]
        (let [offsets (int-array (map attrs inputs))
              env     (into [check sink slow offsets] values)]
          (.accept ^BiConsumer runner tuples (object-array env)))))))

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
   [clojure.lang IFn Numbers]
   [datalevin.utl GroupedAggregate GroupedAggregate$Group]
   [java.util List]
   [java.util.function BiConsumer]
   [org.eclipse.collections.impl.map.mutable.primitive LongObjectHashMap]))

(def ^:private object-type (Type/getType Object))
(def ^:private array-type (Type/getType (class (object-array 0))))
(def ^:private list-type (Type/getType List))
(def ^:private fn-type (Type/getType IFn))
(def ^:private sink-type (Type/getType GroupedAggregate))
(def ^:private group-type (Type/getType GroupedAggregate$Group))
(def ^:private table-type (Type/getType LongObjectHashMap))
(def ^:private probe (Method. "get" "(J)Ljava/lang/Object;"))
(def ^:private numeric
  {'+ "add" '- "minus" '* "multiply" '/ "divide"})
(def ^:private begin-row
  (Method. "beginRow" (str "([Ljava/lang/Object;)" group-type)))
(def ^:private invoke
  (Method. "invoke" "(Ljava/lang/Object;)Ljava/lang/Object;"))
(def ^:private binary
  (Method. "invoke" "(Ljava/lang/Object;Ljava/lang/Object;)Ljava/lang/Object;"))

(def ^:private arithmetic
  {'+ GeneratorAdapter/ADD '- GeneratorAdapter/SUB '* GeneratorAdapter/MUL})

(defn- numeric-inputs
  "Require a double at the first arithmetic step of each call. Later
  arguments are folded left. Never coerce integer-only operations."
  [columns ^objects sample captures forms]
  (let [inputs (merge (update-vals columns #(class (aget sample (int %))))
                      (update-vals captures class))]
    (loop [types inputs
           used  #{}
           more  forms]
      (if-let [[[op & args] out] (first more)]
        (if (arithmetic op)
          (let [kinds (mapv #(if (symbol? %) (types %) (class %)) args)]
            (when (and (<= 2 (count kinds) 8)
                       (some #{Double} (take 2 kinds))
                       (every? #{Long Integer Double} kinds))
              (recur (assoc types out Double)
                     (into used (filter inputs) args) (next more))))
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
  "Load column positions and singleton values once per batch. Both can
  change between rounds."
  [^GeneratorAdapter gen {:keys [columns captures]}]
  (let [offsets (argument gen 3 (Type/getType (class (int-array 0))))
        locals
        (reduce-kv
          (fn [slots i var]
            (assoc slots var [:local (argument gen (+ 4 i) object-type)]))
          {} captures)]
    (reduce-kv
      (fn [slots i var]
        (.loadLocal gen (int offsets))
        (.push gen (int i))
        (.arrayLoad gen Type/INT_TYPE)
        (assoc slots var [:input (local gen Type/INT_TYPE)]))
      locals columns)))

(defn- load-value [^GeneratorAdapter gen tuple slots arg primitive?]
  (let [[kind index source] (slots arg)]
    (case kind
      :field
      (do (.loadLocal gen (int source))
          (.push gen (int index))
          (.arrayLoad gen object-type))
      :input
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

(defn- emit-numeric
  "Use Clojure's numeric tower for a joined pair, including exact division."
  [^GeneratorAdapter gen tuple slots [op a b]]
  (load-value gen tuple slots a false)
  (load-value gen tuple slots b false)
  (.invokeStatic gen (Type/getType Numbers)
                 (Method. ^String (numeric op)
                          (str "(Ljava/lang/Object;Ljava/lang/Object;)"
                               "Ljava/lang/Number;")))
  [:local (local gen object-type)])

(defn- fields [slots attrs tuple]
  (reduce-kv (fn [s var i] (assoc s var [:field i tuple])) slots attrs))

(defn- probe-inputs
  "The planner proves one row per source in each table. A missing key
  skips the edge before evaluating any scalar expression."
  [^GeneratorAdapter gen tuple slots {:keys [entity layouts]} tables skip]
  (let [edge  (first layouts)
        slots (fields slots edge tuple)]
    (load-value gen tuple slots entity false)
    (.unbox gen Type/LONG_TYPE)
    (let [key (local gen Type/LONG_TYPE)]
      (reduce-kv
        (fn [env i table]
          (.loadLocal gen (int table))
          (.loadLocal gen key)
          (.invokeVirtual gen table-type probe)
          (.checkCast gen array-type)
          (let [row (local gen array-type)]
            (.loadLocal gen row)
            (.ifNull gen skip)
            (fields env (dissoc (layouts (inc i)) entity) row)))
        slots tables))))

(defn- guard-inputs
  "Test every speculative type before evaluating a binding. A miss sends
  only the current tuple through the ordinary program and the same reducer."
  [^GeneratorAdapter gen tuple slots guards fallback]
  (doseq [[arg t] guards]
    (load-value gen tuple slots arg false)
    (.instanceOf gen (Type/getType ^Class t))
    (.ifZCmp gen GeneratorAdapter/EQ fallback)))

(defn- emit-contribution
  "Only keys need a row for direct updates. Count each accepted row once,
  then apply sums and averages in head order. Witnesses have already served
  their purpose in the uniqueness proof."
  [^GeneratorAdapter gen tuple slots sink output outputs ops]
  (doseq [[i var] (map-indexed vector outputs)
          :when (or (nil? ops)
                    (and (< i (count ops))
                         (nil? (ops i))))]
    (.loadLocal gen (int output))
    (.push gen (int i))
    (load-value gen tuple slots var false)
    (.arrayStore gen object-type))
  (.loadLocal gen (int sink))
  (.loadLocal gen (int output))
  (if ops
    (do
      (.invokeVirtual gen sink-type begin-row)
      (doseq [[i op] (map-indexed vector ops)
              :when (#{'sum 'avg} op)]
        (let [var (outputs i)
              dbl (= :double (first (slots var)))]
          (.dup gen)
          (.push gen (int i))
          (load-value gen tuple slots var dbl)
          (.invokeVirtual gen group-type
                          (if dbl
                            (Method. "addDouble" "(ID)V")
                            (Method. "addValue" "(ILjava/lang/Object;)V")))))
      (.pop gen))
    (.invokeVirtual gen sink-type (Method. "add" "([Ljava/lang/Object;)V"))))

(defn- quotient-guards
  "A double divided by a count can feed an aggregate without boxing.
  Require both inputs to be variables and the quotient to be consumed."
  [forms ^List outputs ops]
  (let [[[[op x y] out]] forms]
    (when (and (= 1 (count forms))
               (= op '/)
               (symbol? x)
               (symbol? y)
               (not= x y)
               (#{'sum 'avg} (get ops (.indexOf outputs out))))
      {x Double y Integer})))

(defn- emit-quotient
  "On a type mismatch or zero divisor, fall through to Numbers.divide
  before modifying the group. This preserves ratios and exceptions."
  [^GeneratorAdapter gen tuple slots sink output outputs ops
   [[_ x y] out] guards skip]
  (let [slow (.newLabel gen)]
    (guard-inputs gen tuple slots guards slow)
    (load-value gen tuple slots y false)
    (.unbox gen Type/INT_TYPE)
    (.ifZCmp gen GeneratorAdapter/EQ slow)
    (load-value gen tuple slots x true)
    (load-value gen tuple slots y true)
    (.math gen GeneratorAdapter/DIV Type/DOUBLE_TYPE)
    (let [bound (assoc slots out [:double (local gen Type/DOUBLE_TYPE)])]
      (emit-contribution gen tuple bound sink output outputs ops))
    (.goTo gen skip)
    (.mark gen slow)))

(defn- emit-loop
  [^ClassWriter writer inputs forms outputs constants guards join ops]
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
          slow   (when-not join (argument gen 2 fn-type))
          tables (when join
                   (mapv #(argument gen (+ 2 %) table-type)
                         (range (dec (count (:layouts join))))))
          base   (if join
                   (+ 2 (count tables))
                   (+ 4 (count (:captures inputs))))
          slots  (reduce-kv
                   (fn [s i x]
                     (let [t (if (symbol? x) fn-type object-type)]
                       (assoc s x [:local (argument gen (+ base i) t)])))
                   (if join {} (input-slots gen inputs)) constants)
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
              slots (if join
                      (probe-inputs gen tuple slots join tables skip)
                      (do (guard-inputs gen tuple slots guards miss) slots))
              _     (when (and join
                               guards)
                      (emit-quotient gen tuple slots sink output outputs ops
                                     (first forms) guards skip))
              bound
              (reduce
                (fn [env [call out]]
                  (let [[_ slot :as dest]
                        (if (and join
                                 (numeric (first call)))
                          (emit-numeric gen tuple env call)
                          (emit-call gen tuple env call))]
                    (when (= 'get (first call))
                      (.loadLocal gen (int slot))
                      (.ifNull gen skip))
                    (assoc env out dest)))
                slots forms)]
          (emit-contribution gen tuple bound sink output outputs ops)
          (when-not join
            (.goTo gen skip)
            (.mark gen miss)
            (.loadLocal gen (int slow))
            (.loadLocal gen tuple)
            (.invokeInterface gen fn-type invoke)
            (.pop gen)))
        (.mark gen skip)
        (.iinc gen index 1)
        (.goTo gen top)))
    (.mark gen done)
    (.returnValue gen)
    (.endMethod gen)))

(defn- compile-runner
  [inputs forms outputs guards join ops]
  ;; Lift each literal separately to preserve its numeric type.
  (let [args   (volatile! [])
        bind   (fn [key value]
                 (vswap! args conj [key value])
                 key)
        lift   (fn [x] (if (symbol? x) x (bind (Object.) x)))
        calls  (mapv (fn [[[op & xs] out]]
                       (when-not (numeric op)
                         (bind op (built-ins/query-fns op)))
                       [(into [op] (map lift xs)) out])
                     forms)
        keys   (mapv first @args)
        values (mapv second @args)
        runner (jvm/implementation
                 BiConsumer
                 #(emit-loop % inputs calls outputs keys guards join ops))]
    (fn [tuples env]
      (.accept ^BiConsumer runner tuples (object-array (into env values))))))

(defn compile-loop
  "Compile a validated suffix. Constants live in the invocation, outside
  the generated class. Only fixed engine methods are emitted."
  [columns forms outputs sample & [ops captures]]
  (when-let [guards (numeric-inputs columns sample captures forms)]
    (let [inputs {:columns  (vec (keys columns))
                  :captures (vec (keys captures))}
          run    (compile-runner inputs forms outputs guards nil ops)]
      (fn [tuples attrs check sink slow & [values]]
        (let [offsets (int-array (map attrs (:columns inputs)))
              env     [check sink slow offsets]]
          (run tuples (if values
                        (into env (map values) (:captures inputs))
                        env)))))))

(defn compile-join
  "Compile a validated join, scalar program and projection into one loop."
  [join forms outputs]
  (when (every? (fn [[[op & args]]]
                  (and (= 2 (count args))
                       (or (numeric op) (#{'< '<= '> '>= 'get} op))))
                forms)
    (let [ops    (:ops join)
          guards (when ops (quotient-guards forms outputs ops))
          run    (compile-runner nil forms outputs guards join ops)]
      (fn [tuples tables check sink]
        (run tuples (into [check sink] tables))))))

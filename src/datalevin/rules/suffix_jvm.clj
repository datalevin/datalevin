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
   [datalevin.query.execute.pipeline :as pipeline]
   [datalevin.query.jvm :as jvm :refer [argument local]]
   [datalevin.query.plan :as qplan]
   [datalevin.query.plan.physical-ir :as ir]
   [datalevin.timeout :as timeout])
  (:import
   [clojure.asm ClassWriter Type]
   [clojure.asm.commons GeneratorAdapter Method]
   [clojure.lang IFn Numbers]
   [datalevin.utl GroupedAggregate GroupedAggregate$Group]
   [java.util List]
   [java.util.function BiConsumer]
   [org.eclipse.collections.impl.map.mutable.primitive LongObjectHashMap]))

(def ^:private object-type (Type/getType Object))
(def ^:private array-type (Type/getType (class (object-array 0))))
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

(defmacro ^:private pack-column
  "Preserve the exact boxed type on projection. Reject a whole column on
  the first type mismatch, before emitting any contributions."
  [rows pos t array-fn coerce]
  `(let [n# (.size ~rows)
         a# (~array-fn n#)]
     (loop [i# 0]
       (if (= i# n#)
         a#
         (do
           (when (zero? (bit-and i# 4095)) (timeout/assert-time-left))
           (let [v# (aget ^"[Ljava.lang.Object;" (.get ~rows i#) ~pos)]
             (when (instance? ~t v#)
               (aset a# i# (~coerce v#))
               (recur (inc i#)))))))))

(defn- primitive-column
  [^List rows ^long i kind]
  (case kind
    :long   (pack-column rows i Long long-array long)
    :int    (pack-column rows i Integer int-array int)
    :double (pack-column rows i Double double-array double)
    nil))

(defn- pack
  "Transpose only live inputs. An unused uniqueness witness stays in
  the original rows. Stages run serially and share arrays by physical
  position, even when their variables and live columns differ."
  [^List rows attrs loads ^objects arrays]
  (loop [todo   loads
         packed []]
    (if-let [{:keys [slot variable type boxed]} (first todo)]
      (let [i    (int (attrs variable))
            kind (or boxed type)
            a    (if arrays
                   (or (aget arrays i)
                       (aset arrays i (primitive-column rows i kind)))
                   (primitive-column rows i kind))]
        (when (and a
                   (= (case kind
                        :long Long/TYPE
                        :int Integer/TYPE
                        :double Double/TYPE
                        nil)
                      (.getComponentType ^Class (class a))))
          (recur (next todo) (conj packed [slot a]))))
      (when (seq packed) packed))))

(defn- input-slots
  "Load column positions and singleton values once per batch. Both can
  change between rounds."
  [^GeneratorAdapter gen {:keys [columns captures packed]}]
  (let [layout (if packed array-type (Type/getType (class (int-array 0))))
        offsets (argument gen 3 layout)
        locals
        (reduce-kv
          (fn [slots i var]
            (let [slot (argument gen (+ 4 (long i)) object-type)]
              (assoc slots var [:local slot])))
          {} captures)]
    (reduce-kv
      (fn [slots i var]
        (.loadLocal gen (int offsets))
        (.push gen (int i))
        (if packed
          (let [[x a] var
                t     (Type/getType ^Class (class a))]
            (.arrayLoad gen object-type)
            (.checkCast gen t)
            (assoc slots x [:packed (local gen t) (.getElementType t)]))
          (do (.arrayLoad gen Type/INT_TYPE)
              (assoc slots var [:input (local gen Type/INT_TYPE)]))))
      locals (or packed columns))))

(defn- choose
  "Branch on a stored comparison result. Materialize a Boolean only
  when the caller actually consumes the predicate value."
  [^GeneratorAdapter gen [_ index reject] emit-value]
  (let [other (.newLabel gen)
        done  (.newLabel gen)]
    (.loadLocal gen (int index))
    (.ifZCmp gen (int reject) other)
    (emit-value true)
    (.goTo gen done)
    (.mark gen other)
    (emit-value false)
    (.mark gen done)))

(defn- load-value [^GeneratorAdapter gen tuple slots arg primitive?]
  (let [[kind index source] (slots arg)]
    (case kind
      :test
      (do (choose gen (slots arg) #(.push gen (boolean %)))
          (.valueOf gen Type/BOOLEAN_TYPE))
      :packed
      (let [^Type t source]
        (.loadLocal gen (int index))
        (.loadLocal gen (int tuple))
        (.arrayLoad gen t)
        (if primitive?
          (.cast gen t Type/DOUBLE_TYPE)
          (.valueOf gen t)))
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
      (when-not (#{:double :packed} kind) (.unbox gen Type/DOUBLE_TYPE))
      (when (= kind :double) (.valueOf gen Type/DOUBLE_TYPE)))))

(defn- emit-call
  "Carry doubles and comparison results in primitive locals."
  [^GeneratorAdapter gen tuple slots [op & args] kind]
  (cond
    (arithmetic op)
    (do
      (load-value gen tuple slots (first args) true)
      (doseq [arg (rest args)]
        (load-value gen tuple slots arg true)
        (.math gen (int (arithmetic op)) Type/DOUBLE_TYPE))
      [:double (local gen Type/DOUBLE_TYPE)])

    (= kind :select)
    (let [[pred yes no] args]
      (choose gen (slots pred)
              #(load-value gen tuple slots (if % yes no) false))
      [:local (local gen object-type)])

    kind
    (do
      (doseq [arg args]
        (load-value gen tuple slots arg (= kind :double))
        (when (= kind :long) (.unbox gen Type/LONG_TYPE)))
      (jvm/emit-order gen kind op)
      [:test (local gen Type/INT_TYPE) (jvm/reject-when op)])

    :else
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
            (fields env (dissoc (layouts (inc (long i))) entity) row)))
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
  (dotimes [i (count outputs)]
    (when (or (nil? ops)
              (and (< i (count ops))
                   (nil? (ops i))))
      (.loadLocal gen (int output))
      (.push gen (int i))
      (load-value gen tuple slots (nth outputs i) false)
      (.arrayStore gen object-type)))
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
  (let [gen    (jvm/batch-method writer)
        miss   (.newLabel gen)
        check  (argument gen 0 fn-type)
        sink   (argument gen 1 sink-type)
        slow   (when-not join (argument gen 2 fn-type))
        tables (when join
                 (mapv #(argument gen (+ 2 (long %)) table-type)
                       (range (dec (count (:layouts join))))))
        base   (if join
                 (+ 2 (count tables))
                 (+ 4 (count (:captures inputs))))
        slots  (reduce-kv
                 (fn [s i x]
                   (let [t (if (symbol? x) fn-type object-type)]
                     (assoc s x [:local (argument gen (+ base (long i)) t)])))
                 (if join {} (input-slots gen inputs)) constants)
        output (.newLocal gen array-type)]
    (.push gen (int (count outputs)))
    (.newArray gen object-type)
    (.storeLocal gen output)
    (jvm/emit-indexed-scan
      gen check
      (fn [rows index skip]
        (let [tuple (if (:packed inputs)
                      index
                      (do (jvm/load-tuple gen rows index)
                          (local gen array-type)))
              slots (if join
                      (probe-inputs gen tuple slots join tables skip)
                      (do (guard-inputs gen tuple slots guards miss) slots))
              _     (when (and join
                               guards)
                      (emit-quotient gen tuple slots sink output outputs ops
                                     (first forms) guards skip))
              bound
              (reduce
                (fn [env [call out kind]]
                  (let [[_ slot :as dest]
                        (if (and join
                                 (numeric (first call)))
                          (emit-numeric gen tuple env call)
                          (emit-call gen tuple env call kind))]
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
            (if (:packed inputs)
              (jvm/load-tuple gen rows index)
              (.loadLocal gen (int tuple)))
            (.invokeInterface gen fn-type invoke)
            (.pop gen)))))))

(defn- rule-calls
  "Bind constants outside generated code. A bound comparison can feed
  multiple lookups without materializing a Boolean for each one."
  [steps bind]
  (let [arg (fn [[_ kind x]] (if (= :slot kind) x (bind (Object.) x)))]
    (mapv
      (fn [{:keys [slot expr]}]
        (let [[type op a b] expr]
          (cond
            (= :lookup op)
            (if jvm/*primitive-comparisons?*
              (let [arm #(bind (Object.) (get b %))]
                [['get (arg a) (arm true) (arm false)] slot :select])
              (do
                (bind 'get (built-ins/query-fns 'get))
                [['get (bind (Object.) b) (arg a)] slot nil]))

            (= :boolean type)
            (let [kind (when jvm/*primitive-comparisons?*
                         (if (= :long (first a) (first b)) :long :double))]
              (when-not kind (bind op (built-ins/query-fns op)))
              [[op (arg a) (arg b)] slot kind])

            :else [[op (arg a) (arg b)] slot nil])))
      steps)))

(defn- compile-runner
  [inputs steps outputs guards join ops]
  (let [args   (volatile! [])
        bind   (fn [key value]
                 (vswap! args conj [key value])
                 key)
        lift   (fn [x] (if (symbol? x) x (bind (Object.) x)))
        calls  (if join
                 (mapv (fn [[[op & xs] out]]
                         (when-not (numeric op)
                           (bind op (built-ins/query-fns op)))
                         [(into [op] (map lift xs)) out nil])
                       steps)
                 (rule-calls steps bind))
        keys   (mapv first @args)
        values (mapv second @args)
        runner (jvm/implementation
                 BiConsumer
                 #(emit-loop % inputs calls outputs keys guards join ops))]
    (fn [tuples env]
      (.accept ^BiConsumer runner tuples (object-array (into env values))))))

(defn- guard-types [guards packed]
  (let [classes {:long Long :double Double :int Integer}
        types   (into {} (map (fn [{:keys [slot boxed type]}]
                                [slot (classes (or boxed type))]))
                      guards)]
    (reduce dissoc types (map first packed))))

(defn- compile-rule
  [{:keys [columns parameters]} {:keys [steps guards outputs ops]} packed]
  (let [names  (mapv :variable columns)
        params (mapv :variable parameters)
        arrays (when packed (object-array (map second packed)))
        inputs {:columns  (mapv :slot columns)
                :packed   packed
                :captures (mapv :slot parameters)}
        run    (compile-runner inputs steps outputs
                               (guard-types guards packed) nil ops)]
    (fn [tuples attrs check sink slow & [values]]
      (let [layout (or arrays (int-array (map attrs names)))
            env    [check sink slow layout]]
        (run tuples (if values (into env (map values) params) env))))))

(defn bind-rule
  "Bind a validated pipeline to the invocation. Offsets and singleton
  values can change between batches. Only invariant rows can be packed."
  [{:keys [input] :as plan} attrs rows shared rules]
  (when-let [{:keys [kernel loads guards] :as analysis} (ir/analyze plan)]
    (when (= :rule-loop kernel)
      (let [backend pipeline/*backend*
            packed  (when (and (= :jvm backend)
                               (:invariant? input)
                               rows)
                      (pack rows attrs loads shared))
            run     (case backend
                      :jvm (compile-rule input analysis packed)
                      :interpreter
                      (pipeline/interpret-rule input analysis
                                               (guard-types guards nil)))]
        (when-let [report qplan/*explain*]
          (locking report
            (vswap! report update :rule-pipelines (fnil conj [])
                    {:rules rules :physical-ir plan :pipeline backend
                     :layout (if packed :packed :tuples)})))
        run))))

(defn compile-loop
  "Lower and bind a scalar suffix once per stage."
  [attrs forms outputs ^objects sample & [ops captures rows shared rules]]
  (let [fields (mapv (fn [[x i]] [x (aget sample (int i))]) attrs)]
    (when-let [plan (ir/rule-plan fields captures forms outputs ops
                                  (some? rows))]
      (bind-rule plan attrs rows shared rules))))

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

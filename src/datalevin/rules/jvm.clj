;;
;; Copyright (c) Huahai Yang. All rights reserved.
;; The use and distribution terms for this software are covered by the
;; Eclipse Public License 2.0 (https://opensource.org/license/epl-2-0)
;; which can be found in the file LICENSE at the root of this distribution.
;; By using this software in any fashion, you are agreeing to be bound by
;; the terms of this license.
;; You must not remove this notice, or any other, from this software.
;;
(ns ^:no-doc datalevin.rules.jvm
  "Emit a long-valued loop from a validated scalar plan. All JVM names,
   types and calls are fixed here. Query symbols only identify local slots."
  (:import
   [clojure.asm ClassWriter Label Opcodes Type]
   [clojure.asm.commons GeneratorAdapter Method]
   [clojure.lang IFn$LLO IFn$LLLO]
   [java.lang.invoke MethodHandles MethodHandles$Lookup$ClassOption]
   [java.util List]
   [java.util.function BiPredicate]))

(def ^:private callback (Type/getType IFn$LLO))
(def ^:private invoke (Method. "invokePrim" "(JJ)Ljava/lang/Object;"))
(def ^:private triple (Type/getType IFn$LLLO))
(def ^:private invoke-triple (Method. "invokePrim" "(JJJ)Ljava/lang/Object;"))
(def ^:private arithmetic
  {'+ (Method. "addExact" "(JJ)J")
   '- (Method. "subtractExact" "(JJ)J")
   '* (Method. "multiplyExact" "(JJ)J")})

(defn- store-long [^GeneratorAdapter gen]
  (let [slot (.newLocal gen Type/LONG_TYPE)]
    (.storeLocal gen slot)
    slot))

(defn- load-long [^GeneratorAdapter gen slots x]
  (if (instance? Long x)
    (.push gen (long x))
    (.loadLocal gen (int (slots x)))))

(defn- read-value
  "A missing entity ends the chain. A different value type requires
   replay through the general evaluator, discarding all private rows."
  [^GeneratorAdapter gen slots x slot ^Label done ^Label fallback]
  (let [value (.newLocal gen (Type/getType Object))]
    (.loadArg gen 0)
    (.checkCast gen callback)
    (.push gen (long slot))
    (load-long gen slots x)
    (.invokeInterface gen callback invoke)
    (.storeLocal gen value)
    (.loadLocal gen value)
    (.ifNull gen done)
    (.loadLocal gen value)
    (.instanceOf gen (Type/getType Long))
    (.ifZCmp gen GeneratorAdapter/EQ fallback)
    (.loadLocal gen value)
    (.unbox gen Type/LONG_TYPE)))

(defn- emit-step
  [^GeneratorAdapter gen {:keys [attrs]} {:keys [inputs outputs ops]}
   state done fallback]
  (let [slots
        (reduce
          (fn [slots [op x y out]]
            (if (= op :read)
              (read-value gen slots x (.indexOf ^List attrs y) done fallback)
              (do
                (load-long gen slots x)
                (load-long gen slots y)
                (.invokeStatic gen (Type/getType Math) (arithmetic op))))
            (assoc slots out (store-long gen)))
          (zipmap inputs state) ops)]
    (doseq [[out dest] (map vector outputs state)]
      (load-long gen slots out)
      (.storeLocal gen (int dest)))))

(defn- emit-loop [^ClassWriter writer {:keys [initial] :as plan}]
  (let [method   (Method. "test" "(Ljava/lang/Object;Ljava/lang/Object;)Z")
        gen      (GeneratorAdapter. Opcodes/ACC_PUBLIC method nil nil writer)
        done     (.newLabel gen)
        fallback (.newLabel gen)
        later    (.newLabel gen)]
    (.visitCode gen)
    (let [state (mapv (fn [value]
                        (.push gen (long value))
                        (store-long gen))
                      initial)
          pair? (= 2 (count state))
          sink  (if pair? callback triple)
          start (.mark gen)]
      (.loadArg gen 1)
      (.checkCast gen sink)
      (doseq [slot state] (.loadLocal gen (int slot)))
      (.invokeInterface gen sink (if pair? invoke invoke-triple))
      (.pop gen)
      (when (:second plan)
        (.loadLocal gen (int (first state)))
        (.push gen (long (get-in plan [:first :cut])))
        (.ifCmp gen Type/LONG_TYPE GeneratorAdapter/GE later))
      (emit-step gen plan (:first plan) state done fallback)
      (.goTo gen start)
      (when-let [branch (:second plan)]
        (.mark gen later)
        (emit-step gen plan branch state done fallback)
        (.goTo gen start)))
    (.mark gen done)
    (.push gen true)
    (.returnValue gen)
    (.mark gen fallback)
    (.push gen false)
    (.returnValue gen)
    (.endMethod gen)))

(defn compile-loop
  "Create an unloadable class for one plan. Its two arguments are a
   point reader and a row sink taking primitive longs."
  ^BiPredicate [plan]
  (let [writer (ClassWriter. ClassWriter/COMPUTE_FRAMES)
        ctor   (Method. "<init>" "()V")]
    (.visit writer Opcodes/V1_8 Opcodes/ACC_PUBLIC
            "datalevin/rules/ScalarLoop" nil "java/lang/Object"
            (into-array String ["java/util/function/BiPredicate"]))
    (let [gen (GeneratorAdapter. Opcodes/ACC_PUBLIC ctor nil nil writer)]
      (.visitCode gen)
      (.loadThis gen)
      (.invokeConstructor gen (Type/getType Object) ctor)
      (.returnValue gen)
      (.endMethod gen))
    (emit-loop writer plan)
    (.visitEnd writer)
    (let [lookup (.defineHiddenClass
                   (MethodHandles/lookup) (.toByteArray writer) true
                   (make-array MethodHandles$Lookup$ClassOption 0))
          klass  (.lookupClass lookup)]
      (.newInstance (.getDeclaredConstructor klass (make-array Class 0))
                    (object-array 0)))))

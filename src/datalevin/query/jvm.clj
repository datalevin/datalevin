;;
;; Copyright (c) Huahai Yang. All rights reserved.
;; The use and distribution terms for this software are covered by the
;; Eclipse Public License 2.0 (https://opensource.org/license/epl-2-0)
;; which can be found in the file LICENSE at the root of this distribution.
;; By using this software in any fashion, you are agreeing to be bound by
;; the terms of this license.
;; You must not remove this notice, or any other, from this software.
;;
(ns ^:no-doc datalevin.query.jvm
  "Shared class construction for query-local JVM programs."
  (:import
   [clojure.asm ClassWriter Opcodes Type]
   [clojure.asm.commons GeneratorAdapter Method]
   [clojure.lang IFn]
   [java.lang.invoke MethodHandles MethodHandles$Lookup$ClassOption]
   [java.util List]))

(def ^:dynamic *primitive-comparisons?*
  "Emit numeric comparisons on guarded primitives in query loops."
  true)

(def reject-when
  {'< GeneratorAdapter/GE '<= GeneratorAdapter/GT
   '> GeneratorAdapter/LE '>= GeneratorAdapter/LT})

(defn emit-order
  "Compare two primitives on the stack. Clojure orders NaN as a tie,
  so choose the unordered result that rejects < and > but accepts <=
  and >=. Both signed zeros compare equal."
  [^GeneratorAdapter gen kind op]
  (.visitInsn gen (int (cond
                         (= kind :long) Opcodes/LCMP
                         (#{'< '>=} op) Opcodes/DCMPG
                         :else          Opcodes/DCMPL))))

(defn implementation
  "Instantiate a stateless hidden implementation of an engine interface.
   Only engine code supplies the interface and the method emitter."
  [^Class interface emit!]
  (let [writer (ClassWriter. ClassWriter/COMPUTE_FRAMES)
        ctor   (Method. "<init>" "()V")]
    (.visit writer Opcodes/V1_8 Opcodes/ACC_PUBLIC
            "datalevin/query/Program" nil "java/lang/Object"
            (into-array String [(Type/getInternalName interface)]))
    (let [gen (GeneratorAdapter. Opcodes/ACC_PUBLIC ctor nil nil writer)]
      (.visitCode gen)
      (.loadThis gen)
      (.invokeConstructor gen (Type/getType Object) ctor)
      (.returnValue gen)
      (.endMethod gen))
    (emit! writer)
    (.visitEnd writer)
    (let [lookup (.defineHiddenClass
                   (MethodHandles/lookup) (.toByteArray writer) true
                   (make-array MethodHandles$Lookup$ClassOption 0))
          klass  (.lookupClass lookup)]
      (.newInstance (.getDeclaredConstructor klass (make-array Class 0))
                    (object-array 0)))))

(def ^:private object-type (Type/getType Object))
(def ^:private array-type (Type/getType (class (object-array 0))))
(def ^:private list-type (Type/getType List))

(defn local
  "Store the top of the stack in a fresh typed local and return its index."
  [^GeneratorAdapter gen ^Type t]
  (let [slot (.newLocal gen t)]
    (.storeLocal gen slot)
    slot))

(defn batch-method
  "Start a BiConsumer method receiving a list of rows and an argument array."
  ^GeneratorAdapter [^ClassWriter writer]
  (let [method (Method. "accept" "(Ljava/lang/Object;Ljava/lang/Object;)V")
        gen    (GeneratorAdapter. Opcodes/ACC_PUBLIC method nil nil writer)]
    (.visitCode gen)
    (.loadArg gen 1)
    (.checkCast gen array-type)
    (.storeArg gen 1)
    gen))

(defn argument
  "Load an entry of the batch argument array into a typed local."
  [^GeneratorAdapter gen i ^Type t]
  (.loadArg gen 1)
  (.push gen (int i))
  (.arrayLoad gen object-type)
  (.checkCast gen t)
  (local gen t))

(defn load-tuple
  "Load an object row from a batch at the given index."
  [^GeneratorAdapter gen rows index]
  (.loadLocal gen (int rows))
  (.loadLocal gen (int index))
  (.invokeInterface gen list-type (Method. "get" "(I)Ljava/lang/Object;"))
  (.checkCast gen array-type))

(defn emit-indexed-scan
  "Finish a batch method. Check the deadline before each row and give
  the body emitter the list, index and skip label."
  [^GeneratorAdapter gen check emit-row]
  (.loadArg gen 0)
  (.checkCast gen list-type)
  (let [rows  (local gen list-type)
        index (.newLocal gen Type/INT_TYPE)
        done  (.newLabel gen)
        skip  (.newLabel gen)]
    (.push gen (int 0))
    (.storeLocal gen index)
    (let [top (.mark gen)]
      (.loadLocal gen index)
      (.loadLocal gen rows)
      (.invokeInterface gen list-type (Method. "size" "()I"))
      (.ifICmp gen GeneratorAdapter/GE done)
      (when check
        (.loadLocal gen (int check))
        (.invokeInterface gen (Type/getType IFn)
                          (Method. "invoke" "()Ljava/lang/Object;"))
        (.pop gen))
      (emit-row rows index skip)
      (.mark gen skip)
      (.iinc gen index 1)
      (.goTo gen top))
    (.mark gen done)
    (.returnValue gen)
    (.endMethod gen)))

(defn emit-scan
  "Finish a batch method that consumes object rows."
  [gen check emit-row]
  (emit-indexed-scan
    gen check
    (fn [rows index skip]
      (load-tuple gen rows index)
      (emit-row (local gen array-type) skip))))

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
   [java.lang.invoke MethodHandles MethodHandles$Lookup$ClassOption]))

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

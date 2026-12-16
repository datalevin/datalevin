(ns datalevin.test0
  "tests for core operations"
  (:require
   [clojure.test :as t]
   ;; The adapter's lazy default must be compiled into the native test image.
   datalevin.test-adapter.reference
   datalevin.test.bits-codec
   datalevin.test.core
   datalevin.test.components
   datalevin.test.csv
   datalevin.test.datafy
   datalevin.test.db
   datalevin.test.entity
   datalevin.test.ident
   datalevin.test.index
   datalevin.test.listen
   datalevin.test.lru
   datalevin.test.optimizations
   datalevin.test.spill
   datalevin.test.validation
   datalevin.test.subsystems
   datalevin.cache-invalidation-test
   datalevin.interpret-quotation-test
   datalevin.leftist-heap-test
   datalevin.native-runtime-test
   datalevin.native-value-test
   datalevin.query.schema-snapshot-test
   datalevin.serialization-context-test
   datalevin.server.open-dbi-test
   datalevin.storage-buffer-test
   datalevin.util-test
   datalevin.wire-buffer-test)
  (:gen-class))

(defn ^:export test-clj []
  (let [{:keys [fail error]}
        (t/run-tests
          'datalevin.test.bits-codec
          'datalevin.test.core
          'datalevin.test.components
          'datalevin.test.csv
          'datalevin.test.datafy
          'datalevin.test.db
          'datalevin.test.entity
          'datalevin.test.ident
          'datalevin.test.index
          'datalevin.test.listen
          'datalevin.test.lru
          'datalevin.test.optimizations
          'datalevin.test.spill
          'datalevin.test.validation
          'datalevin.test.subsystems
          'datalevin.cache-invalidation-test
          'datalevin.interpret-quotation-test
          'datalevin.leftist-heap-test
          'datalevin.native-runtime-test
          'datalevin.native-value-test
          'datalevin.query.schema-snapshot-test
          'datalevin.serialization-context-test
          'datalevin.server.open-dbi-test
          'datalevin.storage-buffer-test
          'datalevin.util-test
          'datalevin.wire-buffer-test)]
    (System/exit (if (zero? ^long (+ ^long fail ^long error)) 0 1))))

(defn -main [& _args]
  (println "clojure version" (clojure-version))
  (println "java version" (System/getProperty "java.version"))
  (println
    "running native?"
    (= "executable" (System/getProperty "org.graalvm.nativeimage.kind")))
  (test-clj))

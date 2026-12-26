(ns datalevin.test0
  "tests for core operations"
  (:require
   [clojure.test :as t]
   ;; The adapter's lazy default must be compiled into the native test image.
   datalevin.test-adapter.reference
   datalevin.test.bits-codec
   datalevin.test.csv
   datalevin.test.datafy
   datalevin.test.ident
   datalevin.test.listen
   datalevin.test.optimizations
   datalevin.test.subsystems
   datalevin.interpret-quotation-test
   datalevin.native-runtime-test)
  (:gen-class))

(defn ^:export test-clj []
  (let [{:keys [fail error]}
        (t/run-tests
          'datalevin.test.bits-codec
          'datalevin.test.csv
          'datalevin.test.datafy
          'datalevin.test.ident
          'datalevin.test.listen
          'datalevin.test.optimizations
          'datalevin.test.subsystems
          'datalevin.interpret-quotation-test
          'datalevin.native-runtime-test)]
    (System/exit (if (zero? ^long (+ ^long fail ^long error)) 0 1))))

(defn -main [& _args]
  (println "clojure version" (clojure-version))
  (println "java version" (System/getProperty "java.version"))
  (println
    "running native?"
    (= "executable" (System/getProperty "org.graalvm.nativeimage.kind")))
  (test-clj))

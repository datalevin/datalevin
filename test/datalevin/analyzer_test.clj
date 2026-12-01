(ns datalevin.analyzer-test
  (:require [clojure.test :refer [deftest is]]
            [datalevin.analyzer :as analyzer]
            [datalevin.constants :as c])
  (:import [java.util HashSet]))

(deftest default-analyzer-honors-caller-bindings
  (let [analyze (analyzer/create-analyzer {})
        text    "Red|BLUE AND GREEN"
        default [["red" 0 0] ["blue" 1 4] ["green" 3 13]]
        custom  [["red" 0 0] ["and" 2 9] ["green" 3 13]]]
    (is (= default (vec (analyze text))))
    (binding [c/*en-punctuations-set* (HashSet. [\|])
              c/*en-stop-words-set* (HashSet. ["blue"])]
      (is (= custom (vec (analyze text))))
      (binding [c/*en-punctuations-set* (HashSet.)
                c/*en-stop-words-set* (HashSet. ["green"])]
        (is (= [["red|blue" 0 0] ["and" 1 9]] (vec (analyze text)))))
      (is (= custom (vec (analyze text)))))
    (is (= default (vec (analyze text))))))

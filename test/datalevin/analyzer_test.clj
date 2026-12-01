(ns datalevin.analyzer-test
  (:require [clojure.test :refer [deftest is]]
            [clojure.string :as str]
            [datalevin.analyzer :as analyzer]
            [datalevin.constants :as c]
            [datalevin.interpret :refer [inter-fn]]
            [datalevin.search-utils :as search]
            [taoensso.nippy :as nippy])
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

(deftest optional-english-filter-captures-stop-words-for-lazy-results
  (let [text      (apply str (repeat 64 "BLUE and green "))
        tokenizer (analyzer/create-regexp-tokenizer #"\s+")
        tokens    (tokenizer (str/lower-case text))
        expected  (fn [word] (filterv #(not= word (first %)) tokens))
        native    (analyzer/create-analyzer
                    {:tokenizer tokenizer
                     :token-filters [analyzer/lower-case-token-filter
                                     analyzer/en-stop-words-token-filter]})
        opts      {:tokenizer (search/create-regexp-tokenizer #"\s+")
                   :token-filters [search/lower-case-token-filter
                                   search/en-stop-words-token-filter]}
        public    (search/create-analyzer opts)
        legacy    (inter-fn [s] ((analyzer/create-analyzer opts) s))
        restored  (nippy/fast-thaw (nippy/fast-freeze public))]
    (doseq [analyze [native public legacy restored]]
      (let [result (binding [c/*en-stop-words-set* (HashSet. ["blue"])]
                     (analyze text))]
        (binding [c/*en-stop-words-set* (HashSet. ["green"])]
          (is (= (expected "blue") (vec result)))
          (is (= (expected "green") (vec (analyze text))))))
      (is (= (expected "and") (vec (analyze text)))))))

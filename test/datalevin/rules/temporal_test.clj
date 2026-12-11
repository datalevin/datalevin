(ns datalevin.rules.temporal-test
  (:require
   [clojure.test :refer [deftest is testing]]
   [datalevin.core :as d]
   [datalevin.rules :as rules]))

(def ^:private seed
  '[(step ?t ?v) [(ground 0) ?t] [(ground 10) ?v]])

(def ^:private guard '[(< ?t 3)])
(def ^:private advance '[(inc ?t) ?next])

(defn- steps
  [a b]
  [seed
   (into '[(step ?next ?value) (step ?t ?v)]
         [a '[(identity ?v) ?copy] b '[(+ ?copy 2) ?value]])])

(deftest visible-rounds
  (doseq [program [(steps advance guard)
                   (steps guard advance)
                   (steps guard '[(+ 1 ?t) ?next])]
          magic?  [true false]]
    (binding [rules/*magic-rewrite?* magic?]
      (testing (str program " magic " magic?)
        (is (= #{[0 10] [1 12] [2 14] [3 16]}
               (d/q '[:find ?t ?v :in % :where (step ?t ?v)] program)))
        (doseq [[t expected] [[0 #{[10]}] [1 #{[12]}] [3 #{[16]}] [4 #{}]]]
          (is (= expected
                 (d/q '[:find ?v :in % ?t :where (step ?t ?v)] program t))))
        (is (= #{[12]}
               (d/q '[:find ?v :in % :where (step 1 ?v)] program)))
        (is (= #{[16]}
               (d/q '[:find ?v :in % :where (step 3 ?v)] program)))
        (is (= #{[0 10] [2 14]}
               (d/q '[:find ?t ?v :in % [?t ...] :where (step ?t ?v)]
                    program [0 2])))))))

(deftest branch-heads-are-positional
  (let [program '[[(pair ?x ?y) [(ground 0) ?x] [(ground 10) ?y]]
                  [(pair ?y ?x) (pair ?t ?old) [(< ?t 2)]
                   [(inc ?t) ?y] [(+ ?old 2) ?x]]]]
    (is (= #{[0 10] [1 12] [2 14]}
           (d/q '[:find ?t ?v :in % :where (pair ?t ?v)] program)))))

(deftest repeated-calls-keep-their-own-offsets
  (let [program '[[(step ?t) [(ground 0) ?t]]
                  [(step ?next) (step ?t) [(inc ?t) ?next] [(< ?t 3)]]
                  [(step ?next) (step ?t) (step ?next) [(inc ?t) ?next]]]]
    (is (nil? (rules/round-plan '#{step} (rules/parse-rules program))))
    (is (= #{[0] [1] [2] [3]}
           (d/q '[:find ?t :in % :where (step ?t)] program)))))

(deftest round-dependencies
  (doseq [program [(steps advance guard) (steps guard advance)]]
    (let [plan (rules/round-plan '#{step} (rules/parse-rules program))]
      (is (= '{step 0} (:positions plan)))
      (is (= [1] (mapv :offset (:calls plan))))))
  (testing "rounds can occupy different positions in different predicates"
    (let [program '[[(state ?t ?x) [(ground 0) ?t] [(ground 1) ?x]]
                    [(copy ?x ?t) (state ?t ?x)]
                    [(state ?next ?y) (copy ?x ?t) [(< ?t 2)]
                     [(+ ?t 1) ?next] [(* ?x 2) ?y]]]
          plan    (rules/round-plan '#{copy state} (rules/parse-rules program))]
      (is (= '{state 0 copy 1} (:positions plan)))
      (is (= '#{[state copy 0] [copy state 1]}
             (set (map (juxt :source :target :offset) (:calls plan)))))
      (is (= #{[0 1] [1 2] [2 4]}
             (d/q '[:find ?t ?x :in % :where (state ?t ?x)] program)))))
  (testing "decline ambiguous, unsupported and hidden dependencies"
    (doseq [branch '[[(step ?a ?b) (step ?t ?x)
                      [(inc ?t) ?a] [(inc ?x) ?b]]
                     [(step ?a ?x) (step ?t ?x) [(+ ?t 2) ?a]]
                     [(step ?a ?x) (step ?t ?x) [(inc ?t) ?a]
                      (not (step ?a ?x))]]]
      (is (nil? (rules/round-plan '#{step} {'step [seed branch]}))))))

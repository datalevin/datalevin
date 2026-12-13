(ns datalevin.rules.magic-test
  (:require
   [clojure.test :refer [deftest is testing]]
   [datalevin.core :as d]
   [datalevin.rules :as rules]
   [datalevin.rules.magic :as magic]))

(deftest stable-bindings-do-not-need-magic-propagation
  (let [rules '{path [[(path ?type ?from ?to) (edge ?type ?from ?to)]
                     [(path ?type ?from ?to)
                      (edge ?type ?from ?next)
                      (path ?type ?next ?to)]]}]
    (testing "the ordinary evaluator already seeds stable type/target arguments"
      (is (not (magic/magic-effective? rules 'path [0] #{'path})))
      (is (not (magic/magic-effective? rules 'path [0 2] #{'path}))))
    (testing "a changing source binding still benefits from propagation"
      (is (magic/magic-effective? rules 'path [1] #{'path})))
    (testing "stable arguments do not hide a changing binding"
      (is (magic/magic-effective? rules 'path [0 1] #{'path})))))

(deftest mutual-recursion-retains-magic-propagation
  (let [rules '{even-path [[(even-path ?from ?to) (edge ?from ?to)]
                          [(even-path ?from ?to)
                           (edge ?from ?next) (odd-path ?next ?to)]]
                odd-path [[(odd-path ?from ?to)
                           (edge ?from ?next) (even-path ?next ?to)]]}]
    (is (magic/magic-effective? rules 'even-path [0] #{'even-path 'odd-path}))))

(deftest unrestricted-recursive-branches
  (let [steps '[[(step ?n ?v) [(ground 0) ?n] [(ground 0) ?v]]
                [(step ?n ?v) (step ?i ?s) [(< ?i 2)]
                 [(inc ?i) ?n] [(+ ?s 2) ?v]]
                [(step ?n ?v) (step ?i ?s) [(>= ?i 2)] [(< ?i 4)]
                 [(inc ?i) ?n] [(+ ?s 3) ?v]]]
        plan  (fn [program required]
                (magic/plan-magic-rewrite (rules/parse-rules program)
                                          'step [:b :f] '#{step} required))]
    (testing "binding the output position leaves both previous positions free"
      (doseq [program [steps (mapv #(into [(first %)] (reverse (rest %)))
                                   steps)]]
        (is (nil? (plan program #{})))
        (binding [rules/*compile-recursive-loops?* false
                  rules/*keep-temporal-intermediates* true]
          (is (= #{[1 2] [2 4] [3 7] [4 10]}
                 (d/q '[:find ?n ?v :in % [?n ...] :where (step ?n ?v)]
                      program [1 2 3 4]))))))
    (testing "a single recursive branch keeps the rewrite"
      (is (some? (plan (pop steps) #{})))
      (let [twice (conj (second steps) '(step ?j ?other))]
        (is (some? (plan [(first steps) twice] #{})))))
    (testing "inferred and declared inputs keep the rewrite"
      (is (some? (plan steps #{0})))
      (let [required (mapv #(assoc % 0 '(step [?n] ?v)) steps)]
        (is (some? (plan required #{})))))))

(deftest selective-recursive-branches
  (let [base  '[(path ?x ?y) [?x :edge ?y]]
        left  '[(path ?x ?y) (path ?z ?y) [?x :left ?z]]
        right '[(path ?x ?y) (path ?z ?y) [?x :right ?z]]
        edge  '[(path ?x ?y) [?x :edge ?z] (path ?z ?y)]
        plan  (fn [branches]
                (magic/plan-magic-rewrite {'path branches} 'path [:b :f]
                                          '#{path} #{}))]
    (is (nil? (plan [base left right])))
    (testing "calls on different sources read different relations"
      (is (some? (plan [base left (assoc right 1 '($other path ?z ?y))]))))
    (testing "even one narrowed call makes the rewrite a candidate"
      (is (some? (plan [base left right edge]))))))

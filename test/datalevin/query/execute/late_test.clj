(ns datalevin.query.execute.late-test
  (:require
   [clojure.test :refer [deftest is testing]]
   [datalevin.query.execute.late :as late]))

(deftest negation-waits-for-outer-bindings
  (let [bind-x   '[(str "Ann") ?x]
        other    '[(str "Bob") ?y]
        negation '(not [?e :name ?x] [?e :note ?local])
        explicit '(not-join [?e] [?e :name ?x])
        schedule #(late/sort-late-clauses '#{?e} {} %)]
    (testing "not can run as soon as its shared variables are bound"
      (is (= [bind-x negation other]
             (schedule [negation bind-x other]))))
    (testing "a disjunction can supply an outer binding"
      (let [branch '(or [(ground "Ann") ?x] [(ground "Bob") ?x])]
        (is (= [branch negation] (schedule [negation branch])))))
    (testing "not-join only waits for its declared keys"
      (is (= [explicit bind-x] (schedule [bind-x explicit]))))))

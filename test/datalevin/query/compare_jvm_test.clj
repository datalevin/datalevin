(ns datalevin.query.compare-jvm-test
  (:require
   [clojure.test :refer [deftest is]]
   [datalevin.query.compare-jvm :as jvm]
   [datalevin.query.execute.result :as result])
  (:import
   [java.util.function Predicate]))

(deftest primitive-path-predicates
  (let [cols '{?a 0 ?b 1}]
    (doseq [[op f] {'= = 'not= not= '< < '> > '<= <= '>= >=}
            [a b] [[Long/MIN_VALUE Long/MAX_VALUE] [3 -1] [0 0]]]
      (let [^Predicate p (jvm/path-predicate cols [[(list op '?b '?a)]])]
        (is (= (f b a) (.test p (long-array [a b]))))))
    (let [^Predicate p (jvm/path-predicate cols '[[(< 0 ?b)] [(not= ?a 2)]])]
      (is (.test p (long-array [1 2])))
      (is (not (.test p (long-array [1 0]))))
      (is (not (.test p (long-array [2 1])))))
    (doseq [checks '[[] [(< ?a 1.0)] [(< ?a ?b 3)] [(> ?a ?c)] [(= ?a nil)]]]
      (is (nil? (jvm/path-predicate cols (mapv vector checks)))))))

(deftest compiled-order
  (let [values [[nil 0] [3 4] [3 -2] [1.0 8] [1 7] [3 -2]]
        vars   '[?a ?b]
        keys   '[?a :asc ?b :desc]
        order  (result/prepare-order vars keys)
        checks (atom 0)
        checked (result/prepare-order vars keys {:check! #(swap! checks inc)})]
    (doseq [rows [values (mapv object-array values)]
            k    [nil 8192 2]]
      (let [expected (binding [result/*compile-order-min* nil]
                       (vec (order rows k 1)))]
        (binding [result/*compile-order-min* 0]
          (is (= expected (vec (order rows k 1))))
          (is (= expected (vec (result/order-result vars rows keys k 1))))
          (is (= expected (vec (checked rows k 1)))))))
    (is (< 6 @checks))))

(ns datalevin.query.source.common-test
  (:require
   [clojure.test :refer [deftest is testing]]
   [datalevin.query.source.common :refer [input-seeds schedule-operations]]))

(deftest schedule-dependent-operations
  (let [ops [{:requires #{:b} :columns #{:c}}
             {:requires #{:a} :columns #{:b}}
             {:requires #{:c} :columns #{}}]]
    (testing "a later producer unblocks earlier operations"
      (is (= [#{:a :b :c} [] #{}]
             (schedule-operations (constantly nil) #{:a} ops))))
    (testing "only missing inputs without producers need caller bindings"
      (let [[known pending missing]
            (schedule-operations (constantly nil) #{} ops)]
        (is (= [#{} ops #{:a :b :c}] [known pending missing]))
        (is (= #{:a} (input-seeds #{:a :b :c} pending missing)))))))

(deftest schedule-cyclic-operations
  (let [ops [{:requires #{:a} :columns #{:b}}
             {:requires #{:b} :columns #{:a}}]
        [_ pending missing]
        (schedule-operations (constantly nil) #{} ops)
        seeds (input-seeds #{:b :other} pending missing)]
    (is (= #{:b} seeds))
    (is (= [#{:a :b} [] #{}]
           (schedule-operations (constantly nil) seeds ops)))))

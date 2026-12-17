(ns datalevin.query.optimizer.plan-cost-test
  (:require
   [clojure.test :refer [deftest is]]
   [datalevin.query.optimizer.plan-cost :as cost]
   [datalevin.query.optimizer.range :as ranges]))

(deftest compound-range-predicate-cost
  (let [price (fn [forms]
                (cost/estimate-base-cost
                  {:mcount 1000}
                  [{:range [[[:closed "A"] [:open "D"]]]
                    :pred  (with-meta identity {::ranges/residuals forms})}]))
        a     '(like ?v "A%")
        b     '(like ?v "B%")
        c     '(like ?v "%200%")
        unit  (long (price [a]))]
    (is (= unit (price nil)))
    (is (= (* 2 unit) (price [(list 'or a b)])))
    (is (= (* 3 unit) (price [(list 'or a b) c])))))

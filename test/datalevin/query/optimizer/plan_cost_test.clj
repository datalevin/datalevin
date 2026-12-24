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

(deftest distinct-value-scan-prices-each-test-per-key
  (let [price (fn [forms]
                (cost/estimate-base-cost
                  {:mcount 10000}
                  [{:value-scan-keys 100
                    :pred (with-meta identity {::ranges/residuals forms})}]))
        a     '(like ?v "%a%")
        b     '(like ?v "%b%")
        c     '(like ?v "%c%")
        extra (- (long (price [a b])) (long (price [a])))]
    (is (pos? extra))
    (is (= extra (- (long (price [a b c])) (long (price [a b])))))))

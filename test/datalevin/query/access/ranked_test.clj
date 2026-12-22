(ns datalevin.query.access.ranked-test
  (:require
   [clojure.test :refer [deftest is testing]]
   [datalevin.query.access :as access]
   [datalevin.query.access.ranked :as ranked]))

(deftest ranked-cursor-respects-candidate-budget-across-resumes
  (let [calls   (atom 0)
        results (fn [_]
                  (swap! calls inc)
                  (map object-array [[:a 5] [:b 5] [:c 4]]))
        open    #(ranked/open-cursor {:options {:score-idx 1}}
                                     % results :score-idx)]
    (testing "no candidates means no search and no proof of exhaustion"
      (let [cursor (open {:max-candidates 0})
            batch  (access/next-batch cursor)]
        (is (empty? (:tuples batch)))
        (is (false? (:exhausted? batch)))
        (access/close-cursor cursor)
        (is (:exhausted? (access/next-batch cursor)))
        (is (zero? @calls))))
    (testing "a tie is certified only after its final result"
      (let [cursor (open {:batch-size 1})
            edge   (:frontier (access/next-batch cursor))]
        (access/close-cursor cursor)
        (is (nil? (:certificate edge)))
        (let [resumed (open {:resume edge :max-candidates 2})
              batch   (access/next-batch resumed)]
          (is (= [[:b 5]] (mapv vec (:tuples batch))))
          (is (= 5 (get-in batch [:frontier :certificate])))
          (is (= 1 (access/batch-work batch)))
          (is (empty? (:tuples (access/next-batch resumed))))
          (is (= 2 @calls))
          (access/close-cursor resumed))))))

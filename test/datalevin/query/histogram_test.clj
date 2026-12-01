(ns datalevin.query.histogram-test
  (:require [clojure.test :refer [deftest is]]
            [datalevin.core :as d]
            [datalevin.query :as q]
            [datalevin.query.cache :as cache]
            [datalevin.query.execute :as exe]
            [datalevin.query.optimizer.histogram :as h])
  (:import [datalevin.utl LRUCache]))

(deftest compact-statistics
  (let [counts (merge (zipmap (range 1 101) (repeat 1)) {0 100})
        c (h/summarize counts 4)
        r (fn [low high] (h/restriction c {:range [[low high]]}))]
    (is (= 200 (:n c)))
    (is (= 101 (:ndv c)))
    (is (= {0 100} (:mcv c)))
    (is (= 4 (count (:buckets c))))
    (is (= 100 (reduce + (map :rows (:buckets c)))))
    (is (== 1 (h/equality c 77)))
    (is (== 150 (r [:closed 0] [:closed 50])))
    (is (== 49 (r [:open 0] [:open 50])))
    (is (== 0 (r [:closed -10] [:closed -1])))
    (is (== 1 (r [:closed 4] [:closed 4]))))
  (let [a (h/summarize {:x 7 :y 1} 5)
        b (h/summarize {:x 3 :z 1} 5)]
    (is (== 21 (h/equijoin a b)))
    (is (== (h/equijoin a b) (h/equijoin b a)))
    (is (zero? (h/equijoin a (h/summarize {} 3)))))
  (let [a (h/summarize {1 8, 2 4, 3 1, 4 1} 2)
        b (h/summarize {1 5, 3 3, 4 2, 5 2} 2)]
    ;; One shared MCV, one unmatched MCV on each side, overlapping residuals.
    (is (== 51 (h/equijoin a b)))
    (is (== 51 (h/equijoin b a))))
  (let [s (h/summarize {"Acorn" 1 "Apple" 1 "Azure" 1} 1)]
    (is (< 0 (h/restriction s {:range [[[:closed "Acorn"] [:open "Apple"]]]}) 3))))

(deftest public-planner-uses-advisory-statistics
  (with-open [conn (d/create-conn nil {:l/v {:db/valueType :db.type/long}
                                       :r/v {:db/valueType :db.type/long}}
                                  {:background-sampling? false})]
    (d/transact! conn [{:db/id 1 :l/v 4} {:db/id 2 :l/v 4}
                       {:db/id 3 :r/v 4} {:db/id 4 :r/v 5}])
    (let [catalog (h/analyze @conn {:l {:anchor :l/v} :r {:anchor :r/v}} 10)
          query '[:find ?l ?r :where [?l :l/v ?k] [?r :r/v ?k]]
          caches (LRUCache. 32)]
      (binding [q/*cache?* false q/*plan-cache* caches]
        (let [view (h/with-estimator @conn catalog :histogram :synopsis)
              stages (get-in (exe/plan-context* (cache/parsed-q query) [view]) [:plan '$ 0])]
          (is (= 2 (:size (last stages))))
          (is (every? #(and (nil? (:sample %)) (nil? (:result %))) (mapcat :steps stages))))
        (doseq [base [:exact :histogram] joins [:one-hop :synopsis]]
          (is (= #{[1 3] [2 3]} (d/q query (h/with-estimator @conn catalog base joins)))))
        (let [new-row '[:find ?l :where [?l :l/v 9]]]
          (is (empty? (d/q new-row (h/with-estimator @conn catalog :histogram :synopsis))))
          (d/transact! conn [{:db/id 5 :l/v 9}])
          ;; Use the old catalog on the same open store. An unknown value of
          ;; a formerly complete domain still has to execute its index scan.
          (is (= #{[5]} (d/q new-row (h/with-estimator @conn catalog :histogram :synopsis)))))))))

(deftest collection-streams-the-complete-column
  (let [long-text (apply str (repeat 700 "x"))
        schema {:item/id {:db/valueType :db.type/long}
                :item/text {:db/valueType :db.type/string}}]
    (with-open [conn (d/create-conn nil schema {:background-sampling? false})]
      (d/transact! conn [{:item/id 1 :item/text long-text}
                         {:item/id 2 :item/text long-text}
                         {:item/id 3 :item/text (str long-text "y")}
                         {:item/id 4 :item/text "short"}
                         {:item/id 5}])
      (let [db @conn rel {:item {:anchor :item/id :columns [:item/text]}}
            c (h/analyze db rel 2)
            scan (frequencies (map :v (d/datoms db :ave :item/text)))]
        (is (= 5 (get-in c [:rows :item])))
        (let [pending (:db-after (d/with db [{:item/id 6 :item/text long-text}] {} true))]
          (is (= 3 (get-in (h/analyze pending rel 2) [:columns :item/text :mcv long-text]))))
        (is (= (h/summarize scan 2)
               (dissoc (h/column c :item/text) :relation :references)))))))

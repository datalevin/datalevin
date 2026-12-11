(ns datalevin.query.bound-limit-test
  (:require
   [clojure.test :refer [deftest is testing]]
   [datalevin.core :as d]))

(def ^:private schema
  {:edge {:db/valueType :db.type/ref
          :db/cardinality :db.cardinality/many}})

(def ^:private path-query
  '{:find [?to] :in [$ ?id]
    :where [[?id :edge ?a] [?a :edge ?b] [?b :edge ?c] [?to :edge ?c]]})

(deftest bound-window-collects-distinct-complete-rows
  (with-open [conn (d/create-conn nil schema)]
    (d/transact! conn
      (into [{:db/id 1 :edge [2 3 4]}
             {:db/id 2 :edge 5} {:db/id 3 :edge 5} {:db/id 4 :edge 6}
             {:db/id 5 :edge 7} {:db/id 6 :edge [7 8]}]
            (concat (map #(hash-map :db/id % :edge 7) (range 10 51))
                    (map #(hash-map :db/id % :edge 8) (range 51 61)))))
    (let [db       (d/db conn)
          expected (set (d/q path-query db 1))]
      (doseq [[limit offset] [[1 0] [3 1] [17 9] [58 6]]]
        (let [query (assoc path-query :limit limit :offset offset)
              plan  (d/explain {:run? true} query db 1)
              rows  (d/q query db 1)]
          (is (= :bound-limit (get-in plan [:executed-plan-alternative :kind])))
          (is (= (min limit (- (count expected) offset))
                 (count rows) (count (set rows))))
          (is (every? expected rows))))
      (testing "a literal can seed the first join"
        (let [query (-> path-query
                        (assoc :in '[$] :limit 4)
                        (assoc-in [:where 0 0] 1))
              plan  (d/explain {:run? true} query db)]
          (is (= :window-full (get-in plan [:bound-limit :status])))
          (is (= 4 (count (:result plan))))
          (is (every? expected (:result plan)))))
      (testing "prepared queries resolve the window for each input"
        (let [query (assoc path-query :in '[$ ?id ?offset ?limit]
                           :limit '?limit :offset '?offset)
              run   (d/prepare-q db query)]
          (is (= 11 (count (run [1 5 11]))))
          (is (empty? (run [2 0 3])))
          (is (= :bound-limit
                 (get-in (d/explain {} query db 1 5 11)
                         [:selected-plan-alternative :kind])))))
      (testing "reverse starts, exact matches, and transaction overlays"
        (let [query '[:find ?from :in $ ?to
                      :where [?from :edge ?to] [?from :edge 8] :limit 3]
              plan  (d/explain {:run? true} query db 7)
              steps (get-in plan [:bound-limit :steps])
              tx-db (:db-after (d/tx-data->simulated-report
                                 db [[:db/retract 6 :edge 8]]))]
          (is (= [:ave :eav] (mapv :index steps)))
          (is (:check? (last steps)))
          (is (= :exhausted (get-in plan [:bound-limit :status])))
          (is (= [[6]] (d/q query db 7)))
          (is (empty? (d/q query tx-db 7)))
          (is (nil? (:bound-limit (d/explain {} query tx-db 7))))))
      (testing "ordered limits still find the global first rows"
        (let [query (assoc path-query :limit 3 :order-by '[[?to :desc]])]
          (is (= [[60] [59] [58]] (d/q query db 1)))
          (is (nil? (:bound-limit (d/explain {} query db 1)))))))))

(deftest bound-window-falls-back-on-expensive-misses
  (with-open [conn (d/create-conn nil schema)]
    (d/transact! conn [{:db/id 1 :edge (vec (range 2 402))}
                       {:db/id 401 :edge 402}])
    (let [query '[:find ?b :in $ ?id
                  :where [?id :edge ?a] [?a :edge ?b] :limit 2]
          db    (d/db conn)
          plan  (d/explain {:run? true} query db 1)]
      (is (= :work-budget (get-in plan [:bound-limit :status])))
      (is (= [[402]] (d/q query db 1))))))

(ns datalevin.query.count-anchor-test
  (:require
   [clojure.test :refer [deftest is testing]]
   [datalevin.core :as d]
   [datalevin.query.cache :as cache]
   [datalevin.query.execute :as execute]
   [datalevin.query.optimizer.count-anchor :as anchor]
   [datalevin.query.plan :as plan]
   [datalevin.query.plan.count :as count-plan]))

(deftest counts-from-an-anchor-with-two-keys
  (let [schema {:owner/score  {:db/valueType :db.type/long}
                :post/owner   {:db/valueType :db.type/ref}
                :post/active  {:db/valueType :db.type/long}
                :comment/post {:db/valueType :db.type/ref}
                :comment/rank {:db/valueType :db.type/long}
                :vote/post    {:db/valueType :db.type/ref}
                :vote/owner   {:db/valueType :db.type/ref}
                :vote/active  {:db/valueType :db.type/long}
                :badge/owner  {:db/valueType :db.type/ref}
                :badge/rank   {:db/valueType :db.type/long}}
        query  '[:find ?p ?u ?c ?v ?b
                 :where [?p :post/owner ?u]
                 [?p :post/active 1]
                 [?u :owner/score ?score]
                 [(<= ?score 10)]
                 [?c :comment/post ?p]
                 [?c :comment/rank ?rank]
                 [(> ?rank 0)]
                 [(<= ?rank 1)]
                 [?v :vote/post ?p]
                 [?v :vote/active 1]
                 [?b :badge/owner ?u]
                 [?b :badge/rank 1]]]
    (with-open [^java.lang.AutoCloseable conn
                (d/create-conn nil schema {:background-sampling? false})]
      (d/transact! conn [{:db/id 1 :owner/score 3}
                         {:db/id 2 :owner/score 12}
                         {:db/id 10 :post/owner 1 :post/active 1}
                         {:db/id 11 :post/owner 1 :post/active 1}
                         {:db/id 12 :post/owner 2 :post/active 1}
                         {:db/id 13 :post/owner 1 :post/active 0}
                         {:db/id 20 :comment/post 10 :comment/rank 1}
                         {:db/id 21 :comment/post 10 :comment/rank 1}
                         {:db/id 22 :comment/post 11 :comment/rank 1}
                         {:db/id 23 :comment/post 12 :comment/rank 1}
                         {:db/id 24 :comment/post 13 :comment/rank 1}
                         {:db/id 25 :comment/post 10 :comment/rank 0}
                         {:db/id 30 :vote/post 10 :vote/owner 1 :vote/active 1}
                         {:db/id 31 :vote/post 10 :vote/owner 2 :vote/active 1}
                         {:db/id 32 :vote/post 10 :vote/owner 1 :vote/active 0}
                         {:db/id 33 :vote/post 12 :vote/owner 2 :vote/active 1}
                         {:db/id 34 :vote/post 13 :vote/owner 1 :vote/active 1}
                         {:db/id 40 :badge/owner 1 :badge/rank 1}
                         {:db/id 41 :badge/owner 1 :badge/rank 1}
                         {:db/id 42 :badge/owner 2 :badge/rank 1}
                         {:db/id 43 :badge/owner 1 :badge/rank 0}])
      (let [db     @conn
            choose (fn [parsed]
                     (let [{:keys [graph plan]}
                           (execute/plan-context*
                             parsed [db])
                           stages    (first (get plan '$))
                           steps     (vec (mapcat :steps stages))
                           estimates (into {} (map (fn [{:keys [steps]}]
                                                     [(:out (peek steps))
                                                      {:size 100
                                                       :cost 1000000}]))
                                           stages)]
                       (anchor/choose-plan db (get graph '$) steps estimates)))
            parsed (cache/parsed-q query)
            choice (choose parsed)]
        (is (= '[?p ?u] (:anchor choice)))
        (is (= 8 (count-plan/execute-anchored db choice plan/step-execute)))
        (is (= 8 (execute/count-plan* parsed [db]) (count (d/q query db))))
        (testing "each branch access preserves its checks and multiplicity"
          (is (every? :attr (:branches choice)))
          (doseq [access [{:access :scan}
                          {:access :key-scan}
                          {:access :probe :scan-cost Double/MAX_VALUE}
                          {:access :probe :scan-cost 0.0
                           :scan-access :key-scan}]]
            (is (= 8 (count-plan/execute-anchored
                       db (update choice :branches
                                  #(mapv (fn [branch] (merge branch access)) %))
                       plan/step-execute)))))
        (testing "a branch depending on both keys retains both join equalities"
          (let [query  (conj query '[?v :vote/owner ?u])
                parsed (cache/parsed-q query)]
            (is (nil? (choose parsed)))
            (is (= 4 (execute/count-plan* parsed [db])
                   (count (d/q query db))))))))))

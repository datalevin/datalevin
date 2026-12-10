(ns datalevin.query.count-bridge-test
  (:require
   [clojure.test :refer [deftest is testing]]
   [datalevin.core :as d]
   [datalevin.query.cache :as cache]
   [datalevin.query.execute :as execute]
   [datalevin.query.optimizer.count-bridge :as bridge]
   [datalevin.query.plan :as plan]
   [datalevin.query.plan.count :as count-plan]))

(deftest bridge-side-weight-must-fit-before-joining
  (let [fits?    #'bridge/side-count-fits?
        endpoint '?key
        leaves   '[?a ?b ?c]
        access   (fn [rows] {['?a endpoint] {:rows rows}})]
    ;; Without a posting count, each leaf can supply Integer/MAX_VALUE
    ;; rows. Two such counts times two still fit, but times three do not.
    (is (fits? (pop leaves) endpoint {}))
    (is (fits? leaves endpoint (access 2)))
    (is (false? (fits? leaves endpoint (access 3))))))

(deftest counts-on-both-sides-of-a-two-key-relation
  (let [schema (merge (zipmap [:vote/user :link/post :history/post :history/user
                               :comment/user :comment/post]
                              (repeat {:db/valueType :db.type/ref}))
                      (zipmap [:user/active :post/active :vote/active
                               :link/active
                               :history/active :comment/rank]
                              (repeat {:db/valueType :db.type/long})))
        query  '[:find ?u ?p ?v ?l ?h ?c
                 :where [?u :user/active 1] [?p :post/active 1]
                 [?v :vote/user ?u] [?v :vote/active 1]
                 [?l :link/post ?p] [?l :link/active 1]
                 [?h :history/post ?p] [?h :history/active 1]
                 [?c :comment/user ?u] [?c :comment/post ?p]
                 [?c :comment/rank ?rank]
                 [(< 0 ?rank 2)]]]
    (with-open [^java.lang.AutoCloseable conn
                (d/create-conn nil schema {:background-sampling? false})]
      (d/transact! conn [{:db/id 1 :user/active 1}
                         {:db/id 2 :user/active 1}
                         {:db/id 3 :user/active 0}
                         {:db/id 10 :post/active 1}
                         {:db/id 11 :post/active 1}
                         {:db/id 12 :post/active 0}
                         {:db/id 20 :vote/user 1 :vote/active 1}
                         {:db/id 21 :vote/user 1 :vote/active 1}
                         {:db/id 22 :vote/user 2 :vote/active 1}
                         {:db/id 23 :vote/user 3 :vote/active 1}
                         {:db/id 24 :vote/user 1 :vote/active 0}
                         {:db/id 30 :link/post 10 :link/active 1}
                         {:db/id 31 :link/post 10 :link/active 1}
                         {:db/id 32 :link/post 11 :link/active 1}
                         {:db/id 33 :link/post 12 :link/active 1}
                         {:db/id 40 :history/post 10 :history/user 1
                          :history/active 1}
                         {:db/id 41 :history/post 10 :history/user 2
                          :history/active 1}
                         {:db/id 42 :history/post 11 :history/user 1
                          :history/active 1}
                         {:db/id 43 :history/post 10 :history/user 1
                          :history/active 0}
                         {:db/id 44 :history/post 12 :history/user 1
                          :history/active 1}
                         {:db/id 50 :comment/user 1 :comment/post 10
                          :comment/rank 1}
                         {:db/id 51 :comment/user 1 :comment/post 10
                          :comment/rank 1}
                         {:db/id 52 :comment/user 2 :comment/post 10
                          :comment/rank 1}
                         {:db/id 53 :comment/user 1 :comment/post 11
                          :comment/rank 1}
                         {:db/id 54 :comment/user 3 :comment/post 10
                          :comment/rank 1}
                         {:db/id 55 :comment/user 1 :comment/post 12
                          :comment/rank 1}
                         {:db/id 56 :comment/user 1 :comment/post 10
                          :comment/rank 2}
                         {:db/id 57 :comment/user 1 :comment/rank 1}])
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
                       (bridge/choose-plan db (get graph '$) steps estimates
                                           nil)))
            parsed (cache/parsed-q query)
            choice (choose parsed)]
        (is (= #{:comment/user :comment/post}
               (set (map :attr (:directions choice)))))
        (doseq [other-index [0 1]]
          (is (= 22 (count-plan/execute-bridge
                      db (assoc-in choice [:directions other-index
                                           :posting-cost] Double/MAX_VALUE)
                      plan/step-execute))))
        (is (= 22 (execute/count-plan* parsed [db]) (count (d/q query db))))
        (testing "three independent leaves can share one endpoint"
          (let [query  (into '[:find ?l2] (next query))
                query  (conj query '[?l2 :link/post ?p] '[?l2 :link/active 1])
                parsed (cache/parsed-q query)
                choice (choose parsed)]
            (is (some? choice))
            (when choice
              (is (= 42 (count-plan/execute-bridge db choice
                                                   plan/step-execute))))
            (is (= 42 (execute/count-plan* parsed [db])
                   (count (d/q query db))))))
        (testing
          "an equality across the two sides prevents independent counting"
          (let [query  (conj query '[?h :history/user ?u])
                parsed (cache/parsed-q query)]
            (is (nil? (choose parsed)))
            (is (= 12 (execute/count-plan* parsed [db])
                   (count (d/q query db))))))))))

(ns datalevin.rules.order-test
  (:require
   [clojure.test :refer [deftest is testing]]
   [datalevin.core :as d]
   [datalevin.relation :as r]
   [datalevin.rules :as rules]
   [datalevin.rules.order :as order]))

(def ^:private seed '[(step ?i) [(ground 0) ?i]])
(def ^:private call '(step ?i))
(def ^:private advance '[(inc ?i) ?next])
(def ^:private pattern '[?next :value _])

(defn- delta [n]
  (r/relation! {'?i 0} (mapv #(object-array [%]) (range n))))

(deftest recursive-input-cost
  (with-open [conn (d/create-conn nil {} {:background-sampling? false})]
    (d/transact! conn [{:db/id 1 :value 1} {:db/id 2 :value 2}
                       {:db/id 4 :value 4}])
    (doseq [body [[pattern advance call] [call advance pattern]]]
      (let [program [seed (into '[(step ?next)] body)]
            context {:rules        (rules/parse-rules program)
                     :sources      {'$ @conn}
                     :current-rule 'step
                     :rule-rels    {'step (delta 1)}}
            plan    (order/plan-recursive-body body context)]
        (testing "the preceding step supplies the lookup key in either order"
          (is (= [call advance pattern] (order/reorder-clauses body context)))
          (is (= [call advance pattern] (plan context)))
          (binding [rules/*compile-recursive-loops?* false]
            (is (= #{[0] [1] [2]}
                   (d/q '[:find ?i :in $ % :where (step ?i)] @conn program)))))
        (testing "reuse the singleton order and adapt as the delta changes"
          (let [large (assoc-in context [:rule-rels 'step] (delta 32))
                small (assoc-in context [:rule-rels 'step] (delta 1))
                batch (order/plan-recursive-body body large)]
            (is (= pattern (first (order/reorder-clauses body large))))
            (is (= (order/reorder-clauses body large) (plan large)))
            (is (identical? (plan context) (plan small)))
            (is (= pattern (first (batch large))))
            (is (= [call advance pattern] (batch small)))))
        (testing "iteration sizes never become stable rule totals"
          (is (nil? (order/cached-rule-rel-size context call)))
          (is (= Long/MAX_VALUE
                 (order/estimate-clause-size
                   call (assoc context :current-rule 'other) #{})))
          (is (= 5 (order/estimate-clause-size
                     call (assoc-in context [:rule-totals 'step] (delta 5))
                     #{}))))))))

(deftest recursive-input-still-needs-required-arguments
  (let [program  '[[(walk [?r] ?i) [(identity ?r) ?i]]
                   [(walk [?r] ?i) (walk ?r ?j) [?j :edge ?i]]]
        rel      (r/relation! {'?r 0 '?i 1} [(object-array [1 1])])
        context  {:rules        (rules/parse-rules program)
                  :current-rule 'walk
                  :rule-rels    {'walk rel}}
        producer '[?r :root true]
        consumer '(walk ?r ?i)
        plan     (order/plan-recursive-body [consumer producer] context)
        seeded   (assoc context :rels [(r/relation! {'?r 0}
                                                     [(object-array [1])])])]
    (is (= [producer consumer]
           (order/reorder-clauses [consumer producer] context)))
    (is (= [producer consumer] (plan context)))
    (is (= [consumer producer] (plan seeded)))))

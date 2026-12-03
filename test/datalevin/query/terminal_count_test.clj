(ns datalevin.query.terminal-count-test
  (:require [clojure.test :refer [deftest is testing]]
            [datalevin.core :as d]
            [datalevin.query.plan :as plan]
            [datalevin.query.plan.terminal :as terminal])
  (:import [org.eclipse.collections.impl.list.mutable FastList]))

(deftest terminal-posting-count-preserves-multiplicity
  (let [schema {:row/parent {:db/valueType :db.type/ref}
                :row/value  {:db/valueType   :db.type/long
                             :db/cardinality :db.cardinality/many}
                :row/tag    {:db/valueType :db.type/long}}
        tuples (doto (FastList.)
                 (.add (object-array [1 101]))
                 (.add (object-array [1 102]))
                 (.add (object-array [2 201]))
                 (.add (object-array [4 401])))
        input  (plan/map->InitStep {:cols '[?key ?wanted] :result tuples})
        link   (plan/map->LinkStep {:type :_ref :index 0 :attr :row/parent
                                    :var '?row :cols '[?key ?wanted ?row]})
        merge  (plan/map->MergeScanStep
                 {:index 2 :attrs-v [[:row/value {:skip? false}]]})
        steps  [input link merge]]
    (with-open [conn (d/create-conn nil schema {:background-sampling? false})]
      (d/transact! conn [{:db/id 10 :row/parent 1 :row/value [101 102] :row/tag 1}
                         {:db/id 11 :row/parent 1}
                         {:db/id 12 :row/parent 2 :row/value [201 202]}
                         {:db/id 13 :row/parent 3 :row/value [301] :row/tag 1}])
      (let [database @conn]
        (testing "duplicate input keys multiply all qualified target datoms"
          (is (terminal/posting-count-plan database steps plan/step-type))
          (is (= 6 (plan/count-steps database steps))))
        (testing "projected scalar values can be reduced to presence"
          (let [steps (assoc-in steps [2 :attrs-v] [[:row/tag {:skip? false}]])]
            (is (= [[:row/tag {:skip? true}]]
                   (:attrs-v (terminal/posting-count-plan
                               database steps plan/step-type))))
            (is (= 2 (plan/count-steps database steps)))))
        (testing "tuple-dependent checks keep the original execution path"
          (let [steps (assoc-in steps [2 :attrs-v]
                                [[:row/value {:skip? true :fidx 1}]])]
            (is (nil? (terminal/posting-count-plan database steps plan/step-type)))
            (is (= 3 (plan/count-steps database steps)))))))))

(deftest terminal-hash-count-preserves-all-keys-and-multiplicity
  (let [left  (plan/map->InitStep
                {:cols '[?key ?group]
                 :result (doto (FastList.)
                           (.add (object-array [1 :a]))
                           (.add (object-array [1 :a]))
                           (.add (object-array [1 :b]))
                           (.add (object-array [2 :a])))})
        right (plan/map->InitStep
                {:cols '[?group ?key ?value]
                 :result (doto (FastList.)
                           (.add (object-array [:a 1 10]))
                           (.add (object-array [:a 1 11]))
                           (.add (object-array [:b 1 12]))
                           (.add (object-array [:a 3 13])))})
        join  (plan/map->HashJoinStep
                {:link {:type :_ref}
                 :in-cols (:cols left) :tgt-steps [right]
                 :in-size 4 :tgt-size 4})]
    (with-open [conn (d/create-conn nil nil {:background-sampling? false})]
      (let [database @conn]
        (is (= 5 (plan/count-steps database [left join])))
        (is (= 0 (plan/count-steps
                   database [left (assoc-in join [:tgt-steps 0 :result] (FastList.))])))))))

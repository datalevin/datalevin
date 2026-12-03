(ns datalevin.query.terminal-count-test
  (:require [clojure.test :refer [deftest is testing]]
            [datalevin.core :as d]
            [datalevin.query.optimizer.count :as count-optimizer]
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

(deftest independent-posting-count-chooses-access
  (let [schema {:row/left  {:db/valueType :db.type/ref}
                :row/right {:db/valueType :db.type/ref}
                :row/check {:db/valueType :db.type/long}}
        input  (plan/map->InitStep
                 {:out :input :cols '[?key]
                  :result (doto (FastList.)
                            (.add (object-array [1]))
                            (.add (object-array [1]))
                            (.add (object-array [2])))})
        left   (plan/map->LinkStep
                 {:type :_ref :index 0 :attr :row/left :var '?a :cols '[?key ?a]})
        check  (plan/map->MergeScanStep
                 {:out :left :cols '[?key ?a] :index 1
                  :attrs-v [[:row/check {:skip? true}]]})
        right  (plan/map->LinkStep
                 {:type :_ref :index 0 :attr :row/right :var '?b :cols '[?key ?a ?b]})
        last-check (assoc check :out :right :cols '[?key ?a ?b] :index 2)
        steps  [input left check right last-check]
        estimates (fn [n] {:input {:size n :cost n}
                           :left  {:size 500 :cost 10000}})]
    (with-open [^java.lang.AutoCloseable conn
                (d/create-conn nil schema {:background-sampling? false})]
      (d/transact!
        conn
        (into [{:db/id 10 :row/left 1 :row/check 1}
               {:db/id 11 :row/left 1}
               {:db/id 12 :row/left 2 :row/check 1}
               {:db/id 20 :row/right 1 :row/check 1}
               {:db/id 21 :row/right 1 :row/check 1}
               {:db/id 22 :row/right 2 :row/check 1}]
              (for [i (range 100 130)]
                {:db/id i :row/left i :row/right i :row/check 1})))
      (let [database @conn]
        (doseq [[n access] [[1 :indexed] [100 :dense]]]
          (let [costs (estimates n)
                choice (count-optimizer/choose-plan database steps costs plan/step-type)]
            (is (= [access access] (mapv :access (:branches choice))))
            (is (= :indexed
                   (:access (count-optimizer/refine-access
                              (first (:branches choice)) (:result input)))))
            (is (= 5 (plan/count-steps database steps costs)))))
        (testing "a dense prefix executes both full scans"
          (let [rows (FastList.)
                costs (estimates 30)]
            (doseq [i (range 100 130)]
              (.add rows (object-array [i])))
            (let [steps (assoc-in steps [0 :result] rows)
                  choice (count-optimizer/choose-plan
                           database steps costs plan/step-type)]
              (is (= [:dense :dense]
                     (mapv #(:access (count-optimizer/refine-access % rows))
                           (:branches choice))))
              (is (= 30 (plan/count-steps database steps costs))))))
        (testing "a later join that uses the expanded entity stays in order"
          (let [dependent (assoc-in steps [3 :index] 1)
                choice (count-optimizer/choose-plan
                         database dependent (estimates 100) plan/step-type)]
            (is (= [:dense] (mapv :access (:branches choice))))
            (is (= 0 (plan/count-steps database dependent (estimates 100))))))))))

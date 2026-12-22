(ns datalevin.query.optimizer.schedule-test
  (:require
   [clojure.test :refer [deftest is]]
   [datalevin.query.optimizer.plan-build.scan :as scan]
   [datalevin.query.optimizer.schedule :as schedule]
   [datalevin.query.plan.physical-ir :as ir]))

(deftest only-a-matching-prefix-can-consume-clauses
  (let [clauses  '[[?e :tag ?x] [?e :n ?n] [(< 0 ?n)] [(< ?n 5)]]
        prefix   (fn [kind idxs]
                   {:kind kind :entity '?e :selected-idxs idxs
                    :selected-clauses (mapv clauses idxs)})
        base     (prefix :bound-pattern [0])
        span     (prefix :indexed-range [1 2 3])
        prices   (atom [])
        price    (fn [producer]
                   (swap! prices conj (:entity producer))
                   {:size 1 :cost (if (= producer base) 15 2)})
        plan     (fn [rival]
                   (schedule/choose '?e clauses [base rival] price))
        winner   (get-in (plan span) [:selected :plan])
        program  (:physical-ir winner)]
    (is (= :indexed-range (:kernel winner)))
    (is (= [1 2 3] (:idxs winner)))
    (doseq [indices [[1 2] [0 2 3] [1 1 3] [1 2 4]]]
      (is (nil? (ir/analyze (assoc-in program [:operators 0 :clauses]
                                      indices)))))
    (let [retry (plan (assoc span :selected-idxs [1 3 2]))]
      (is (= :bound-pattern (get-in retry [:selected :plan :kernel])))
      (is (= :unsupported-lowering (get-in retry [:rejected 0 :reason]))))
    (let [retry (plan (assoc span :entity '?other))]
      (is (= :bound-pattern (get-in retry [:selected :plan :kernel])))
      (is (= :unsatisfied-properties (get-in retry [:rejected 0 :reason])))
      (is (every? #{'?e} @prices)))))

(deftest equal-clauses-cannot-exchange-positions
  (let [clause '[?e :x ?v]
        choice {:kind :resolve-clause :selected-idxs [0]
                :selected-clauses [clause]
                :candidate {:idx 1 :clause clause}}]
    (is (nil? (schedule/choose nil [clause clause] [choice]
                               (constantly {:cost 1 :size 1}))))))

(deftest deferred-scan-binds-the-remaining-clause-position
  (let [node   {:bound [{:attr :id :count 10}]
                :free  [{:attr :x :count 7} {:attr :y :count 7}]}
        before (scan/recount-node node '?e)
        after  (scan/recount-node (update before :free pop) '?e)
        empty  (scan/recount-node {} '?e)]
    (is (= [:free 1] (:mpath before)))
    (is (= [:free 0] (:mpath after)))
    (is (= 7 (:mcount before) (:mcount after)))
    (is (nil? (:mpath empty)))))

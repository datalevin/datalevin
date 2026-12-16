(ns datalevin.query.tuple-pipeline-test
  (:require
   [clojure.test :refer [deftest is testing use-fixtures]]
   [datalevin.constants :as c]
   [datalevin.core :as d]
   [datalevin.query.execute :as execute]
   [datalevin.query.optimizer.tuple-pipeline :as opt]
   [datalevin.query.plan :as plan]
   [datalevin.query.plan.physical-ir :as ir])
  (:import
   [datalevin.query.execute IProjectedDistinctSink]))

(def ^:dynamic *database* nil)

(use-fixtures :once
  (fn [run]
    (with-open [conn (d/create-conn nil
                       {:seed  {:db/valueType :db.type/long}
                        :extra {:db/valueType :db.type/long}
                        :score {:db/valueType :db.type/long}
                        :tags  {:db/valueType   :db.type/long
                                :db/cardinality :db.cardinality/many}}
                       {:background-sampling? false})]
      (d/transact! conn [{:db/id 1 :seed 1 :extra 4 :score 9 :tags [1 2]}
                         {:db/id 2 :seed 1 :extra 5 :score 9 :tags [3]}
                         {:db/id 3 :seed 1 :extra 2 :score 7 :tags [4]}
                         {:db/id 4 :seed 1 :score 10}])
      (binding [*database* @conn] (run)))))

(defn- lookup [attr cols]
  (plan/map->MergeScanStep
    {:index 0 :attrs-v [[attr {:skip? false}]] :cols cols}))

(def ^:private init
  (plan/map->InitStep '{:attr :seed :vars [?e ?seed] :cols [?e ?seed]}))

(def ^:private columns '[?e ?seed ?x ?s])

(def ^:private prefix
  [init (lookup :extra '[?e ?seed ?x]) (lookup :score columns)])

(defn- predicate [clause]
  (plan/map->TuplePredicateStep {:clause clause :cols columns}))

(defn- project [variables]
  (plan/map->ProjectDistinctStep
    {:in-cols columns :variables variables :cols variables}))

(defn- run-steps [steps enabled?]
  (let [trace (volatile! {})
        rel   (binding [opt/*enabled?*              enabled?
                        plan/*explain*              trace
                        plan/*intermediate-counts?* false]
                (plan/execute-steps nil *database* steps))]
    [(mapv vec (:tuples rel)) (first (:tuple-pipelines @trace))]))

(deftest scalar-and-distinct-pipeline
  (doseq [batch [0 2 100]]
    (binding [c/query-pipe-batch-size batch]
      (let [steps (conj prefix (predicate '[(< 7 ?s)])
                        (predicate '[(> ?s ?e)]) (project '[?s]))
            [rows region] (run-steps steps true)
            plan          (:physical-ir region)]
        (is (= [[9]] rows (first (run-steps steps false))))
        (is (= [[2 6]] (:fused region)))
        (is (= [3] (:pushed-filters region)))
        (is (:pruned? region))
        (is (= false (get-in plan [:input :value?])))
        (is (true? (get-in plan [:operators 0 :fields 0 1 :skip?])))
        (is (= [:bound 1] (get-in plan [:operators 2 :args])))
        (is (= [1 0] (get-in plan [:operators 3 :args])))
        (is (= [1] (get-in plan [:operators 4 :outputs])))
        (is (= 1 (:width (ir/analyze plan)))))
      (testing "variadic comparisons, multi-column output and no matches"
        (doseq [[clause expected] [['[(< 7 ?s 10)] [[9 1]]]
                                   ['[(> ?s 15)] []]]]
          (let [steps (conj prefix (predicate clause) (project '[?s ?seed]))]
            (is (= expected (first (run-steps steps true))
                   (first (run-steps steps false))))))))))

(deftest preserve-layout-and-multiplicity
  (testing "cached rows retain their old positions"
    (let [cached (assoc-in prefix [1 :result] [(object-array [1 1 4])])
          [rows region] (run-steps (conj cached (project '[?s])) true)]
      (is (= [[9]] rows))
      (is (not (:pruned? region)))))
  (testing "discarded many-valued fields keep every matching row"
    (let [steps (assoc prefix 1 (lookup :tags '[?e ?seed ?x]))
          steps (conj steps (project '[?s]))
          [rows region] (run-steps steps true)]
      (is (= [[9] [7]] rows (first (run-steps steps false))))
      (is (false? (get-in region
                          [:physical-ir :operators 0 :fields 0 1 :skip?])))))
  (testing "a plain tuple sink retains the full prefix"
    (is (= [[1 1 4 9] [2 1 5 9] [3 1 2 7]]
           (first (run-steps prefix true))))))

(deftest terminal-remapping
  (let [sink-ir {:op :project-distinct :outputs [3 3]}
        trace   (volatile! {})
        {:keys [sink]} (#'execute/projected-distinct-sink sink-ir)]
    (binding [plan/*explain* trace
              plan/*intermediate-counts?* false]
      (plan/execute-steps-into nil *database* prefix sink '[?s ?s] sink-ir))
    (is (= [1 1] (get-in @trace [:tuple-pipelines 0 :physical-ir
                                 :sink :outputs])))
    (is (= #{[7 7] [9 9]} (set (.finishResult ^IProjectedDistinctSink sink))))))

(deftest physical-slot-dependencies
  (let [schema {:dead {:db/aid 1}
                :key  {:db/aid 2}}
        ops    [{:op :ave-scan :attribute :dead :bounds :all
                 :value? true :predicate? false}
                {:op :eav-lookup :entity 0
                 :fields [[:dead {:skip? false}] [:key {:skip? false}]]}
                {:op :ave-lookup :attribute :ref :value 3 :entity :append
                 :guard {:attribute :guard :value 2}}
                {:op :eav-lookup :entity 4
                 :fields [[:key {:skip? true :fidx 3}]]}
                {:op :ave-lookup :attribute :ref :value 3 :entity 4}]
        steps  (vec (repeat (count ops) {}))
        sink   {:op :project-distinct :outputs [4 0 4]}
        [inst output] (opt/narrow schema ops steps 0 sink)]
    (is (= [3 0 3] (:outputs output)))
    (is (= 2 (get-in inst [2 :value])))
    (is (= 1 (get-in inst [2 :guard :value])))
    (is (= 2 (get-in inst [3 :fields 0 1 :fidx])))
    (is (= 3 (get-in inst [4 :entity])))
    (is (= 4 (:width (ir/analyze {:input (first inst)
                                  :operators (subvec inst 1)
                                  :sink output}))))
    (is (nil? (opt/narrow schema ops (assoc steps 3 {:result []}) 0 sink)))))

(deftest retain-bound-filters
  (let [restricted (assoc-in prefix [2 :attrs-v 0 1 :pred] odd?)
        cached     (assoc-in prefix [2 :result] [(object-array [1 1 4 9])])]
    (doseq [input [restricted cached]]
      (let [steps         (conj input (predicate '[(> ?s 9)]))
            [rows region] (run-steps steps true)]
        (is (= [] rows (first (run-steps steps false))))
        (is (nil? (:pushed-filters region)))))))

(ns datalevin.query.index-ir-test
  (:require
   [clojure.edn :as edn]
   [clojure.test :refer [deftest is testing]]
   [datalevin.constants :as c]
   [datalevin.core :as d]
   [datalevin.pipe :as pipe]
   [datalevin.query.access :as access]
   [datalevin.query.access.ave :as ave]
   [datalevin.query.execute.pipeline :as pipeline]
   [datalevin.query.plan :as plan]
   [datalevin.query.plan.index-ir :as index]
   [datalevin.query.plan.physical-ir :as ir]
   [datalevin.query.plan.tuples :as tuples])
  (:import
   [org.eclipse.collections.impl.list.mutable FastList]))

(def ^:private schema
  {:score {:db/valueType :db.type/long}
   :ref   {:db/valueType :db.type/ref}
   :flag  {:db/valueType :db.type/boolean}})

(defn- check-steps [db steps expected]
  (let [physical (plan/index-program steps)
        run      #(plan/step-execute %2 db %1)
        stream   (fn [src step]
                   (let [out (FastList.)]
                     (plan/step-execute-pipe
                       step db (when src (pipe/list-tuple-pipe src)) out)
                     (pipe/remove-end-scan out)))]
    (is (= physical (edn/read-string (pr-str physical))))
    (is (= :index-tuples (:kernel (ir/analyze physical))))
    (doseq [f [run stream]]
      (is (= expected (mapv vec (reduce f nil steps)))))
    physical))

(deftest tuple-index-instructions
  (with-open [conn (d/create-conn nil schema {:background-sampling? false})]
    (d/transact! conn [{:db/id 1 :score 7 :flag false}
                       {:db/id 2 :score 8 :ref 1}
                       {:db/id 3 :score 9 :ref 1}])
    (let [db     @conn
          init   (plan/map->InitStep '{:attr :flag :val false :vars [?e]})
          link   (plan/map->LinkStep '{:attr :ref :index 0 :var ?child})
          lookup (plan/map->MergeScanStep
                   {:index 1 :attrs-v [[:score {:pred even? :skip? false}]]})
          steps  [init link lookup]
          ir     (check-steps db steps [[1 2 8]])]
      (is (= :equal (get-in ir [:input :bounds])))
      (is (= [:ave-lookup :eav-lookup] (mapv :op (:operators ir))))
      (is (= 3 (:width (ir/analyze ir))))
      (is (nil? (ir/analyze (assoc-in ir [:operators 1 :entity] 2))))
      (is (nil? (ir/analyze (assoc-in ir [:operators 0 :value] 1))))
      (testing "predicates bind per invocation"
        (let [odd (assoc-in lookup [:attrs-v 0 1 :pred] odd?)]
          (is (= ir (check-steps db [init link odd] [[1 3 9]])))))
      (testing "known entity, false value and inclusive endpoints"
        (let [known (assoc init :know-e? true :vars [1])]
          (check-steps db [known] [[1]])
          (check-steps db [(assoc known :val true)] [])
          (check-steps db [(assoc known :vars '[1 ?f] :val nil)] [[1 false]]))
        (check-steps db [(plan/map->InitStep
                           '{:attr :score :vars [?e ?v]
                             :range [[[:closed 8] [:closed 9]]]})]
                     [[2 8] [3 9]]))
      (testing "the conventional plan retains both explain formats"
        (let [query '[:find ?e ?s :where [?e :flag false] [?e :score ?s]]
              ex    (d/explain {:run? true} query db)
              p     (-> ex :plan vals first first first)]
          (is (= #{[1 7]} (set (:result ex))))
          (is (every? string? (:steps p)))
          (is (= :index-tuples (:kernel (ir/analyze (:physical-ir p)))))))
      (testing "the cursor uses the same direction as its frontier"
        (let [path (ave/ordered-path db :score :desc 9)
              ir   (:physical-ir (access/plan-summary {:path path}))
              work (access/access-work 2)
              cur  (access/open-access path nil work db)]
          (try
            (is (= :ave-cursor (:kernel (ir/analyze ir))))
            (is (= [[3 9] [2 8]] (mapv vec (:tuples (access/next-batch cur)))))
            (is (= [[1 7]] (mapv vec (:tuples (access/next-batch cur)))))
            (finally (access/close-cursor cur))))))))

(deftest index-schema-binding
  (let [spec  (assoc-in schema [:score :db/aid] 1)
        sink  {:op :group-aggregate :outputs [[:count-distinct 0]]}
        plan  (index/counts spec :score sink)
        bind  #(pipeline/prepare-index plan %)]
    (is (= :distinct-keys (:kernel (bind spec))))
    (is (nil? (bind (assoc-in spec [:score :db/valueType] :db.type/ref))))
    (is (nil? (bind (assoc-in spec [:score :db/noindex] true))))
    (is (nil? (bind (assoc-in spec [:score :db/cardinality]
                              :db.cardinality/many))))
    (is (nil? (ir/analyze (assoc-in plan [:input :bounds] [5 9]))))
    (is (nil? (ir/analyze (assoc-in plan [:sink :outputs 0 1] 1))))))

(defn- run-component [db steps enabled?]
  (let [context (plan/make-context nil true)
        trace   (volatile! {})
        rows    (binding [plan/*explain*    trace
                          tuples/*enabled?* enabled?]
                  (:tuples (plan/execute-steps context db steps)))]
    {:rows     (mapv vec rows)
     :counts   (mapv #(get-in @(:intermediates context) [% :tuples-count])
                     (range (count steps)))
     :programs (:tuple-pipelines @trace)}))

(deftest compose-tuple-programs
  (with-open [conn (d/create-conn nil schema {:background-sampling? false})]
    (d/transact! conn [{:db/id 1 :score 7 :flag false}
                       {:db/id 2 :score 8 :ref 1}
                       {:db/id 3 :score 9 :ref 1}])
    (let [db    @conn
          steps [(plan/map->InitStep
                   '{:attr :flag :val false :vars [?e] :cols [?e] :out 0})
                 (plan/map->LinkStep
                   '{:attr :ref :index 0 :var ?c :cols [?e ?c] :out 1})
                 (plan/map->MergeScanStep
                   '{:index 1 :attrs-v [[:score {:skip? false}]]
                     :cols [?e ?c ?s] :out 2})
                 (plan/map->TuplePredicateStep
                   '{:clause [(> ?s 7)] :cols [?e ?c ?s] :out 3})
                 (plan/map->ProjectDistinctStep
                   '{:in-cols [?e ?c ?s] :variables [?e] :cols [?e] :out 4})
                 (plan/map->MergeScanStep
                   '{:index 0 :attrs-v [[:score {:skip? false}]]
                     :cols [?e ?s] :out 5})]
          check (fn [steps counts]
                  (let [expected {:rows [[1 7]] :counts counts}
                        actual   (run-component db steps true)]
                    (is (= expected (dissoc actual :programs)
                           (dissoc (run-component db steps false) :programs)))
                    (:programs actual)))]
      (testing "projection resets the input layout of the next lookup"
        (let [regions (check steps [1 2 2 2 1 1])
              plan    (plan/index-program steps)]
          (is (= [{:start 0 :end 6 :physical-ir plan}] regions))
          (is (= plan (edn/read-string (pr-str plan))))
          (is (= [2 :bound] (get-in plan [:operators 2 :args])))
          (is (= 2 (:width (ir/analyze plan))))
          (doseq [[path invalid] [[[:operators 2 :args] [3 :bound]]
                                  [[:operators 3 :outputs] [0 0]]
                                  [[:operators 4 :entity] 1]
                                  [[:sink] {:op :project-distinct
                                            :outputs [2]}]]]
            (is (nil? (ir/analyze (assoc-in plan path invalid)))))))
      (testing "literal values stay local to this execution"
        (let [other (assoc-in steps [3 :clause] '[(> ?s 8)])]
          (is (= (plan/index-program steps)
                 (:physical-ir (first (check other [1 2 2 1 1 1])))))))
      (testing "partition and pipe schedules preserve global distinctness"
        (doseq [partition? [false true]]
          (binding [c/query-partitioned-execution?   partition?
                    c/query-partition-min-input-size 1
                    c/query-partition-target-size    1
                    c/query-partition-min-step-count 1]
            (is (= (plan/index-program steps)
                   (:physical-ir (first (check steps [1 2 2 2 1 1]))))))))
      (testing "a failed check rejects the region before any binding"
        (let [bad   (assoc-in steps [5 :index] 1)
              trace (volatile! [])]
          (is (= bad (tuples/prepare bad plan/step-type {:op :tuples}
                                     vector trace)))
          (is (empty? @trace))))
      (testing "an opaque step separates two independently valid programs"
        (let [mixed   (assoc-in steps [3 :clause] '[(even? ?s)])
              regions (check mixed [1 2 2 1 1 1])]
          (is (nil? (plan/index-program mixed)))
          (is (= [[0 3] [4 6]] (mapv (juxt :start :end) regions)))
          (is (= {:op :tuple-input :width 3}
                 (get-in regions [1 :physical-ir :input])))
          (is (every? (comp ir/analyze :physical-ir) regions))))
      (testing "the result collector can repeat an output slot"
        (let [query '[:find ?s ?s :where [?e :score ?s]]
              ex    (d/explain {:run? true} query db)
              plan  (get-in ex [:tuple-pipelines 0 :physical-ir])]
          (is (= #{[7 7] [8 8] [9 9]} (set (:result ex))))
          (is (= {:op :project-distinct :outputs [1 1]} (:sink plan)))
          (is (= :index-tuples (:kernel (ir/analyze plan)))))))))

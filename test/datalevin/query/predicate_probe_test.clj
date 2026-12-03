(ns datalevin.query.predicate-probe-test
  (:require [clojure.test :refer [deftest is testing use-fixtures]]
            [datalevin.core :as d]
            [datalevin.pipe :as pipe]
            [datalevin.query.optimizer.predicate-probe :as probe]
            [datalevin.query.plan :as p])
  (:import [org.eclipse.collections.impl.list.mutable FastList]))

(def ^:dynamic *database* nil)

(use-fixtures :once
  (fn [run]
    (let [schema {:row/flag {:db/valueType :db.type/boolean}
                  :target/key {:db/valueType :db.type/ref}
                  :target/value {:db/valueType :db.type/long}}
          data (concat [(d/datom 1 :row/flag false)]
                       (for [i (range 10 510)] (d/datom i :target/key (if (< (long i) 12) 1 2)))
                       ;; One target with the right reference lacks the init value.
                       (for [i (range 11 510)] (d/datom i :target/value 7)))
          database (d/init-db data nil schema {:background-sampling? false})]
      (try (binding [*database* database] (run))
           (finally (d/close-db database))))))

(defn- trace [pred]
  (let [root (p/map->InitStep {:cols '[?e] :sample (vec (repeat 512 (object-array [1])))
                               :mcount 200000})
        checks (p/map->MergeScanStep
                 {:index 0 :attrs-v [[:target/value {:skip? true}]
                                     [:row/flag {:pred pred :constant-pred? true :skip? true}]]})
        target [(p/map->InitStep {:attr :target/value :vars '[?t ?v] :cols '[?t #{:target/value ?v}]
                                  :mcount 499})
                (p/map->MergeScanStep {:index 0 :attrs-v [[:target/key {:skip? false}]]
                                       :cols '[?t #{:target/value ?v} #{:target/key ?k}]})]
        join (p/map->HashJoinStep {:link {:type :_ref :attr :target/key :tgt '?t}
                                   :link-e '?k :in-cols '[?k ?v] :in-size 30000
                                   :tgt-size 1000000 :tgt-steps target})]
    [{:size 10000 :steps [root checks]}
     {:size 30000 :steps [(p/map->LinkStep {:type :val-eq})]}
     {:steps [join]}]))

(def marker [2 :steps 0 :tgt-steps 0 :predicate-probe])

(deftest ordered-reads-and-single-final-look
  (binding [probe/*budget* (volatile! 2048)]
    (let [t (trace true?)
          planned (probe/select-target *database* t)]
      ;; The rejecting predicate ran before the missing presence-only attribute.
      (is (= {:hits 0 :samples 512 :lookups 512}
             (select-keys (get-in planned marker) [:hits :samples :lookups])))
      (is (= 1536 @probe/*budget*))
      (testing "unmarked predicates are never invoked by the planner"
        (let [unsafe (-> t (assoc-in [0 :steps 1 :attrs-v 1 1]
                                     {:pred (fn [_] (throw (Exception.))) :skip? true}))]
          (is (identical? unsafe (probe/select-target *database* unsafe)))
          (is (= 1536 @probe/*budget*))))
      (testing "an unreachable cutoff skips every lookup"
        (let [tiny (assoc-in t [0 :steps 0 :mcount] 1000000000)]
          (is (identical? tiny (probe/select-target *database* tiny)))
          (is (= 1536 @probe/*budget*))))
      (testing "frequent hits keep the scan after the final look"
        (let [passing (assoc-in t [0 :steps 1 :attrs-v]
                                [[:row/flag {:pred false? :constant-pred? true :skip? true}]])]
          (is (identical? passing (probe/select-target *database* passing)))
          (is (= 1024 @probe/*budget*))))
      (testing "an incomplete row consumes the last read and retains the incumbent"
        (vreset! probe/*budget* 513)
        (let [two-reads (trace false?)]
          (is (identical? two-reads (probe/select-target *database* two-reads)))
          (is (zero? @probe/*budget*))
          (is (identical? t (probe/select-target *database* t))))))))

(deftest indexed-sip-preserves-the-join
  (let [t (trace true?)
        plain (get-in t [2 :steps 0])
        indexed (binding [probe/*budget* (probe/query-budget)]
                  (get-in (probe/select-target *database* t) [2 :steps 0]))]
    (doseq [pipeline? [false true]
            ;; Sparse posting, dense posting, missing posting, rejected shared
            ;; value, and repeated incoming keys exercise both access paths.
            [rows expected] [[[[1 7] [1 7] [1 9] [999 7]] 2] [[[2 7]] 498]]]
      (let [input (FastList. ^java.util.Collection (mapv object-array rows))
            execute (fn [step]
                      (let [out (if pipeline?
                                  (let [out (FastList.)]
                                    (p/step-execute-pipe step *database* (pipe/list-tuple-pipe input) out)
                                    out)
                                  (p/step-execute step *database* input))]
                        (frequencies (map vec out))))
            reference (execute plain)]
        (is (= expected (reduce + (vals reference))))
        (is (= reference (execute indexed)))))))

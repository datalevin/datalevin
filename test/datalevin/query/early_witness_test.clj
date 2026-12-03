(ns datalevin.query.early-witness-test
  (:require [clojure.test :refer [deftest is use-fixtures]]
            [datalevin.core :as d]
            [datalevin.parser :as dp]
            [datalevin.query.optimizer.early-witness :as witness]
            [datalevin.query.optimizer.plan-build.filters :as filters]
            [datalevin.query.plan :as p]
            [datalevin.storage :as storage])
  (:import [org.eclipse.collections.impl.list.mutable FastList]))

(def ^:private query
  '[:find (min ?x) :where [?k :tag true] [?x :item/key ?k]
    [?w :w/key ?k] [?w :w/ref ?r] [?r :active true]])

(defn- link [attr var index cols]
  (p/map->LinkStep {:type :val-eq :attr attr :var var :index index :cols cols}))

(defn- lookup [attr opts index cols]
  (p/map->MergeScanStep {:attrs-v [[attr opts]] :index index :cols cols}))

;; Fix the cost estimates and tuple layouts to exercise the placement decision
;; independently of sampling and the join enumerator.
(def ^:private stages
  [{:steps [(p/map->InitStep {:cols '[?k]})] :size 2 :cost 2}
   {:steps [(link :item/key '?x 0 '[?k ?x])] :size 1000 :cost 2000}
   {:steps [(link :w/key '?w 0 '[?k ?x ?w])
            (lookup :w/ref {:skip? false} 2 '[?k ?x ?w ?r])] :size 2000 :cost 40000}
   {:steps [(lookup :active {:pred true? :skip? true :constant-pred? true}
                    3 '[?k ?x ?w ?r])] :size 2000 :cost 60000}])

(defn- placement [plans query]
  (let [parsed (dp/parse-query query)
        required (filters/required-plan-vars {:parsed-q parsed} '$)]
    (witness/place plans required parsed)))

(deftest move-only-a-private-cost-effective-witness
  (let [placed (placement stages query)
        semi (get-in placed [0 :steps 1])]
    (is (= [:init :semi-join :link] (mapv p/step-type (mapcat :steps placed))))
    (is (= [0 1 2] (mapv :index (:join-steps semi))))
    (is (= [0] (:key-indices semi))))
  (let [forms (rest (drop-while #(not= :where %) query))]
    (doseq [find-form ['[:find (min ?r) :where] '[:find (min ?x) :with ?w :where]
                       '[:find (count ?x) :where] '[:find (min 2 ?x) :where]]]
      (is (nil? (placement stages (into find-form forms))))))
  (doseq [plans [(assoc-in stages [0 :size] 1000)
                 (assoc-in stages [3 :cost] 2001)
                 (assoc-in stages [2 :steps 1 :attrs-v 0 1 :fidx] 1)]]
    (is (nil? (placement plans query)))))

(def ^:dynamic *database* nil)

(use-fixtures :once
  (fn [run]
    (let [facts [[10 :w/key 1] [10 :w/ref 21] [11 :w/key 1] [11 :w/ref 22]
                 [12 :w/key 2] [12 :w/ref 23] [21 :active true]
                 [22 :active true] [23 :active false]]
          database (d/init-db (map #(apply d/datom %) facts) nil
                              {:w/key {:db/valueType :db.type/ref}
                               :w/ref {:db/valueType :db.type/ref}
                               :active {:db/valueType :db.type/boolean}})]
      (try (binding [*database* database] (run))
           (finally (d/close-db database))))))

(deftest preserve-input-multiplicity-across-the-witness-chain
  (let [semi (get-in (placement stages query) [0 :steps 1])
        input (FastList. (mapv #(object-array [%]) [1 1 2 3]))]
    (doseq [parallel? [false true]]
      (binding [storage/*parallel-list-scan?* parallel?]
        (is (= [[1] [1]] (mapv vec (p/step-execute semi *database* input))))))))

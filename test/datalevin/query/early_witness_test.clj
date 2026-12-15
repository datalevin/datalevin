(ns datalevin.query.early-witness-test
  (:require
   [clojure.test :refer [deftest is use-fixtures]]
   [datalevin.constants :as c]
   [datalevin.core :as d]
   [datalevin.parser :as dp]
   [datalevin.query :as q]
   [datalevin.query.cache :as cache]
   [datalevin.query.execute.fused-aggregate :as fused]
   [datalevin.pipe :as pipe]
   [datalevin.query.optimizer.early-witness :as witness]
   [datalevin.query.optimizer.plan-build.filters :as filters]
   [datalevin.query.plan :as p]
   [datalevin.query.plan.semi-join :as semi-join]
   [datalevin.storage :as storage])
  (:import
   [datalevin.utl QueryKey$KeyAccumulator]
   [java.util Collection]
   [org.eclipse.collections.impl.list.mutable FastList]))

(def ^:private query
  '[:find (min ?x) :where [?k :tag true] [?x :item/key ?k]
    [?w :w/key ?k] [?w :w/ref ?r] [?r :active true]])

(defn- link [attr var index cols]
  (p/map->LinkStep {:type :_ref :attr attr :var var :index index :cols cols}))

(defn- lookup [attr opts index cols]
  (p/map->MergeScanStep {:attrs-v [[attr opts]] :index index :cols cols}))

;; Fix the cost estimates and tuple layouts to exercise the placement decision
;; independently of sampling and the join enumerator.
(def ^:private stages
  [{:steps [(p/map->InitStep {:attr :tag :val true :vars '[?k] :cols '[?k]})]
    :size 3 :cost 2}
   {:steps [(link :item/key '?x 0 '[?k ?x])] :size 1000 :cost 2000}
   {:steps [(link :w/key '?w 0 '[?k ?x ?w])
            (lookup :w/ref {:skip? false} 2 '[?k ?x ?w ?r])] :size 2000
    :cost 40000}
   {:steps [(lookup :active {:pred true? :skip? true :constant-pred? true
                             :constant-value true}
                    3 '[?k ?x ?w ?r])] :size 2000 :cost 60000}])

(defn- placement
  ([plans query] (placement nil plans query))
  ([database plans query]
   (let [parsed   (dp/parse-query query)
         required (filters/required-plan-vars {:parsed-q parsed} '$)]
     (witness/place database plans required parsed))))

(deftest collapse-only-a-private-witness
  (let [placed (placement stages query)
        semi   (get-in placed [2 :steps 0])]
    (is (= [:init :link :semi-join] (mapv p/step-type (mapcat :steps placed))))
    (is (= [0 2 3] (mapv :index (:join-steps semi))))
    (is (= [0] (:key-indices semi))))
  (is (= [:link :semi-join]
         (mapv p/step-type
               (mapcat :steps (placement (subvec stages 1) query)))))
  (let [forms (rest (drop-while #(not= :where %) query))]
    (doseq [find-form ['[:find (min ?r) :where] '[:find (min ?x) :with ?w
                                                  :where]
                       '[:find (count ?x) :where] '[:find (min 2 ?x) :where]]]
      (is (nil? (placement stages (into find-form forms))))))
  (is (nil? (placement (assoc-in stages [2 :steps 1 :attrs-v 0 1 :fidx] 1)
                       query)))
  (is (nil? (placement (assoc-in stages [1 :steps 0 :cols 0] #{:tag}) query))))

(def ^:dynamic *database* nil)

(use-fixtures :once
  (fn [run]
    (let [facts    (concat [[1 :tag true] [2 :tag true] [3 :tag true]
                            [10 :w/key 1] [10 :w/ref 21] [11 :w/key 1]
                            [11 :w/ref 21]
                            [21 :active true] [22 :active false]]
                           (mapcat (fn [e] [[e :item/key 2]]) (range 30 50))
                           (mapcat (fn [e] [[e :w/key 2] [e :w/ref 22]])
                                   (range 100 129)))
          database (d/init-db (map #(apply d/datom %) facts) nil
                              {:tag {:db/valueType :db.type/boolean}
                               :item/key {:db/valueType :db.type/ref}
                               :w/key {:db/valueType :db.type/ref}
                               :w/ref {:db/valueType :db.type/ref}
                               :active {:db/valueType :db.type/boolean}})]
      (try (binding [*database* database] (run))
           (finally (d/close-db database))))))

(deftest preserve-input-multiplicity-across-the-witness-chain
  (let [semi  (get-in (placement stages query) [2 :steps 0])
        input (FastList. ^Collection
                         (mapv object-array [[1 :a] [1 :b] [2 :c] [3 :d]]))]
    (doseq [parallel? [false true]]
      (binding [storage/*parallel-list-scan?* parallel?]
        (is (= [[1 :a] [1 :b]]
               (mapv vec (p/step-execute semi *database* input))))))))

(deftest sampled-posting-work-compares-earlier-and-scan-alternatives
  (binding [c/hash-join-min-input-size 1]
    (let [equal-values
          (assoc-in stages [1 :steps 0 :type] :val-eq)
          early (binding [c/magic-cost-hash-join 10000.0]
                  (placement *database* equal-values query))
          scan  (binding [c/magic-cost-hash-join 10.0]
                  (placement *database* stages query))
          semi  (some #(when (= :semi-join (p/step-type %)) %)
                      (mapcat :steps scan))
          input (FastList. ^Collection
                           (mapv #(object-array (take (count (:in-cols semi))
                                                      %))
                                 [[1 :a] [1 :b] [2 :c] [3 :d]]))]
      (is (= [:init :semi-join :link] (mapv p/step-type (mapcat :steps early))))
      (is (= [:init :link :merge] (mapv p/step-type (:join-steps semi))))
      (is (= 2 (:scan-key-index semi)))
      (is (= (mapv vec (take 2 input))
             (mapv vec (p/step-execute semi *database* input))))
      (let [output (FastList.)]
        (p/step-execute-pipe semi *database* (pipe/list-tuple-pipe input)
                             output)
        (is (= (mapv vec (take 2 input)) (mapv vec output)))))))

(deftest column-witness-membership
  (binding [q/*cache?* false
            cache/*cache?* false
            fused/*min-input* 0
            fused/*min-scan-fraction* 0
            fused/*columnar-min-input* 0
            c/hash-join-min-input-size 1
            c/magic-cost-hash-join 10.0]
    (let [db     *database*
          plan   (placement db stages query)
          semi   (some #(when (= :semi-join (p/step-type %)) %)
                       (mapcat :steps plan))
          init   (first (:join-steps semi))
          refs   (:column-refs semi)
          input  (mapv object-array [[1 :a] [2 :b] [1 :c] [3 :d]])
          expect [[1 :a] [1 :c]]]
      (is (= [:w/ref :w/key] refs))
      ;; Sparse witness IDs are irrelevant when only values are consumed.
      (dotimes [_ 2]
        (d/q '[:find ?r (count ?e) :with ?k
               :where [?e :w/ref ?r] [?e :w/key ?k]] db))
      (let [^QueryKey$KeyAccumulator keys (semi-join/column-keys db init refs)]
        (is (some? keys))
        (is (= 1 (.size keys)))
        (is (.contains keys 1)))
      (binding [p/*explain* (volatile! {})]
        (is (= expect (mapv vec (p/step-execute semi db input))))
        (let [[ir] (:column-pipelines @p/*explain*)
              scan (get-in ir [:input :source])]
          (is (= :batch-input (get-in ir [:input :op])))
          (is (= :emit-batch (get-in scan [:sink :op])))
          (is (= '= (get-in scan [:operators 0 :comparison])))
          (is (= {:op :collect-keys :outputs [1]} (:sink ir)))))
      (is (= expect (mapv vec (p/step-execute
                                (dissoc semi :column-refs) db input))))
      (let [out (FastList.)]
        (p/step-execute-pipe semi db (pipe/list-tuple-pipe input) out)
        (is (= expect (mapv vec out)))))))

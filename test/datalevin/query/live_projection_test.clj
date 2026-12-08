(ns datalevin.query.live-projection-test
  (:require
   [clojure.test :refer [deftest is use-fixtures]]
   [datalevin.constants :as c]
   [datalevin.core :as d]
   [datalevin.parser :as dp]
   [datalevin.query.optimizer.live-projection :as projection]
   [datalevin.query.plan :as p]
   [datalevin.util :as u]))

(def ^:private query
  '{:find [(max ?v)]
    :where [[?w :batch/active 1] [?w :batch/key ?k] [?w :batch/owner ?owner]
            [?item :item/key ?k] [?item :item/owner ?owner]
            [?item :item/value ?v]]})

(def ^:dynamic *database* nil)

(use-fixtures :once
  (fn [run]
    (with-open [conn (d/create-conn nil
                       {:batch/active {:db/valueType :db.type/long}
                        :batch/key {:db/valueType :db.type/ref}
                        :batch/owner {:db/valueType :db.type/ref}
                        :item/key {:db/valueType :db.type/ref}
                        :item/owner {:db/valueType :db.type/ref}
                        :item/value {:db/valueType :db.type/long}})]
      (d/transact! conn
        (concat (for [i (range 80)]
                  {:db/id (+ 100 i) :batch/active 1 :batch/key (inc (mod i 2))
                   :batch/owner (+ 10 (mod (quot i 2) 2))})
                (for [i (range 200)
                      :let [key    (inc (mod i 2))
                            match? (< i 100)]]
                  {:db/id (+ 1000 i) :item/key key
                   :item/owner (if match? (+ 10 (mod (quot i 2) 2)) 12)
                   :item/value i})))
      (binding [*database*                  @conn
                u/*reservoir-sampling-seed* 17]
        (run)))))

(defn- lookup [index attr options cols]
  (p/map->MergeScanStep
    {:index index :attrs-v [[attr (merge {:skip? false} options)]]
     :cols cols}))

;; Hold the join order fixed. The counts and projected tuples come from the
;; real indexes, including high-valued rows rejected by the owner comparison.
(def ^:private stages
  [{:size 10000 :steps [(p/map->InitStep {:attr :batch/active :val 1
                                          :vars '[?w] :cols '[?w]})
                        (lookup 0 :batch/key {} '[?w ?k])
                        (lookup 0 :batch/owner {} '[?w ?k ?owner])]}
   {:size 100000 :steps [(p/map->LinkStep {:type :_ref :index 1 :attr :item/key
                                           :var '?item
                                           :cols '[?w ?k ?owner ?item]})
                         (lookup 3 :item/owner {:skip? true :fidx 2}
                                 '[?w ?k ?owner ?item])
                         (lookup 3 :item/value {} '[?w ?k ?owner ?item ?v])]}])

(defn- context [query]
  {:parsed-q (dp/parse-query query) :sources {'$ *database*}
   :plan {'$ [stages]}})

(deftest project-on-all-live-cells
  (let [ctx       (context query)
        optimized (projection/plan ctx)
        steps     (vec (mapcat :steps (get-in optimized [:plan '$ 0])))
        barrier   (nth steps 3)
        run       (fn [steps]
                    (let [relation (p/execute-steps nil *database* steps)
                          idx      (get (:attrs relation) '?v)]
                      (mapv #(aget ^objects % idx) (:tuples relation))))
        before    (run (mapcat :steps stages))
        after     (run steps)]
    (is (= :project-distinct (p/step-type barrier)))
    (is (= '[?k ?owner] (:variables barrier)))
    (is (= 0 (:index (nth steps 4))))
    (is (= 1 (get-in steps [5 :attrs-v 0 1 :fidx])))
    (is (= 2000 (count before)))
    (is (= 100 (count after)))
    (is (= (set before) (set after) (set (range 100))))
    (is (= [[99]] (d/q query *database*)))
    (is (= [[99]] ((d/prepare-q *database* query) [])))
    (binding [projection/*enabled?* false]
      (is (identical? ctx (projection/plan ctx))))))

(deftest cached-range-plan-recovers-its-sample
  (let [ctx     (update-in (context query) [:plan '$ 0 0 :steps 0] assoc
                           :val nil :range [[[:closed 1] [:closed 1]]]
                           :mcount c/init-exec-size-threshold :sample-size 80)
        planned (projection/plan ctx)]
    (is (= :project-distinct
           (p/step-type (get-in planned [:plan '$ 0 0 :steps 3]))))
    (is (nil? (get-in planned [:plan '$ 0 0 :steps 0 :sample])))))

(deftest require-duplicate-insensitive-consumers
  (doseq [q [(assoc query :find '[(sum ?v)])
             (assoc query :find '[(min 2 ?v)])
             (assoc query :with '[?w])
             (update query :where conj '[(even? ?v)])]
          :let [ctx (context q)]]
    (is (identical? ctx (projection/plan ctx))))
  (let [ctx (context query)]
    (doseq [other [(assoc ctx :late-clauses '[[(pos? ?w)]])
                   (assoc ctx :rels [{:attrs '{?w 0}}])
                   (update-in ctx [:plan '$] conj stages)
                   (assoc-in ctx [:plan '$ 0 1 :steps 2 :result] [])]]
      (is (identical? other (projection/plan other))))))

(ns datalevin.query.predicate-projection-test
  (:require
   [clojure.test :refer [deftest is]]
   [datalevin.core :as d]))

(deftest shared-variable-predicates-reach-each-scan
  (with-open [left  (d/create-conn nil {:a {:db/valueType :db.type/long}
                                         :b {:db/valueType :db.type/long}})
              right (d/create-conn nil)]
    (d/transact! left (for [n (range 5)] {:db/id (inc n) :a n :b n}))
    (d/transact! right (for [n (range 5)] {:db/id (inc n) :a n}))
    (let [query '[:find ?v ?x ?y ?z :in $ $right
                  :where [?x :a ?v] [?y :b ?v] [$right ?z :a ?v]
                  [(>= ?v 1)] [(< ?v 3)]]
          {:keys [result query-graph]}
          (d/explain {:run? true} query @left
                     @right)
          scan  #(first (get-in query-graph [%1 %2 :free]))]
      (is (= #{[1 2 2 2] [2 3 3 3]} (set result)))
      (doseq [entity '[?x ?y]]
        (is (= [[[:closed 1] [:open 3]]] (:range (scan '$ entity)))))
      ;; The same attribute name has serialized ordering in the other source.
      (is (= '?v (:var (scan '$right '?z))))
      (is (some? (:pred (scan '$right '?z))))
      (is (nil? (:range (scan '$right '?z)))))))

(deftest single-entity-scans-elide-unused-scalar-predicate-values
  (let [schema {:row/date {:db/valueType :db.type/string}
                :row/qty  {:db/valueType :db.type/long}
                :row/cost {:db/valueType :db.type/double}}
        q      '[:find (sum ?cost) .
                 :with ?e
                 :where
                 [?e :row/date ?date]
                 [(<= "1995-01-01" ?date)]
                 [(< ?date "1996-01-01")]
                 [?e :row/qty ?qty]
                 [(< ?qty 10)]
                 [?e :row/cost ?cost]]]
    (with-open [conn (d/create-conn nil schema {:background-sampling? false})]
      (d/transact! conn [{:row/date "1995-06-01" :row/qty 2 :row/cost 5.0}
                         {:row/date "1995-07-01" :row/qty 9 :row/cost 5.0}
                         {:row/date "1995-08-01" :row/qty 10 :row/cost 11.0}
                         {:row/date "1996-01-01" :row/qty 3 :row/cost 13.0}
                         {:row/date "1995-09-01" :row/cost 17.0}])
      (is (= 10.0 (d/q q @conn)))
      (is (= #{["1995-06-01" 2] ["1995-07-01" 9]}
             (d/q (into '[:find ?date ?qty] (drop-while #(not= :where %) q))
                  @conn))))))

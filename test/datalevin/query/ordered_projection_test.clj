(ns datalevin.query.ordered-projection-test
  (:require
   [clojure.test :refer [deftest is]]
   [datalevin.core :as d]
   [datalevin.query :as query]
   [datalevin.query.cache :as cache]
   [datalevin.query.execute.fused-aggregate :as fused]
   [datalevin.query.optimizer.parallel :as parallel]))

(deftest ordered-aggregate-evaluates-scalar-bindings-in-each-partition
  (with-open [^java.lang.AutoCloseable conn
              (d/create-conn nil {:row/group {:db/valueType :db.type/long}
                                  :row/amount {:db/valueType :db.type/double}}
                             {:background-sampling? false})]
    (let [groups   (mapv (fn [g] [(double (mod g 3))
                                  (double (inc (long (mod g 5)))) 100.0])
                         (range 32))
          expected (into []
                         (keep-indexed
                           (fn [g [^double a ^double b ^double tail]]
                             (when (> (+ a b) 2.0) [g (+ a b) (+ a b tail)])))
                         groups)
          q        '[:find ?g (sum ?within) (sum ?amount) :with ?e
                     :having [(> (sum ?within) 2.0)] :order-by [0 :asc]
                     :where [?e :row/group ?g] [?e :row/amount ?amount]
                     [(or (and (<= ?amount 10.0)
                               ?amount) 0.0) ?within]]]
      (d/transact! conn (mapcat (fn [[g amounts]]
                                 (map (fn [amount] {:row/group g :row/amount
                                                      amount}) amounts))
                               (map-indexed vector groups)))
      (binding [query/*cache?*                  false
                cache/*cache?*                  false
                fused/*min-input*               0
                fused/*columnar-min-input*      0
                fused/*min-scan-fraction*       0
                fused/*max-groups*              1
                parallel/*max-workers*          4
                parallel/*scan-rows-per-worker* 1]
        (let [run! #(get (d/explain {:run? true} q @conn) :fused-aggregation)]
          (is (= :observe (get-in (run!) [:columnar :mode])))
          (is (= :build (get-in (run!) [:columnar :mode])))
          (let [plan (run!)]
            (is (= :reuse (get-in plan [:columnar :mode])))
            (is (:order-verified plan))
            (is (= :ordered (:aggregation plan)))
            (is (< 1 (long (:partitions plan)))))
          (is (= expected (d/q q @conn)))
          (is (= expected (binding [fused/*enabled?* false]
                            (d/q q @conn)))))))))

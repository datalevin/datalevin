(ns datalevin.query.search-budget-test
  (:require [clojure.test :refer [deftest is testing]]
            [datalevin.core :as d]
            [datalevin.query.optimizer.plan-build :as build]))

(deftest wide-layer-budget
  (let [layer (into (sorted-map) (for [i (range 128)] [i {:cost (- 200 (long i))}]))
        wide  (assoc layer 128 {:cost 0})]
    (is (identical? layer (#'build/limit-wide-layer layer)))
    (is (= (set (range 97 129)) (set (keys (#'build/limit-wide-layer wide)))))
    (testing "equal costs retain the first entries in traversal order"
      (is (= (range 32) (keys (#'build/limit-wide-layer
                                (into (sorted-map) (map (fn [k] [k {:cost 1}]) (keys wide))))))))
    (testing "a pruned dead end requests a retry, a genuine dead end does not"
      (let [extend (fn [plans]
                     (cond (= {:root {}} plans) wide
                           (contains? plans 0) {:complete {:cost 201}}
                           :else {}))]
        (is (nil? (#'build/plan-tables 3 {:root {}} extend true)))
        (is (= {:complete {:cost 201}} (last (#'build/plan-tables 3 {:root {}} extend false))))
        (is (= {} (last (#'build/plan-tables 3 {:root {}} (constantly {}) true))))))))

(deftest plan-a-component-with-more-than-twenty-entities
  (with-open [^java.io.Closeable conn
              (d/create-conn nil {:edge/to {:db/valueType :db.type/ref}}
                             {:background-sampling? false})]
    (d/transact! conn (mapv (fn [e] [:db/add e :edge/to (inc (long e))]) (range 1 21)))
    (let [vars (mapv #(symbol (str "?v" %)) (range 21))
          path (mapv (fn [from to] [from :edge/to to]) vars (rest vars))]
      (is (= #{[1 21]} (d/q (into [:find (first vars) (peek vars) :where] path) @conn))))))

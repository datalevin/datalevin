(ns datalevin.query.join-target-test
  (:require [clojure.test :refer [deftest is]]
            [datalevin.core :as d]
            [datalevin.query.optimizer.plan-build.join :as join]
            [datalevin.query.optimizer.plan-cost :as cost]))

(deftest prepared-target-cost-depends-on-the-prefix
  (let [init   {:vars '[?target ?key] :val false :cols '[?target #{:key ?key}]}
        merge  {:cols '[?target #{:key ?key} #{:a ?a} #{:b ?b}]
                :attrs-v [[:a {:pred identity :range-pred? true}]
                          [:b {:skip? true :pred identity}]]}
        target (:target (join/prepare-join-targets {:target {:steps [init merge]}}))]
    (doseq [[cols vars bound] [['[?source] 3 0]
                               ['[?source #{:other ?a}] 2 1]
                               ['[?source ?a ?b] 1 2]]
            size [1 113]]
      (is (= (long (cost/estimate-scan-v-cost size vars 2 bound))
             (join/indexed-join-cost {:steps [{:cols cols}] :cost 0 :size size}
                                     {:type :ref} target nil))))))

(deftest prepared-target-preserves-extra-equality-keys
  (with-open [conn (d/create-conn nil {:a {:db/valueType :db.type/long}}
                                  {:background-sampling? false})]
    (d/transact! conn (mapv (fn [n] {:a n}) (range 4)))
    (let [base {:steps [{:cols '[?target #{:key ?key} #{:a ?a} #{:a ?a}]}]}
          target (:target (join/prepare-join-targets {:target base}))
          link {:type :val-eq :var '?key}]
      (doseq [[cols expected] [['[?source ?key] 400] ['[?source ?key #{:other ?a}] 100]]]
        (is (= expected (join/multi-key-result-size @conn '?source link
                                                   {:steps [{:cols cols}]} target 400)))))))

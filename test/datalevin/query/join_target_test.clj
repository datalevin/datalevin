(ns datalevin.query.join-target-test
  (:require
   [clojure.test :refer [deftest is]]
   [datalevin.constants :as c]
   [datalevin.core :as d]
   [datalevin.query.optimizer.estimates :as estimates]
   [datalevin.query.optimizer.plan-build :as build]
   [datalevin.query.optimizer.plan-build.join :as join]
   [datalevin.query.optimizer.plan-cost :as cost]))

(deftest prepared-target-cost-depends-on-the-prefix
  (let [init   {:vars '[?target ?key] :val false :cols '[?target #{:key ?key}]}
        merge  {:cols '[?target #{:key ?key} #{:a ?a} #{:b ?b}]
                :attrs-v [[:a {:pred identity :range-pred? true}]
                          [:b {:skip? true :pred identity}]]}
        target (:target (join/prepare-join-targets
                          {:target {:steps [init merge]}}))]
    (doseq [[cols vars bound] [['[?source] 3 0]
                               ['[?source #{:other ?a}] 2 1]
                               ['[?source ?a ?b] 1 2]]
            size [1 113]]
      (is (= (long (cost/estimate-scan-v-cost size vars 2 bound))
             (join/indexed-join-cost {:steps [{:cols cols}] :cost 0 :size size}
                                     {:type :ref} target nil))))))

(deftest join-costs-saturate-at-the-long-limit
  (let [init   {:vars '[?target ?key] :cols '[?target #{:key ?key}]}
        merge  {:cols '[?target #{:key ?key} #{:a ?a}]
                :attrs-v [[:a {}]]}
        target {:steps [init merge]}
        prefix {:steps [{:cols '[?source]}] :size Long/MAX_VALUE :cost 0}
        link   {:type :_ref :tgt '?target}]
    (is (= Long/MAX_VALUE
           (join/indexed-join-cost prefix {:type :ref} target nil)))
    (is (= Long/MAX_VALUE
           (join/indexed-join-cost (assoc prefix :size 1) link target
                                   Long/MAX_VALUE)))
    (is (= Long/MAX_VALUE
           (join/indexed-join-cost (assoc prefix :size 1 :cost Long/MAX_VALUE)
                                   link target 1)))
    (is (= (dec Long/MAX_VALUE)
           (estimates/add-plan-cost (- Long/MAX_VALUE 2) 1)))
    (is (= Long/MAX_VALUE
           (estimates/estimate-hash-join-cost Long/MAX_VALUE Long/MAX_VALUE)))))

(deftest prepared-target-preserves-extra-equality-keys
  (with-open [conn (d/create-conn nil {:a {:db/valueType :db.type/long}}
                                  {:background-sampling? false})]
    (d/transact! conn (mapv (fn [n] {:a n}) (range 4)))
    (let [base   {:steps [{:cols '[?target #{:key ?key} #{:a ?a} #{:a ?a}]}]}
          target (:target (join/prepare-join-targets {:target base}))
          link   {:type :val-eq :var '?key}]
      (doseq [[cols expected] [['[?source ?key] 400]
                               ['[?source ?key #{:other ?a}] 100]]]
        (is (= expected (join/multi-key-result-size @conn '?source link
                                                   {:steps [{:cols cols}]}
                                                    target 400)))))))

(deftest bounded-hash-cost-matches-materialized-width
  (doseq [input  ['[?a] '[#{:a ?a} ?b]]
          target ['[] '[?a] '[?b ?c ?c] '[#{:a ?a} #{:b ?b} ?a]]
          result [0 1 10000 Long/MAX_VALUE]
          cell-cost [0.0 0.01 4.0]]
    (binding [c/magic-cost-hash-join-output-cell cell-cost]
      (let [prefix {:steps [{:cols input}] :size 100}
            base   {:steps [{:cols target}] :size 40}
            width  (count (first (join/merge-join-cols input target)))]
        (is (= (estimates/estimate-hash-join-cost 100 40 result width)
               (#'build/hash-join-work prefix base result))
            (pr-str [input target result cell-cost]))))))

(deftest prepared-edges-preserve-link-order-and-prefix-eligibility
  (let [first-link  {:type :ref :attr :a :tgt '?t}
        second-link {:type :val-eq :var '?v :tgt '?t}
        nodes
        {'?s {:links [first-link {:type :ref :tgt '?empty} second-link]}
         '?t {:mcount 4 :links [{:type :_ref :tgt '?s}]}
         '?empty {:mcount 0}}
        base        {:steps [{:cols '[?t #{:a ?v}]}]}
        pairs       '[[?s ?empty] [?s ?group] [?s ?t]]
        [group edge :as edges]
        (#'build/prepare-edges pairs nil nodes {['?t] base} {'?t 1} '#{?v}
                               {'?group {:owner '?s}})]
    (is (= '[?group ?t] (mapv :target edges)))
    (is (nil? (:semi-vars group)))
    (is (= [first-link second-link] (:links edge)))
    (is (= '[?v] (:semi-vars edge)))
    (is (join/prefix-supplies-vars? '[?s #{:other ?v}] (:semi-vars edge)))
    (is (false? (join/prefix-supplies-vars? '[?s] (:semi-vars edge))))
    (is (= [] (join/semi-join-required-vars nodes {'?t 1} #{} '?s '?t base)))
    (is (nil? (join/semi-join-required-vars nodes {'?t 2} #{} '?s '?t base)))))

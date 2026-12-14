(ns datalevin.rules.relation-test
  (:require
   [clojure.test :refer [deftest is testing]]
   [datalevin.core :as d]
   [datalevin.query.resolve :as resolve]
   [datalevin.query-util :as qu]
   [datalevin.relation :as r]
   [datalevin.rules :as rules]
   [datalevin.rules.relation :as rel]))

(defn- relation [vars rows]
  (r/relation! (zipmap vars (range)) (mapv object-array rows)))

(deftest delta-domains-follow-probe-order
  (let [context {:rules     '{step [[(step ?t ?id ?v)]]}
                 :rule-rels {'step (relation '[?t ?id ?v] [[0 1 9] [0 2 9]])}}
        call    '(step ?prev ?e ?x)
        probe   '[?e :factor ?m]
        domains #(rel/extract-delta-bound-values context %)]
    (is (nil? (domains [call probe '[(inc ?prev) ?t]])))
    (is (= '{?e #{1 2}} (domains [probe call])))
    (is (= '{?x #{9}} (domains ['[$other ?a :value ?x] call])))
    (testing "nested clauses keep the conservative domains"
      (is (= '{?prev #{0} ?e #{1 2} ?x #{9}}
             (domains [call '(not [?e :blocked true])]))))))

(deftest projected-key-unification
  (let [head '[?a ?b]
        rows (fn [input args]
               (let [rel (r/with-unique-key (relation head input) head)]
                 (mapv vec (:tuples (rel/map-rule-result rel head args)))))]
    (is (= [[2] [3]] (rows [[1 2] [1 3] [2 2]] '[1 ?v])))
    (is (= [[2]] (rows [[1 2] [2 2]] '[_ ?v])))
    (testing "unification can collapse distinct numeric keys"
      (is (= [[2]] (rows [[1 2] [1N 2]] '[1 ?v])))
      (is (= [[1]] (rows [[1 1] [1 1N]] '[?v ?v]))))))

(deftest advancing-rounds-preserve-set-semantics
  (let [schema  {:many {:db/cardinality :db.cardinality/many}
                 :one  {:db/valueType :db.type/long}}
        program '[[(step ?next ?e ?v)
                   [(ground 0) ?next] [?e :initial ?v]]
                  [(step ?next ?e ?v)
                   (step ?t ?e ?old) [(< ?t 2)] [(inc ?t) ?next]
                   [?e :one ?x] [(* ?old ?x) ?v]]]]
    (with-open [conn (d/create-conn nil schema {:background-sampling? false})]
      (d/transact! conn [{:db/id 1 :initial 0 :one 2 :many [2 3]}
                         {:db/id 2 :initial 1 :one 2 :many [2 3]}])
      (binding [qu/*implicit-source* @conn
                rules/*compile-recursive-loops?* false]
        (let [run (fn [program]
                    (let [ctx {:rules   (rules/parse-rules program)
                               :sources {'$ @conn}
                               :rels    []}
                          rel (rules/solve-stratified
                                ctx 'step '[2 ?e ?v] resolve/resolve-clause)]
                      (sort (mapv vec (:tuples rel)))))]
          (is (= [[1 0] [2 4]] (run program)))
          (testing "fanout can produce the same row twice in a single round"
            (is (= [[1 0] [2 4] [2 6] [2 9]]
                   (run (assoc-in program [1 4 1] :many))))))))))

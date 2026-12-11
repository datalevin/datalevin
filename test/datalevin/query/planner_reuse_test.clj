(ns datalevin.query.planner-reuse-test
  (:require
   [clojure.test :refer [deftest is use-fixtures]]
   [datalevin.core :as d]
   [datalevin.query.execute.rewrite :as rewrite]
   [datalevin.query.resolve.pattern :as pattern]
   [datalevin.query.resolve.witness :as witness]
   [datalevin.test.core :refer [db-fixture]]))

(use-fixtures :each db-fixture)

(deftest range-first-lookup-retains-all-matching-values
  (with-open [conn (d/create-conn
                     nil {:row/time {:db/valueType :db.type/long}
                          :row/tag {:db/valueType :db.type/ref
                                    :db/cardinality :db.cardinality/many}})]
    (d/transact! conn (for [time (range 8000)]
                        {:row/time time
                         :row/tag (if (even? time) [1 2] [1 3])}))
    (let [query '[:find ?tag (count ?row)
                  :in $ [?tag ...] ?from ?until
                  :where [?row :row/tag ?tag] [?row :row/time ?time]
                  [(<= ?from ?time)] [(< ?time ?until)]]
          plan  (d/explain {:run? true} query @conn [1 2] 200 600)]
      (is (= '[?row :row/tag ?tag] (:range-first-bound-lookup plan)))
      (is (= #{[1 400] [2 200]} (set (:result plan))))
      (binding [pattern/*range-first-domain-filter?* false]
        (is (= #{[1 400] [2 200]} (set (d/q query @conn [1 2] 200 600))))))))

(deftest repeated-native-selection-is-one-relation-source
  (with-open [conn (d/create-conn nil {:edge/from {:db/valueType :db.type/long}
                                       :edge/to {:db/valueType :db.type/long}
                                      :edge/time {:db/valueType :db.type/long}})]
    (d/transact! conn [{:edge/from 1 :edge/to 2 :edge/time 1}
                      {:edge/from 2 :edge/to 3 :edge/time 2}
                      {:edge/from 1 :edge/to 3 :edge/time 3}
                      {:edge/from 3 :edge/to 4 :edge/time 4}])
    (let [edges '[:find ?a ?b :in $ ?end
                  :where [?e :edge/from ?a] [?e :edge/to ?b]
                  [?e :edge/time ?time] [(< ?time ?end)]]
          call  (list 'q edges '$ 4)
          query (into '[:find ?a ?b ?c :in $ :where]
                      [[call '[[?a ?b]]] [call '[[?b ?c]]]
                       [call '[[?a ?c]]]])
          plan  (d/explain {:run? true} query @conn)]
      (is (= [{:rows 3 :consumers 3}] (:shared-independent-relations plan)))
      (is (= #{[1 2 3]} (set (:result plan))))
      (binding [rewrite/*share-independent-relations?* false]
        (is (= #{[1 2 3]} (set (d/q query @conn))))))))

(deftest correlated-pair-lookup-can-probe-the-smaller-postings
  (with-open [conn (d/create-conn
                     nil {:member/forum {:db/valueType :db.type/ref}
                          :member/person {:db/valueType :db.type/ref}})]
    (d/transact! conn (for [person (range 10 100)]
                        {:member/forum 1 :member/person person}))
    (let [query '[:find ?label :in $ [[?forum ?person ?label]]
                  :where (not-join [?forum ?person]
                           [?m :member/forum ?forum]
                           [?m :member/person ?person])]
          rows [[1 10 :present] [1 11 :also-present] [1 110 :missing]]
          plan (d/explain {:run? true} query @conn rows)]
      (is (= #{[:missing]} (set (:result plan))))
      (is (= :member/person
             (get-in plan [:existence-witness-plans 0 :anchor-attribute])))
      (binding [witness/*cost-pair-anchors?* false]
        (is (= #{[:missing]} (set (d/q query @conn rows))))))))

(ns datalevin.query.ordered-minimum-test
  (:require
   [clojure.test :refer [deftest is use-fixtures]]
   [datalevin.core :as d]
   [datalevin.query :as q]
   [datalevin.query.execute.ordered-minimum :as ordered]
   [datalevin.test.core :refer [db-fixture]]))

(use-fixtures :each db-fixture)

(def ^:private schema
  {:alias {:db/valueType :db.type/string}
   :rank {:db/valueType :db.type/long}
   :edge/x {:db/valueType :db.type/ref}
   :edge/y {:db/valueType :db.type/ref}
   :live {:db/valueType :db.type/long}})

(def ^:private query
  '{:find [(min ?a) (min ?b)]
    :where [[?x :alias ?a] [?r :edge/x ?x] [?r :edge/y ?y]
            [?r :live 1] [?y :rank ?b]]})

(defn- run-plan [conn query]
  (d/explain {:run? true} query @conn))

(deftest ordered-minima-need-complete-independent-witnesses
  (with-open [conn (d/create-conn nil schema)]
    (d/transact! conn [{:db/id 1 :alias "A"} {:db/id 2 :alias "A"}
                       {:db/id 3 :alias "B"}
                       {:db/id 4 :rank -2} {:db/id 5 :rank 3}
                       {:db/id 10 :edge/x 1 :edge/y 4 :live 0}
                       {:db/id 11 :edge/x 1 :live 1}])
    (let [plan (run-plan conn query)]
      (is (empty? (:result plan)))
      (is (= :prefix-limit (get-in plan [:ordered-minimum :reason]))))
    (d/transact! conn (concat (for [id (range 21 40)]
                                {:db/id id :edge/x 2 :edge/y 5 :live 0})
                              [{:db/id 40 :edge/x 2 :edge/y 5 :live 1}
                               {:db/id 41 :edge/x 3 :edge/y 4 :live 1}]))
    (let [plan (d/explain {} query @conn)]
      (is (= :ordered-minimum (get-in plan [:selected-plan-alternative :kind])))
      (is (nil? (get-in plan [:ordered-minimum :seeks]))))
    (doseq [[find expected] [['[(min ?a) (min ?b)] [["A" -2]]]
                             ['[[(min ?a) (min ?b)]] ["A" -2]]
                             ['[(min ?b) .] -2]
                             ['[[(min ?a) ...]] ["A"]]]
            :let [query (assoc query :find find)
                  plan  (run-plan conn query)]]
      (is (= :ordered-minimum (get-in plan [:executed-plan-alternative :kind])))
      (is (= expected (:result plan) ((d/prepare-q @conn query) [])))
      (binding [q/*cache?*         false
                ordered/*enabled?* false]
        (is (= expected (d/q query @conn)))))
    (let [cap (get-in (run-plan conn (assoc query :find '[(min ?a)]))
                      [:ordered-minimum :postings])]
      (binding [ordered/*work-limit* cap]
        (let [plan (run-plan conn query)]
          (is (= :posting-limit (get-in plan [:ordered-minimum :reason])))
          (is (= cap (get-in plan [:ordered-minimum :postings])))
          (is (= [["A" -2]] (:result plan))))))
    (let [pending (:db-after (d/tx-data->simulated-report
                               @conn [[:db/add 3 :alias "!"]]))
          plan    (d/explain {:run? true} query pending)]
      (is (nil? (:ordered-minimum plan)))
      (is (= [["!" -2]] (:result plan))))))

(def ^:private alias-query
  '[:find (min ?a) . :where [?x :alias ?a] [?r :edge/x ?x] [?r :live 1]])

(deftest exhausted-search-resumes-the-ordinary-query
  (with-open [conn (d/create-conn nil schema)]
    (d/transact! conn
                 (concat [{:db/id 1 :alias "A"} {:db/id 99 :edge/x 1 :live 1}]
                         (for [id (range 10 26)] {:db/id id :edge/x 1})))
    (binding [ordered/*work-limit* 10]
      (let [plan (run-plan conn alias-query)]
        (is (= :seek-limit (get-in plan [:ordered-minimum :reason])))
        (is (= 10 (get-in plan [:ordered-minimum :seeks])))
        (is (= "A" (:result plan)))))
    (d/transact! conn [{:db/id 2 :alias "B"} [:db/add 99 :edge/x 2]])
    (d/transact! conn (for [id (range 100 132)] {:db/id id :alias "A"}))
    (let [plan (run-plan conn alias-query)]
      (is (= :prefix-limit (get-in plan [:ordered-minimum :reason])))
      (is (= "B" (:result plan))))))

(deftest unsupported-string-frontiers-use-ordinary-order
  (doseq [[values reason] [[["\uE000" "😀"] :order]
                           [["A" "A\u0000"] :order]
                           [[(apply str (repeat 600 "a")) "z"] :giant]]]
    (with-open [conn (d/create-conn nil schema)]
      (d/transact! conn [{:db/id 1 :alias (first values)}
                         {:db/id 2 :alias (second values)}
                         {:db/id 3 :edge/x 1 :live 1}
                         {:db/id 4 :edge/x 2 :live 1}])
      (let [plan (run-plan conn alias-query)]
        (is (= reason (get-in plan [:ordered-minimum :reason])))
        (is (= (first (sort values)) (:result plan)))))))

(deftest unsupported-constraints-retain-the-ordinary-plan
  (with-open [conn (d/create-conn nil (assoc-in schema [:rank :db/cardinality]
                                                :db.cardinality/many))]
    (d/transact! conn [{:db/id 1 :alias "a" :rank [1 2]}
                       {:db/id 2 :edge/x 1 :edge/y 1 :live 1}])
    (doseq [query [query (conj alias-query '[(= ?a "a")])
                   (assoc query :find '[(count ?a)])
                   (assoc query :find '[(min ?a)] :with '[?r])]]
      (is (nil? (:ordered-minimum (run-plan conn query)))))))

(deftest prepared-minimum-rechecks-the-current-schema
  (with-open [conn (d/create-conn nil schema)]
    (d/transact! conn [{:db/id 1 :alias "B"} {:db/id 2 :edge/x 1 :live 1}])
    (let [view     @conn
          prepared (d/prepare-q view alias-query)]
      (is (= "B" (prepared [])))
      (d/with-transaction [tx conn]
        (d/transact! tx [[:db/add 1 :alias "A"]])
        (let [plan (run-plan tx alias-query)]
          (is (nil? (:ordered-minimum plan)))
          (is (= "A" (:result plan))))
        (d/abort-transact tx))
      (is (= "B" (prepared [])))
      (d/update-schema conn {:live {:db/cardinality :db.cardinality/many}})
      ;; The first EAV fact is now zero. A scalar existence check would
      ;; discard the matching entity after reading that one fact.
      (d/transact! conn [[:db/add 2 :live 0] [:db/add 1 :alias "C"]])
      (is (nil? (:ordered-minimum (d/explain {} alias-query view))))
      (is (= "C" (prepared []))))))

(deftest reference-bindings-remain-correlated
  (with-open [conn (d/create-conn nil schema)]
    (d/transact! conn [{:db/id 1 :alias "A"} {:db/id 2 :alias "B"}
                       {:db/id 3 :edge/x 1 :edge/y 2}
                       {:db/id 4 :edge/x 2 :edge/y 2}])
    (let [query '[:find (min ?a) . :where [?x :alias ?a] [?r :edge/x ?x]
                  [?r :edge/y ?x]]
          plan  (run-plan conn query)]
      (is (= :found (get-in plan [:ordered-minimum :reason])))
      (is (= "B" (:result plan))))))

(deftest unindexed-minimum-keeps-the-scan
  (with-open [conn (d/create-conn nil (assoc-in schema [:alias :db/noindex]
                                                true))]
    (d/transact! conn [{:db/id 1 :alias "a"} {:db/id 2 :edge/x 1 :live 1}])
    (let [plan (run-plan conn alias-query)]
      (is (nil? (:ordered-minimum plan)))
      (is (= "a" (:result plan))))))

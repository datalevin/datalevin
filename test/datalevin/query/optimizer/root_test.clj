;;
;; Copyright (c) Huahai Yang. All rights reserved.
;; The use and distribution terms for this software are covered by the
;; Eclipse Public License 2.0 (https://opensource.org/license/epl-2-0)
;; which can be found in the file LICENSE at the root of this distribution.
;; By using this software in any fashion, you are agreeing to be bound by
;; the terms of this license.
;; You must not remove this notice, or any other, from this software.
;;
(ns datalevin.query.optimizer.root-test
  (:require
   [clojure.edn :as edn]
   [clojure.test :refer [deftest is use-fixtures]]
   [datalevin.core :as d]
   [datalevin.parser :as dp]
   [datalevin.query.execute :as execute]
   [datalevin.query.execute.fused-aggregate :as fused]
   [datalevin.query.optimizer.direct :as direct]
   [datalevin.query.optimizer.memo :as memo]
   [datalevin.query.optimizer.requirements :as req]
   [datalevin.query.optimizer.root :as root]
   [datalevin.query.plan :as plan]
   [datalevin.query.plan.physical-ir :as ir]
   [datalevin.test.core :refer [db-fixture]])
  (:import
   [java.io Closeable]))

(use-fixtures :each db-fixture)

(deftest conventional-root-checks-the-bound-layout
  (let [parsed (dp/parse-query '[:find ?p :with ?i :where [?p :i ?i]])
        demand (req/terminal parsed)
        choose (fn [cols extra]
                 (let [init (plan/map->InitStep
                              {:vars cols :attr :i :cols cols
                               :out cols :mcount 10})
                       base {:steps [init] :size 10 :cost 1}
                       ctx  {:parsed-q parsed :plan {'$ [[base]]}}]
                   (get-in (root/plan (merge ctx extra) demand false)
                           [:selected :kind])))]
    (is (nil? (choose '[?p] {})))
    (is (nil? (choose '[?p] {:late-clauses '[(not-join [?p] [?p :i ?i])]})))
    (is (nil? (choose '[?p] {:late-clauses '[[(inc ?missing) ?i]]})))
    (is (= :conventional (choose '[?p #{:i ?i}] {})))
    (is (= :conventional (choose '[?p] {:rels [{:attrs '{?i 0}}]})))
    (is (= :conventional (choose '[?p] {:late-clauses '[[(inc ?p) ?i]]})))
    (is (= :conventional (choose '[?p] {:result-set #{}})))))

(deftest retry-original-clauses-after-a-layout-decline
  (let [query   '[:find ?p :with ?i :where [?p :i ?i]]
        parsed  (dp/parse-query query)
        context (assoc (plan/make-context parsed true)
                       :sources {'$ [[1 :i 10] [1 :i 20]]}
                       :plan {'$ [[{:steps [{:cols '[?p]}]}]]})
        retried (#'execute/select-root context nil)
        inputs  (vals (:sources retried))]
    (is (nil? (:plan retried)))
    (is (= (:qorig-where parsed) (:late-clauses retried)))
    (is (= :conventional (get-in retried [:property-memo :selected :kind])))
    (is (= [[1] [1]] (#'execute/execute-planned-query retried inputs)))))

(deftest unresolved-clauses-keep-the-resolver-diagnostic
  (let [query '[:find ?e :where (or-join [[?e]] [?e :i 10])]
        db    [[1 :i 10]]]
    (is (thrown-with-msg? clojure.lang.ExceptionInfo #"Insufficient bindings"
                          (d/q query db)))))

(deftest conventional-price-is-independent-of-other-candidates
  (let [parsed  (dp/parse-query '[:find ?u :where [?u :x ?v]])
        demand  (req/with-result-processor (req/terminal parsed) parsed)
        context {:parsed-q parsed :plan {'$ [[{:cost 10 :size 2}]]}}
        legal   '{:summary {:operator :column-scan :cost 40}
                  :slot-vars [?u ?v] :symbols [?u]
                  :physical-ir {:sink {:outputs [0]}}}
        costly  (update legal :summary assoc :cost 99 :input-rows 1000
                        :conventional-cost 3000)
        invalid (assoc-in costly [:physical-ir :sink :outputs] [1])
        price   (fn [choices]
                  (memo/enumerate :root demand
                                  {:context context :choices choices}
                                  @#'root/family))
        base    (first (price []))]
    (is (= [:conventional] (mapv :kind (price [invalid]))))
    (is (= 20.0 (:cost base)))
    (doseq [extra [costly invalid]
            choices [[legal extra] [extra legal]]]
      (let [plans (price choices)]
        (is (= base (first plans)))
        (is (= base (memo/winner (memo/frontier plans))))))))

(defn- verify-program [plan kernel]
  (let [selected (:selected-plan-alternative plan)
        program  (:physical-ir selected)]
    (is (= selected (:executed-plan-alternative plan)))
    (is (some #(= (dissoc selected :physical-ir) %)
              (:physical-plan-alternatives plan)))
    (is (memo/alternative-satisfies? selected (:physical-plan-demand plan)))
    (is (= program (edn/read-string (pr-str program))))
    (is (= kernel (:kernel (ir/analyze program))))
    program))

(deftest conventional-components-and-projection
  (with-open [^Closeable conn (d/create-conn
                                nil {:id {:db/unique :db.unique/identity}
                                     :x {:db/valueType :db.type/long}
                                     :y {:db/valueType :db.type/long}})]
    (d/transact! conn [{:id "one" :x 2 :y 3} {:id "two" :x 4 :y 5}])
    (let [form    '[:find ?x ?y :where [?e :x ?x] [?e :y ?y]]
          plan    (d/explain {:run? true} form @conn)
          program (verify-program plan :conventional)]
      (is (= #{[2 3] [4 5]} (:result plan)))
      (is (nil? (ir/analyze (assoc program :operators []))))
      (is (nil? (ir/analyze (update program :operators into
                                    (:operators program))))))
    (let [form    '[:find [?y ?x] :in $ ?id
                    :where [?e :id ?id] [?e :x ?x] [?e :y ?y]]
          plan    (d/explain {:run? true} form @conn "one")
          program (verify-program plan :point-lookup-projection)]
      (is (= [3 2] (:result plan)))
      (is (= program (get-in (d/explain {} form @conn "two")
                             [:selected-plan-alternative :physical-ir])))
      (is (nil? (ir/analyze (assoc-in program [:sink :outputs] '[?x ?y])))))))

(deftest aggregation-competes-with-materialization
  (with-open [^Closeable conn (d/create-conn
                                nil {:g {:db/valueType :db.type/string}
                                     :v {:db/valueType :db.type/long}})]
    (d/transact! conn [{:g "a" :v 10} {:g "a" :v 10} {:g "missing"}])
    (binding [fused/*min-input* 0 fused/*min-scan-fraction* 0]
      (let [form    '[:find ?g (sum ?x) :with ?e
                      :where [?e :g ?g] [?e :v ?v] [(* ?v 2) ?x]]
            plan    (d/explain {:run? true} form @conn)
            raw     (binding [fused/*enabled?* false]
                      (d/explain {:run? true} form @conn))
            program (verify-program plan :fused-aggregate)
            demand  (:physical-plan-demand plan)
            winner  (:selected-plan-alternative plan)]
        (is (= #{["a" 40]} (set (:result plan)) (set (:result raw))))
        (is (= [:conventional :fused-aggregate]
               (mapv :kind (:physical-plan-alternatives plan))))
        (is (= '#{?g} (get-in winner [:properties :bindings])))
        (is (not (memo/alternative-satisfies?
                   winner (assoc-in demand [:reduction :with] #{}))))
        (is (nil? (ir/analyze
                    (assoc-in program [:sink :outputs 0 1] 99))))
        (is (nil? (ir/analyze (update program :operators conj nil))))
        (is (nil? (ir/analyze (assoc program :operators []))))))))

(deftest finite-proofs-are-scoped-to-the-requested-page
  (with-open [^Closeable conn (d/create-conn
                                nil {:link {:db/valueType :db.type/ref}})]
    (d/transact! conn [{:db/id 1 :link 2} {:db/id 2 :link 3}])
    (let [query   '[:find ?z :in $ ?x :where [?x :link ?y] [?y :link ?z]
                    :limit 1]
          plan    (d/explain {:run? true} query @conn 1)
          program (verify-program plan :bound-limit)
          winner  (:selected-plan-alternative plan)
          demand  (:physical-plan-demand plan)]
      (is (= [[3]] (:result plan)))
      (is (not-any? #(contains? % :aid) (:operators program)))
      (is (nil? (ir/analyze (update program :operators #(vec (reverse %))))))
      (doseq [other [(dissoc demand :limit) (assoc demand :limit 2)
                     (assoc demand :offset 1) (assoc demand :complete? true)]]
        (is (not (memo/alternative-satisfies? winner other)))))))

(deftest ordered-count-retains-only-requested-witnesses
  (let [ref-type {:db/valueType :db.type/ref}
        schema   {:order/status {:db/valueType :db.type/keyword}
                  :order/team ref-type :member/team ref-type}
        form     '[:find ?team (count ?order)]
        clauses  '[:where [?order :order/status :open]
                   [?order :order/team ?team] [?member :member/team ?team]
                   :order-by [?team :asc]]]
    (doseq [wal? [false true]]
      (with-open [^Closeable conn (d/create-conn nil schema {:wal? wal?})]
        (d/transact! conn [{:db/id 1 :order/status :open :order/team 100}
                           {:db/id 2 :order/status :open :order/team 100}
                           {:db/id 3 :order/status :closed :order/team 100}
                           {:db/id 4 :order/status :open :order/team 200}
                           {:db/id 5 :member/team 100}
                           {:db/id 6 :member/team 100}
                           {:db/id 7 :member/team 100}])
        (d/with-read-transaction [db conn]
          (doseq [[with n] [[[] 2] ['[:with ?member] 6]]]
            (let [query    (into (into form with) clauses)
                  prepared (d/prepare-q db query)
                  plan     (d/explain {:run? true} query db)]
              (is (= [[100 n]] (d/q query db) (prepared []) (:result plan)))
              (is (memo/alternative-satisfies?
                    (:executed-plan-alternative plan)
                    (:physical-plan-demand plan))))))))))

(deftest check-bound-page-columns-against-the-consumer
  (let [parsed (dp/parse-query '[:find ?e ?n :where [?e :n ?n]
                                 :order-by [?n :desc ?e :asc] :limit 2])
        sink   {:op :top-k :outputs [0 1] :order [[1 :desc] [0 :asc]]
                :offset 0 :limit 2}
        shape  {:rows 10 :limit 2 :ordering (:qorder parsed)
                :slot-vars '[?e ?n] :sink sink}
        choose (fn [actual]
                 (let [program (ir/terminal-plan
                                 {:n {:db/valueType :db.type/long}}
                                 [:n] true [] nil actual)]
                   (is (= :top-k (:kernel (ir/analyze program))))
                   (direct/choose parsed :column-top-k
                                  (assoc shape :physical-ir program))))]
    (is (some? (choose sink)))
    (doseq [bad [(assoc sink :outputs [1 0])
                 (assoc sink :order [[0 :desc] [1 :asc]])
                 (assoc sink :offset 1)
                 (assoc sink :limit 1)]]
      (is (nil? (choose bad))))))

(deftest empty-store-and-simulated-writes-use-distinct-inputs
  (with-open [^Closeable conn (d/create-conn
                                nil {:n {:db/valueType :db.type/long}})]
    (let [form    '[:find ?n :where [?e :n ?n] [(> ?n 1)]]
          empty   (d/explain {:run? true} form @conn)
          overlay (:db-after (d/tx-data->simulated-report
                               @conn [[:db/add 1 :n 2]]))
          plan    (d/explain {:run? true} form overlay)
          program (verify-program plan :merged-datoms)]
      (is (empty? (:result empty)))
      (verify-program empty :empty)
      (is (= #{[2]} (:result plan) (d/q form overlay)))
      (is (nil? (ir/analyze (update program :operators pop)))))))

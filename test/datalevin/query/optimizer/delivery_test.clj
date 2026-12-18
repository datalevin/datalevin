(ns datalevin.query.optimizer.delivery-test
  (:require
   [clojure.test :refer [deftest is use-fixtures]]
   [datalevin.core :as d]
   [datalevin.parser :as dp]
   [datalevin.query :as q]
   [datalevin.query.aggregate :as agg]
   [datalevin.query.execute.fused-aggregate :as fused]
   [datalevin.query.optimizer.delivery :as delivery]
   [datalevin.query.optimizer.memo :as memo]
   [datalevin.query.optimizer.requirements :as req]
   [datalevin.query.plan.alternative-ir :as alternative]
   [datalevin.test.core :refer [db-fixture]])
  (:import
   [java.io Closeable]))

(use-fixtures :each db-fixture)

(defn- demand [form]
  (let [parsed (dp/parse-query form)]
    (req/with-result-processor (req/terminal parsed) parsed)))

(defn- legal? [request choice]
  (memo/alternative-satisfies? {:properties (delivery/properties choice)}
                               request))

(def ^:private grouped
  '[:find ?g (sum ?v) :with ?e
    :where [?e :g ?g] [?e :v ?v] [?e :other ?x]
    :order-by [?g :asc]])

(deftest only-complete-raw-inputs-can-use-the-result-processor
  (let [request (demand grouped)
        rows    (delivery/rows '#{?g ?v ?e})
        legal   #(memo/alternative-satisfies? {:properties %} request)]
    (is (legal rows))
    (is (not (memo/properties-satisfy? rows request)))
    (is (not (legal (assoc rows :complete? false))))
    (is (not (legal (assoc rows :window [0 1]))))
    (is (not (legal (assoc rows :reduction {:with #{}}))))
    (doseq [v (:basis request)]
      (is (not (legal (update rows :bindings disj v)))))))

(def ^:private fused-choice
  '{:summary {:operator :fused-aggregate}
    :columns {?e 0 ?g 1 ?v 2 ?x 3}
    :witness-slots #{0}
    :aggregate-columns [1 2]
    :physical-ir {:input {:op :entity-rows :width 4}
                  :operators []
                  :sink {:op :group-aggregate :outputs [[:key 1] [:sum 2]]}}})

(deftest check-the-producers-actual-slots-before-pricing
  (let [request (demand grouped)
        choice  fused-choice
        props   (delivery/properties choice)
        change  #(assoc-in choice [:physical-ir :sink :outputs] %)]
    (is (legal? request choice))
    (is (= (:reduction request) (:reduction props)))
    (is (nil? (:ordering props)))
    (doseq [bad [(change [[:key 1] [:sum 3]])
                 (change [[:key 3] [:sum 2]])
                 (change [[:sum 2] [:key 1]])
                 (change [[:key 1] [:avg 2]])
                 (change [[:key 1] [:sum 2] [:sum 2]])
                 (change [[:key 1] [:sum 9]])
                 (assoc choice :witness-slots #{3})
                 (assoc choice :witness-slots #{})
                 (assoc-in choice [:columns '?x] 2)]]
      (is (not (legal? request bad)) (pr-str bad)))))

(deftest retry-when-a-valid-program-reads-a-different-variable
  (let [props (delivery/properties fused-choice)
        raw   (delivery/rows '#{?g ?e ?v})
        picks [(memo/->Candidate :fused-aggregate props 1)
               (memo/->Candidate :conventional raw 2)]
        run   (fn [slot]
                (memo/optimize
                  :group (demand grouped) nil
                  {:generate (fn [_ _] picks)
                   :price (fn [{:keys [payload]} _ _]
                            {:plan fused-choice :cost payload :size 1})
                   :lower #(assoc-in (:physical-ir %) [:sink :outputs 1 1] slot)
                   :bind (fn [choice {:keys [kernel]}]
                           {:choice choice :kernel kernel})
                   :bound-properties delivery/bound-properties}))
        bad   (run 3)]
    (is (= :fused-aggregate (get-in (run 2) [:selected :kind])))
    (is (= :conventional (get-in bad [:selected :kind])))
    (is (= [{:kind :fused-aggregate :reason :unsupported-lowering}]
           (:rejected bad)))))

(deftest check-column-order-even-when-the-binding-set-is-unchanged
  (let [plan '{:kernel :project
               :choice {:summary {:operator :column-scan}
                        :slot-vars [?e ?g] :symbols [?e ?g]
                        :physical-ir {:sink {:outputs [0 1]}}}}]
    (is (= '#{?e ?g} (:bindings (delivery/bound-properties plan))))
    (is (nil? (delivery/bound-properties
                (assoc-in plan [:choice :physical-ir :sink :outputs] [1 0]))))))

(deftest collected-tuples-must-match-the-consumer-positionally
  (let [request (demand '[:find ?g ?e ?g :where [?e :g ?g]])
        slots   '[?e ?g]
        scan    (fn [outputs]
                  {:summary     {:operator :column-scan}
                   :slot-vars   slots
                   :symbols     (mapv slots outputs)
                   :physical-ir {:sink {:outputs outputs}}})
        rows    (delivery/rows '#{?e ?g})]
    (is (memo/alternative-satisfies? {:properties rows} request))
    (is (legal? request (scan [1 0 1])))
    (is (not (legal? request (scan [0 1 1]))))
    (is (not (legal? request (scan [1 0]))))))

(deftest repeated-keys-need-their-own-result-positions
  (let [request (demand '[:find ?g (count ?e) ?g :where [?e :g ?g]])
        keys    (get-in request [:reduction :key-columns])]
    (is (= '{0 ?g 2 ?g} keys))
    (is (not= (:reduction request)
              (req/reduced-output '[[:key ?g] [count ?e]] #{})))))

(deftest count-inputs-and-fixed-layouts-are-independent-of-demand
  (let [counts  '{:summary {:operator :counts}
                  :slot-vars [?g ?x] :entity ?e
                  :physical-ir {:sink {:outputs [[:key 0] [:count]]}}}
        request (demand '[:find ?g (count ?e)
                          :where [?e :g ?g] [?e :other ?x]])]
    (is (legal? request counts))
    (is (not (legal? request (assoc counts :entity '?x))))
    (is (not (legal? request (assoc counts :slot-vars '[?x ?g])))))
  (let [choice  '{:summary {:operator :grouped-reference}
                  :output-vars [?g ?r ?f]}
        request (demand '[:find ?g (count-distinct ?r) (count ?f)
                          :where [?f :root ?r] [?r :group ?g]])]
    (is (legal? request choice))
    (is (not (legal? request (assoc choice :output-vars '[?g ?f ?r]))))
    (is (not (legal? request (assoc choice :output-vars '[?g ?r]))))))

(deftest counter-sharing-preserves-each-witness
  (let [choice  '{:summary {:operator :factored-count}
                  :columns [[count :db/id]] :output-vars [?e] :grouped? false
                  :order [:v] :weights [:v :v] :weight-vars [?a ?b]
                  :factors [{:per ?e :attr :v :var ?a}
                            {:per ?e :attr :v :var ?b}]}
        request (demand '[:find (count ?e) . :with ?a ?b
                          :where [?e :v ?a] [?e :v ?b]])]
    (is (legal? request choice))
    (is (not (legal? request (assoc choice :weights [:v]))))
    (is (not (legal? request (assoc choice :weight-vars '[?a ?a]))))
    (is (not (legal? request (assoc choice :output-vars '[?a]))))
    (is (not (legal? request (assoc-in choice [:factors 1 :var] '?a))))))

(deftest bound-counter-offsets-must-preserve-existence-and-multiplicity
  (let [choice '{:summary {:operator :factored-aggregate}
                 :factors [{:per ?e :attr :v :var ?v}
                           {:per ?e :attr :g :var ?g}]
                 :order [:v :g] :numeric #{:v}
                 :columns [[sum :v]] :output-vars [?v] :grouped? false
                 :weights [:v] :weight-vars [?v]}
        props  (delivery/properties choice)
        bound  (assoc choice
                      :physical-ir (alternative/factored choice)
                      :columns '[[sum 0]] :offsets (long-array [0])
                      :checks (long-array [0 5]))
        actual #(delivery/bound-properties
                  {:kernel :factored-aggregate :choice %})]
    (is (= props (actual bound)))
    (is (= #{:multiplicity} (get-in props [:contributions '[?e :g ?g]])))
    (is (nil? (actual (assoc bound :checks (long-array [0])))))
    (is (nil? (actual (assoc bound :offsets (long-array [5])))))
    (is (nil? (actual (assoc bound :columns '[[sum 5]]))))))

(deftest cached-plans-preserve-projection-and-witness-identity
  (let [schema {:g {:db/valueType :db.type/string}
                :v {:db/valueType :db.type/long}
                :other {:db/valueType :db.type/long}}]
    (with-open [^Closeable conn (d/create-conn nil schema
                                               {:cache-limit 0 :wal? false})]
      (d/transact! conn [{:g "a" :v 3 :other 8}
                         {:g "a" :v 3 :other 9}
                         {:g "b" :v 5 :other 7}])
      (binding [q/*cache?*                false
                fused/*min-input*         0
                fused/*min-scan-fraction* 0]
        (doseq [[cols expected] '[[[?g (sum ?v)] [["a" 6] ["b" 5]]]
                                  [[(sum ?v) ?g] [[6 "a"] [5 "b"]]]
                                  [[?g (sum ?x)] [["a" 17] ["b" 7]]]
                                  [[?g (sum ?v)] [["a" 6] ["b" 5]]]]]
          (let [form  (into (into [:find] cols) (drop 3 grouped))
                page  (into form [:limit 1 :offset 1])
                info  (d/explain {:run? true} form @conn)
                raw   (binding [agg/*unique-group-aggregation?* false]
                        (d/explain {:run? true} form @conn))]
            (is (= expected (:result raw) (:result info) (d/q form @conn)))
            (is (= [(last expected)] (d/q page @conn)
                   (:result (d/explain {:run? true} page @conn))))
            (is (= :fused-aggregate
                   (get-in info [:executed-plan-alternative :kind])))
            (let [props (get-in raw [:selected-plan-alternative :properties])]
              (is (nil? (:reduction props)))
              (is (nil? (:ordering props))))))))))

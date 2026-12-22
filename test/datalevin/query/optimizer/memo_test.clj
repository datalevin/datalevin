(ns datalevin.query.optimizer.memo-test
  (:require
   [clojure.test :refer [deftest is use-fixtures]]
   [datalevin.core :as d]
   [datalevin.query.access :as access]
   [datalevin.query.optimizer.memo :as memo]
   [datalevin.query.plan.physical-ir :as ir]
   [datalevin.test.core :refer [db-fixture]])
  (:import
   [java.io Closeable]))

(use-fixtures :each db-fixture)

(deftest reject-before-pricing-and-lower-only-the-winner
  (let [events   (atom [])
        demand   '{:basis #{?p ?i} :quality :exact}
        complete '{:bindings #{?p ?i} :quality :exact :complete? true}
        family
        {:generate
         (fn [request facts]
           (is (= request demand))
           (is (= 9 (:entries facts)))
           [(memo/->Candidate :conventional complete 10)
            (memo/->Candidate :drops-witness
                              (assoc complete :bindings '#{?p}) 0)
            (memo/->Candidate :approximate
                              (assoc complete :quality :approximate) 1)
            (memo/->Candidate :truncated
                              (assoc complete :complete? false) 1)
            (memo/->Candidate :compact complete 3)])
         :price
         (fn [{:keys [kind payload]} _ facts]
           (swap! events conj [:price kind])
           {:cost payload :size (:entries facts) :plan {:kind kind}})
         :lower
         (fn [plan]
           (swap! events conj [:lower (:kind plan)])
           '{:input {:op :access-rows :columns [?p ?i]} :operators []
             :sink {:op :residual-query :columns [?p ?i]}})
         :bind
         (fn [plan analysis]
           (swap! events conj [:bind (:kernel analysis)])
           plan)}
        result   (memo/optimize :root demand {:entries 9} family)]
    (is (= [[:price :conventional] [:price :compact]
            [:lower :compact] [:bind :access-fragment]]
           @events))
    (is (= [:drops-witness :approximate :truncated]
           (mapv :kind (:rejected result))))
    (is (= [:compact] (mapv :kind (:frontier result))))
    (is (= [:conventional :compact] (mapv :kind (:alternatives result))))
    (is (= :compact (:kind (:selected result))))
    (is (nil? (memo/optimize :root demand {:entries 9}
                             (assoc family :generate (constantly [])))))
    ;; The cheaper candidate dominated the fallback before lowering.
    (let [retry (memo/optimize :root demand {:entries 9}
                               (assoc family :lower (constantly {})))]
      (is (= :conventional (:kind (:selected retry))))
      (is (= :unsupported-lowering (:reason (peek (:rejected retry))))))))

(deftest binding-must-preserve-a-completion-proof
  (let [demand   '{:basis #{?e} :ordering [?e :asc] :limit 2}
        page     '{:bindings #{?e} :ordering [?e :asc]
                   :complete? false :window [0 2]}
        partial  (dissoc page :window)
        full     (assoc partial :complete? true)
        fast     (memo/->Candidate :page page 1)
        fallback (memo/->Candidate :conventional full 2)
        run      (fn [actual choices]
                   (memo/optimize
                     :page demand nil
                     {:generate (fn [_ _] choices)
                      :price (fn [{:keys [payload]} _ _]
                               {:plan {} :size 2 :cost payload})
                      :lower (constantly
                               '{:input {:op :access-rows :columns [?e]}
                                 :operators []
                                 :sink {:op :residual-query :columns [?e]}})
                      :bind (fn [plan _] (assoc plan :delivery actual))
                      :bound-properties :delivery}))
        select   #(run % [fast fallback])
        adaptive (assoc partial :capabilities access/top-k-proof-capabilities)]
    (doseq [actual [partial (assoc page :window [1 2])
                    (update adaptive :capabilities disj :tie-complete)]]
      (is (not (memo/alternative-satisfies? {:properties actual} demand)))
      (let [result (select actual)]
        (is (= :conventional (get-in result [:selected :kind])))
        (is (= [{:kind :page :reason :unsupported-lowering}]
               (:rejected result)))))
    (is (nil? (run partial [fast])))
    ;; The consumer could accept a page, but a producer priced as a
    ;; complete stream must still deliver all rows.
    (is (nil? (run page [(assoc fast :properties full)])))
    (doseq [actual [page full adaptive]]
      (is (memo/alternative-satisfies? {:properties actual} demand))
      (is (= :page (get-in (select actual) [:selected :kind]))))))

(deftest common-window-preserves-the-incumbent-and-its-price
  (let [demand  '{:required-vars #{?e} :quality :exact
                  :ordering [?e :asc] :limit 3 :offset 1}
        full    '{:bindings #{?e} :quality :exact :complete? true}
        partial (assoc full :complete? false :tuple-columns '[?e]
                       :ordering (:ordering demand) :window [1 3])
        base    {:kind :conventional :logical-key :root :properties full
                 :cost 10 :size 7}
        current {:logical-key :root :selected base :frontier [base]
                 :alternatives [base] :demand (assoc demand :required-count 4)}
        offer   {:demand (assoc demand :tuple-columns '[?e])
                 :selected {:kind :column-top-k :properties partial
                            :cost 5 :size 3 :plan {:delivery partial}}}
        choose  #(memo/compare-window current %)]
    (is (= :column-top-k (get-in (choose offer) [:selected :kind])))
    (is (nil? (memo/compare-window
                (assoc-in current [:demand :complete?] true) offer)))
    (doseq [extra '[{:tuple-columns [?v]}
                    {:basis #{?e ?hidden}}
                    {:with #{?hidden}}
                    {:grouping #{?hidden}}
                    {:capabilities #{:complete}}]]
      (is (nil? (memo/compare-window
                  (update current :demand merge extra) offer))))
    (doseq [cost [10 20]]
      (let [result (choose (assoc-in offer [:selected :cost] cost))]
        (is (= base (:selected result) (first (:alternatives result))))))
    (doseq [bad [(assoc-in offer [:demand :offset] 2)
                 (assoc-in offer [:demand :required-vars] '#{?e ?hidden})
                 (update-in offer [:selected :plan :delivery] dissoc :window)
                 (assoc-in offer [:selected :plan :delivery :tuple-columns]
                           '[?other])]]
      (is (nil? (choose bad))))))

(deftest a-window-is-a-single-finite-page
  (let [demand {:offset 0 :limit 2}
        page   {:window [0 2] :complete? false}]
    (is (memo/properties-satisfy? page demand))
    (doseq [bad [(assoc page :complete? true)
                 (assoc page :capabilities #{:complete})]]
      (is (not (memo/properties-satisfy? bad demand))))
    (doseq [bad [[] [0 0] [-1 2] [0 nil] [0 2 3] [0 4]]]
      (is (not (memo/properties-satisfy?
                 (assoc page :window bad)
                 (assoc demand :window bad)))))))

(deftest access-program-validates-each-input-layout
  (let [program '{:input     {:op :access-rows :columns [?p]}
                  :operators [{:op :index-join :clause 1
                               :requires #{?p} :produces [?i]}
                              {:op :hash-join :clause 2
                               :requires #{?i} :produces [?v]}]
                  :sink      {:op :residual-query :columns [?p ?i ?v]}}]
    (is (= '[[?p ?i] [?p ?i ?v]]
           (mapv :columns (:steps (ir/analyze program)))))
    (is (nil? (ir/analyze (update program :operators #(vec (rseq %))))))
    (is (nil? (ir/analyze (assoc-in program [:sink :columns] '[?v]))))
    (is (nil? (ir/analyze (assoc-in program [:operators 1 :clause] 1))))
    (is (nil? (ir/analyze (assoc-in program [:operators 0 :op] :unknown))))))

(def ^:private many
  {:db/valueType :db.type/long :db/cardinality :db.cardinality/many})

(deftest evidence-and-repeated-witnesses-reach-the-executable-program
  (with-open [^Closeable conn (d/create-conn nil {:i many :l many :k many}
                                             {:cache-limit 0 :wal? false})]
    (d/transact! conn [{:db/id 1 :i [1 2 3] :l [5 6] :k [3 4]}
                       {:db/id 2 :i [3 4] :l [5] :k [6]}])
    (let [form    '[:find (sum ?i) . :with ?p ?j
                    :where [?p :i ?i] [?p :i ?j] [?p :l ?l]
                    [?p :k ?k] [(<= 3 ?k 4)]]
          plan    (d/explain {:run? true :evidence? true} form @conn)
          facts   (filter #(= :factored-aggregate (:purpose %))
                          (get-in plan [:evidence :observations]))
          program (get-in plan [:selected-plan-alternative :physical-ir])
          layout  (ir/analyze program)]
      (is (= 18 (:result plan) (d/q form @conn)))
      (is (= {:i 5 :l 3 :k 2} (into {} (map (juxt :attr :value)) facts)))
      (is (= 3 (count facts)))
      (is (every? #(= {:counts 1} (:work %)) facts))
      (is (= program (get-in plan [:fused-aggregation :physical-ir])
             (get-in plan [:executed-plan-alternative :physical-ir])))
      (is (= :factored-aggregate (:kernel layout)))
      (is (= [:i :i] (get-in program [:sink :weights])))
      (is (= 2 (count (:slots layout))))
      (is (= (repeat 2 (get-in layout [:slots :i])) (:offsets layout)))
      (is (nil? (ir/analyze (assoc-in program [:sink :weights] [:missing]))))
      (is (nil? (ir/analyze
                  (assoc-in program [:sink :outputs] '[[sum :l]])))))))

(deftest selected-access-program-reaches-the-result
  (let [schema {:rank {:db/valueType :db.type/long}
                :keep {:db/valueType :db.type/boolean}
                :tag  many}
        form   '[:find ?p ?rank ?tag :in $ ?max
                 :where [?p :rank ?rank] [(<= ?rank ?max)]
                 [?p :keep true] [?p :tag ?tag]
                 :order-by [?rank :desc ?p :asc ?tag :asc] :limit 4]]
    (with-open [^Closeable conn (d/create-conn nil schema {:wal? false})]
      (d/transact! conn (mapv (fn [^long p]
                                {:db/id p :rank p :keep (even? p) :tag [2 1]})
                              (range 1 501)))
      (let [plan    (d/explain {:run? true} form @conn 499)
            chosen  (:selected-plan-alternative plan)
            program (:physical-ir chosen)]
        (is (= [[498 498 1] [498 498 2] [496 496 1] [496 496 2]]
               (:result plan) (d/q form @conn 499)))
        (is (= :access (:kind chosen)))
        (is (= :access-fragment (:kernel (ir/analyze program))))
        (is (= program (get-in plan [:executed-plan-alternative :physical-ir])
               (get-in plan [:plan :physical-ir])))
        (is (= (mapv :type (:operators chosen))
               (mapv :op (:operators program))))
        (is (= (:fragment-cols chosen) (get-in program [:sink :columns])))))))

(deftest extend-a-bound-root-without-repricing-its-fallback
  (let [demand '{:basis #{?x ?e} :with #{?e} :quality :exact}
        rows   '{:bindings #{?x ?e} :complete? true :quality :exact}
        base   {:kind :access :cost 8 :properties rows
                :plan {:fallback :ordinary}}
        prior  {:logical-key :query :selected base
                :frontier [base] :alternatives [base]}
        family {:generate (fn [_ offers]
                            (map (fn [[k cost]]
                                   (memo/->Candidate k rows cost))
                                 offers))
                :price (fn [{:keys [payload kind]} _ _]
                         {:cost payload :size 1 :plan {:kind kind}})
                :lower (constantly
                         '{:input {:op :access-rows :columns [?x ?e]}
                           :operators []
                           :sink {:op :residual-query :columns [?x ?e]}})
                :bind (fn [plan _]
                        (assoc plan :delivery
                               (if (= :lost (:kind plan))
                                 (assoc rows :bindings '#{?x})
                                 rows)))
                :bound-properties :delivery}
        extend #(memo/extend-root prior demand % family)]
    (doseq [offers [[[:lost 1] [:native 7]] [[:native 7] [:lost 1]]]]
      (let [result (extend offers)]
        (is (= :native (get-in result [:selected :kind])))
        (is (= :lost (get-in result [:rejected 0 :kind])))
        (is (= base (first (:alternatives result))))))
    (is (identical? base (:selected (extend [[:lost 1] [:native 8]]))))
    (is (identical? base (:selected (extend [[:native 9]]))))
    (doseq [invalid [(assoc rows :bindings '#{?x})
                     (assoc rows :complete? false) nil]]
      (let [lost (assoc-in prior [:selected :plan :delivery] invalid)]
        (is (nil? (memo/extend-root lost demand [[:native 9]] family)))))))

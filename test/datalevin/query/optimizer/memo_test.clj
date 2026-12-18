(ns datalevin.query.optimizer.memo-test
  (:require
   [clojure.test :refer [deftest is use-fixtures]]
   [datalevin.core :as d]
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

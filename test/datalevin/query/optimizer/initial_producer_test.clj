(ns datalevin.query.optimizer.initial-producer-test
  (:require
   [clojure.test :refer [deftest is use-fixtures]]
   [datalevin.constants :as c]
   [datalevin.core :as d]
   [datalevin.parser :as dp]
   [datalevin.query :as q]
   [datalevin.query.aggregate :as agg]
   [datalevin.query.optimizer.evidence :as evidence]
   [datalevin.query.optimizer.join-enumeration :as enumeration]
   [datalevin.query.optimizer.plan-build.deferred :as deferred]
   [datalevin.query.optimizer.plan-build.producer :as producer]
   [datalevin.query.optimizer.plan-build.scan :as scan]
   [datalevin.query.plan-cache :as pc]
   [datalevin.test.core :refer [db-fixture]]
   [datalevin.util :as u])
  (:import
   [datalevin.utl LRUCache]
   [java.io Closeable]))

(use-fixtures :each db-fixture)

(def ^:private schema
  {:order/status {:db/valueType :db.type/keyword}
   :order/team {:db/valueType :db.type/ref}
   :member/team {:db/valueType :db.type/ref}})

(defn- orders [with]
  (into (into '[:find ?team (count ?order)] with)
        '[:where [?order :order/status :open]
          [?order :order/team ?team]
          [?member :member/team ?team]
          :order-by [?team :asc]]))

(defn- decision [report stage]
  (some #(when (= stage (:stage %)) %)
        (get-in report [:producer-search :decisions])))

(defn- populate! [conn order-count members]
  ;; Interleave entity IDs so sorting a batch by ID can split a team.
  (d/transact!
    conn
    (concat
      (for [i (range order-count)
            :let [n (long i)]]
        {:db/id (inc n)
         :order/status (if (= 3 (rem (quot n 20) 4)) :closed :open)
         :order/team (+ 3000 (rem n 20))})
      (for [i (range (* 20 (long members)))]
        {:db/id (+ 4000 (long i)) :member/team (+ 3000 (rem (long i) 20))}))))

(deftest compare-scans-through-the-witness-consuming-join
  (with-open [^Closeable conn (d/create-conn nil schema
                                             {:wal? false :cache-limit 0
                                              :background-sampling? false})]
    ;; Each team has 60 open orders, 20 closed orders and 200 members.
    (populate! conn 1600 200)
    (binding [q/*cache?*                  false
              pc/*plan-cache*             (LRUCache. 16)
              c/magic-cost-hash-join      60.0
              c/hash-join-max-probe-keys  1200
              u/*reservoir-sampling-seed* 396]
      (let [witness  '[:with ?member]
            expected (fn [n] (mapv #(vector % n) (range 3000 3020)))]
        (d/with-read-transaction [db conn]
          (doseq [[with n ordered?] [[[] 60 false] [witness 12000 true]]]
            (let [form   (orders with)
                  result (d/explain {:run? true :evidence? true} form db)
                  scans  (:alternatives (decision result :initial-producers))
                  finish (:alternatives (decision result :grouped-finish))
                  agg    (:unique-group-aggregation result)
                  prep   (d/prepare-q db form)]
              (is (= (expected n) (:result result) (d/q form db) (prep [])))
              (is (some #(and (= :choose-span (:stage %))
                              (= '?order (:entity %))
                              (= [:selected :proposed]
                                 (mapv :outcome (:alternatives %))))
                        (get-in result [:producer-search :decisions])))
              (is (= [:initial-scan :group-scan :group-membership]
                     (mapv :kind scans)))
              (is (= [:retained :dominated :retained] (mapv :outcome scans)))
              (is (= 1200 (get-in scans [2 :membership :keys])))
              (is (< (long (:cost (first scans)))
                     (long (:cost (peek scans)))
                     (long (:cost (second scans)))))
              (is (pos? (get-in finish [0 :cost-breakdown :enforcer])))
              (is (zero? (get-in finish [1 :cost-breakdown :enforcer])))
              (let [winner (if ordered? (second finish) (first finish))
                    root   (:selected-plan-alternative result)]
                (is (= (select-keys (:cost-breakdown winner)
                                    [:grouping :enforcer])
                       (select-keys (:cost-breakdown root)
                                    [:grouping :enforcer]))))
              (is (= (if ordered?
                       [:higher-cost :selected]
                       [:selected :higher-cost])
                     (mapv :outcome finish)))
              (when ordered?
                (is (= :ordered-count (:aggregation agg)))
                (is (true? (:order-verified agg))))))
          ;; Force the other producer with the same witnesses and reduce
          ;; the search budget. The whole answer must be identical.
          (binding [c/plan-search-max                  1
                    c/magic-cost-hash-join-output-cell 0.0]
            (let [info (d/explain {:run? true :evidence? true}
                                  (orders witness) db)]
              (is (= (expected 12000) (:result info)))
              (is (= :selected (get-in (decision info :grouped-finish)
                                       [:alternatives 0 :outcome]))))))
        ;; Never retain a trial's rows in the application's plan cache.
        (d/transact! conn [[:db/add 1 :order/status :closed]])
        (is (= (assoc-in (expected 12000) [0 1] 11800)
               (d/q (orders witness) @conn)))))))

(deftest bounded-membership-and-batch-order
  (with-open [^Closeable conn (d/create-conn nil schema
                                             {:cache-limit 0
                                              :background-sampling? false})]
    (populate! conn 160 12)
    (binding [q/*cache?*                          false
              pc/*plan-cache*                     (LRUCache. 16)
              c/query-pipe-batch-size             30
              c/init-exec-size-threshold          5
              c/hash-join-max-probe-keys          120
              c/magic-cost-hash-join              60.0
              c/magic-cost-hash-join-output-cell  500.0
              u/*reservoir-sampling-seed*         396]
      (let [form     (orders '[:with ?member])
            expected (mapv #(vector % 72) (range 3000 3020))
            explain  #(d/explain {:run? true :evidence? true} % @conn)
            prepare  (d/prepare-q @conn form)]
        (doseq [[limit outcomes] [[119 [:retained :declined]]
                                  [120 [:dominated :retained]]]]
          (binding [c/hash-join-max-probe-keys limit]
            (let [report (explain form)
                  scans  (decision report :initial-producers)
                  agg    (:unique-group-aggregation report)]
              (is (= outcomes (mapv :outcome (rest (:alternatives scans)))))
              (is (= expected (:result report) (d/q form @conn) (prepare [])))
              (let [finish (:alternatives (decision report :grouped-finish))
                    root   (get-in report [:selected-plan-alternative
                                           :cost-breakdown])]
                (is (= (= 120 limit) (zero? (double (:enforcer root)))))
                (when (= 119 limit)
                  (is (= :replay (:kind (second finish))))
                  (is (= :selected (:outcome (first finish))))
                  (is (= (mapv #(get-in % [:cost-breakdown :enforcer]) finish)
                         (repeat 2 (:enforcer root))))))
              (is (= (= 120 limit) (= :ordered-count (:aggregation agg)))))))
        ;; A more expensive membership build can still avoid replay.
        (binding [c/magic-cost-hash-join 100.0
                  pc/*plan-cache* (LRUCache. 16)]
          (let [report (explain form)
                [_ scan semi] (:alternatives
                                (decision report :initial-producers))]
            (is (< (long (:cost scan)) (long (:cost semi))))
            (is (= :retained (:outcome semi)))
            (is (= :ordered-count
                   (get-in report [:unique-group-aggregation :aggregation])))
            (is (= expected (:result report)))))
        (binding [agg/*unique-group-aggregation?* false]
          (let [report (explain form)]
            (is (nil? (decision report :grouped-finish)))
            (is (nil? (:unique-group-aggregation report)))
            (is (= expected (:result report)))))
        ;; A materialized lookup can remove the ordered alternative. The
        ;; sort still sees only the 20 teams, never the 1440 witnesses.
        (binding [c/init-exec-size-threshold 1000
                  pc/*plan-cache* (LRUCache. 16)]
          (let [report (explain form)]
            (is (= expected (:result report)))
            (is (= (* 20.0 (/ (Math/log 20.0) (Math/log 2.0)))
                   (get-in report [:selected-plan-alternative
                                   :cost-breakdown :enforcer])))))
        (let [desc   (into (pop form) '[[?team :desc] :offset 2 :limit 4])
              report (explain desc)
              finish (decision report :grouped-finish)
              prices (mapv #(get-in % [:cost-breakdown :enforcer])
                           (:alternatives finish))]
          (is (= (take 4 (drop 2 (reverse expected))) (:result report)))
          (is (= (first prices) (get-in report [:selected-plan-alternative
                                                :cost-breakdown :enforcer])))
          ;; The top six groups cover the offset and the requested page.
          (is (= (repeat 2 (* 20.0 (/ (Math/log 6.0) (Math/log 2.0))))
                 prices)))
        ;; Grow the point posting beyond the budget on a new read view.
        (d/transact! conn [[:db/add 61 :order/status :open]])
        (let [predict #(when (and (= :scan-entries (:quantity %))
                                  (= :order/status (:attr %))) 1)
              db      (evidence/with-estimator @conn :small predict)
              report  (d/explain {:run? true :evidence? true} form db)
              scans   (decision report :initial-producers)]
          ;; An advisory price below the cap cannot certify eligibility.
          (is (= :declined (get-in scans [:alternatives 2 :outcome])))
          (is (= (assoc-in expected [0 1] 84)
                 (d/q form @conn) (prepare []) (:result report))))))))

(deftest charge-for-the-required-sort
  (let [ordinary {:size 1000 :cost 100}
        prefer?  (fn [order]
                   (:prefix-opportunity
                     (enumeration/finish-grouping
                       ordinary
                       {:size 1000 :cost 150
                        :prefix-opportunity
                        {:consumer {:key-column 1 :ordering order}
                         :estimated-groups 20}})))]
    (binding [c/magic-cost-hash-join-output-cell 0.0]
      (is (prefer? [1 :asc]))
      (is (not (prefer? [0 :asc])))
      (is (not (prefer? [1 :desc])))
      (is (not (prefer? nil))))))

(deftest decline-an-unusable-grouping-path
  (let [desc    {:kind :group-scan :path [:free 0] :attr :order/team
                 :key '?team :primary [:bound 0]}
        node    {::scan/alternative desc :mpath [:bound 0]
                 :free [{:attr :order/team :var '?team :count 8}]
                 :bound [{:attr :order/status :val :open :count 5}]}
        base    {:steps [{:cols '[?order #{:order/team ?team}]}]}
        attempt #(scan/group-scan nil schema '?order %1 %2 '?team)]
    (is (nil? (attempt (assoc-in node [:free 0 :var] '?other) base)))
    (is (nil? (attempt (assoc-in node [:free 0 ::scan/count-kind] :lower-bound)
                       base)))
    (is (nil? (attempt node (assoc-in base [:steps 0 :result] []))))
    (doseq [attr [:order/team :order/status]]
      (let [many (assoc-in schema [attr :db/cardinality] :db.cardinality/many)]
        (is (nil? (scan/group-scan nil many '?order node base '?team)))))
    (is (nil? (::scan/alternative (scan/recount-node node '?order))))))

(deftest deferred-attributes-must-survive-reordering
  (let [eager  [{:cost 100 :steps [{:cols '[?e ?v]}]}]
        choose (fn [cols groups]
                 (#'deferred/choose-component
                   eager [{:cost 50 :steps (mapv #(hash-map :attribute-group %
                                                            :cols cols)
                                                 groups)}]
                   {:filter {} :project {}} 0.0))]
    (is (= :deferred (choose '[?v ?e] [:filter :project])))
    (is (= :eager (choose '[?e] [:filter :project])))
    (is (= :eager (choose '[?v ?e] [:project])))
    (is (= :eager (choose '[?v ?e] [:filter :project :filter])))))

(deftest a-rule-seed-must-deliver-its-keys-together
  (let [trial  {:eligible? true :materialization-cost 0.0
                :context {:rels [{:attrs '{?order 0}} {:attrs '{?team 0}}]}}
        seed   (producer/seed :rule-anchor '#{?order ?team} trial)
        result (producer/choose {} 10.0 seed)]
    (is (false? (:selected? result)))
    (is (nil? (:candidate-cost result)))
    (doseq [attrs '[{?order 0 ?team 0}
                    {?order -1 ?team 0}
                    {?order 0 ?team nil}]]
      (is (nil? (producer/relation-covering-vars
                  [{:attrs attrs}] '[?order ?team]))))))

(deftest a-completed-seed-still-owes-the-original-witness
  (let [parsed   (dp/parse-query '[:find ?v :with ?e :where [?e :v ?v]])
        baseline {:parsed-q parsed :rels [{:attrs '{?v 0 ?e 1}}]}
        choose   (fn [attrs]
                   (let [context {:parsed-q (assoc parsed :qorig-where []
                                                   :qwhere [])
                                  :rels [{:attrs attrs}]}
                         trial   {:eligible? true :materialization-cost 1.0
                                  :context context}]
                     (producer/choose
                       baseline 100.0
                       (producer/seed :value-anchor '#{?v} trial))))
        dropped  (choose '{?v 0})]
    (is (false? (:selected? dropped)))
    (is (= (:rels baseline) (get-in dropped [:context :rels])))
    (is (:selected? (choose '{?v 0 ?e 1})))))

(deftest seed-comparison-excludes-scheduling-priority
  (let [offer (fn [priority]
                (producer/seed :value-anchor '#{?order}
                               {:eligible? true :context {:result-set #{}}
                                :saving priority :materialization-cost 12.0}))
        cold  (offer -200.0)
        hot   (offer 200.0)]
    (is (= cold hot))
    (is (false? (:selected? (producer/choose {} 10.0 hot))))
    (is (true? (:selected? (producer/choose {} 15.0 cold))))
    (is (nil? (:context (producer/seed
                          :value-anchor '#{?order}
                          {:eligible? false :context {:result-set #{}}}))))))

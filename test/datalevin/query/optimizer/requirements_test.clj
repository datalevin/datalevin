(ns datalevin.query.optimizer.requirements-test
  (:require
   [clojure.test :refer [deftest is testing use-fixtures]]
   [datalevin.core :as d]
   [datalevin.parser :as dp]
   [datalevin.query :as q]
   [datalevin.query.cache :as cache]
   [datalevin.query.execute.factored-count :as factored]
   [datalevin.query.execute.late :as late]
   [datalevin.query.optimizer.allowance :as allowance]
   [datalevin.query.optimizer.evidence :as evidence]
   [datalevin.query.optimizer.requirements :as req]
   [datalevin.rules :as rules]
   [datalevin.test.core :refer [db-fixture]])
  (:import
   [java.io Closeable]))

(use-fixtures :each db-fixture)

(deftest runtime-prefix-must-preserve-the-remaining-scope
  (let [bound '#{?p}
        forms '[[?e :owner ?p] [?e :score ?s] [(< 0 ?s)] [(< ?s 5)]]
        valid #(req/legal-prefix? bound (req/clause-entries bound {} %1) %2)]
    (is (valid forms [1 2 3]))
    (is (not (valid forms [2 3 1])))
    (is (not (valid forms [1 2 2])))
    (doseq [barrier '[[(/ 1 ?p) ?q] (not [?p :score ?s])]]
      (let [pending (into [(first forms) barrier] (next forms))]
        (is (not (valid pending [2 3 4])))))))

(def ^:private many
  {:db/valueType :db.type/long :db/cardinality :db.cardinality/many})

(defn- database []
  (d/create-conn nil {:i many :l many :k many}
                 {:wal? false :cache-limit 0}))

(defn- compare-plan [db form]
  (binding [q/*cache?*     false
            cache/*cache?* false]
    (let [ordinary (binding [factored/*enabled?* false] (d/q form db))
          plan     (d/explain {:run? true} form db)]
      (is (= ordinary (:result plan) (d/q form db)) (pr-str form))
      plan)))

(deftest source-dependencies-are-separate-from-witness-identity
  (let [parsed   (dp/parse-query '[:find ?p (avg ?i) :with ?l
                                   :where [?p :i ?i] [?p :l ?l]])
        context  '{:rels                  [{:attrs {?input 0}}]
                   :graph                 {$ {?local {}} $other {?join {}}}
                   :late-clauses          [[(odd? ?i)] [(pos? ?late)]]
                   :optimizable-not-joins [(not-join [?x] [?x :k 1])]}
        source   (req/for-source (assoc context :parsed-q parsed) '$)
        consumer (req/result parsed source)]
    (is (= '#{?p ?i ?l} (:basis source) (req/basis parsed)))
    (is (= '#{?input ?join ?i ?late ?x} (:residual source)))
    (is (= '#{?p ?i ?l ?input ?join ?late ?x} (:required source)))
    (is (= '#{?p} (:group-by consumer)))
    (is (= #{:bindings} (req/branch-needs consumer '?p '?i)))
    (is (= #{:sum :multiplicity}
           (req/branch-needs (req/result parsed) '?p '?i)))
    (is (= #{:multiplicity} (req/branch-needs consumer '?p '?l)))
    (is (= #{:existence} (req/branch-needs consumer '?p '?z)))
    (is (= #{:distinct-keys}
           (req/branch-needs (req/result parsed) '?i '?p)))))

(deftest counts-cannot-recover-identities
  (is (req/supplies? #{:existence} #{:multiplicity}))
  (is (not (req/supplies? #{:multiplicity} #{:existence})))
  (doseq [need [:bindings :distinct-keys :sum :min :max]]
    (is (not (req/supplies? #{need} #{:multiplicity}))))
  (let [form '[:find (count-distinct ?i) . :with ?p
               :where [?p :i ?i] [?p :l ?l]]
        reqs (req/result (dp/parse-query form))]
    (is (contains? (req/branch-needs reqs '?p '?i) :distinct-keys)))
  (testing "a scalar minimum cannot supply the two smallest values"
    (let [form '[:find ?p (min 2 ?i) :where [?p :i ?i] [?p :l ?l]]
          reqs (req/result (dp/parse-query form))]
      (is (contains? (req/branch-needs reqs '?p '?i) :bindings)))))

(deftest retained-witnesses-determine-the-product
  (with-open [^Closeable conn (database)]
    (d/transact! conn [{:db/id 1 :i [1 2 3] :l [2 3 4 5]}
                       {:db/id 2 :i [1 2]}
                       {:db/id 3 :l [3 4]}])
    (let [match  #{:existence}
          weight #{:multiplicity}]
      (doseq [[with expected needs]
              [[[] 1 [match match]]
               ['[:with ?i] 3 [weight match]]
               ['[:with ?l] 4 [match weight]]
               ['[:with ?i ?l] 12 [weight weight]]]]
        (let [form     (into (into '[:find (count ?p) .] with)
                             '[:where [?p :i ?i] [?p :l ?l]])
              plan     (compare-plan @conn form)
              summary  (:fused-aggregation plan)
              branches (get-in plan [:consumer-requirements :branches])]
          (is (= expected (:result plan)))
          ;; :i is the cheaper scan. Retaining it alone needs no expansion.
          (if (some #{'?l} with)
            (do (is (= expected (:input-tuples summary)))
                (is (= 1 (:entities summary)))
                (is (every? #(req/supplies? (:needs %) (:delivers %))
                            branches)))
            (is (= :conventional
                   (get-in plan [:executed-plan-alternative :kind]))))
          (is (= needs (mapv :needs branches)))
          (is (= '[?p ?p] (mapv :per branches)))
          (is (= '[?i ?l] (mapv :var branches)))
          (is (= (set (rest with))
                 (get-in plan [:consumer-requirements :with]))))))))

(deftest contributions-ignore-unretained-values
  (with-open [^Closeable conn (database)]
    (d/transact! conn [{:db/id 1 :i [-3 1] :l [1 2 3] :k [3 4]}
                       {:db/id 2 :i [1] :l [3 4] :k [4]}
                       {:db/id 3 :i [8 9 10] :k [3]}])
    (let [db   @conn
          form '[:find ?p (sum ?i) (avg ?i) (count-distinct ?i)
                 (min ?i) (max ?i)
                 :where [?p :i ?i] [?p :l ?l] :order-by [?p :asc]]
          plan (compare-plan db form)]
      (is (= [[1 -2 -1.0 2 -3 1] [2 1 1.0 1 1 1]] (:result plan)))
      (is (= [#{:multiplicity :min :max :sum} #{:existence}]
             (mapv :needs (get-in plan [:consumer-requirements :branches]))))
      (testing "one attribute can provide multiple independent witnesses"
        (let [self '[:find (sum ?i) . :with ?p ?j
                     :where [?p :i ?i] [?p :i ?j] [?p :i ?z] [?p :l ?l]]
              plan (compare-plan db self)]
          (is (= -3 (:result plan)))
          (is (= 5 (get-in plan [:fused-aggregation :input-tuples])))))
      (testing "declining a filtered probe preserves the selector and witnesses"
        (let [query '[:find (sum ?i) . :with ?p
                      :where [?p :i ?i] [?p :l ?l]
                      [?p :k ?k] [(<= 3 ?k 4)]]
              run   (d/prepare-q db query)
              check #(d/explain {:run? true :evidence? true} query db)
              full  (check)
              path  [:evidence :allowance :charges :filtered-aggregate]]
          (is (pos? (long (:positions (get-in full path)))))
          (binding [allowance/*limits* {:positions 0 :trials 0}]
            (let [zero (check)]
              (is (= -1 (:result full) (:result zero) (run []) (d/q query db)))
              (is (= 1 (:declined (get-in zero path))))
              (is (= :scan (get-in zero [:fused-aggregation :access])))))))
      (testing "overlapping range matches contribute once on both paths"
        (doseq [access [:scan :probe]]
          (binding [factored/*filter-access* access]
            (let [form '[:find (sum ?i) . :with ?p
                         :where [?p :i ?i] [?p :l ?l]
                         [?p :k ?k] [(<= 3 ?k 4)]]
                  plan (compare-plan db form)]
              (is (= -1 (:result plan)))
              (is (= access (get-in plan [:fused-aggregation :access]))))))))))

(deftest correlated-and-cross-entity-results-need-identities
  (with-open [^Closeable conn (database)]
    (d/transact! conn [{:db/id 1 :i [1 2] :l [1 3] :k [3 4]}
                       {:db/id 2 :i [1 2] :l [1 3] :k [3]}])
    (doseq [form ['[:find (count ?i) . :with ?l
                    :where [?p :i ?i] [?p :l ?l]]
                  '[:find (count-distinct ?i) . :with ?p
                    :where [?p :i ?i] [?p :l ?l]]
                  '[:find [(count-distinct ?i) (count ?l)] :with ?p
                    :where [?p :i ?i] [?p :l ?l]]
                  '[:find (count ?p) . :where [?p :i ?i] [?p :l ?i]]
                  '[:find (count ?p) . :with ?i
                    :where [?p :i ?i] [?p :l ?l] [(< ?i ?l)]]
                  '[:find (count ?p) . :with ?k
                    :where [?p :i ?i] [?p :l ?l] [?p :k ?k] [(> ?k 2)]]]]
      (let [plan (compare-plan @conn form)]
        (is (not-any? :delivers
                      (get-in plan [:consumer-requirements :branches])))))))

(deftest explain-keeps-the-outer-consumer
  (with-open [^Closeable conn (database)]
    (d/transact! conn [{:db/id 1 :i [1 2]} {:db/id 2 :i [2 3]}])
    (let [form '[:find ?i :with ?p :in $ ?limit
                 :where [?p :i ?i] :order-by [?i :desc] :limit ?limit]]
      (is (= [[3] [2] [2]] (d/q form @conn 3)))
      (doseq [run? [false true]]
        (let [plan (d/explain {:run? run? :evidence? true} form @conn 3)
              reqs (:consumer-requirements plan)]
          (is (= '#{?p ?i} (:basis reqs)))
          (is (= '#{?p} (:with reqs)))
          (is (= '[?i :desc] (:ordering reqs)))
          (is (= 3 (:limit reqs)))
          (when run?
            (is (= 4 (:actual-result-size plan)))
            (is (= [[3] [2] [2]] (:result plan)))
            (is (= [[3] [2] [2] [1]]
                   (:result (d/explain {:run? true} form @conn 4))))))))))

(deftest clause-consumers-distinguish-inputs-from-outputs
  (let [context {:rules (rules/parse-rules
                          '[[(label [?x] ?y) [(str ?x "!") ?y]]])}
        deps    #(req/clause-deps context %)]
    (testing "a required argument survives nested disjunctions"
      (let [branch '(or (and (label ?x ?s) [(count ?s) ?n])
                        (and (label ?x ?s) [(count ?s) ?n]))]
        (is (= '{:requires #{?x} :provides #{?s ?n}} (deps branch)))
        (is (= '{:requires #{?x} :provides #{?n}}
               (deps (list 'or-join '[?x ?n] branch branch))))))
    (testing "one arm cannot supply a binding for another arm"
      (is (= '{:requires #{?x} :provides #{?e}}
             (deps '(or [?e :name ?x] [?e :level 1])))))
    (testing "literal arguments and private witnesses stay private"
      (is (= '#{?x ?y}
             (req/branch-vars
               '(and (not-join [?x] [?x :tag ?private])
                     [(ground [?literal]) ?y]))))
      (is (= '#{?x ?y}
             (:residual
               (req/for-source
                 {:parsed-q (dp/parse-query '[:find ?x :where [?x :a _]])
                  :late-clauses '[[(identity ?x) ?y]]
                  :optimizable-not-joins '[(not-join [?x] [?x :a ?private])]}
                 '$)))))))

(deftest witness-pages-and-counts-across-reader-changes
  (doseq [wal? [true false]]
    (with-open [^Closeable conn
                (d/create-conn nil
                               {:owner {:db/valueType :db.type/ref}
                                :score {:db/valueType :db.type/long}
                                :hidden {:db/valueType :db.type/boolean}
                                :rank {:db/valueType :db.type/long}}
                               {:wal? wal? :cache-limit 0})]
      (d/transact! conn [{:db/id 1 :owner 7 :score 10}
                         {:db/id 2 :owner 7 :score 10}
                         {:db/id 3 :owner 8 :score 10}
                         {:db/id 4 :owner 8 :score 0}
                         {:db/id 7 :rank 1}
                         {:db/id 8 :rank 2}])
      (let [body  '[:with ?e
                    :where [?e :owner ?owner] [?e :score ?score]
                    [?owner :rank ?rank] [(pos? ?score)]
                    (not-join [?e] [?e :hidden true])
                    (not-join [?owner] [?owner :hidden true])
                    :order-by [?owner :asc]]
            page  (into [:find '?owner] (concat body [:limit 2]))
            tally (into '[:find ?owner (count ?score)] body)
            skip  (fn [{:keys [choices]}] (when (choices :skip) :skip))
            views [@conn (evidence/with-acquisition-policy @conn :skip skip)]
            runs  (for [view views
                        form [page tally]]
                    [view form (d/prepare-q view form)])]
        (doseq [[hide pages groups] [[nil [[7] [7]] [[7 2] [8 1]]]
                                     [1 [[7] [8]] [[7 1] [8 1]]]
                                     [8 [[7]] [[7 1]]]
                                     [7 [] []]]]
          (when hide
            (d/transact! conn [{:db/id hide :hidden true}]))
          (doseq [[view form prepared] runs
                  limits [allowance/defaults {:positions 0 :trials 0}]
                  :let [expected (if (= page form) pages groups)]]
            (binding [allowance/*limits* limits]
              (is (= expected (d/q form view) (prepared [])
                     (:result (d/explain {:run? true} form view)))))))))))

(deftest late-branches-respect-guards-and-propagate-errors
  (with-open [^Closeable conn (database)]
    (d/transact! conn [{:db/id 1 :i [0 2]} {:db/id 2 :l [3]}])
    (doseq [limits [allowance/defaults {:positions 0 :trials 0}]
            guard  ['(pos? ?v) '(zero? ?v)]]
      (binding [allowance/*limits* limits]
        (let [branch (list 'and '[?e :i ?v] [guard] '[(quot 12 ?v) ?n])
              form   (conj '[:find ?e ?n :where]
                           (list 'or-join '[?e ?n] branch '[?e :l ?n]))
              run    (d/prepare-q @conn form)]
          (doseq [call [#(d/q form @conn)
                        #(run [])
                        #(:result (d/explain {:run? true} form @conn))]]
            (if (= 'pos? (first guard))
              (is (= #{[1 6] [2 3]} (set (call))))
              (is (thrown? ArithmeticException (call))))))))))

(deftest branch-estimates-share-the-invocation-budget
  (with-open [^Closeable conn (database)]
    (d/transact! conn [{:db/id 1 :i [2]} {:db/id 2 :i [2] :l [3]}])
    (doseq [[limit selected] [[0 0] [1 0] [2 1]]]
      (binding [allowance/*limits* {:positions limit}]
        (binding [allowance/*account* (allowance/account true)]
          (let [context {:sources {'$ @conn}}
                pending '[[?e :i 2] [?e :l 3]]
                choose  (late/late-or-join-branch-selector
                          '(or-join [?e] (and [?e :i 2] [?e :l 3]) [?e :k 4]))]
            (is (= selected (choose context pending [0 1])))
            (let [after (allowance/report)]
              (is (zero? (long (get-in after [:remaining :positions]))))
              (is (= selected (choose context pending [0 1])))
              (is (= after (allowance/report))))))))))

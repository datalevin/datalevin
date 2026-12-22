(ns datalevin.query.optimizer.properties-test
  (:require
   [clojure.test :refer [deftest is use-fixtures]]
   [datalevin.constants :as c]
   [datalevin.core :as d]
   [datalevin.parser :as dp]
   [datalevin.query.access :as cursor]
   [datalevin.query.execute.factored-count :as factored]
   [datalevin.query.optimizer.access-plan :as access]
   [datalevin.query.optimizer.evidence :as evidence]
   [datalevin.query.optimizer.plan-build :as build]
   [datalevin.query.optimizer.properties :as props]
   [datalevin.query.plan :as plan]
   [datalevin.test.core :refer [db-fixture]])
  (:import
   [java.io Closeable]
   [java.util IdentityHashMap]
   [java.util.concurrent ConcurrentHashMap]))

(use-fixtures :each db-fixture)

(deftest dominance-requires-the-same-population-and-enough-information
  (let [scope    '[?p :i ?i]
        variant  (fn [cost key need]
                   {:logical-key :branch
                    :cost        cost
                    :size        10
                    :properties  {:bindings      '#{?p}
                                  :complete?     true
                                  :contributions {key #{need}}}})
        exists   (variant 3 scope :existence)
        counts   (variant 2 scope :multiplicity)
        distinct (variant 4 scope :distinct-keys)
        other    (assoc exists :logical-key :other)
        frontier (reduce props/retain-property-alternative []
                         [exists distinct counts other])]
    (is (= [distinct counts other] frontier))
    (is (props/alternative-satisfies? counts (:properties exists)))
    (doseq [wrong ['[?p :i ?k] '[?q :i ?i] '[?p :k ?i]]]
      (is (not (props/alternative-satisfies? (variant 1 wrong :multiplicity)
                                            (:properties exists)))))
    (is (not (props/alternative-satisfies? counts {:required-vars '#{?i}})))))

(deftest joins-propagate-live-bindings-independently-of-order
  (let [input {:bindings '#{?e} :ordering '[?e] :resumable? true}
        join  {:type :index-join :produces '[?v] :preserves-outer-order? true}
        index (props/propagate-physical-properties input join)
        hash  (props/propagate-physical-properties
                input (assoc join :type :hash-join))]
    (is (= '#{?e ?v} (:bindings index) (:bindings hash)))
    (is (= '[?e] (:ordering index)))
    (is (nil? (:ordering hash)))
    (is (not (:resumable? hash)))))

(deftest reordering-invalidates-old-groups-and-order-proofs
  (let [input '{:bindings #{?k ?v} :ordering [?k :asc] :grouping #{?k}
                :opportunity {:expected {:ordering [?k :asc]}}
                :capabilities #{:ordered :top-k-enforced :complete}}
        pass  #(props/propagate-physical-properties input %)]
    (is (= input (pass {:type :filter})))
    (is (= input (pass {:type :index-join :preserves-outer-order? true})))
    (doseq [op [{:type :index-join} {:type :hash-join} {:type :unknown}
                '{:type :sort :ordering [?v :desc]}]]
      (let [output (pass op)]
        (is (nil? (:opportunity output)))
        (is (not (props/properties-satisfy? output '{:grouping #{?k}})))
        (if (= :sort (:type op))
          (is (props/properties-satisfy? output '{:grouping #{?v}}))
          (is (= #{:complete} (:capabilities output))))))))

(deftest adaptive-roots-deliver-only-the-requested-window
  (let [schema  {:rank {:db/valueType :db.type/long}}
        ordered '{:find [?e ?rank]
                  :where [[?e :rank ?rank] [(>= ?rank 1)]]
                  :order-by [[?rank :asc]] :offset 2 :limit 7}]
    (with-open [^Closeable conn (d/create-conn nil schema {:cache-limit 0})]
      (d/transact! conn (mapv #(hash-map :db/id % :rank %) (range 1 2049)))
      (let [calls    (atom [])
            view     (evidence/with-acquisition-policy
                       @conn :no-window-sample
                       (fn [{:keys [quantity] :as request}]
                         (when (= :access-sample quantity)
                           (swap! calls conj request)
                           :skip)))
            expected (mapv #(vector % %) (range 3 10))
            report   (d/explain {:run? true :evidence? true} ordered view)]
        (is (seq @calls))
        (is (= expected (:result report) (d/q ordered view)
               ((d/prepare-q view ordered) []))))
      (doseq [[mode query] [[:adaptive-top-k ordered]
                            [:adaptive-limit (dissoc ordered :order-by)]]]
        (let [info   (d/explain {:run? true} query @conn)
              demand (:physical-plan-demand info)]
          (is (= 7 (count (:result info))))
          (doseq [plan [(:selected-plan-alternative info)
                        (:executed-plan-alternative info)]]
            (let [root     (:properties plan)
                  fragment (:fragment-properties plan)]
              (is (= mode (:mode plan)))
              (is (true? (:complete? fragment)))
              (is (contains? (:capabilities fragment) :complete))
              (is (nil? (:window fragment)))
              (is (false? (:complete? root)))
              (is (not (contains? (:capabilities root) :complete)))
              (is (= [2 7] (:window root)))
              (is (props/alternative-satisfies? plan demand))
              (doseq [other [(assoc demand :offset 3)
                             (assoc demand :limit 8)
                             (assoc demand :complete? true)
                             (dissoc demand :offset :limit :required-count)]]
                (is (not (props/alternative-satisfies? plan other)))))))))))

(deftest access-page-is-derived-from-the-executable-request
  (let [parsed (dp/parse-query '[:find ?v ?e :where [?e :v ?v]
                                 :order-by [?v :asc] :offset 2 :limit 7])
        demand (assoc (cursor/top-k-demand '[?v :asc] 2 7)
                      :required-vars '#{?e ?v})
        source {:expr {:covers (set (:qwhere parsed)) :conventional-cost 300}
                :step {:cols '[?e ?v]}
                :path {:quality :exact :ordering '[[?v :asc]]
                       :capabilities cursor/top-k-proof-capabilities}
                :estimate {:rows 9 :cost 1 :per-row 1}}
        choose (fn [request]
                 (props/selected-alternative
                   (props/build-property-memo
                     {:parsed-q parsed :access-demand demand
                      :result-set #{}
                      :access-plans [(assoc source :demand request)]})))
        plan   (choose demand)]
    (is (= :access (:kind plan)))
    (is (= '[?v ?e] (get-in plan [:properties :tuple-columns])))
    (is (= [2 7] (get-in plan [:properties :window])))
    ;; The same prefix length does not entitle a different page to compete.
    (is (= :conventional (:kind (choose (assoc demand :offset 1 :limit 8)))))))

(deftest access-must-export-witnesses-and-residual-join-keys
  (doseq [form ['[:find ?p :with ?i :where [?p :i ?i] [?p :l ?l]]
                '[:find ?p :where [?p :i ?i] [?i :l ?l]]]]
    (let [parsed (dp/parse-query form)
          check  (fn [cols]
                   (access/check-access-bindings
                     parsed {:expr {:covers #{(first (:qwhere parsed))}}
                             :step {:cols cols}}))]
      (is (= :missing-consumer-bindings
             (:unavailable-reason (check '[?p]))))
      (is (not (:unavailable? (check '[?p ?i])))))))

(deftest access-schedules-are-bound-to-original-positions
  (let [pending '[[?p :x ?i] [?p :n 7] [?p :y ?j]]
        select  (fn [choices]
                  (#'access/next-access-clause :access-join pending choices))
        choices (mapv (fn [i]
                        {:clause-idx i :clause (pending i) :rows 4
                         :constant-value? (= i 1)})
                      (range 3))]
    (is (= 1 (:idx (select choices))))
    (is (= 2 (:idx (select (assoc-in choices [1 :clause] (pending 0))))))
    (is (= 0 (:idx (select (assoc-in choices [0 :rows] 1)))))))

(deftest prepared-access-cannot-win-by-dropping-a-witness
  (let [parsed (dp/parse-query '[:find ?p :with ?i :where [?p :i ?i]])
        demand {:quality :exact :required-vars '#{?p ?i}}
        source (fn [cols cost]
                 {:prepared? true
                  :expr      {:covers (set (:qwhere parsed))}
                  :step      {:cols cols}
                  :demand    demand
                  :path      {:quality :exact :capabilities #{:complete}}
                  :estimate  {:rows 1 :cost cost :per-row cost
                              :conventional-cost 300}})
        valid  (access/check-access-bindings parsed (source '[?p ?i] 2))
        stale  (assoc-in valid [:step :cols] '[?p])
        other  (dp/parse-query '[:find ?p :with ?i :where [?p :j ?i]])
        wrong  (-> valid
                   (assoc-in [:expr :cols] '[?p ?i])
                   (assoc-in [:step :access-cols] '[?i ?p]))
        paths  [(source '[?p] 1) stale (assoc valid :query other)
                (source '[?p ?i ?i] 1) wrong valid]
        plan   (props/build-property-memo
                 {:parsed-q parsed :access-plans paths})
        winner (props/selected-alternative plan)]
    (is (= 1 (count (:access-plans plan))))
    (is (= :access (:kind winner)))
    (is (= '#{?p ?i} (get-in winner [:properties :bindings])))
    (is (= '[?p ?i] (get-in winner [:plan :fragment-cols])))))

(deftest access-rivals-cannot-reprice-conventional-execution
  (let [parsed (dp/parse-query '[:find ?p :with ?i :where [?p :i ?i]])
        demand {:quality :exact :required-vars '#{?p ?i}}
        expr   {:covers (set (:qwhere parsed)) :conventional-cost 300}
        source {:prepared? true :expr expr :step {:cols '[?p ?i]}
                :demand demand
                :path {:quality :exact :capabilities #{:complete}}
                :estimate {:rows 1 :cost 30 :per-row 30}}
        loser  (assoc source :estimate {:rows 1 :cost 90 :per-row 90
                                        :conventional-cost 1})
        bad    (-> loser
                   (assoc-in [:step :cols] '[?p])
                   (assoc-in [:expr :conventional-cost] 1)
                   (update :estimate merge
                           {:confidence :sampled :sample-rows 1
                            :sample-output 1000 :yield 1000.0}))
        lossy  (-> bad
                   (assoc :step (:step source))
                   (assoc-in [:path :quality] :approximate))
        choose (fn [paths]
                 (let [ctx  {:parsed-q parsed :access-plans paths
                             :late-clauses (:qorig-where parsed)}
                       memo (:property-memo (props/build-property-memo ctx))
                       base (first (:alternatives memo))]
                   [(get-in memo [:selected :kind]) (:kind base)
                    (:cost base) (:size base)]))
        base   (choose [source])]
    (is (= [:access :conventional 300.0] (subvec base 0 3)))
    (doseq [other [bad lossy loser]]
      (is (= base (choose [other source]) (choose [source other]))))))

(deftest witness-cost-can-change-the-aggregate-winner
  (let [many {:db/valueType :db.type/long :db/cardinality :db.cardinality/many}]
    (with-open [^Closeable conn (d/create-conn nil {:i many :l many}
                                               {:wal? false :cache-limit 0})]
      (d/transact! conn [{:db/id 1 :i [1 2 3] :l [1 2 3 4]}
                         {:db/id 2 :i [1 2]}
                         {:db/id 3 :l [1 2]}])
      (doseq [[witness attr winner answer]
              [['?i :i :conventional 3] ['?l :l :factored-aggregate 4]]]
        (let [form   (into [:find '(count ?p) '. :with witness]
                           '[:where [?p :i ?i] [?p :l ?l]])
              plan   (d/explain {:run? true} form @conn)
              demand (:physical-plan-demand plan)
              paths  (:physical-plan-alternatives plan)
              plain  (binding [factored/*enabled?* false]
                       (d/explain {} form @conn))]
          (is (= answer (:result plan)))
          (is (= (:cost (first paths))
                 (get-in plain [:physical-plan-alternatives 0 :cost])))
          (is (= '#{?p} (:required-vars demand)))
          (is (= #{:multiplicity}
                 (get (:contributions demand) ['?p attr witness])))
          (is (= #{'[?p :i ?i] '[?p :l ?l]}
                 (set (keys (:contributions demand)))))
          (is (= [:conventional :factored-aggregate] (mapv :kind paths)))
          (is (every? #(props/alternative-satisfies? % demand) paths))
          (is (= winner (get-in plan [:selected-plan-alternative :kind])
                 (get-in plan [:executed-plan-alternative :kind]))))))))

(defn- three-way-plan [required ids limit]
  (let [root    (plan/->Plan
                  [(plan/map->InitStep {:out '[?e] :cols '[?e]
                                       :strata '[#{?e}] :seen-or-joins #{}})]
                  7 100 0)
        base    (fn [target attr cost size]
                  (let [init (plan/map->InitStep
                               {:attr attr :vars [target '?e]
                                :cols [target #{attr '?e}]})]
                    (plan/->Plan [init] cost size 0)))
        bases   {'[?a] (base '?a :a 0 1000)
                 '[?b] (base '?b :b 100000 100)}
        edge    (fn [target attr needs]
                  (#'build/->SearchEdge
                    '?e target (get ids '?e) (get ids target)
                    [{:type :_ref :attr attr :tgt target}] needs))
        visit   (#'build/frontier-reducer
                  [(edge '?a :a required) (edge '?b :b nil)] ids)
        ratios  (doto (ConcurrentHashMap.)
                  (.put [:_ref :a] 10.0)
                  (.put [:_ref :b] 1.0))
        advance (fn [previous]
                  (#'build/finish-layer
                    nil (#'build/plans nil {} {} ids visit bases {}
                                       '{?b #{?a}} previous ratios
                                       (IdentityHashMap.))
                    ids limit true))
        initial {'[?e] root}
        start   (if ids (#'build/dp-initial-plans initial ids) initial)
        tables  (#'build/plan-tables 3 start advance)]
    [(first (vals (second tables))) (#'build/trace-steps tables 2 ids)]))

(deftest cheaper-hash-prefix-can-lose-on-the-next-join
  (binding [c/hash-join-min-input-size          0
            c/magic-cost-hash-join              0.0
            c/magic-cost-hash-join-output-tuple 0.0
            c/magic-cost-hash-join-output-cell  0.0]
    ;; Check both key representations before and after order pruning.
    (doseq [ids   [nil '{?e 0 ?a 1 ?b 2}]
            limit [0 20]]
      (let [[prefix compact] (three-way-plan [] ids limit)
            [live expanded]  (three-way-plan '[?a] ids limit)
            kind             #(plan/-type (first (:steps %)))]
        (is (= :hash-join (kind prefix) (kind live) (kind (second expanded))))
        (is (= :semi-join (kind (second compact))))
        (is (< (long (:cost (last compact))) (long (:cost (last expanded)))))
        (is (not-any? #(or (::build/secondary? %)
                           (::build/smaller %)
                           (::build/parent %))
                      compact))))))

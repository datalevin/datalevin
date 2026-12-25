(ns datalevin.query.optimizer.existence-placement-test
  (:require
   [clojure.test :refer [deftest is testing use-fixtures]]
   [datalevin.constants :as c]
   [datalevin.core :as d]
   [datalevin.query :as q]
   [datalevin.query.optimizer.allowance :as allowance]
   [datalevin.query.optimizer.evidence :as evidence]
   [datalevin.query.optimizer.existence-placement :as placement]
   [datalevin.query.optimizer.plan-build.filters :as filters]
   [datalevin.query.optimizer.pricing :as pricing]
   [datalevin.query.plan :as plan]
   [datalevin.query.plan-cache :as pc]
   [datalevin.test.core :refer [db-fixture]]
   [datalevin.util :as u])
  (:import
   [datalevin.utl LRUCache]
   [java.io Closeable]
   [java.util.concurrent.atomic AtomicLong]))

(use-fixtures :each db-fixture)

(deftest initial-sample-admits-each-value-before-testing
  (let [schema {:n {:db/valueType :db.type/long
                    :db/cardinality :db.cardinality/many}}]
    (with-open [^Closeable conn (d/create-conn nil schema {:cache-limit 0})]
      (d/transact! conn
        (mapv (fn [e] {:db/id e :n (vec (range 52))}) (range 1 65)))
      (let [probe
            (fn [vars ranges keep? used]
              (let [budget (volatile! used)
                    calls  (volatile! 0)
                    pred   (fn [_] (vswap! calls #(inc (long %))) keep?)
                    init   (plan/map->InitStep
                             {:attr :n :mcount (if ranges 64 (* 64 52))
                              :pred pred
                              :range ranges :vars vars :cols vars})
                    result (try
                             (let [sample (#'placement/read-initial
                                            @conn init budget)]
                               (mapv vec (:tuples (:rel sample))))
                             (catch clojure.lang.ExceptionInfo ex
                               (:reason (ex-data ex))))]
                [result @budget @calls]))]
        (binding [placement/*max-rows* 32
                  placement/*sample-size* 32
                  u/*reservoir-sampling-seed* 396]
          (testing "reserve the population check before drawing seeds"
            (binding [allowance/*limits* {:positions 32}]
              (binding [allowance/*account* (allowance/account true)]
                (is (= [:sample-budget 0 0] (probe '[?e ?v] nil true 0)))
                (is (= {:declined 1}
                       (get-in (allowance/report)
                               [:charges :placement-seeds]))))))
          (doseq [vars ['[?e ?v] '[?e]]
                  keep? [true false]]
            (is (= [:sample-budget 32 32] (probe vars nil keep? 0))))
          (testing "an underestimated fanout cannot price a partial sample"
            (let [cols  '[?e ?v]
                  root  (plan/map->InitStep
                          {:attr :n :mcount 1 :vars cols :cols cols})
                  tail  (plan/map->IdentityStep {:cols cols})
                  plans [{:steps [root]} {:steps [tail]}]]
              (is (= {:reason :sample-budget :sample-work 32
                      :strategy :late :site 1}
                     (placement/select @conn plans
                                       '[(not-join [?e] [?e :n 0])])))))
          (binding [placement/*sample-size* 1]
            (is (= [:sample-budget 32 7] (probe '[?e ?v] nil false 25)))))
        (testing "all AVE intervals draw from the same budget"
          (binding [placement/*max-rows* 10
                    placement/*sample-size* 8]
            (let [ranges [[[:closed 0] [:closed 0]]
                          [[:closed 1] [:closed 1]]]]
              ;; Two interval counts and eight draws across both spans.
              (is (= [[] 10 8] (probe '[?e ?v] ranges false 0)))
              (is (= [:sample-budget 10 7]
                     (probe '[?e ?v] ranges false 1))))))
        (testing "a complete expansion can use the last unit"
          (binding [placement/*max-rows* 52
                    placement/*sample-size* 1]
            (let [[rows used calls] (probe '[?e ?v] nil true 0)]
              (is (= 52 used calls))
              (is (= 1 (count rows)))
              (is (= 2 (count (first rows)))))
            (let [[rows used calls] (probe '[?e] nil true 0)]
              (is (= 52 used calls))
              (is (= 1 (count rows) (count (first rows)))))))))))

(deftest apply-the-margin-only-to-the-complete-choice
  (let [trial  (fn [order costs]
                 (let [prices (mapv (fn [i cost] {:site i :cost cost})
                                    (range) costs)]
                   (#'placement/with-site
                     {:order order :alternatives prices}
                     (apply min-key :cost prices))))
        start  (trial :start [100.0])
        rival  (trial :rival [80.0 90.0])
        close  (trial :close [88.0 90.0])
        choose #'placement/choose-order]
    (binding [placement/*min-improvement* 1.15]
      (is (= rival (choose [start rival])))
      (is (= start (choose [start close])))
      (is (= start (choose [start {:reason :sample-budget}])))
      (is (= 1 (:site (choose [(trial :start [95.0 100.0]) close])))))))

(def ^:private schema
  {:a       {:db/valueType :db.type/long}
   :b       {:db/valueType :db.type/long}
   :c       {:db/valueType :db.type/long}
   :d       {:db/valueType :db.type/long}
   :copies  {:db/valueType :db.type/long}
   :except  {:db/valueType :db.type/ref}
   :block   {:db/valueType :db.type/boolean}
   :other   {:db/valueType :db.type/boolean}
   :private {:db/valueType :db.type/long}})

(defn- fixture [f]
  (with-open [^Closeable conn (d/create-conn nil schema
                                            {:background-sampling? false
                                             :cache-limit 0})]
    (d/transact! conn
      (concat
        (for [^long i (range 96)]
          {:db/id (inc i) :a i :copies i :other (zero? (rem i 11))})
        (for [^long i (range 96)] {:db/id (+ 101 i) :copies i})
        (for [^long i (range 100)
              :let [keep? (zero? (rem i 13))]]
          (cond-> {:db/id (+ 201 i) :b i :block (not keep?) :other keep?}
            (< i 96)    (assoc :except (inc i))
            (not keep?) (assoc :private -1)))
        (for [^long i (range 100)] {:db/id (+ 301 i) :c i})
        (for [^long i (range 100)] {:db/id (+ 401 i) :d i})))
    ;; Exercise the search on small, exhaustively enumerable inputs.
    (binding [c/init-exec-size-threshold 64
              u/*reservoir-sampling-seed* 396
              q/*cache?* false
              pc/*plan-cache* (LRUCache. 64)]
      (f conn))))

(def ^:private two '[:find ?x ?y :where [?x :a ?v] [?y :b ?v]])
(def ^:private three
  '[:find ?x ?y ?z :where [?x :a ?v] [?y :b ?v] [?z :c ?v]])
(def ^:private four
  '[:find ?x ?y ?z ?w
    :where [?x :a ?v] [?y :b ?v] [?z :c ?v] [?w :d ?v]])
(def ^:private other-x '(not-join [?x] [?x :other true]))
(def ^:private anti '(not-join [?y] [?y :block true]))
(def ^:private weak '(not-join [?y] [?y :other true]))
(def ^:private semi '(not-join [?y] (not-join [?y] [?y :other true])))

(deftest every-keyed-check-must-survive-binding
  (let [plans  [{:steps [{:cols '[?x]}]} {:steps [{:cols '[?x ?y]}]}]
        decide #(filters/checked-placement
                  plans [other-x anti anti] {:placements % :cost 1})]
    (is (= [0 1 1] (:placements (decide [0 1 1]))))
    (doseq [bad [[0 1] [0 1 1 1] [0 0 1] [0 1 2] [0 1 nil]]]
      (is (= {:site 1 :strategy :late :reason :invalid-placement}
             (decide bad))))))

(deftest scalar-comparison-prices-the-remaining-joins
  (with-open [^Closeable conn (d/create-conn nil schema {:cache-limit 0})]
    ;; The only row with z < y lies outside the sampled keys at this seed.
    (d/transact! conn
      (concat
        (for [^long i (range 6000)] {:db/id (inc i) :a i})
        (for [^long i (range 6050)]
          {:db/id (+ 10001 i) :b i :block (not (zero? (rem i 3)))})
        (for [^long i (range 6500)]
          {:db/id (if (= i 126) 8000 (+ 20001 i)) :c i})
        (for [^long i (range 6080)] {:db/id (+ 30001 i) :d i})))
    (binding [u/*reservoir-sampling-seed* 396
              q/*cache?* false
              pc/*plan-cache* (LRUCache. 16)]
      (let [db       @conn
            rare     (conj four '[(< ?z ?y)])
            common   (conj four '[(< ?y ?z)])
            expected #{[127 10127 8000 30127]}
            explain  #(d/explain {:run? true} % db)
            info     (explain rare)
            choice   (:prefix-acquisition info)
            other    (explain common)]
        (is (= expected (set (:result info))))
        (is (= 0 (get-in choice [:trials 0 :sample-output])))
        (is (pos? (double (get-in choice [:trials 0 :pass]))))
        (is (= 1 (:winner choice)))
        (is (= 5999 (count (:result other))))
        (is (= 0 (get-in other [:prefix-acquisition :winner])))
        (is (false? (get-in other [:prefix-acquisition :cache-hit?])))
        (is (true? (get-in (explain rare) [:prefix-acquisition :cache-hit?])))
        (is (= 1 (count (filter #(re-find #"Filter by" %)
                                (mapcat :steps (get-in info [:plan '$ 0]))))))
        (testing "counts from the same prefix and revision can settle the order"
          (d/with-read-transaction [view conn]
            (let [pred  (peek common)
                  cuts  {[pred '[[?x :a ?v] [?z :c ?v] [?y :b ?v]]]
                         {:rows 6000 :left 6000 :right 1}
                         [pred '[[?y :b ?v] [?z :c ?v]]]
                         {:rows 6050 :left 6050 :right 1}}
                  rates {:unit 1 :plan 1 :flat 1 :cursor [0 2.5]
                         :scalar [0 2.5] :posting 1 :ranks 2 :batch [1 1 1]}
                  run   (fn [rev]
                          (let [facts {:store (:store view) :revision rev
                                       :cuts cuts}]
                            (pricing/call-with-prices
                              (assoc rates :prefix-counts facts) :shared
                              #(d/explain {:run? true} common view))))
                  now   (run (evidence/revision view))
                  stale (run -1)]
              (is (= (set (:result other)) (set (:result now))
                     (set (:result stale))))
              (is (empty? (get-in now [:prefix-acquisition :trials])))
              (is (seq (get-in stale [:prefix-acquisition :trials]))))))
        (testing "a pending check is priced and still runs on the selected plan"
          (let [info   (d/explain {:run? true :evidence? true}
                                  (conj rare anti) db)
                prefix (:prefix-acquisition info)
                check  (get-in info [:existence-placement 0])
                work   (:work (some #(when (= :prefix-selection (:quantity %))
                                       %)
                                    (get-in info [:evidence :observations])))]
            (is (= expected (set (:result info))))
            (is (every? #(pos? (double (:check-cost %))) (:orders prefix)))
            (is (= :joint-prefix (:reason check)))
            (is (= 0 (:sample-work check)))
            (is (= (:site check) (:site prefix)
                   (get-in prefix [:orders (:winner prefix) :site])))
            (let [reject '(not-join [?y] [?y :block false])
                  result (explain (conj rare reject))]
              (is (false? (get-in result [:prefix-acquisition :cache-hit?])))
              (is (empty? (:result result))))
            (is (= 32 (:predicate-tests work) (:degree-lookups work)))
            (is (= 1 (:prefix-trials work)))
            (is (<= (+ (long (:sample-work prefix))
                       (long (:sample-work check)))
                    (long placement/*max-rows*)))))
        (testing "the key alone can justify retaining and switching orders"
          (doseq [[value winner site] [[true 1 0] [false 0 3]]]
            (let [check  (list 'not-join '[?y] ['?y :block value])
                  query  (conj four '[(< ?v ?z)] check)
                  result (explain query)
                  prefix (:prefix-acquisition result)
                  placed (get-in result [:existence-placement 0])
                  orders (:orders prefix)
                  oracle (binding [placement/*strategy* :late]
                           (d/q query db))]
              (is (= (frequencies oracle) (frequencies (:result result))))
              (is (= [1 1] (mapv :site orders)))
              (is (= winner (:winner prefix)))
              (is (= site (:site placed) (:site prefix)))
              (is (= :joint-prefix (:reason placed)))
              (is (= (:order (orders winner)) (:order placed)))
              (is (= 0 (:sample-work placed)))
              (is (= (:sample-work prefix)
                     (reduce + (map :sample-work (:trials prefix)))))
              (is (= 1 (count (filter #(re-find #"Anti-join" %)
                                      (mapcat :steps
                                              (get-in result [:plan '$ 0]))))))
              (is (:cache-hit? (get-in (explain query)
                                       [:existence-placement 0]))))))
        (testing "both branches share one scalar cohort"
          (let [query  (conj four '[(< ?v ?x)] anti)
                result (d/explain {:evidence? true :run? true} query db)
                prefix (:prefix-acquisition result)
                trial  (first (:trials prefix))
                fact   (some #(when (= :prefix-selection (:quantity %)) %)
                             (get-in result [:evidence :observations]))]
            (is (= 2000 (count (:result result))))
            (is (get-in prefix [:orders 0 :quote :shared?]))
            (let [quote (get-in prefix [:orders 0 :quote :work])]
              (is (= 32 (:consumed-rows quote) (:predicate-tests quote)))
              (is (= 64 (:check-keys quote)))
              (is (= quote (get-in trial [:choices 0 :offers 0 :work])))
              (is (= 32 (get-in trial [:work :consumed-rows])))
              (is (= 32 (get-in trial [:work :predicate-tests]))))
            (is (= anti (:check fact)))
            (let [work (:work fact)]
              (is (= 1 (:prefix-trials work) (:prefix-repricings work)
                     (:prefix-prepared-offers work)))
              (is (= 0 (:failed-prefix-trials work)))
              (is (<= 3 (:prefix-quote-calculations work)))
              (is (pos? (:prefix-plan-repricings work)))
              (is (= 66 (:prefix-evaluations work)))
              (is (< 66 (:prefix-plan-prices work)))
              (is (= (:sample-work trial) (:prefix-sample-work work)
                     (get-in result [:evidence :work :prefix-sample-work]))))
            (is (= 32 (get-in fact [:work :predicate-tests])
                   (get-in fact [:work :consumed-rows])))
            (is (= (:pass trial) (get-in trial [:other :pass])))
            (is (= 1 (count (:trials prefix))))))
        (testing "a failed check trial does not buy a second placement sample"
          (binding [placement/*max-rows* 200]
            (let [result (d/explain {:run? true :evidence? true}
                                    (conj rare anti) db)
                  prefix (:prefix-acquisition result)
                  work   (get-in result [:evidence :work])
                  check  (get-in result [:existence-placement 0])]
              (is (= expected (set (:result result))))
              (is (= :sample-budget (:reason prefix) (:reason check)))
              (is (= 3 (:site check)))
              (is (= 0 (:sample-work check)))
              (is (= 1 (:prefix-trials work) (:failed-prefix-trials work)))
              (is (= {:decisions 1 :purchases 1 :switches 0}
                     (get-in result [:evidence :searches :prefix])))
              (is (= 0 (:prefix-repricings work)))
              (is (= 0 (:prefix-plan-repricings work)))
              (is (pos? (:prefix-sample-work work)))
              (is (seq (get-in prefix [:trials 0 :work])))
              (is (= (:sample-work prefix) (:prefix-sample-work work)))
              (is (<= (long (:sample-work prefix)) 200)))))
        (testing "a zero optional budget leaves the answer intact"
          (binding [placement/*max-rows* 0]
            (let [info (d/explain {:run? true :evidence? true} rare db)
                  work (get-in info [:evidence :work])]
              (is (= expected (set (:result info))))
              (is (zero? (:prefix-sample-work work 0)))
              (is (zero? (:prefix-trials work 0))))))
        (testing "a budget failure retains the original executable order"
          (binding [placement/*max-rows* 33]
            (let [info   (explain rare)
                  prefix (:prefix-acquisition info)]
              (is (= expected (set (:result info))))
              (is (= :sample-budget (:reason prefix)))
              (is (= 0 (:winner prefix)))
              (is (<= (long (:sample-work prefix)) 33)))))
        (testing "unpriced calls stay out of speculative execution"
          (let [query (conj rare '[(pos? ?v)])]
            (is (nil? (:prefix-acquisition (explain query)))))))
      (testing "a projection retains hidden witnesses"
        (let [query '[:find ?v :with ?w
                      :where [?x :a ?v] [?y :b ?v] [?z :c ?v] [?w :d ?v]
                      [(< ?z ?y)]]]
          (d/transact! conn [{:db/id 40001 :d 126}])
          (is (= {[126] 2} (frequencies (d/q query @conn)))))))))

(defn- explain [query database]
  (let [info (d/explain {:run? true} query database)]
    [(first (:existence-placement info)) (:result info)]))

(deftest unsupported-lookup-keys-decline-placement-sampling
  (fixture
    (fn [conn]
      (let [db       @conn
            expected (set (for [^long i (range 96)]
                            [(inc i) (+ 201 i)]))]
        (doseq [pattern ['[?k :b ?z] '[?z :b ?k]]]
          (testing (str "Boolean used as a lookup key in " pattern)
            (let [check (list 'not-join '[?x] '[?x :other ?k] pattern)
                  query (conj two check)]
              (is (= expected (binding [placement/*strategy* :late]
                                (set (d/q query db)))))
              (is (= expected (set (d/q query db))))
              (binding [pc/*plan-cache* (LRUCache. 16)]
                (let [[decision rows] (explain query db)]
                  (is (= expected (set rows)))
                  (is (= :unsupported-lookup-key (:reason decision)))
                  (is (= :late (:strategy decision))))))))))))

(deftest mixed-keys-retain-matching-numeric-bindings
  (fixture
    (fn [conn]
      (let [keys     [true 1 false 2]
            expected #{[202 1] [203 2]}]
        (is (= expected
               (set (d/q '[:find ?y ?k :in $ [?k ...] :where [?y :b ?k]]
                         @conn keys))))
        (is (= expected
               (set (d/q '[:find ?y ?k :in $ [?y ...] [?k ...]
                           :where [?y :b ?k]]
                         @conn (vec (range 201 301)) keys))))))))

(defn- oracle [base check]
  (set (for [^long i (range 96)
             :when (= (not= check weak) (zero? (rem i 13)))]
         (cond-> [(inc i) (+ 201 i)]
           (= base three) (conj (+ 301 i))))))

(defn- legal-placements [orders]
  (set (for [{:keys [order alternatives]} orders
             {:keys [site]}               alternatives]
         [(mapv peek order) site])))

(deftest compare-orders-and-sites
  (fixture
    (fn [conn]
      (doseq [base  [two three]
              check [anti weak semi]]
        (let [query (conj base check)
              [choice result] (explain query @conn)
              orders  (:orders choice)
              first?  (not= check weak)
              exact   (binding [placement/*min-improvement* 1.0
                                placement/*max-orders* 6
                                placement/*sample-size* 768]
                        (first (explain query @conn)))
              prices  (mapcat :alternatives (:orders exact))
              optimal (apply min (map :cost prices))]
          (is (= (oracle base check) (set result)))
          (is (= :cost (:strategy choice)))
          (is (= optimal (:cost exact)))
          (is (= 2 (count orders)))
          (is (= (if (= two base) 0 4) (:untried choice)))
          (is (zero? (long (:untried exact))))
          (is (= (:sample-work choice) (reduce + (map :sample-work orders))))
          (is (<= (:sample-work choice) placement/*max-rows*))
          (is (= (if first? 0 (dec (count (:order choice)))) (:site choice)))
          (is (= first? (= '[?y] (first (:order choice)))))
          (is (= first? (not= (:order choice) (:order (first orders)))))
          (testing "every permutation and every prefix binding ?y"
            (let [perms (if (= base two)
                          '[[?x ?y] [?y ?x]]
                          '[[?x ?y ?z] [?x ?z ?y] [?y ?x ?z]
                            [?y ?z ?x] [?z ?x ?y] [?z ?y ?x]])]
              (is (= (set (for [order perms
                                site  (range (count order))
                                :let  [prefix (take (inc (long site)) order)]
                                :when (some #{'?y} prefix)]
                            [order site]))
                     (legal-placements (:orders exact))))))
          (is (= (set result)
                 (binding [placement/*strategy* :late]
                   (set (d/q query @conn))))))))))

(deftest scope-and-multiplicity
  (fixture
    (fn [conn]
      (let [db @conn]
        (testing "private ?x cannot capture a :with witness"
          (let [query '[:find ?v :with ?x
                        :where [?x :copies ?v] [?y :b ?v]
                        (not-join [?y] [?y :private ?x])]
                [decision rows] (explain query db)]
            (is (= (frequencies (mapcat #(repeat 2 [%]) (range 0 96 13)))
                   (frequencies rows)))
            (is (= 0 (:site decision)))))
        (testing "correlation with the second key rules out the first site"
          (let [query '[:find ?x ?y
                        :where [?x :copies ?v] [?y :b ?v]
                        (not-join [?y ?x] [?y :except ?x])]
                [decision rows] (explain query db)]
            (is (= 1 (:site decision)))
            (is (= (set (for [^long i (range 96)] [(+ 101 i) (+ 201 i)]))
                   (set rows)))))
        (testing "a guarded division stays after its guard"
          (let [query '[:find ?v ?r
                        :where [?x :a ?v] [?y :b ?v]
                        (not-join [?y] [?y :other true])
                        [(/ 1 ?v) ?r]]
                [decision rows] (explain query db)]
            (is (nil? (:orders decision)))
            (is (= (set (for [^long i (range 96) :when (pos? (rem i 13))]
                          [i (/ 1 i)]))
                   (set rows)))))))))

(deftest refused-placement-batches-preserve-shared-and-local-budgets
  (binding [placement/*max-rows* 8
            allowance/*limits*   {:positions 5}]
    (let [^AtomicLong shared (placement/query-budget)
          local              (volatile! 0)
          charge             #(#'placement/charge! local :consumed-rows %)]
      (binding [placement/*budget*  shared
                allowance/*account* (allowance/account true)]
        (charge 2)
        ;; Four rows fit the placement budget, but only three positions
        ;; remain in the invocation allowance.
        (is (= :sample-budget
               (try (charge 4)
                    (catch clojure.lang.ExceptionInfo ex
                      (:reason (ex-data ex))))))
        (is (= 6 (.get shared)))
        (is (= 2 @local))
        (is (= 3 (get-in (allowance/report) [:remaining :positions])))
        (is (= {:positions 2 :declined 1}
               (get-in (allowance/report) [:charges :placement])))
        (binding [placement/*budget* (placement/query-budget)]
          (#'placement/charge! (volatile! 0) :consumed-rows 3))
        (is (= 3 (.get shared)))
        (is (= 0 (get-in (allowance/report) [:remaining :positions])))))))

(deftest placement-shares-a-budget-with-nested-planning
  (fixture
    (fn [conn]
      (let [query  (conj two anti)
            budget (placement/query-budget)
            [limited rows]
            (binding [placement/*budget* budget]
              (is (identical? budget (placement/query-budget)))
              (#'placement/charge! (volatile! 0) :consumed-rows
                                   (long placement/*max-rows*))
              (explain query @conn))
            [fresh again] (explain query @conn)]
        (is (= :sample-budget (:reason limited)))
        (is (zero? (long (:sample-work limited))))
        (is (false? (:cache-hit? fresh)))
        (is (pos? (long (:sample-work fresh))))
        (is (= (set rows) (set again)))))))

(deftest placement-reuse-and-decline
  (fixture
    (fn [conn]
      (let [query (conj two anti)
            [choice rows] (explain query @conn)
            [cached again] (explain query @conn)]
        (is (:cache-hit? cached))
        (is (= (:orders choice) (:orders cached)))
        (is (= (set rows) (set again)))
        (is (not-any? #(and (map? %)
                            (some (partial contains? %) [:plan :tuples :rel]))
                      (tree-seq coll? seq cached)))
        (binding [c/init-exec-size-threshold 1000]
          (let [[small actual] (explain query @conn)]
            (is (nil? (:orders small)))
            (is (= (set rows) (set actual)))))
        (binding [placement/*max-rows* 1]
          (let [[decision actual] (explain query @conn)]
            (is (= :sample-budget (:reason decision)))
            (is (= 1 (:site decision)))
            (is (= (set rows) (set actual)))))
        (testing "an exhausted rival preserves the priced incumbent"
          (let [work (get-in choice [:orders 0 :sample-work])]
            (binding [placement/*max-rows* work]
              (let [[decision actual] (explain query @conn)]
                (is (= :sample-budget (get-in decision [:orders 1 :reason])))
                (is (= (:order decision) (get-in decision [:orders 0 :order])))
                (is (= work (:sample-work decision)))
                (is (= (set rows) (set actual)))))))
        (d/transact! conn [{:db/id 201 :block true}])
        (let [[fresh actual] (explain query @conn)]
          (is (not (:cache-hit? fresh)))
          (is (= (disj (set rows) [1 201]) (set actual))))))))

(deftest checks-survive-subset-pruning
  (fixture
    (fn [conn]
      (let [expected (set (for [^long i (range 0 96 13)
                                :when   (pos? (rem i 11))]
                            [(inc i) (+ 201 i) (+ 301 i) (+ 401 i)]))]
        (doseq [limit  [1 Integer/MAX_VALUE]
                strong [anti semi]
                checks [[strong other-x] [other-x strong]]]
          (binding [c/plan-search-max limit
                    pc/*plan-cache* (LRUCache. 16)]
            (let [query (into four checks)
                  [decision rows] (explain query @conn)
                  [cached again] (explain query @conn)
                  positions (zipmap checks (:placements decision))]
              (is (= expected (set rows) (set again)
                     (binding [placement/*strategy* :late]
                       (set (d/q query @conn)))))
              (is (:cache-hit? cached))
              (is (= (:placements decision) (:placements cached)))
              (is (= 2 (count (:orders decision))))
              (is (= '[?y] (first (:order decision))))
              (is (= 0 (positions strong)))
              (is (pos? (long (positions other-x))))
              (is (<= (:sample-work decision) placement/*max-rows*)))))))))

(deftest two-checks-by-occurrence
  (fixture
    (fn [conn]
      (testing "enumerate every legal pair and keep the all-late completion"
        (binding [placement/*min-improvement* 1.0
                  placement/*sample-size* 256]
          (let [query (conj two other-x anti)
                [decision rows] (explain query @conn)
                prices (mapcat :alternatives (:orders decision))]
            (is (= (disj (oracle two anti) [1 201]) (set rows)))
            (is (= (:cost decision) (apply min (map :cost prices))))
            (is (= #{[0 1] [1 1] [1 0]} (set (map :placements prices))))
            (is (= [1 0] (:placements decision)))
            (is (every? #(= [1 1] (:placements (peek (:alternatives %))))
                        (:orders decision))))))
      (testing "the parser removes identical clauses before planning"
        (let [[choice rows] (explain (conj two anti anti) @conn)]
          (is (= [anti] (:clauses choice)))
          (is (= (oracle two anti) (set rows)))))
      (testing "different checks can accept exactly the same keys"
        (let [info   (d/explain {:run? true} (conj two anti semi) @conn)
              choice (first (:existence-placement info))
              prices (mapcat :alternatives (:orders choice))
              splits (keep :conditional-yield prices)
              steps  (mapcat :steps (get-in info [:plan '$ 0]))]
          (is (= (oracle two anti) (set (:result info))))
          (is (= 2 (count (:placements choice))))
          (is (= 1 (count (filter #(re-find #"Anti-join" %) steps))))
          (is (= 1 (count (filter #(re-find #"Semi-join" %) steps))))
          (is (seq splits))
          (is (every? #(< 0.5 (double %)) splits))))
      (testing "one retained order still permits independent sites"
        (binding [placement/*max-orders* 1]
          (let [query (conj two '(not-join [?x] [?x :other false]) weak)
                [decision rows] (explain query @conn)]
            (is (= 1 (count (:orders decision))))
            (is (= [0 1] (:placements decision)))
            (is (= (set (for [^long i (range 11 96 11)]
                          [(inc i) (+ 201 i)]))
                   (set rows))))))
      (testing "a bound second key is mandatory, even under a tiny budget"
        (let [query (conj two anti '(not-join [?x ?y] [?y :except ?x]))]
          (doseq [budget [1 32768]]
            (binding [placement/*max-rows* budget]
              (let [[choice rows] (explain query @conn)]
                (is (empty? rows))
                (is (= 1 (or (second (:placements choice))
                             (:site choice))))))))))))

(deftest independent-sites-for-more-than-two-checks
  (fixture
    (fn [conn]
      (let [query    (conj three other-x anti '(not-join [?z] [?z :block true]))
            prepared (d/prepare-q @conn query)
            expected (set (for [^long i (range 13 96 13)]
                            [(inc i) (+ 201 i) (+ 301 i)]))]
        (let [view (evidence/with-acquisition-policy
                     @conn :decline-placement
                     #(when (= :existence-placement (:quantity %)) :skip))
              [decision rows] (explain query view)]
          (is (= :policy (:reason decision)))
          (is (= 0 (:sample-work decision)))
          (is (= expected (set rows))))
        (doseq [budget [32768 0]]
          (binding [placement/*max-rows* budget]
            (let [[decision rows] (explain query @conn)]
              (is (= expected (set rows) (set (prepared []))
                     (set (d/q query @conn))
                     (binding [placement/*strategy* :late]
                       (set (d/q query @conn)))))
              (is (<= (long (:sample-work decision)) (long budget)))
              (if (zero? (long budget))
                (is (= :late (:strategy decision)))
                (do
                  (is (= 3 (count (:placements decision))))
                  (is (some #(= 3 (count (set (:placements %))))
                            (:alternatives decision)))
                  (is (= [2 2 2]
                         (-> decision :alternatives peek :placements))))))))))))

(deftest paired-checks-preserve-hidden-witnesses
  (fixture
    (fn [conn]
      (let [query '[:find ?v :with ?x
                    :where [?x :copies ?v] [?y :b ?v]
                    (not-join [?x] [?x :other true])
                    (not-join [?y] [?y :private ?x])]
            expected (frequencies
                       (cons [0] (mapcat #(repeat 2 [%]) (range 13 96 13))))
            [choice rows] (explain query @conn)]
        (is (= 2 (count (:placements choice))))
        (is (= expected (frequencies rows)
               (frequencies ((d/prepare-q @conn query) []))))
        (d/transact! conn [{:db/id 201 :private -1}])
        (let [[fresh actual] (explain query @conn)]
          (is (not (:cache-hit? fresh)))
          (is (= (dissoc expected [0]) (frequencies actual))))))))

(deftest additional-comparisons-share-join-and-check-work
  (fixture
    (fn [conn]
      (let [db     @conn
            forms  [(conj three '[(< ?x ?y)] '[(< ?y ?z)] anti)
                    (conj three '[(< ?x ?y)] '[(< ?y ?z)] anti other-x)]
            oracle (fn [second?]
                     (set (for [^long i (range 96)
                                :when (and (zero? (rem i 13))
                                           (or (not second?)
                                               (pos? (rem i 11))))]
                            [(inc i) (+ 201 i) (+ 301 i)])))]
        (doseq [[i query] (map-indexed vector forms)]
          (let [expected (oracle (pos? (long i)))
                prepared (d/prepare-q db query)
                explain  #(d/explain {:run? true :evidence? true} query db)
                full     (explain)]
            (is (= expected (set (d/q query db)) (set (prepared []))
                   (set (:result full))))
            (is (= 2 (get-in full [:existence-placement 0 :scalar-count])))
            (binding [allowance/*limits* {:positions 0 :trials 0}]
              (let [zero (explain)
                    work (get-in zero [:evidence :allowance])]
                (is (= expected (set (d/q query db)) (set (prepared []))
                       (set (:result zero))))
                (is (= (:limits work) (:remaining work)))
                (is (pos? (long (:declines work))))))))))))

(deftest replay-each-small-join-order
  (fixture
    (fn [conn]
      ;; Decline the smaller star sample so each placement observes its
      ;; complete prefix. Its price can then be replayed from fixture data.
      (let [patterns (subvec three 5)
            expected (oracle three anti)
            view     (evidence/with-acquisition-policy
                       @conn :full-prefix
                       #(when (= :star-sample (:quantity %)) :skip))]
        (doseq [i (range 3)
                j (range 3)
                :when (not= i j)
                :let [k     (- 3 (long i) (long j))
                      query (conj (into (subvec three 0 5)
                                        (map patterns [i j k]))
                                  anti)
                      run   (d/prepare-q view query)]
                limits [allowance/defaults {:positions 0 :trials 0}]]
          (binding [allowance/*limits* limits
                    placement/*max-orders* 6
                    placement/*min-improvement* 1.0
                    placement/*sample-size* 768]
            (let [[choice rows] (explain query view)]
              (is (= expected (set (d/q query view)) (set (run []))
                     (set rows)))
              (when (= limits allowance/defaults)
                (let [orders (:orders choice)
                      prices
                      (for [{:keys [order alternatives]} orders
                            {:keys [site prefix-cost suffix-cost
                                    sample-input sample-output
                                    existence-cost]} alternatives
                            :let [prefix (nth order site)
                                  n      (if (some #{'?x} prefix) 96 100)
                                  keep   (count (range 0 n 13))
                                  pass   (/ (inc keep) (+ 2.0 n))]]
                        (do
                          (is (= [n keep] [sample-input sample-output]))
                          (+ prefix-cost existence-cost
                             (* pass suffix-cost))))]
                  (is (= 6 (count orders)))
                  (is (= (apply min prices) (:cost choice))))))))))))

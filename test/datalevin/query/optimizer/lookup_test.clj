(ns datalevin.query.optimizer.lookup-test
  (:require
   [clojure.test :refer [deftest is use-fixtures]]
   [datalevin.constants :as c]
   [datalevin.core :as d]
   [datalevin.db :as db]
   [datalevin.interface :as i]
   [datalevin.query.optimizer.allowance :as allowance]
   [datalevin.query.optimizer.bound-domain :as domain]
   [datalevin.query.optimizer.evidence :as evidence]
   [datalevin.query.optimizer.join-columns :as joins]
   [datalevin.query.optimizer.lookup :as lookup]
   [datalevin.query.optimizer.plan-cost :as cost]
   [datalevin.query.optimizer.tuple-pipeline :as pipeline]
   [datalevin.query.plan :as plan]
   [datalevin.query.resolve.pattern :as pattern]
   [datalevin.relation :as r]
   [datalevin.storage.columns :as columns]
   [datalevin.test.core :refer [db-fixture]])
  (:import
   [java.io Closeable]))

(use-fixtures :each db-fixture)

(deftest literal-postings-and-negation
  (let [schema {:tag {:db/valueType :db.type/keyword
                      :db/cardinality :db.cardinality/many}
                :n   {:db/valueType :db.type/long}}
        match  '[:find ?e :where [?e :tag :test/yes]]
        reject '[:find ?e ?n :where [?e :n ?n] (not [?e :tag :test/yes])]]
    (with-open [^Closeable conn (d/create-conn nil schema)]
      (d/transact! conn [{:db/id 1 :n 1 :tag [:test/yes :test/no]}
                         {:db/id 2 :n 2 :tag [:test/no]}
                         {:db/id 3 :n 3}
                         {:db/id 4 :tag [:test/yes]}])
      (is (= #{[1] [4]} (d/q match @conn)))
      (is (= #{[2 2] [3 3]} (d/q reject @conn)))
      (let [tx   [[:db/add 2 :tag :test/yes]]
            view (:db-after (d/with @conn tx {} true))]
        (is (= #{[1] [2] [4]} (d/q match view)))
        (is (= #{[3 3]} (d/q reject view))))
      (is (= #{[2 2] [3 3]} (d/q reject @conn))))))

(deftest literal-negation-checks-the-whole-giant-value
  (let [schema {:value {:db/valueType :db.type/string
                         :db/cardinality :db.cardinality/many}}
        prefix (.repeat "shared" 200)
        x      (str prefix "a")
        y      (str prefix "b")
        query  (conj '[:find ?e :in $ [?e ...] :where]
                     (list 'not-join '[?e] ['?e :value x]))]
    (with-open [^Closeable conn (d/create-conn nil schema)]
      (d/transact! conn [{:db/id 1 :value [y x]}
                         {:db/id 2 :value y}
                         {:db/id 3 :value x}
                         {:db/id 4 :value x}])
      (doseq [v [x y]]
        (is (db/-populated? @conn :eav 1 :value v))
        (is (db/-populated? @conn :ave :value v 1)))
      (is (not (db/-populated? @conn :eav 2 :value x)))
      (is (not (db/-populated? @conn :ave :value x 2)))
      (doseq [[limit winner] [[0 :probe] [100 :posting]]]
        (binding [allowance/*limits* {:positions limit}]
          (let [info (d/explain {:run? true :evidence? true}
                                query @conn [1 2 3 4])
                work (get-in info [:evidence :allowance])]
            (is (= #{[2]} (set (:result info))))
            (is (= 1 (get-in work [:decisions :literal-witness winner])))))))))

(defn- run-priced-lookup
  "Keep real chunk boundaries and reads. Fix the observed EAV rate at
  200 ns per row so the admission tests are independent of JVM warmup."
  [db scan]
  (joins/execute
    [db]
    (fn []
      (let [policy  columns/*lookup-policy*
            observe (fn [pool]
                      (when-let [record! ((:observe policy) pool)]
                        (fn [attrs rows key _]
                          (record! attrs rows key (* 200 (count rows))))))]
        (binding [columns/*lookup-policy* (assoc policy :observe observe)]
          (scan))))))

(deftest dense-lookups-retain-short-immutable-values
  (let [schema {:kind {:db/valueType :db.type/keyword}
                :name {:db/valueType :db.type/string}}
        attrs  [[:kind {:skip? false}] [:name {:skip? false}]]
        rows   (mapv #(object-array [(inc (quot (long %) 7))]) (range 35000))]
    (with-open [^Closeable conn (d/create-conn nil schema)]
      (d/transact! conn
        (mapv #(hash-map :db/id % :name (str %) :kind :group/member)
              (range 1 5001)))
      (let [store      (:store @conn)
            pool       (.-column-pool ^datalevin.storage.Store store)
            batch      #(i/eav-scan-v-list store rows 0 attrs)
            run        #(run-priced-lookup @conn batch)
            first-pass (mapv vec (run))]
        (run)
        (is (some :lookup? (:entries @pool)))
        (is (= first-pass (mapv vec (run))))
        (d/transact! conn [[:db/add 1 :kind :group/changed]])
        (is (= [1 :group/changed "1"] (vec (first (run)))))))))

(defn- account [n]
  (binding [allowance/*limits* {:positions n}]
    (allowance/account true)))

(defn- decline [database quantity]
  (evidence/with-acquisition-policy
    database :decline
    (fn [request]
      (when (= quantity (:quantity request)) :skip))))

(deftest price-literal-exclusion-on-the-bound-domain
  (let [schema {:tag {:db/valueType :db.type/keyword}}
        query  '[:find ?e :in $ [?e ...]
                 :where (not-join [?e] [?e :tag :hit])]
        inputs (vec (range 1 43))]
    (with-open [^Closeable conn (d/create-conn nil schema)]
      (d/transact! conn (mapv #(hash-map :db/id % :tag :hit) (range 1 41)))
      (doseq [[db keys limit winner]
              [[@conn inputs 1 :posting]
               [@conn [1 41 41 42] 1 :probe]
               [@conn inputs 0 :probe]
               [(decline @conn :literal-witness) inputs 1 :probe]]]
        (binding [allowance/*limits* {:positions limit}]
          (let [info (d/explain {:run? true :evidence? true} query db keys)
                work (get-in info [:evidence :allowance])]
            (is (= #{[41] [42]} (set (:result info))))
            (is (= 1 (get-in work [:decisions :literal-witness winner])))
            (if (and (identical? db @conn)
                     (= limit 1))
              (do (is (= {:positions 1}
                         (get-in work [:charges :literal-witness])))
                  (is (= winner
                         (get-in work [:prices :literal-witness :winner]))))
              (is (nil? (get-in work [:decisions :literal-witness
                                      :scan-count]))))))))))

(deftest price-physical-stages-after-fusion
  (let [lookup {:attrs-v [[:v {}]]}
        chain  [{} lookup lookup]]
    (binding [c/query-pipe-batch-size 1000
              allowance/*account*     (account 0)]
      (is (= :serial (pipeline/schedule [{} lookup] nil 2)))
      (is (= :pipeline (pipeline/schedule [{} lookup] nil 5)))
      (is (= :serial (pipeline/schedule chain 500 3)))
      (is (= :pipeline (pipeline/schedule chain nil 3)))
      (when (< 1 (.availableProcessors (Runtime/getRuntime)))
        (is (= :pipeline (pipeline/schedule chain 20000 3)))
        (is (= :pipeline (get-in (allowance/report)
                                 [:prices :tuple-schedule :winner])))
        ;; Raising the transfer cost removes the benefit of overlap.
        (binding [c/magic-cost-link-retrieval 10.0]
          (is (= :serial (pipeline/schedule chain 20000 3)))))
      (is (empty? (:charges (allowance/report)))))))

(deftest partition-a-fused-lookup-with-fanout
  (let [schema {:seed {:db/valueType :db.type/long}
                :tags {:db/valueType :db.type/long
                       :db/cardinality :db.cardinality/many}}
        cols   '[?e ?seed ?v]
        pred   #(plan/map->TuplePredicateStep {:clause % :cols cols})
        steps  [(plan/map->InitStep
                  '{:attr :seed :vars [?e ?seed] :cols [?e ?seed]})
                (plan/map->MergeScanStep
                  {:index 0 :attrs-v [[:tags {:skip? false}]] :cols cols})
                (pred '[(> ?v 1)])
                (pred '[(< ?v 4)])
                (plan/map->ProjectDistinctStep
                  {:in-cols cols :variables '[?v] :cols '[?v]})]
        trace  (volatile! {})]
    (with-open [^Closeable conn (d/create-conn nil schema)]
      (d/transact! conn (mapv #(hash-map :seed % :tags [1 2 3 4]) (range 8)))
      (binding [c/query-partitioned-execution?   true
                c/query-partition-min-step-count 3
                c/query-partition-target-size    1
                c/query-partition-min-input-size 1
                plan/*explain*                   trace
                plan/*intermediate-counts?*      false]
        (let [ctx (plan/make-context nil true)
              rel (plan/execute-steps ctx @conn steps)]
          (is (= {[2] 1 [3] 1} (frequencies (map vec (:tuples rel)))))
          (is (= [[1 5]] (get-in @trace [:tuple-pipelines 0 :fused])))
          (when (< 1 (.availableProcessors (Runtime/getRuntime)))
            (is (some :global-distinct? (:partitioned-execution @trace)))))))))

(deftest column-forecast-charges-every-chunk
  (let [attrs  [:v]
        sample {:lo 1 :hi 300 :age 0 :visits 2 :rows 2560 :nanos 128000}
        whole  (assoc sample :chunks 2)
        split  (assoc sample :chunks 20)
        prices #(#'joins/forecast attrs %)]
    (is (= 128000.0 (:eav (prices whole)) (:eav (prices split))))
    (is (< (:reuse (prices whole)) (:reuse (prices split))))
    (is (some? (#'joins/candidate [attrs whole])))
    (is (nil? (#'joins/candidate [attrs split])))
    (let [stats (atom {})
          rows  (vec (repeat 128 (object-array [1])))]
      (dotimes [_ 10]
        (#'joins/observe! stats attrs rows 0 6400))
      (let [visit #(#'joins/history % @stats)
            total (get (visit (visit nil)) attrs)
            cold  (assoc-in @stats [attrs :nanos] 6400000)
            warm  (visit (#'joins/history nil cold))]
        (is (= 2 (:visits total)))
        (is (= 20 (:chunks total)))
        (is (= (prices total) (prices (get warm attrs))))
        (is (= (prices split) (prices total)))))))

(deftest dense-lookup-admission-and-reuse
  (with-open [^Closeable conn
              (d/create-conn nil {:v {:db/valueType :db.type/long}})]
    (d/transact! conn [{:db/id 1 :v 7} {:db/id 2 :v 8}])
    (let [db      @conn
          store   (:store db)
          pool    (.-column-pool ^datalevin.storage.Store store)
          rows    (vec (repeat 4096 (object-array [1])))
          run     (fn [source batch]
                    (run-priced-lookup
                      source
                      #(i/eav-scan-v-list store batch 0 [[:v {:skip? false}]])))
          initial (mapv vec (run db rows))]
      (doseq [[source limits] [[(decline db :column-build) {}]
                               [db {:positions 0}]
                               [db {:trials 0}]]]
        (binding [allowance/*limits* limits]
          (binding [allowance/*account* (allowance/account true)]
            (is (= initial (mapv vec (run source rows))))
            (is (empty? (:entries @pool)))
            (is (= 1 (get-in (allowance/report)
                             [:decisions :column-publication :deferred]))))))
      (binding [allowance/*account* (account 1)]
        (is (= initial (mapv vec (run db rows))))
        (is (= {:positions 1 :trials 1}
               (get-in (allowance/report) [:charges :column-build])))
        (is (some :lookup? (:entries @pool)))
        (is (= initial (mapv vec (run db rows))))
        (is (= [[1 7]] (mapv vec (run db [(first rows)]))))
        (let [choices (get-in (allowance/report) [:decisions :column-lookup])]
          (is (= 1 (:eav choices)))
          (is (pos? (long (get choices :reuse 0)))))))))

(deftest incomplete-side-cannot-win
  (with-open [conn (d/create-conn nil {:score {:db/valueType :db.type/long}})]
    (d/transact! conn [{:db/id 1 :score 1}])
    (let [pairs  (mapv (fn [i] [i i]) (range 1 66))
          choose #(lookup/bounded-both-strategy @conn :score pairs pairs)]
      (binding [c/magic-cost-link-probe     1.0
                c/magic-cost-link-retrieval 1.0
                c/magic-cost-init-scan-e    1000.0
                c/magic-cost-hash-join      0.0]
        (binding [allowance/*account* (account 65)]
          (is (= :entity (choose)))
          (is (= 64 (get-in (allowance/report)
                            [:decisions :bound-lookup :degree-read])))
          (is (= {:positions 65 :declined 1}
                 (get-in (allowance/report) [:charges :bound-lookup]))))
        (binding [allowance/*account* (account 66)]
          (is (= :value (choose)))
          (is (zero? (get-in (allowance/report) [:remaining :positions]))))))))

(deftest declined-lookup-keeps-the-input-keys
  (with-open [conn (d/create-conn nil {:key {:db/unique :db.unique/identity}
                                      :ref {:db/valueType :db.type/ref}})]
    (d/transact! conn [{:db/id 1 :key "one" :ref 2}
                       {:db/id 2 :key "two"}])
    (let [keys    [1 [:key "one"]]
          values  [2 [:key "two"]]
          input   (r/relation! {'?e 0 '?v 1}
                               (mapv object-array (map vector keys values)))
          context {:rels [input]}
          db      (decline @conn :bound-lookup)]
      (binding [allowance/*account* (account 10)]
        (is (= (set (for [e keys v values] [e v]))
               (set (map vec (:tuples (pattern/lookup-pattern-db
                                        context db '[?e :ref ?v]))))))
        (is (= 1 (get-in (allowance/report)
                         [:decisions :bound-lookup :skipped])))
        (is (empty? (:charges (allowance/report))))))))

(deftest witness-samples-are-admitted-as-a-pair
  (with-open [conn (d/create-conn nil {:forum  {:db/valueType :db.type/ref}
                                      :person {:db/valueType :db.type/ref}})]
    (d/transact! conn (for [p (range 10 100)] {:forum 1 :person p}))
    (let [query '[:find ?label :in $ [[?f ?p ?label]]
                  :where (not-join [?f ?p] [?m :forum ?f] [?m :person ?p])]
          rows  [[1 10 :first] [1 11 :second] [1 110 :missing]]]
      (doseq [[db limit attr reason] [[@conn 10 :person :switched]
                                      [@conn 9 :forum :retained]
                                      [(decline @conn :witness-anchor)
                                       10 :forum :skipped]]]
        (binding [allowance/*limits* {:positions limit}]
          (let [plan (d/explain {:run? true :evidence? true} query db rows)
                work (get-in plan [:evidence :allowance])]
            (is (= #{[:missing]} (set (:result plan))))
            (is (= attr (get-in plan [:existence-witness-plans 0
                                     :anchor-attribute])))
            (is (= 1 (get-in work [:decisions :witness-anchor reason])))
            (is (= (when (= reason :switched) 4)
                   (get-in work [:decisions :witness-anchor :degree-read])))
            (is (= (case reason :switched 10 :retained 6 :skipped nil)
                   (get-in work [:charges :witness-anchor :positions])))))))))

(deftest singleton-domain-needs-a-complete-consumer
  (with-open [conn (d/create-conn nil {:tag  {:db/valueType :db.type/long}
                                      :like {:db/valueType :db.type/long}})]
    (d/transact! conn [{:db/id 1 :like 10} {:db/id 2 :tag 10}])
    (let [input (r/relation! {'?item 0 '?owner 1}
                             (mapv #(object-array [% 1]) (range 2 66)))
          plan  (fn [db]
                  (domain/singleton-domain-plan
                    {:sources {'$ db} :rels [input]}
                    '[[$ ?item :tag ?v] [$ ?owner :like ?v]] 0))]
      ;; Two shape checks, one owner count and the distinct consumer keys.
      (binding [allowance/*account* (account 192)]
        (is (nil? (plan @conn)))
        (is (= {:positions 129 :declined 1}
               (get-in (allowance/report) [:charges :singleton-domain]))))
      (binding [allowance/*account* (account 193)]
        (is (nil? (plan (decline @conn :singleton-domain))))
        (is (empty? (:charges (allowance/report))))
        (is (= 1 (:domain-cost (plan @conn)))))
      (binding [c/sip-ratio-threshold Long/MAX_VALUE]
        (is (nil? (plan @conn)))))))

(deftest column-range-needs-both-open-ends
  (with-open [conn (d/create-conn nil {:n {:db/valueType :db.type/long}})]
    (d/transact! conn (mapv #(hash-map :n %) (range 20)))
    (let [plan {:attrs [:n]
                :filters [{:slot 0 :comparison '> :bound 2}
                          {:slot 0 :comparison '< :bound 4}]}
          db   @conn]
      (binding [allowance/*account* (account 2)]
        (is (false? (cost/broad-column-scan? db plan 20)))
        (is (= {:declined 1}
               (get-in (allowance/report) [:charges :column-range]))))
      (binding [allowance/*account* (account 6)]
        (is (false? (cost/broad-column-scan? (decline db :column-range)
                                             plan 20)))
        (is (cost/broad-column-scan? db plan 20))
        (is (false? (cost/broad-column-scan? db plan 21)))
        (is (= 4 (get-in (allowance/report)
                         [:decisions :column-range :degree-read])))))))

(deftest shared-neighbor-trial-can-decline-before-building
  (let [q     '[:find ?a ?b (count ?c)
                :in $edges
                :where [$edges ?a ?c] [$edges ?b ?c] [(not= ?a ?b)]
                (not-join [?a ?b] [$edges ?b ?a])]
        edges (vec (for [a [1 2] c (range 10 150)] [a c]))]
    (doseq [n [0 1]]
      (binding [allowance/*limits* {:trials n}]
        (let [plan (d/explain {:run? true :evidence? true} q edges)
              work (get-in plan [:evidence :allowance])]
          (is (= #{[1 2 140] [2 1 140]} (set (:result plan))))
          (is (= (if (zero? n) {:declined 1} {:trials 1})
                 (get-in work [:charges :shared-neighbor])))
          (is (= (when (pos? n) 1)
                 (get-in work [:decisions :shared-neighbor :reduce]))))))))

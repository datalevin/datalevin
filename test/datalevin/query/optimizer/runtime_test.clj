;;
;; Copyright (c) Huahai Yang. All rights reserved.
;; The use and distribution terms for this software are covered by the
;; Eclipse Public License 2.0 (https://opensource.org/license/epl-2.0)
;; which can be found in the file LICENSE at the root of this distribution.
;; By using this software in any fashion, you are agreeing to be bound by
;; the terms of this license.
;; You must not remove this notice, or any other, from this software.
;;
(ns datalevin.query.optimizer.runtime-test
  (:require
   [clojure.test :refer [deftest is use-fixtures]]
   [datalevin.core :as d]
   [datalevin.db :as db]
   [datalevin.lmdb :as lmdb]
   [datalevin.query :as query]
   [datalevin.query.aggregate :as aggregate]
   [datalevin.query.cache :as cache]
   [datalevin.query.execute :as execute]
   [datalevin.query.execute.column-join :as join]
   [datalevin.query.execute.fused-aggregate :as fused]
   [datalevin.query.execute.group-reduction :as groups]
   [datalevin.query.optimizer.aggregate :as aggregate-plan]
   [datalevin.query.optimizer.allowance :as allowance]
   [datalevin.query.optimizer.column-access :as access]
   [datalevin.query.optimizer.count :as counts]
   [datalevin.query.optimizer.count-anchor :as anchor]
   [datalevin.query.optimizer.evidence :as evidence]
   [datalevin.query.view :as view]
   [datalevin.query.optimizer.grouped-reference :as grouped]
   [datalevin.query.optimizer.offline-count :as offline]
   [datalevin.query.optimizer.parallel :as workers]
   [datalevin.query.optimizer.plan-build.scan :as scan]
   [datalevin.query.optimizer.plan-build.deferred :as deferred]
   [datalevin.query.optimizer.runtime :as runtime]
   [datalevin.query.optimizer.terminal-probe :as terminal]
   [datalevin.query.optimizer.triangle :as triangle]
   [datalevin.query.parallel :as parallel]
   [datalevin.query.plan :as plan]
   [datalevin.query.plan.root-ir :as root-ir]
   [datalevin.relation :as r]
   [datalevin.test.core :refer [db-fixture]])
  (:import
   [datalevin.cpp ColumnLookupJoin EavProjection$DoubleCell]
   [datalevin.storage Store]
   [datalevin.utl GroupedAggregate OrderedAggregate]
   [java.io Closeable]
   [java.util.concurrent.atomic AtomicBoolean]
   [java.util.function Consumer]
   [org.eclipse.collections.impl.map.mutable.primitive LongLongHashMap]))

(use-fixtures :each db-fixture)

(deftest bounded-methods-decline-before-arithmetic-overflow
  (is (runtime/fits? Long/MAX_VALUE [1 (dec Long/MAX_VALUE)]))
  (is (not (runtime/fits? Long/MAX_VALUE [1 Long/MAX_VALUE])))
  (is (not (runtime/fits? 10 [-1 11])))
  (let [attrs [:a :b :c]
        props {:a {:db/cardinality :db.cardinality/many}}
        small (zipmap attrs (repeat 256))
        huge  (zipmap attrs (repeat Long/MAX_VALUE))
        pick  #(triangle/accesses props %1 attrs true %2)]
    (is (= [:hash :postings] (pick small nil)))
    (is (= [:postings] (pick small :postings)))
    (doseq [forced [nil :hash :postings]]
      (is (empty? (pick huge forced))))
    (is (not (triangle/fits? huge [[:a :forward] [:b :reverse]])))
    (is (not (triangle/hash-fits? huge [:a :a :a] true)))))

(deftest measured-input-limits
  (let [path {:path [:a :b :c] :limit 10}]
    (is (runtime/column-build? 30 10 path))
    (is (not (runtime/column-build? 29 10 path)))
    (is (not (runtime/column-build? 60 11 path)))
    (is (runtime/numeric-scan? [4 8]))
    (is (not (runtime/numeric-scan? [4 9])))
    (is (runtime/numeric-scan? [Long/MAX_VALUE Long/MAX_VALUE])))
  ;; Admission from raw rows cannot authorize a smaller distinct input.
  (is (runtime/reduce-groups? 10 4.0 12 3))
  (is (not (runtime/reduce-groups? 10 4.0 11 3))))

(defn- version [database]
  (lmdb/with-read-txn [rtx (.-lmdb ^Store (:store database)) :reader]
    (parallel/snapshot-id rtx)))

(deftest probing-cannot-restart-on-a-second-build
  (let [schema {:code {:db/valueType :db.type/long}}]
    (with-open [^Closeable conn (d/create-conn nil schema {:wal? false})]
      (d/transact! conn [{:db/id 1 :code 10}])
      (let [before (version @conn)
            calls  (atom [])
            probe  (fn [revision finish]
                     (join/with-hash
                       @conn revision (db/-schema @conn)
                       {:path [:code] :limit 16}
                       (fn [^ColumnLookupJoin table mode]
                         (swap! calls conj [mode (.lookup table 1)])
                         (finish))))]
        (binding [join/*build-sources* #{:ave}]
          (is (nil? (probe before (constantly nil))))
          (is (= [[:ave 10]] @calls))
          (is (thrown? InterruptedException
                       (probe before #(throw (InterruptedException.)))))
          (is (= [[:ave 10] [:ave 10]] @calls)))
        (d/transact! conn [{:db/id 1 :code 20}])
        (reset! calls [])
        (is (nil? (probe before (constantly :stale))))
        (is (empty? @calls))
        (binding [join/*build-sources* #{}]
          (is (= :done (probe (version @conn) (constantly :done))))
          (is (= [[:tuples 20]] @calls)))))))

(deftest column-exchange-retargets-the-posting-guard
  (let [link (plan/map->LinkStep
               '{:cols [?e ?left ?right ?next] :index 1 :posting-guard-index 2
                 :posting-guard :guard :var ?next :attr :edge})
        move #(#'deferred/swap-step-columns % 1 2)
        step (move link)]
    (is (= '?left (get (:cols step) (:index step))))
    (is (= '?right (get (:cols step) (:posting-guard-index step))))
    (is (= link (move step)))
    (is (not (#'deferred/swappable-tail? [{:steps [link]}]
                                         '[?e ?right ?left])))))

(deftest cancellation-after-a-partial-chain-probe
  (with-open [^Closeable conn
              (d/create-conn nil {:parent {:db/valueType :db.type/ref}
                                  :code   {:db/valueType :db.type/long}}
                             {:wal? false})]
    (d/transact! conn [{:db/id 1 :parent 3} {:db/id 2 :parent 3}
                       {:db/id 3 :code 10}])
    (let [before (version @conn)
          calls  (atom [])
          probe  (fn [revision finish]
                   (join/with-hash
                     @conn revision (db/-schema @conn)
                     {:path [:parent :code] :limit 16}
                     (fn [^ColumnLookupJoin table mode]
                       (swap! calls conj [mode (.lookup table 1)])
                       (finish))))]
      (binding [join/*build-sources* #{:ave}
                parallel/*failure* (atom nil)]
        (is (thrown? InterruptedException
                     (probe before #(reset! parallel/*failure* :cancel))))
        (is (= [[:ave 10]] @calls)))
      (d/transact! conn [{:db/id 3 :code 20}])
      (is (nil? (probe before (constantly :stale))))
      (is (= :done (probe (version @conn) (constantly :done))))
      (is (= [[:ave 10] [:ave 20]] @calls)))))

(deftest virtual-producers-publish-only-after-completion
  (let [outer     (r/relation! '{?e 0} [(object-array [1])])
        reads     (atom 0)
        tuples    (proxy [java.util.AbstractList] []
                    (size [] 2048)
                    (get [i]
                      (when (and (= (swap! reads inc) 2)
                                 parallel/*failure*)
                        (reset! parallel/*failure* :cancel))
                      (object-array [1 i])))
        producer  {:rel {:attrs '{?e 0 ?w 1} :tuples tuples}
                   :constants '{?v 2} :distinct? false}
        variables '[?e ?w ?v]
        group     '{:outer-key-vars [?e] :group-vars [?e]
                    :with-vars [?w] :value-var ?v}
        reduce!   #(aggregate/keyed-sum-producers outer [producer] group)
        replay!   #(#'groups/materialize-virtual-producer producer variables)]
    (doseq [attempt [reduce! replay!]]
      (reset! reads 0)
      (binding [parallel/*failure* (atom nil)]
        (is (thrown? InterruptedException (attempt)))
        (is (= 1024 @reads))))
    (is (= 2048 (count (:tuples (replay!)))))
    (is (= [[1 4096]] (mapv vec (:tuples (:relation (reduce!))))))))

(deftest invalid-search-limits
  (doseq [limits [{:positions -1} {:trials 0.1} {:trial 0}]]
    (binding [allowance/*limits* limits]
      (is (thrown? clojure.lang.ExceptionInfo (allowance/account))))))

(deftest effective-search-limits
  (doseq [limits [{}
                  (select-keys allowance/defaults [:positions])
                  (into {} allowance/defaults)]]
    (binding [allowance/*limits* limits]
      (is (not (allowance/constrained?)))
      (binding [allowance/*account* (allowance/account)]
        (is (not (allowance/constrained?)))
        (is (not (allowance/admit! :trials :probe Long/MAX_VALUE)))
        (is (allowance/constrained?)))))
  (let [limited (binding [allowance/*limits* {:trials 0}]
                  (is (allowance/constrained?))
                  (allowance/account))]
    (binding [allowance/*account* limited]
      (is (allowance/constrained?)))))

(deftest concurrent-reservations-and-nested-plans
  (binding [allowance/*limits* {:positions 32 :trials 1}]
    (binding [allowance/*account* (allowance/account true)]
      (let [workers (mapv (fn [kind]
                            (future
                              (binding [allowance/*account* (allowance/account)]
                                (allowance/admit! :positions kind 16))))
                          [:degrees :placement :terminal-walks :hash-probe])]
        (is (= 2 (count (filter deref workers))))
        (is (allowance/admit! :trials :value-trial 1))
        (is (not (allowance/admit! :trials :propagation 1)))
        (let [report (allowance/report)]
          (is (= {:trials 0 :positions 0} (:remaining report)))
          (is (= 3 (:declines report)))
          (is (= 32 (reduce + (keep :positions (vals (:charges report)))))))))))

(deftest terminal-probe-refusal-allows-a-cheaper-walk
  (let [schema {:code   {:db/valueType :db.type/long}
                :parent {:db/valueType :db.type/ref}}]
    (with-open [^Closeable conn (d/create-conn nil schema {:wal? false})]
      (d/transact! conn [{:db/id 1 :code 10}])
      (let [db     @conn
            budget (terminal/query-budget [db])
            root   (plan/map->InitStep '{:attr :code :val 10 :cols [?a]})
            link   (fn [idx in var]
                     (plan/map->LinkStep
                       {:type :_ref :index idx :attr :parent :in in :var var}))
            prefix {:steps [(link 0 '[?a] '?b)] :cost 1 :size 1}
            winner {:steps [(link 1 '[?a ?b] '?c)] :cost 100}
            rival  {:steps [(plan/map->IdentityStep '{:in [?c ?b]})]
                    :cost 110}
            probe  #(terminal/rival-finish db [{:steps [%]} prefix winner]
                                           [winner rival])]
        (binding [allowance/*limits* {:positions 32}
                  terminal/*budget*  budget]
          (binding [allowance/*account* (allowance/account true)]
            (is (nil? (probe root)))
            (is (.get ^AtomicBoolean budget))
            (is (= 32 (get-in (allowance/report) [:remaining :positions])))
            ;; Materialized roots need 24 positions. The walk reads a
            ;; degree and finds no children, spending the one-shot probe.
            (is (nil? (probe (assoc root :result [(object-array [1])]))))
            (is (false? (.get ^AtomicBoolean budget)))
            (let [report (allowance/report)
                  walks  (get-in report [:decisions :terminal-walks])]
              (is (= 8 (get-in report [:remaining :positions])))
              (is (= {:positions 24 :declined 1}
                     (get-in report [:charges :terminal-walks])))
              (is (= 1 (:degree-read walks))))))))))

(deftest grouped-lookup-remains-available-after-a-refused-sample
  (let [plan  {:root-keys 10 :reference-rows 10000 :ref-attr :ref}
        reads (atom [])
        run   #(first (grouped/choose-access
                        plan 5000 (fn [] (swap! reads conj :bounds) nil)
                        (fn [_ n] (swap! reads conj n) [1.0 10.0 nil])))]
    (doseq [[budget expected calls left] [[0 :lookup [] 0]
                                          [2 :lookup [:bounds] 0]
                                          [257 :lookup [:bounds] 255]
                                          [258 :scan [:bounds 128] 0]]]
      (reset! reads [])
      (binding [allowance/*limits* {:positions budget}]
        (binding [allowance/*account* (allowance/account true)]
          (is (= expected (:access (run))))
          (is (= calls @reads))
          (is (= left (get-in (allowance/report)
                              [:remaining :positions]))))))))

(defn- control [database quantity]
  (evidence/with-acquisition-policy
    database :decline
    (fn [request]
      (when (= quantity (:quantity request)) :skip))))

(defn- positions [n]
  (binding [allowance/*limits* {:positions n}]
    (allowance/account true)))

(deftest leased-witness-needs-one-live-owner
  (with-open [conn (d/create-conn nil {:tag {:db/valueType :db.type/long}
                                      :ref {:db/valueType :db.type/ref}})]
    (d/transact! conn [{:db/id 1 :tag 9} {:db/id 2 :ref 1}])
    (let [owner #(access/witness-owner % :tag 9 :ref 20)]
      (binding [allowance/*account* (positions 2)]
        (is (nil? (owner @conn)))
        (is (= {:declined 1}
               (get-in (allowance/report) [:charges :column-witness]))))
      (binding [allowance/*account* (positions 3)]
        (is (nil? (owner (control @conn :column-witness))))
        (is (= 1 (owner @conn)))
        (is (= 2 (get-in (allowance/report)
                         [:decisions :column-witness :degree-read]))))
      (d/transact! conn [{:db/id 3 :tag 9}])
      (is (nil? (owner @conn))))))

(deftest partial-column-build-prices-retain-the-tuple-path
  (with-open [conn (d/create-conn nil {:parent {:db/valueType :db.type/ref}
                                      :code   {:db/valueType :db.type/long}})]
    (d/transact! conn [{:db/id 1 :parent 2} {:db/id 2 :code 10}])
    (let [db    @conn
          build {:path [:parent :code] :limit 16}
          probe (fn [source]
                  (join/with-hash
                    source (version source) (db/-schema source) build
                    (fn [^ColumnLookupJoin table mode]
                      [mode (.lookup table 1)])))]
      (binding [join/*build-sources* #{:ave}
                allowance/*account* (positions 1)]
        (is (= [:tuples 10] (probe db)))
        (is (= {:declined 1}
               (get-in (allowance/report) [:charges :column-build]))))
      (binding [join/*build-sources* #{:ave}
                allowance/*account* (positions 2)]
        (is (= [:tuples 10] (probe (control db :column-build))))
        (is (= [:ave 10] (probe db)))
        (is (= 2 (get-in (allowance/report)
                         [:decisions :column-build :scan-count])))))))

(deftest cyclic-index-and-selector-can-decline-independently
  (let [schema {:edge  {:db/valueType :db.type/ref
                        :db/cardinality :db.cardinality/many}
                :group {:db/valueType :db.type/long}}
        query  '[:find ?c ?a ?b :where
                 [?a :edge ?b] [?b :edge ?c] [?c :edge ?a] [?b :group 1]]
        result (set (for [i (range 1 301 2)] [i i i]))]
    (with-open [conn (d/create-conn nil schema)]
      (d/transact! conn (mapv (fn [i]
                                {:db/id i :edge [i (inc (mod i 300))]
                                 :group (mod i 2)})
                              (range 1 301)))
      (doseq [veto [nil :cyclic-index :cyclic-domain]]
        (let [db   (if veto (control @conn veto) @conn)
              plan (d/explain {:run? true :evidence? true} query db)
              work (get-in plan [:evidence :allowance :decisions])
              methods (into #{}
                            (comp (filter #(= :triangle-join (:kind %)))
                                  (map (juxt :mode :domain-variable)))
                            (:physical-plan-alternatives plan))]
          (is (= result (set (:result plan))))
          (is (= (when-not veto '?b) (get-in plan [:plan :domain-variable])))
          (is (= (case veto
                   :cyclic-index #{}
                   :cyclic-domain #{[:hash nil] [:postings nil]}
                   #{[:hash nil] [:postings nil]
                     [:hash '?b] [:postings '?b]})
                 methods))
          (when-not veto
            (let [ir (get-in plan [:selected-plan-alternative :physical-ir])]
              (is (= 1 (get-in work [:cyclic-domain :scan-count])))
              (is (= [:hash '?b]
                     ((juxt :access :domain-variable) (root-ir/analyze ir))))
              (is (nil? (root-ir/analyze (assoc-in ir [:input :access] :bad))))
              (is (nil? (root-ir/analyze
                          (assoc-in ir [:input :access] :postings))))
              (is (nil? (root-ir/analyze
                          (assoc-in ir [:input :domain-variable] '?absent))))))
          (is (= (when-not (= veto :cyclic-index) 1)
                 (get-in work [:cyclic-index :scan-count])))
          (when veto (is (= 1 (get-in work [veto :skipped])))))))))

(deftest terminal-merge-survives-a-declined-composition
  (let [ids    (vec (range 1 65))
        many   {:db/valueType :db.type/ref
                :db/cardinality :db.cardinality/many}
        query  '[:find ?x ?y :in $ % :where (path ?x ?y)]
        rules  '[[(path ?x ?y) [?x :left ?z] [?z :right ?y]]]
        result (set (for [x ids y ids] [x y]))]
    (with-open [conn (d/create-conn nil {:left many :right many})]
      (d/transact! conn (mapv #(hash-map :db/id % :left ids :right ids) ids))
      (doseq [[db trials outcome] [[@conn 64 :dense]
                                   [@conn 0 :declined]
                                   [(control @conn :terminal-composition)
                                    64 :skipped]]]
        (binding [allowance/*limits* {:trials trials}]
          (let [plan (d/explain {:run? true :evidence? true} query db rules)
                work (get-in plan [:evidence :allowance])
                key  (if (= outcome :declined) :charges :decisions)]
            (is (= result (set (:result plan))))
            (is (= 1 (get-in work [key :terminal-composition outcome])))
            (is (= (when (= :dense outcome) 1)
                   (get-in work [:decisions :terminal-composition
                                 :scan-count])))))))))

(deftest bounded-domain-reserves-the-overflow-key
  (let [schema {:g {:db/valueType :db.type/long}}]
    (with-open [conn (d/create-conn nil schema)]
      (d/transact! conn [{:g 1} {:g 2}])
      (let [db    @conn
            fits? #(aggregate-plan/group-domain-fits?
                     db (db/-schema db) '[?g] '{?g :g} #{} 2)]
        (binding [allowance/*account* (positions 2)]
          (is (not (fits?)))
          (is (nil? (get-in (allowance/report)
                            [:decisions :aggregate-domain :domain-count]))))
        (binding [allowance/*account* (positions 3)]
          (is (fits?))
          (is (= 1 (get-in (allowance/report)
                           [:decisions :aggregate-domain :domain-count]))))))))

(deftest grouped-scans-can-decline-each-evidence-request
  (let [schema {:g {:db/valueType :db.type/long}
                :v {:db/valueType :db.type/long}}
        query  '[:find ?g (sum ?v) (avg ?v) (count ?e)
                 :having [(> (count ?e) 0)] :order-by [0 :asc]
                 :where [?e :g ?g] [?e :v ?v]]
        result (set (for [g (range 300)] [g 6 2.0 3]))]
    (binding [fused/*min-input* 0
              fused/*min-scan-fraction* 0
              fused/*max-groups* 1
              workers/*max-workers* 4
              workers/*scan-rows-per-worker* 1]
      (with-open [conn (d/create-conn nil schema)]
        (d/transact! conn (for [g (range 300) j (range 3)]
                            {:db/id (+ 10 (* 10 (+ (* g 3) j)))
                             :g g :v (inc j)}))
        (doseq [veto [:aggregate-population :aggregate-domain
                      :group-order :group-partitions]]
          (let [db   (control @conn veto)
                plan (d/explain {:run? true :evidence? true} query db)
                work (get-in plan [:evidence :allowance :decisions])]
            (is (= result (set (:result plan))) veto)
            (is (pos? (get-in work [veto :skipped] 0)) veto)
            (when (= veto :group-partitions)
              (is (= :ordered (get-in plan [:fused-aggregation :aggregation])))
              (is (= 1 (get-in plan [:fused-aggregation :partitions])))
              (is (nil? (get-in work [veto :rank-read]))))))))))

(deftest offline-count-preserves-hidden-assignments
  (let [many   {:db/valueType :db.type/long
                :db/cardinality :db.cardinality/many}
        schema {:a many :b many :tag {:db/valueType :db.type/long}}
        where  '[:where [?e :a ?a] [?e :b ?b] [?e :tag 9]]]
    (with-open [conn (d/create-conn nil schema)]
      (d/transact! conn [{:db/id 1 :a [1 2 3] :b [1 2] :tag 9}])
      (is (= #{[1]} (d/q (into '[:find ?e] where) @conn)))
      (doseq [head ['[:find ?e ?a ?b]
                    '[:find ?e]
                    '[:find ?e (count ?a) :with ?b]
                    '[:find ?e ?a :limit 1]]]
        (is (= 6 (query/count-plan (into head where) @conn)) (str head)))
      (is (= 6 (query/count-plan
                 '[:find ?e ?f :where [?e :a ?a] [?f :b ?b]] @conn))))))

(deftest count-target-pricing-can-decline-before-the-domain
  (let [schema {:ref {:db/valueType :db.type/ref}
                :day {:db/valueType :db.type/long}}
        steps  [(plan/map->InitStep {:cols '[?k] :out #{'?k}
                                     :result (mapv object-array [[1] [1] [2]])})
                (plan/map->LinkStep {:type :_ref :index 0 :attr :ref
                                     :var '?e :cols '[?k ?e]})
                (plan/map->MergeScanStep
                  {:index 1 :cols '[?k ?e] :out '#{?k ?e}
                   :attrs-v [[:day {:skip? true}]]})]
        prices {#{'?k} {:size 500 :cost 1}}
        choose #(counts/choose-plan % steps prices plan/step-type)]
    (with-open [conn (d/create-conn nil schema)]
      (d/transact! conn [{:ref 1 :day 5} {:ref 2 :day 5}])
      (binding [allowance/*account* (positions 8)]
        (is (nil? (choose (control @conn :count-targets))))
        (is (empty? (:charges (allowance/report))))
        (is (= :dense (get-in (choose @conn) [:branches 0 :access]))))
      (doseq [[budget kind charge] [[0 :steps {:declined 1}]
                                    [1 :suffix {:positions 1}]]]
        (binding [allowance/*account* (positions budget)]
          (let [decision (offline/plan @conn {} steps prices)]
            (is (= kind (get-in decision [:selected :kind])))
            (is (= 3 (execute/count-component @conn decision)))
            (is (= charge (get-in (allowance/report)
                                  [:charges :count-targets])))))))))

(deftest count-suffixes-share-populations-and-reprice-each-prefix
  (let [ref    {:db/valueType :db.type/ref}
        scalar {:db/valueType :db.type/long}
        schema {:left ref :right ref :third ref :day scalar :tag scalar}
        init   (plan/map->InitStep {:cols '[?k] :out '[?k]
                                    :result (mapv object-array [[1] [1] [2]])})
        extend (fn [steps attr v check]
                 (let [cols (conj (:cols (peek steps)) v)]
                   (conj steps
                         (plan/map->LinkStep
                           {:type :_ref :index 0 :attr attr :var v :cols cols})
                         (plan/map->MergeScanStep
                           {:index (dec (count cols)) :cols cols :out cols
                            :attrs-v [[check {:skip? true}]]}))))
        steps  (-> [init]
                   (extend :left '?a :day)
                   (extend :right '?b :day)
                   (extend :left '?c :tag))
        costs  {'[?k]       {:size 1 :cost 1}
                '[?k ?a]    {:size 500 :cost 10000}
                '[?k ?a ?b] {:size 500 :cost 100000}}]
    (with-open [conn (d/create-conn nil schema)]
      (d/transact! conn [{:left 1 :right 1 :third 1 :day 5 :tag 1}
                         {:left 1 :right 1 :third 1 :day 5}
                         {:left 2 :right 2 :third 2 :day 5 :tag 2}])
      ;; Skip the intermediate price. The next reservation needs both
      ;; :third and :right, but the base scan already measured :right.
      (d/with-read-transaction [db conn]
        (doseq [[budget widths] [[2 [1]] [3 [1 3]]]]
          (binding [allowance/*account* (positions budget)]
            (let [rows   (volatile! {:right 3})
                  offers (counts/component-alternatives
                           {:database db :rows rows}
                           (assoc-in steps [1 :attr] :third)
                           (dissoc costs '[?k ?a]) plan/step-type)
                  paid   (get-in (allowance/report) [:charges :count-targets])]
              (is (= widths (mapv #(count (get-in % [:plan :branches]))
                                  offers)))
              (is (= (if (= 2 budget)
                         {:positions 1 :declined 1}
                         {:positions 2})
                     paid))
              (is (= (= 3 budget) (contains? @rows :third)))
              (is (= 9 (execute/count-component
                         db {:selected (peek offers)})))))))
      ;; The repeated :left uses a different check and contributes its
      ;; own multiplicity. Each distinct attribute needs two observations.
      (doseq [[budget prices widths] [[4 costs [1 2 3]]
                                      [4 (dissoc costs '[?k ?a]) [1 3]]
                                      [2 costs [1]]]]
        (binding [allowance/*account* (positions budget)]
          (let [{:keys [selected alternatives]}
                (offline/plan @conn {} steps prices)
                charges (:charges (allowance/report))
                width   #(count (get-in % [:plan :branches]))]
            (is (= widths (mapv width alternatives)))
            (is (= (peek widths) (width selected)))
            (is (= (quot budget 2)
                   (get-in charges [:count-targets :positions])
                   (get-in charges [:distinct-values :positions])))
            (is (= (if (= budget 2) 1 0)
                   (get-in charges [:count-targets :declined] 0)))
            (doseq [choice alternatives]
              (is (= 9 (execute/count-component @conn {:selected choice})))
              (is (every? #(= (if (= 3 (width choice)) 1 500)
                              (:input-size %))
                          (get-in choice [:plan :branches]))))))))))

(deftest count-prices-share-only-native-observations
  (with-open [conn (d/create-conn nil {:ref {:db/valueType :db.type/ref}})]
    (d/transact! conn [{:ref 1} {:ref 1} {:ref 2}])
    (d/with-read-transaction [db conn]
      (let [rows     {:database db :rows (volatile! {})}
            facts    (volatile! {})
            price    #(evidence/price-domain %1 :ref %2 facts)
            seen     (atom [])
            model    (evidence/with-estimator
                       db :prices
                       (fn [{:keys [purpose observations]}]
                         (swap! seen conj
                                (select-keys (first observations)
                                             [:source :value]))
                         (when (= purpose :posting-count) 9)))
            supplied (evidence/with-provider
                       db :external
                       #(when (= :count-anchor (:purpose %))
                          {:kind :exact :value 7}))]
        (binding [allowance/*account* (positions 2)]
          (is (= 3 (counts/attr-rows rows :count-key :ref)))
          (is (= 9 (price model :posting-count)))
          (is (= 3 (counts/attr-rows rows :count-presence :ref)))
          (is (nil? (counts/attr-rows
                      (update rows :database control :count-presence)
                      :count-presence :ref)))
          (is (= 2 (price model :count-anchor) (price db :count-anchor)))
          (is (= [{:source :index :value 2} {:source :reuse :value 2}]
                 @seen))
          (is (nil? (price (control db :distinct-values) :count-anchor)))
          (is (zero? (:declines (allowance/report)))))
        (binding [allowance/*account* (positions 2)]
          (is (= 7 (price supplied :count-anchor)))
          (is (= 2 (price supplied :posting-count)))
          (is (= 2 (get-in (allowance/report)
                           [:charges :distinct-values :positions]))))))))

(deftest posting-samples-price-only-the-current-live-keys
  (let [schema {:ref {:db/valueType :db.type/ref}}
        branch {:access :indexed :attr :ref :degree 100.0 :target-rows 12
                :input-size 3 :posting-cost 1.0 :scan-cost 7.5}
        price  (fn [db branch keys]
                 (:access (counts/refine-access
                            db branch (mapv #(object-array [%]) keys)
                            3 (count keys))))]
    (with-open [conn (d/create-conn nil schema)]
      (d/transact! conn (into [{:ref 2} {:ref 4}] (repeat 10 {:ref 1})))
      (d/with-read-transaction [db conn]
        (let [plan  (counts/bind-posting-samples db {:branches [branch branch]})
              [a b] (:branches plan)
              veto  (control db :count-postings)]
          (binding [allowance/*account* (positions 4)]
            (is (= :dense (price db a [1 2 3])))
            ;; The hot key is gone. The remaining sample includes a zero.
            (is (= :indexed (price db b [2 3])))
            (is (= :dense (price veto b [2 3])))
            ;; Two missing keys cannot fit. Neither can be retained.
            (is (= :dense (price db b [4 5])))
            (is (= :indexed (price db b [3 4])))
            (is (= :dense (price db b [5])))
            (is (= {:positions 4 :declined 2}
                   (get-in (allowance/report) [:charges :count-postings])))
            (is (= {:reused 2 :skipped 1}
                   (get-in (allowance/report) [:decisions :count-postings]))))
          (is (= :done (deref (future
                                (d/transact! conn (vec (repeat 10 {:ref 2})))
                                :done)
                              10000 ::timeout)))
          (is (= :indexed (price db b [2 3])))
          (is (= :dense (deref (future
                                 (d/with-read-transaction [after conn]
                                   (price after b [2 3])))
                               10000 ::timeout))))))))

(deftest ordered-sums-borrow-cells-and-reset-between-groups
  (let [cell   (EavProjection$DoubleCell.)
        rows   (volatile! [])
        reduce-rows
        (OrderedAggregate.
          (int-array [0 1 1])
          (int-array [GroupedAggregate/KEY GroupedAggregate/SUM
                      GroupedAggregate/AVG])
          nil nil
          (reify Consumer
            (accept [_ row] (vswap! rows conj (vec (aclone ^objects row))))))]
    (doseq [[k v] [[1 1.5] [1 2.5] [1 2] [2 1] [2 0.5] [3 9.0]]]
      (set! (.-value cell) (double v))
      (.add reduce-rows (object-array [k (if (double? v) cell v)])))
    (.finish reduce-rows)
    (is (= [[1 6.0 2.0] [2 1.5 0.75] [3 9.0 9.0]] @rows))))

(deftest small-root-defers-only-unfiltered-reference-bridges
  (let [ref    {:db/valueType :db.type/ref}
        root   {:bound [{:count scan/root-sample-batch}]
                :mpath [:bound 0] :links [{:type :ref} {:type :ref}]}
        bridge {:free [{:attr :a :count 10000} {:attr :b}]
                :mpath [:free 0]}]
    (with-open [conn (d/create-conn nil {:a ref :b ref})]
      (let [defer (fn [a b]
                    (deferred/deferred-base-sample-entities
                      @conn {'?a a '?b b} '[?a ?b] #{}))]
        (is (= '#{?b} (defer root bridge)))
        (is (empty? (defer (update-in root [:bound 0 :count] inc) bridge)))
        (is (empty? (defer root (assoc-in bridge [:free 1 :pred] pos?))))))))

(deftest selective-leaf-drives-count-through-two-references
  (let [ref    {:db/valueType :db.type/ref}
        schema {:link/post  ref
                :post/owner ref
                :vote/post  ref
                :badge/user ref
                :user/age   {:db/valueType :db.type/long}}
        form   '[:find ?l ?p ?u ?v ?b
                 :where [?l :link/post ?p] [?p :post/owner ?u]
                 [?u :user/age ?age] [(> ?age 18)]
                 [?v :vote/post ?p] [?b :badge/user ?u]]]
    (with-open [conn (d/create-conn nil schema)]
      (d/transact! conn
                   [{:db/id 1 :user/age 30} {:db/id 2 :user/age 15}
                    {:db/id 3 :post/owner 1} {:db/id 4 :post/owner 2}
                    {:post/owner 1} {:post/owner 2}
                    {:link/post 3} {:link/post 3} {:link/post 4}
                    {:vote/post 3} {:vote/post 3} {:vote/post 4}
                    {:badge/user 1} {:badge/user 1} {:badge/user 2}])
      (d/with-read-transaction [db conn]
        (let [parsed (offline/assignment-query (cache/parsed-q form))
              graph  (:graph (execute/plan-context* parsed [db]))
              nodes  (scan/update-nodes db (get graph '$))
              plans  (anchor/plans
                       {:database db :nodes nodes :schema (db/-schema db)}
                       {} nil [{:anchor '[?p ?u]
                                :keys   '{?l ?p ?v ?p ?b ?u}}])
              driven (filter #(= '[?l ?p ?u] (:anchor %)) plans)]
          (is (seq driven))
          (is (= 8 (query/count-plan form db) (count (d/q form db))))
          (doseq [plan driven]
            (is (= 8 (execute/count-component
                       db {:selected {:kind :anchor :plan plan}})))))))))

(deftest mixed-count-suffix-can-overlap-independent-scans
  (let [schedules (fn [size modes]
                    (#'anchor/schedules
                      10.0 100
                      [[{:access :key-scan :cost 10.0 :estimated-rows 100}]]
                      {:size size
                       :branches (mapv #(hash-map :access %) modes)}))]
    (is (seq (schedules 50 [:dense :indexed])))
    (is (empty? (schedules 49 [:dense :indexed])))
    (is (empty? (schedules 50 [:indexed :indexed])))
    (is (empty? (schedules 50 [:dense :dense])))))

(deftest anchor-schedules-preserve-admission-conditions
  (let [base   (fn [n] {:size n :steps [{:mcount n :cols '[?k]}]})
        shape  {:anchor '[?k] :keys '{?a ?k ?b ?k}}
        access {:attr :x :domain 8 :rows 8
                :posting-cost 14.2 :key-scan-cost 88.0}
        plans  (fn [rows method size cost]
                 (anchor/price-shape
                   nil {} '#{?k}
                   {'?k (base 5) '?a (base rows) '?b (base 7)}
                   {} {['?a '?k] method} shape
                   {:size size :cost cost :branches [{:access :dense}
                                                     {:access :dense}]}))
        modes  (fn [plans]
                 (into #{} (map #(get-in % [:branches 0 :access])) plans))]
    ;; The probe needs less work but finishes later than the key scan.
    (is (= #{:probe :key-scan} (modes (plans 20 access 100 500))))
    (is (= #{:probe} (modes (plans 20 access 100 86))))
    ;; With less than a twofold reduction, a keyed branch is required.
    (let [keyed (assoc access :domain 1 :key-scan-cost 20.0)]
      (is (= #{:scan} (modes (plans 4 keyed 10 500))))
      (is (= #{:key-scan} (modes (plans 4 keyed 8 500))))
      (is (= #{:key-scan} (modes (plans 4 keyed 4 500))))
      (is (empty? (plans 4 keyed 3 500))))
    ;; At 41 rows the cheaper key scan crosses the sparse-build limit.
    (let [keyed (assoc access :domain 1 :key-scan-cost 80.0)]
      (is (= #{:key-scan} (modes (plans 20 (assoc keyed :rows 40) 10 200))))
      (is (= #{:scan} (modes (plans 20 (assoc keyed :rows 41) 10 200)))))))

(deftest bridge-count-prices-both-directions-together
  (let [ref    {:db/valueType :db.type/ref}
        paths  [{:attr :a :rows 3 :domain 1 :posting-cost 1.0}
                {:attr :b :rows 4 :domain 1 :posting-cost 1.0}]
        keys   [[(object-array [1])] [(object-array [2])]]]
    (with-open [conn (d/create-conn nil {:a ref :b ref})]
      (d/transact! conn [{:a 1 :b 2} {:a 1 :b 3} {:a 1 :b 3} {:b 3}])
      (d/with-read-transaction [db conn]
        (let [probe (fn [path] (assoc path :access :probe :scan-cost 100.0))
              plan  {:sides (mapv #(hash-map :branches [(probe %)]) paths)
                     :directions paths}
              bound (counts/bind-posting-samples db plan)
              [a b] (map #(first (:branches %)) (:sides bound))
              price #(counts/bridge-direction % (:directions bound) keys)]
          (binding [allowance/*account* (positions 1)]
            (is (= :probe (counts/refine-anchor-access db a (first keys))))
            (is (zero? (price db))))
          (binding [allowance/*account* (positions 1)]
            (is (= :probe (counts/refine-anchor-access db b (second keys))))
            (is (= 1 (price db)))
            (is (zero? (price (control db :count-postings))))
            (is (= {:positions 1}
                   (get-in (allowance/report) [:charges :count-postings]))))))
      (doseq [[budget direction charge] [[1 0 {:declined 1}]
                                         [2 1 {:positions 2}]]]
        (binding [allowance/*account* (positions budget)]
          (is (= direction (counts/bridge-direction @conn paths keys)))
          (is (= charge (get-in (allowance/report)
                                [:charges :count-postings])))))
      (binding [allowance/*account* (positions 2)]
        (is (zero? (counts/bridge-direction
                     (control @conn :count-postings) paths keys)))
        (is (empty? (:charges (allowance/report))))))))

(defn- checked-degrees []
  (proxy [LongLongHashMap] []
    (containsKey [k]
      (is (Thread/holdsLock this))
      (let [^LongLongHashMap this this] (proxy-super containsKey (long k))))
    (put [k v]
      (is (Thread/holdsLock this))
      (let [^LongLongHashMap this this] (proxy-super put (long k) (long v))))
    (get [k]
      (is (Thread/holdsLock this))
      (let [^LongLongHashMap this this] (proxy-super get (long k))))))

(deftest bridge-samples-lock-and-charge-each-missing-posting-once
  (let [ref    {:db/valueType :db.type/ref}
        path   {:rows 4 :domain 3 :posting-cost 1.0}
        rows   (fn [& ks] (mapv #(object-array [%]) ks))
        keys   [(rows 1 2) (rows 2 3)]]
    (with-open [^Closeable conn (d/create-conn nil {:a ref :b ref})]
      (d/transact! conn [{:a 1 :b 2} {:a 1} {:a 1} {:a 2}])
      (d/with-read-transaction [db conn]
        (doseq [[attrs cost] [[[:a :a] 3] [[:a :b] 4]]]
          (let [maps  {:a (checked-degrees) :b (checked-degrees)}
                bound {:stamp (view/capture db)}
                paths (mapv #(assoc path :attr %
                                    ::counts/sample
                                    (assoc bound :degrees (maps %)))
                            attrs)
                price #(counts/bridge-direction db paths keys)]
            (binding [allowance/*account* (positions (dec (long cost)))]
              (is (zero? (price)))
              (is (every? #(.isEmpty ^LongLongHashMap %) (vals maps))))
            (binding [allowance/*account* (positions cost)]
              (is (zero? (counts/bridge-direction db (rseq paths) (rseq keys))))
              (is (= 1 (price)))
              (is (= {:positions cost}
                     (get-in (allowance/report)
                             [:charges :count-postings]))))))))))

(deftest grouped-reference-partitions-reserve-all-interior-ranks
  (let [choice {:scan-workers 2 :scan-range {:reference-rows 100}}
        plan   {:ref-attr :ref :ordered? true}]
    (binding [allowance/*account* (positions 30)]
      (is (= 1 (grouped/partition-count plan choice)))
      (is (= 2 (grouped/partition-count (assoc plan :ordered? false) choice)))
      (is (= {:declined 1 :positions 1}
             (get-in (allowance/report)
                     [:charges :group-reference-partitions]))))
    (binding [allowance/*account* (positions 31)]
      (is (= 32 (grouped/partition-count plan choice))))
    (with-open [conn (d/create-conn nil)]
      (let [db (control @conn :group-reference-partitions)]
        (binding [allowance/*account* (positions 31)]
          (is (= 1 (grouped/partition-count (assoc plan :database db) choice)))
          (is (empty? (:charges (allowance/report)))))))))

(deftest grouped-reference-window-can-decline-before-pricing
  (let [schema {:ref   {:db/valueType :db.type/ref}
                :owner {:db/valueType :db.type/ref}
                :day   {:db/valueType :db.type/long}}
        query  '[:find ?o (count-distinct ?r) (count ?f)
                 :in $ ?lo ?hi
                 :where [?f :ref ?r] [?f :day ?d]
                 [(<= ?lo ?d)] [(<= ?d ?hi)]
                 [?r :day ?s] [(<= ?lo ?s)] [(<= ?s ?hi)]
                 [?r :owner ?o]]]
    (with-open [conn (d/create-conn nil schema)]
      (d/transact! conn [{:db/id 10 :day 5 :owner 1}
                         {:db/id 11 :day 7 :owner 1}
                         {:ref 10 :day 6} {:ref 10 :day 7}
                         {:ref 11 :day 7} {:ref 11 :day 8}])
      (let [db   (control @conn :grouped-population)
            plan (d/explain {:run? true :evidence? true} query db 5 7)
            work (get-in plan [:evidence :allowance :decisions])]
        (is (= #{[1 2 3]} (set (:result plan))))
        (is (= 1 (get-in work [:grouped-population :skipped])))
        (is (nil? (:grouped-column work)))))))

(deftest fixed-width-distinct-needs-no-count-key-walk
  (with-open [conn (d/create-conn nil {:n {:db/valueType :db.type/long}})]
    (d/transact! conn (mapv #(hash-map :n (mod % 2)) (range 4096)))
    (let [db       (control @conn :count-keys)
          grouped  '[:find ?n (count ?e) :where [?e :n ?n]]
          distinct '[:find (count-distinct ?n) . :where [?e :n ?n]]
          run      #(d/explain {:run? true :evidence? true} % db)
          fallback (run grouped)
          direct   (run distinct)
          skipped  [:evidence :allowance :decisions :count-keys :skipped]]
      (is (= #{[0 2048] [1 2048]} (set (:result fallback))))
      (is (= 1 (get-in fallback skipped)))
      (is (= 2 (:result direct)))
      (is (nil? (get-in direct skipped)))
      (is (= :ave (get-in direct [:fused-aggregation :access]))))))

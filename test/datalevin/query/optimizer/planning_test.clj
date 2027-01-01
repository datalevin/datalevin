(ns datalevin.query.optimizer.planning-test
  (:require
   [clojure.test :refer [deftest is testing use-fixtures]]
   [datalevin.constants :as c]
   [datalevin.core :as d]
   [datalevin.query.optimizer.allowance :as allowance]
   [datalevin.query.optimizer.evidence :as evidence]
   [datalevin.query.optimizer.memo.cost :as cost]
   [datalevin.query.optimizer.options :as o]
   [datalevin.query.optimizer.plan-build :as build]
   [datalevin.query.plan-cache :as pc]
   [datalevin.query.plan-cases :as cases]
   [datalevin.query.plan-invariants :as invariants]
   [datalevin.query.reference :as reference]
   [datalevin.test.core :refer [db-fixture]])
  (:import
   [datalevin.utl LRUCache]
   [java.io Closeable]))

(use-fixtures :each db-fixture)

(deftest compare-remaining-work
  (is (cost/explore? :test 100000.0 0.0 2))
  (is (not (cost/explore? :test 100000.0 100000.0 2)))
  (is (not (cost/explore? :test 1.0 0.0 2)))
  (let [work (+ 10.0 (cost/planning-cost 2))]
    (is (cost/explore? :test work 9.0 2))
    (is (not (cost/explore? :test work 10.0 2)))))

(def ^:private schema
  {:owner {:db/valueType :db.type/ref}
   :flag  {:db/valueType :db.type/long}
   :n     {:db/valueType :db.type/long}})

(defn- decisions [report]
  (get-in report [:evidence :allowance :decisions]))

(deftest reference-paths-compete-before-distinct-projection
  (let [edge   {:db/valueType :db.type/ref
                :db/cardinality :db.cardinality/many}
        schema {:from edge :to edge}
        facts  [[1 :from 2] [1 :from 3] [2 :to 4] [3 :to 4] [3 :to 5]]
        query  '[:find ?v :in $ ?e :where [?m :to ?v] [?e :from ?m]]
        want   (reference/q query facts 1)
        chain  #(get-in % [:point-lookup-projection :chain])]
    (with-open [conn (d/create-conn nil schema {:cache-limit 0})]
      (d/transact! conn (mapv #(into [:db/add] %) facts))
      (let [db      @conn
            reports (volatile! [])
            opts    {:clause-schedule? true :decision-key :query}]
        (cases/visit-plans! opts query db [1] #(vswap! reports conj %))
        (is (= [{:intermediates 2 :path-bound 3} nil] (mapv chain @reports)))
        (doseq [report @reports]
          (is (= want (:result report)))
          (is (invariants/check-plan! query [1] schema report)))
        (binding [cost/*planning-per-pattern* 0.0]
          (let [plan (d/explain {:clause-schedule? true} query db 1)]
            (is (nil? (chain plan)))
            (is (invariants/check-plan! query [1] schema plan)))
          (is (= want (d/q query db 1))))))))

(defn- plan [query database]
  (d/explain {:evidence? true :clause-schedule? true} query database))

(defn- observed-run [query database expected]
  (binding [allowance/*account* (allowance/account true)]
    (let [report (d/explain {:run? true} query database)]
      (is (= expected (:result report)))
      (assoc (allowance/report) :plan (:plan report)))))

(deftest unpruned-join-keeps-its-plan
  (with-open [^Closeable conn (d/create-conn nil schema {:cache-limit 0})]
    (d/transact! conn
                 (for [^long i (range 1 33)]
                   {:db/id i :owner (inc (quot i 2)) :n i}))
    (let [database @conn
          facts    (mapv (juxt :e :a :v) (d/datoms database :eav))
          query    '[:find ?a ?n :where
                     [?a :owner ?b] [?b :owner ?c] [?c :n ?n]]
          expected (reference/q query facts)
          baseline (binding [build/*remaining-work* nil]
                     (plan query database))]
      (binding [pc/*plan-cache* (LRUCache. 16)
                build/*remaining-work* :beam]
        (let [report (plan query database)]
          (is (invariants/check-plan! query [] schema report))
          (is (= (:clause-schedule baseline) (:clause-schedule report)))
          (is (nil? (:beam (decisions report))))
          (is (= expected (d/q query database))))))))

(deftest stop-before-sampling-the-other-root
  (with-open [^Closeable conn (d/create-conn nil schema {:cache-limit 0})]
    (d/transact! conn
                 (conj (mapv #(hash-map :db/id % :n % :owner 100)
                             (range 1 101))
                       {:db/id 104 :flag 8}
                       {:db/id 105 :flag 8}
                       {:db/id 106 :flag 8}
                       {:db/id 107 :flag 8}
                       {:db/id 108 :flag 8}
                       {:db/id 101 :owner 1 :flag 8}
                       {:db/id 102 :owner 2 :flag 8}))
    ;; A direct posting projection bypasses join search and its plan cache.
    (binding [o/*options* (o/overriding {:posting-projection? false})
              c/init-exec-size-threshold 16
              pc/*plan-cache* (LRUCache. 16)]
      (let [database @conn
            facts    (mapv (juxt :e :a :v) (d/datoms database :eav))
            control  (evidence/with-acquisition-policy
                       database :full-search (constantly nil))
            clauses  '[[?e :flag 8] [?e :owner ?o] [?o :n ?n]]]
        (doseq [order [clauses (reverse clauses)]]
          (let [query    (into '[:find ?e ?n :where] order)
                expected (reference/q query facts)
                report   (plan query database)
                charges  #(get-in % [:evidence :allowance :charges])]
            (is (invariants/check-plan! query [] schema report))
            (is (= 1 (get-in (decisions report) [:join-search :execute])))
            (is (nil? (:star-sample (charges report))))
            (is (some? (:star-sample (charges (plan query control)))))
            (is (= expected (d/q query control)))
            (binding [pc/*plan-cache* (LRUCache. 16)]
              (is (= expected (d/q query database))))
            (.clear ^LRUCache pc/*plan-cache*)
            (let [run  #(observed-run query database expected)
                  cold (run)
                  bid  (get-in cold [:prices :join-search :costs])]
              (is (= {:miss 1} (get-in cold [:decisions :plan-cache])))
              (is (= 1 (get-in cold [:decisions :producer-search :execute])))
              (is (nil? (get-in cold [:charges :value-trial])))
              (is (nil? (get-in cold [:charges :star-sample])))
              (doseq [hits [1 2]]
                (let [warm (run)
                      cost (get-in warm [:prices :replan-search :costs])
                      work (double (get-in cold [:plan '$ 0 1 :cost]))]
                  (is (= {:hit 1} (get-in warm [:decisions :plan-cache])))
                  (is (nil? (get-in warm [:charges :star-sample])))
                  (is (= :execute
                         (get-in warm [:prices :replan-search :winner])))
                  (is (= (:explore bid) (:explore cost)))
                  (is (< (double (:execute bid)) work))
                  (is (= (* (long hits) work) (:execute cost))))))))
        (testing "a write requires a new quote and fresh root rows"
          (d/transact! conn [{:db/id 103 :owner 3 :flag 8}])
          (let [query (into '[:find ?e ?n :where] (reverse clauses))
                facts (mapv (juxt :e :a :v) (d/datoms @conn :eav))
                rows  (reference/q query facts)
                run   #(observed-run query @conn rows)
                fresh (run)
                warm  (run)
                quote (get-in warm [:prices :replan-search :costs])
                work  (double (get-in fresh [:plan '$ 0 1 :cost]))]
            (is (= #{[101 1] [102 2] [103 3]} rows))
            (is (= {:replan 1} (get-in fresh [:decisions :plan-cache])))
            (is (nil? (get-in fresh [:prices :replan-search])))
            (is (= :execute (get-in fresh [:prices :join-search :winner])))
            (is (= {:hit 1} (get-in warm [:decisions :plan-cache])))
            (is (= work (:execute quote)))
            (is (= :execute (get-in warm [:prices :replan-search :winner])))
            (testing "reuse pays for the other order exactly once"
              (let [limit (long (/ (double (:explore quote)) work))]
                (dotimes [_ (dec limit)]
                  (is (= {:hit 1} (get-in (run) [:decisions :plan-cache]))))
                (let [paid (run)
                      next (run)]
                  (is (= {:replan 1} (get-in paid [:decisions :plan-cache])))
                  (is (= :explore
                         (get-in paid [:prices :replan-search :winner])))
                  (is (some? (get-in paid [:charges :star-sample])))
                  (is (= {:hit 1} (get-in next [:decisions :plan-cache])))
                  (is (nil? (get-in next [:prices :replan-search])))
                  (is (nil? (get-in next [:charges :star-sample]))))))))))))

(deftest replan-prices-only-savings-from-unfinished-joins
  (with-open [^Closeable conn (d/create-conn nil schema {:cache-limit 0})]
    (d/transact! conn
                 (conj (mapv #(hash-map :db/id % :n %) (range 1 101))
                       {:db/id 101 :flag 1 :owner 1}
                       {:db/id 102 :flag 1 :owner 2}))
    ;; Price the same join with and without an independent component.
    (binding [o/*options* (o/overriding {:posting-projection? false})
              pc/*plan-cache* (LRUCache. 16)
              c/init-exec-size-threshold 16]
      (let [db    @conn
            facts (mapv (juxt :e :a :v) (d/datoms db :eav))
            price (fn [query]
                    (let [rows (reference/q query facts)]
                      (observed-run query db rows)
                      (get-in (observed-run query db rows)
                              [:prices :replan-search :costs])))
            pair  '[[?e :flag 1] [?e :owner ?o] [?o :n ?n]]
            one   (price (into '[:find ?e ?n :where] pair))
            extra (price (into '[:find ?e ?n ?v :where]
                               (conj pair '[?x :n ?v])))]
        (is (some? (:execute one)))
        (is (= (:execute one) (:execute extra)))
        (is (= (+ (double (:explore one)) (cost/planning-cost 1))
               (:explore extra)))))))

(deftest high-fanout-keeps-the-other-order
  (with-open [^Closeable conn (d/create-conn nil schema {:cache-limit 0})]
    (d/transact! conn
                 (into [{:db/id 1 :flag 7}
                        {:db/id 2002 :flag 7}
                        {:db/id 2003 :owner 2002 :n 1}]
                       (for [i (range 2 2002)]
                         {:db/id i :owner 1 :n (if (< (long i) 4) 1 0)})))
    (let [query '[:find ?e :where [?o :flag 7] [?e :owner ?o] [?e :n 1]]
          info  (plan query @conn)]
      (is (= 1 (get-in (decisions info) [:join-search :explore])))
      (testing "the same two keys retain their exact, uneven posting total"
        (let [facts (->> (get-in info [:evidence :observations])
                         (mapcat :observations)
                         (filter #(= :owner (:attr %))))
              [read reused] facts]
          (is (= 2 (count facts)))
          (is (= [:degrees :exact :visits 2 2001]
                 ((juxt :quantity :kind (comp :purpose :scope) :n :sum) read)))
          (is (= (dissoc read :work :method) (dissoc reused :work :method)))
          (is (= :reuse (:method reused)))
          (is (= {:summary-reuses 1} (:work reused)))
          (is (= 2 (get-in info [:evidence :work :degree-lookups])))
          (is (= 2 (get-in info [:evidence :allowance :charges
                                 :degrees :positions])))))
      (is (= #{[2] [3] [2003]} (d/q query @conn)))
      (testing "a declined degree read cannot justify stopping search"
        (binding [allowance/*limits* {:positions 0}]
          (let [report (plan query @conn)]
            (is (nil? (:join-search (decisions report))))
            (is (= #{[2] [3] [2003]} (d/q query @conn)))))))))

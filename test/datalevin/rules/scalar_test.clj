(ns datalevin.rules.scalar-test
  (:require
   [clojure.test :refer [deftest is testing]]
   [clojure.walk :as walk]
   [datalevin.core :as d]
   [datalevin.query :as q]
   [datalevin.query.execute :as execute]
   [datalevin.query-util :as qu]
   [datalevin.rules :as rules]
   [datalevin.rules.jvm :as jvm]
   [datalevin.rules.scalar :as scalar]
   [datalevin.timeout :as timeout]))

(def ^:private prefix
  '[[(fold ?i ?s) [(ground 0) ?i] [(ground 5) ?s]]
    [(fold ?next ?total)
     (fold ?i ?s) [(inc ?i) ?next]
     [?next :amount ?x] [(+ ?s ?x) ?total]]])

(def ^:private window
  '[[(fold ?n ?v) [(ground 5) ?v] [(ground 0) ?n]]
    [(fold ?n ?v)
     [(>= ?i 2)] (fold ?i ?s) [(+ 1 ?i) ?n] [(- ?n 2) ?j]
     [?j :amount ?old] [?n :amount ?new]
     [(* ?old ?old) ?before] [(* ?new ?new) ?after]
     [(+ ?s ?after) ?tmp] [(- ?tmp ?before) ?v]]
    [(fold ?n ?v)
     (fold ?i ?s) [(< ?i 2)] [(inc ?i) ?n]
     [?n :amount ?x] [(* ?x ?x) ?y] [(+ ?s ?y) ?v]]])

(def ^:private query '[:find ?i ?s :in $ % :where (fold ?i ?s)])

(def ^:private sums
  '[[(sum ?n ?v) [(ground 0) ?n] [(ground 0) ?v]]
    [(sum ?n ?v)
     (sum ?i ?s) [(< ?i 2)] [(inc ?i) ?n]
     [?n :amount ?x] [(+ ?s ?x) ?v]]
    [(sum ?n ?v)
     (sum ?i ?s) [(>= ?i 2)] [(inc ?i) ?n]
     [?n :amount ?new] [(- ?n 2) ?j] [?j :amount ?old]
     [(- ?s ?old) ?tmp] [(+ ?tmp ?new) ?v]]])

(def ^:private pair-query
  '[:find ?i ?s ?sq :in $ % :where (sum ?i ?s) (fold ?i ?sq)])

(def ^:private projection-query
  '[:find ?i ?x ?s ?sq :in $ % ?start
    :where [?i :amount ?x] [(>= ?i ?start)]
    (sum ?i ?s) (fold ?i ?sq)])

(defn- projected? [db program query & inputs]
  (some #(= :recursive-input-projection (:strategy %))
        (:late-clause-decisions
          (apply d/explain {:run? true} query db program inputs))))

(defn- fused? [db query program]
  (let [report (d/explain {:run? true} query db program)]
    (some #(= :fused-recursive-loop (:strategy %))
          (:late-clause-decisions report))))

(defn- compiled [db program]
  (binding [qu/*implicit-source* db]
    (some->> (scalar/evaluate {} (get (rules/parse-rules program) 'fold)
                              '[?i ?s])
             :tuples (map vec) set)))

(defn- check-both [db program expected]
  (doseq [compile? [true false]]
    (binding [q/*cache?* false
              rules/*compile-recursive-loops?* compile?]
      (is (= expected (d/q query db program))))))

(deftest scalar-recurrence
  (with-open [conn (d/create-conn nil {} {:background-sampling? false})]
    (d/transact! conn [{:db/id 1 :amount 2} {:db/id 2 :amount -3}
                       {:db/id 3 :amount 0} {:db/id 5 :amount 100}])
    (let [db     @conn
          sums   #{[0 5] [1 7] [2 4] [3 4]}
          values #{[0 5] [1 9] [2 18] [3 14]}]
      (testing "the compiled loop itself stops at a gap and emits history"
        (is (= sums (compiled db prefix)))
        (is (= values (compiled db window)))
        (check-both db prefix sums)
        (check-both db window values))
      (testing "the written order does not determine dataflow"
        (let [step (second prefix)
              alt  [(into [(first step)] (reverse (rest step))) (first prefix)]]
          (is (= sums (compiled db alt)))
          (check-both db alt sums)))
      (testing "constants, outer bindings and repeated variables"
        (binding [q/*cache?* false]
          (is (= #{[4]} (d/q '[:find ?s :in $ % :where (fold 2 ?s)]
                             db prefix)))
          (is (= #{[1 7] [3 4]}
                 (d/q '[:find ?i ?s :in $ % [?i ...] :where (fold ?i ?s)]
                      db prefix [1 3 5])))
          (is (= #{[2] [3]}
                 (d/q '[:find ?i :in $ % :where (fold ?i 4)] db prefix)))
          (is (empty? (d/q '[:find ?i :in $ % :where (fold ?i ?i)]
                           db prefix))))))))

(deftest multiple-attributes
  (let [program
        '[[(fold ?i ?s) [(ground 0) ?i] [(ground -5000000000) ?s]]
          [(fold ?next ?total)
           (fold ?i ?s) [(inc ?i) ?next]
           [?next :units ?u] [?next :price ?p]
           [(* ?u ?p) ?cost] [(+ ?s ?cost) ?total]]]
        expected #{[0 -5000000000] [1 1000000000] [2 999999995]}]
    (with-open [conn (d/create-conn nil {} {:background-sampling? false})]
      (d/transact! conn [{:db/id 1 :units 2 :price 3000000000}
                         {:db/id 2 :units -1 :price 5}
                         {:db/id 3 :units 3}
                         {:db/id 4 :units 4 :price 7}])
      (is (= expected (compiled @conn program)))
      (check-both @conn program expected))))

(deftest shared-reads
  (with-open [conn (d/create-conn nil {} {:background-sampling? false})]
    (d/transact! conn [{:db/id 1 :amount 2} {:db/id 2 :amount -3}
                       {:db/id 3 :amount 0} {:db/id 5 :amount 100}])
    (let [program  (into sums window)
          reverse  '[:find ?i ?s ?sq :in $ %
                     :where (fold ?i ?sq) (sum ?i ?s)]
          expected #{[0 0 5] [1 2 9] [2 -1 18] [3 -3 14]}]
      (binding [q/*cache?* false]
        (doseq [query [pair-query reverse]]
          (is (fused? @conn query program))
          (doseq [enabled? [true false]]
            (binding [scalar/*fuse?* enabled?]
              (is (= expected (d/q query @conn program))))))
        (is (= #{[1 2 9] [3 -3 14]}
               (d/q '[:find ?i ?s ?sq :in $ % [?i ...]
                      :where (sum ?i ?s) (fold ?i ?sq)]
                    @conn program [1 3 5])))))))

(deftest independent-stopping-conditions
  (with-open [conn (d/create-conn nil {} {:background-sampling? false})]
    (d/transact! conn [{:db/id 1 :amount 2} {:db/id 2 :amount -3}
                       {:db/id 3 :amount 0}])
    (let [other (assoc-in window [1 5 1] :other)
          lag   (assoc-in window [1 4] '[(- ?n 1) ?j])
          cut   (-> window
                    (assoc-in [1 1] '[(>= ?i 3)])
                    (assoc-in [2 2] '[(< ?i 3)]))]
      (doseq [branches [other lag cut prefix]]
        (is (not (fused? @conn pair-query (into sums branches)))))
      (is (= #{[0 0 5] [1 2 9] [2 -1 18]}
             (d/q pair-query @conn (into sums other)))))))

(deftest project-original-input
  (with-open [conn (d/create-conn nil {} {:background-sampling? false})]
    (d/transact! conn [{:db/id 1 :amount 2 :other 9}
                       {:db/id 2 :amount -3 :other 8}
                       {:db/id 3 :amount 2 :other 7}
                       ;; This unreachable ID aliases 1 if narrowed first.
                       {:db/id 4294967297 :amount 100 :other 6}])
    (let [program  (into sums window)
          expected #{[1 2 2 9] [2 -3 -1 18] [3 2 -1 18]}
          other    '[:find ?i ?x ?s ?sq :in $ %
                     :where [?i :other ?x] (sum ?i ?s) (fold ?i ?sq)]
          same     '[:find ?i ?s ?sq :in $ %
                     :where [?i :amount ?s] (sum ?i ?s) (fold ?i ?sq)]]
      (binding [q/*cache?* false]
        (is (projected? @conn program projection-query 2))
        (testing "an unfiltered scan has no row for the seed"
          (let [query '[:find ?i ?x ?s ?sq :in $ %
                        :where [?i :amount ?x] (fold ?i ?sq) (sum ?i ?s)]]
            (is (projected? @conn program query))
            (is (= expected (d/q query @conn program)))))
        (testing "the filter controls emission, never the running state"
          (doseq [start [0 1 2 3 4 6]
                  project? [true false]]
            (binding [scalar/*project-input?* project?]
              (is (= (set (filter #(>= (first %) start) expected))
                     (d/q projection-query @conn program start))))))
        (testing "the scan must supply exactly the input being read"
          (is (not (projected? @conn program other)))
          (is (= #{[1 9 2 9] [2 8 -1 18] [3 7 -1 18]}
                 (d/q other @conn program)))
          (is (not (projected? @conn program same)))
          (is (= #{[1 2 9]} (d/q same @conn program))))
        (testing "a constrained attribute scan cannot replace the input"
          (let [query '[:find ?i ?x ?s ?sq :in $ %
                        :where [?i :amount ?x] [(pos? ?x)]
                        (fold ?i ?sq) (sum ?i ?s)]]
            (is (= #{[1 2 2 9] [3 2 -1 18]} (d/q query @conn program)))))
        (testing "simulated changes remain visible"
          (let [tx      [[:db/retract 3 :amount 2]]
                pending (:db-after (d/with @conn tx nil true))]
            (is (= #{[2 -3 -1 18]}
                   (d/q projection-query pending program 2)))))))))

(def ^:private score-query
  '[:find ?i ?z :with ?x :in $ % ?start ?score
    :where [?i :amount ?x] [(>= ?i ?start)]
    (sum ?i ?s) (fold ?i ?sq)
    [(?score ?x ?s ?sq ?start) ?z]])

(deftest recursive-terminal-binding
  (with-open [conn (d/create-conn nil {} {:background-sampling? false})]
    (d/transact! conn [{:db/id 1 :amount 2} {:db/id 2 :amount -3}
                       {:db/id 3 :amount 2} {:db/id 5 :amount 7}])
    (let [program (into sums window)
          score   (fn [x s sq w] (+ x s sq w))
          ordered (into score-query '[:order-by [?i :desc] :limit 1])
          plain   '[:find ?z ?i :in $ %
                    :where [?i :amount ?x] (sum ?i ?s) (fold ?i ?sq)
                    [(+ ?x ?s ?sq) ?z]]
          hidden  '[:find ?z :with ?x :in $ %
                    :where [?i :amount ?x] (sum ?i ?s) (fold ?i ?sq)
                    [(+ ?s ?sq) ?z]]]
      (binding [q/*cache?* false]
        (let [explain (fn [query & inputs]
                        (:terminal-result-collection
                          (apply d/explain {:run? true} query @conn
                                 program inputs)))]
          (is (= {:mode :recursive-scalar :symbols '[?i ?z ?x]
                  :input-tuples 2 :result-tuples 2}
                 (explain score-query 2 score)))
          (is (= :recursive-scalar (:mode (explain plain))))
          (is (nil? (explain hidden))))
        (doseq [enabled? [true false]]
          (binding [execute/*terminal-result-collection?* enabled?]
            (is (= #{[2 16] [3 21]}
                   (set (d/q score-query @conn program 2 score))))
            (is (= [[3 21]] (d/q ordered @conn program 2 score)))
            (is (= #{[13 1] [14 2] [19 3]} (d/q plain @conn program)))
            (is (= [[11] [17] [17]] (sort (d/q hidden @conn program))))
            (is (= [] (d/q score-query @conn program 2 (constantly nil))))
            (is (= [[3 false]]
                   (d/q score-query @conn program 2
                        (fn [x & _] (when (pos? x) false)))))))))))

(deftest recursive-callback-errors
  (with-open [conn (d/create-conn nil {} {:background-sampling? false})]
    (d/transact! conn [{:db/id 1 :amount 1} {:db/id 2 :amount 2}])
    (let [program (into sums window)
          calls   (atom [])
          score   (fn [x & _]
                    (swap! calls conj x)
                    (when (= x 2) (throw (ArithmeticException. "score")))
                    x)]
      (binding [q/*cache?* false]
        (is (thrown-with-msg? ArithmeticException #"score"
                              (d/q score-query @conn program 1 score)))
        (is (= [1 2] @calls))
        (reset! calls [])
        (d/transact! conn [[:db/add 2 :amount 1.5]])
        (is (= #{[1 1] [2 1.5]} (set (d/q score-query @conn program 1 score))))
        (is (= [1 1.5] (sort @calls)))
        (reset! calls [])
        (d/transact! conn [[:db/add 2 :amount Long/MAX_VALUE]])
        (is (thrown? ArithmeticException
                     (d/q score-query @conn program 1 score)))
        (is (empty? @calls))))))

(deftest projection-fallback
  (with-open [conn (d/create-conn nil {} {:background-sampling? false})]
    (let [program (into sums window)]
      (binding [q/*cache?* false]
        (d/transact! conn [{:db/id 1 :amount 0} {:db/id 2 :amount 1.5}])
        (is (not (projected? @conn program projection-query 2)))
        (is (= #{[2 1.5 1.5 7.25]} (d/q projection-query @conn program 2)))
        (d/transact! conn [[:db/add 2 :amount Long/MAX_VALUE]])
        (is (empty? (d/q projection-query @conn program 3)))
        (is (thrown? ArithmeticException
                     (d/q projection-query @conn program 2)))))))

(deftest dense-reads
  (with-open [conn (d/create-conn nil {} {:background-sampling? false})]
    (d/transact! conn (mapv (fn [i] {:db/id i :amount i}) (range 1 129)))
    (let [program  (into sums window)
          expected (into #{[0 0 5] [1 1 6]}
                         (for [i (range 2 129)
                               :let [j (dec i)]]
                           [i (+ i j) (+ 5 (* i i) (* j j))]))]
      (binding [q/*cache?* false]
        (doseq [bulk? [true false]
                fuse? [true false]]
          (binding [scalar/*bulk-read?* bulk?
                    scalar/*fuse?* fuse?]
            (is (= expected (d/q pair-query @conn program)))))
        (let [tx      [[:db/add 1 :amount 42]]
              pending (:db-after (d/with @conn tx nil true))]
          (is (contains? (d/q pair-query pending program) [1 42 1769]))
          (is (= expected (d/q pair-query @conn program))))
        (d/transact! conn [[:db/retract 65 :amount 65]])
        (is (= (set (filter #(< (first %) 65) expected))
               (d/q pair-query @conn program)))))))

(deftest bounded-recursive-reads
  (with-open [conn (d/create-conn nil {} {:background-sampling? false})]
    (d/transact! conn (conj (mapv (fn [i] {:db/id i :amount i})
                                  (range 1 1030))
                            {:db/id 4294967297 :amount -1}))
    (let [batches (atom [])
          rolling (fn [width]
                    (walk/postwalk-replace {2 width} (into sums window)))
          run     (fn [db width] (d/q pair-query db (rolling width)))
          points  (fn [width]
                    (binding [scalar/*batch-read?* false]
                      (run @conn width)))]
      (binding [q/*cache?* false
                scalar/*batch-observer* #(swap! batches conj [%1 %2])]
        (testing "both orders of incoming and lagged reads cross boundaries"
          (doseq [width [2 512]
                  form  [pair-query
                         '[:find ?i ?s ?sq :in $ %
                           :where (fold ?i ?sq) (sum ?i ?s)]]]
            (reset! batches [])
            (is (= (points width) (d/q form @conn (rolling width))))
            (is (= [[65 64] [129 128] [257 256] [513 512] [1025 512]]
                   @batches))))
        (testing "larger lags and simulated changes use point reads"
          (reset! batches [])
          (is (= (points 513) (run @conn 513)))
          (let [tx      [[:db/retract 129 :amount 129]]
                pending (:db-after (d/with @conn tx nil true))]
            (is (= 129 (count (run pending 2)))))
          (is (empty? @batches)))
        (testing "gaps stop the prefix even after slots are reused"
          (doseq [gap [1025 1024 514 513 65 33 1]]
            (d/transact! conn [[:db/retract gap :amount gap]])
            (reset! batches [])
            (let [actual (run @conn 2)]
              (is (= gap (count actual)))
              (is (= (points 2) actual))
              (is (every? #(<= (first %) gap) @batches)))))))))

(deftest batch-read-snapshot
  (with-open [conn (d/create-conn nil {} {:background-sampling? false})]
    (d/transact! conn (conj (mapv (fn [i] {:db/id i :amount 1})
                                  (range 1 257))
                            {:db/id 20000 :amount 0}))
    (let [change (fn [start _]
                   (when (= start 65)
                     ;; Commit a change to an ID in a later batch.
                     @(future (d/transact! conn [[:db/add 200 :amount 2]]))))]
      (binding [scalar/*batch-observer* change]
        (is (contains? (compiled @conn prefix) [256 261])))
      (is (contains? (compiled @conn prefix) [256 262])))))

(deftest batch-type-and-overflow-fallback
  (with-open [conn (d/create-conn nil {} {:background-sampling? false})]
    (d/transact! conn (conj (mapv (fn [i] {:db/id i :amount 1})
                                  (range 1 135))
                            {:db/id 20000 :amount 0}))
    (binding [q/*cache?* false]
      (d/transact! conn [[:db/add 130 :amount 1.5]])
      (is (nil? (compiled @conn prefix)))
      (is (contains? (d/q query @conn prefix) [134 139.5]))
      (d/transact! conn [[:db/add 130 :amount Long/MAX_VALUE]])
      (is (nil? (compiled @conn prefix)))
      (is (thrown? ArithmeticException (d/q query @conn prefix))))))

(deftest pair-retries-without-partial-results
  (with-open [conn (d/create-conn nil {} {:background-sampling? false})]
    (let [program (into sums window)]
      (d/transact! conn [{:db/id 1 :amount 0} {:db/id 2 :amount 1.5}])
      (binding [q/*cache?* false]
        (is (not (fused? @conn pair-query program)))
        (is (= #{[0 0 5] [1 0 5] [2 1.5 7.25]}
               (d/q pair-query @conn program)))
        (testing "overflow in the second accumulator remains observable"
          (d/transact! conn [[:db/add 2 :amount Long/MAX_VALUE]])
          (doseq [fuse? [true false]]
            (binding [scalar/*fuse?* fuse?]
              (is (thrown? ArithmeticException
                           (d/q pair-query @conn program))))))))))

(deftest unsupported-inputs
  (with-open [conn (d/create-conn nil {} {:background-sampling? false})]
    (d/transact! conn [{:db/id 1 :amount 1} {:db/id 2 :amount 1.5}])
    (is (nil? (compiled @conn prefix)))
    (check-both @conn prefix #{[0 5] [1 6] [2 7.5]}))
  (with-open [conn (d/create-conn nil {:amount
                                       {:db/cardinality :db.cardinality/many}}
                                  {:background-sampling? false})]
    (d/transact! conn [{:db/id 1 :amount [2 3]}])
    (is (nil? (compiled @conn prefix)))
    (check-both @conn prefix #{[0 5] [1 7] [1 8]}))
  (check-both [[1 :amount 7]] prefix #{[0 5] [1 12]}))

(deftest checked-arithmetic-and-deadlines
  (with-open [conn (d/create-conn nil {} {:background-sampling? false})]
    (d/transact! conn [{:db/id 1 :amount Long/MAX_VALUE}])
    (is (nil? (compiled @conn prefix)))
    (doseq [compile? [true false]]
      (binding [q/*cache?* false
                rules/*compile-recursive-loops?* compile?]
        (is (thrown? ArithmeticException (d/q query @conn prefix)))))
    (let [plan (scalar/plan (get (rules/parse-rules prefix) 'fold))
          run  (jvm/compile-loop plan)]
      (is (.isHidden (class run)))
      (binding [timeout/*deadline* 0]
        (is (thrown-with-msg? clojure.lang.ExceptionInfo #"too long"
                              (compiled @conn prefix)))
        (is (thrown-with-msg? clojure.lang.ExceptionInfo #"too long"
                              (scalar/execute run plan @conn '[?i ?s])))))))

(deftest reject-ambiguous-steps
  (let [[seed step] prefix]
    (doseq [branches [[seed step step]
                      [seed (conj step '[(odd? ?i)])]
                      [seed (conj step '[(+ ?s 1) ?x])]
                      [seed (conj step '(fold ?i ?other))]
                      [seed (assoc step 2 '[(inc ?s) ?next])]
                      [seed (assoc step 3 '[?s :amount ?x])]
                      [seed (assoc step 4 '[(custom ?s ?x) ?total])]
                      [seed (assoc step 4 '[(+ ?s ?missing) ?total])]
                      (assoc-in window [1 1] '[(>= ?i 3)])]]
      (is (nil? (scalar/plan (get (rules/parse-rules branches) 'fold)))
          (str branches)))))

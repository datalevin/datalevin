(ns datalevin.query.execute.late-test
  (:require
   [clojure.test :refer [deftest is testing use-fixtures]]
   [datalevin.core :as d]
   [datalevin.query.execute.late :as late]
   [datalevin.query.plan-cases :as plans]
   [datalevin.test.core :refer [db-fixture]])
  (:import
   [java.io Closeable]))

(use-fixtures :each db-fixture)

(deftest cross-relation-filters-see-only-joined-pairs
  ;; #406. Counting predicate calls detects a Cartesian product even when
  ;; the final answers are right. Keep the failing case small and bounded.
  (let [schema (zipmap [:t :p :t2 :q] (repeat {:db/valueType :db.type/long}))
        left   (for [^long i (range 80)] {:db/id (inc i) :t i :p (mod i 7)})
        right  (for [^long i (range 90)] {:db/id (+ 101 i) :t2 i :q (mod i 5)})
        pairs  (for [x left y right
                     :when (= (inc (long (:t x))) (:t2 y))]
                 [(:db/id x) (:db/id y) (:p x) (:q y)])
        expect (set (for [[x y p q] pairs :when (not= p q)] [x y]))]
    (with-open [^Closeable conn
                (d/create-conn nil schema {:wal? false :cache-limit 0})]
      (d/transact! conn (concat left right))
      (doseq [link '[[[(+ ?a 1) ?b]]
                     [[(inc ?a) ?tmp] [(identity ?tmp) ?b]]]]
        (let [body  (concat '[[?x :t ?a] [?x :p ?p]] link
                            '[[?y :t2 ?b] [?y :q ?q]])
              plain (into '[:find ?x ?y :where] body)
              query (into '[:find ?x ?y :in $ ?keep :where] body)
              calls (atom 0)
              keep? (fn [p q] (swap! calls inc) (not= p q))]
          (let [pred  '[(not= ?p ?q)]
                early (into '[:find ?x ?y :where
                              [?x :t ?a] [?x :p ?p] [?y :t2 ?b] [?y :q ?q]
                              [(not= ?p ?q)]]
                            link)]
            (doseq [[q order] [[(conj plain pred) (conj link pred)]
                               [early (into [pred] link)]]]
              (let [planned (d/explain {:run? false} q @conn)
                    run     (d/explain {:run? true} q @conn)]
                (is (= expect (:result run)))
                (is (= order (:late-clauses planned) (:late-clauses run))))))
          (is (= expect (d/q (conj query '[(?keep ?p ?q)]) @conn keep?)))
          (is (<= 1 (long @calls) (count pairs)) (pr-str link))
          (reset! calls 0)
          (doseq [n [1 20000]]
            (plans/visit-plans!
              {:cardinality-estimates n}
              (conj query '[(?keep ?p ?q)]) @conn [keep?]
              (fn [{:keys [result decisions]}]
                (testing (pr-str [link n decisions])
                  (is (= expect result))
                  (is (<= 1 (long @calls) (count pairs)))
                  (reset! calls 0))))))))))

(deftest cross-relation-filter-can-guard-a-computed-join
  (let [schema (zipmap [:t :p :t2 :q] (repeat {:db/valueType :db.type/long}))
        body   '[:find ?x ?y :where
                 [?x :t ?a] [?x :p ?p] [?y :t2 ?b] [?y :q ?q]]
        guard  '[(not= ?p ?q)]
        link   '[(+ ?a 1) ?b]
        query  (conj body guard link)]
    (with-open [^Closeable conn (d/create-conn nil schema {:wal? false})]
      (d/transact! conn [{:db/id 1 :t Long/MAX_VALUE :p 1}
                         {:db/id 2 :t 9 :p 2}
                         {:db/id 3 :t2 10 :q 1}])
      (testing "only the preceding guard can hide overflow"
        (is (= #{[2 3]} (d/q query @conn)))
        (let [unguarded (conj body link guard)]
          (is (= [link guard] (:late-clauses (d/explain {} unguarded @conn))))
          (is (thrown? ArithmeticException (d/q unguarded @conn)))
          (doseq [n [1 20000]]
            (is (thrown? ArithmeticException
                         (plans/visit-plans! {:cardinality-estimates n}
                                             unguarded @conn [] identity))))))
      (testing "a user binding runs only on rows surviving the filter"
        (let [calls (atom [])
              f     (fn [a] (swap! calls conj a) (inc (long a)))
              q     (into '[:find ?x ?y :in $ ?f :where] (subvec body 4))]
          (is (= #{[2 3]} (d/q (conj q guard '[(?f ?a) ?b]) @conn f)))
          (is (= [9] @calls))))
      (testing "a surviving input still throws even without a matching key"
        (d/transact! conn [{:db/id 4 :t2 11 :q 2}])
        (is (thrown? ArithmeticException (d/q query @conn)))))))

(deftest unavoidable-products-keep-source-order
  (let [call   '[(+ ?a ?b) ?sum]
        pred   '[(not= ?p ?q)]
        groups '[#{?a ?p} #{?b ?q}]]
    (doseq [order [[call pred] [pred call]]]
      (is (= order (late/sort-late-clauses (reduce into #{} groups)
                                           {} order {} groups))))))

(deftest negation-waits-for-outer-bindings
  (let [bind-x   '[(str "Ann") ?x]
        other    '[(str "Bob") ?y]
        negation '(not [?e :name ?x] [?e :note ?local])
        explicit '(not-join [?e] [?e :name ?x])
        schedule #(late/sort-late-clauses '#{?e} {} %)]
    (testing "not can run as soon as its shared variables are bound"
      (is (= [bind-x negation other]
             (schedule [bind-x other negation]))))
    (testing "a later binding cannot turn a local into a join variable"
      (is (= [negation bind-x other]
             (schedule [negation bind-x other]))))
    (testing "a predicate cannot supply its own arguments"
      (let [pred '(not [(= ?e ?x)])]
        (is (= [bind-x pred] (schedule [pred bind-x])))))
    (testing "an uncorrelated not still needs at least one binding"
      (is (= [bind-x negation]
             (late/sort-late-clauses #{} {} [negation bind-x]))))
    (testing "a disjunction can supply an outer binding"
      (let [branch '(or [(ground "Ann") ?x] [(ground "Bob") ?x])]
        (is (= [branch negation] (schedule [branch negation])))
        (is (= [negation branch] (schedule [negation branch])))))
    (testing "not-join only waits for its declared keys"
      (is (= [explicit bind-x] (schedule [bind-x explicit]))))
    (testing "private names in a nested join do not order outer clauses"
      (doseq [nested '[(not (not-join [?e] [?e :keep ?x]))
                       (not (or-join [?e] [?e :drop ?x] [?e :erased true]))]]
        (is (= [nested bind-x] (schedule [bind-x nested])))))))

(deftest negation-uses-function-results
  (with-open [^Closeable conn (d/create-conn nil {} {:wal? false})]
    (d/transact! conn [{:db/id 1 :name "Ann" :note "TODO call"}
                       {:db/id 2 :name "Bob" :note "DONE call"}
                       {:db/id 3 :name "Cy" :note "lunch"}])
    (let [db @conn]
      (is (= #{["Cy"]}
             (d/q '[:find ?n :where [?e :name ?n] [?e :note ?s]
                    [(re-pattern "TODO|DONE") ?re]
                    (not [(re-find ?re ?s)])]
                  db)))
      (doseq [binding '[[(str "Ann") ?x]
                        [(ground "Ann") ?x]
                        [(get-else $ ?e :alias "Ann") ?x]]]
        (let [negation '(not [?e :name ?x])
              q        (conj '[:find ?n :where [?e :name ?n]] binding negation)]
          (is (= #{["Bob"] ["Cy"]} (d/q q db)))
          (is (= [binding negation]
                 (:late-clauses (d/explain {:run? false} q db)))))))))

(deftest negation-inside-disjunction-uses-rule-results
  (let [refs   {:db/valueType   :db.type/ref
                :db/cardinality :db.cardinality/many}
        schema {:child refs :tag refs :link refs}
        rules  '[[(anc-name ?e ?n) [?p :child ?e] [?p :name ?n]]
                 [(anc-name ?e ?n) [?p :child ?e] (anc-name ?p ?n)]]]
    (with-open [^Closeable conn (d/create-conn nil schema {:wal? false})]
      (d/transact! conn [{:db/id 1 :name "root" :child [2 4]}
                         {:db/id 2 :name "a" :child [3] :tag [1]}
                         {:db/id 3 :name "b" :tag [5]}
                         {:db/id 4 :name "c" :tag [1]}
                         {:db/id 5 :name "d"}])
      (doseq [branch '[(or (and [?e :tag ?t] (not [?t :name ?n]))
                           (and [?e :link ?t] (not [?t :name ?n])))
                       (or-join [?e ?n]
                         (and [?e :tag ?t] (not [?t :name ?n]))
                         (and [?e :link ?t] (not [?t :name ?n])))]]
        (let [q (conj '[:find ?e ?n :in $ % :where [?e :name] (anc-name ?e ?n)]
                      branch)]
          (is (= #{[3 "a"] [3 "root"]} (d/q q @conn rules)))
          (is (= ['(anc-name ?e ?n) branch]
                 (:late-clauses (d/explain {:run? false} q @conn rules)))))))))

(deftest later-binding-does-not-capture-negation-local
  (let [schema {:parent {:db/valueType :db.type/ref}}
        rules  '[[(label ?e ?s) [?e :name ?s]]
                 [(label ?e ?s) [?e :parent ?p] (label ?p ?s)]]
        q      '[:find ?n :in $ % :where [?e :name ?n] (label ?e ?x)
                 (not [?t :name ?x] [?t :level ?h])
                 [(ground 2) ?h]]]
    (with-open [^Closeable conn (d/create-conn nil schema {:wal? false})]
      (d/transact! conn [{:db/id 1 :name "a" :level 1} {:db/id 2 :name "b"}])
      (is (= #{["b"]} (d/q q @conn rules)))
      (is (= (subvec q 7)
             (:late-clauses (d/explain {:run? false} q @conn rules))))
      (testing "an output consumed by a local predicate stays local"
        (is (= #{["b"]}
               (d/q '[:find ?n :in $ % :where [?e :name ?n] (label ?e ?x)
                      (not [(identity ?x) ?h] [(= ?h "a")])
                      [(ground "b") ?h]]
                    @conn rules)))))))

(deftest correlation-is-fixed-before-selecting-producers
  (with-open [^Closeable conn (d/create-conn nil {} {:wal? false})]
    (d/transact! conn [{:db/id 1 :name "1" :level 1 :i 0}
                       {:db/id 2 :name "b" :i 1}
                       {:db/id 3 :name "c" :i 2}])
    (let [db       @conn
          expected #{["b"] ["c"]}
          prefix   '[:find ?n :where [?e :name ?n] (not [?e :level ?h])]]
      (testing "a later scan cannot turn a private name into a join key"
        (doseq [producer '[[?p :i ?h] [?p :i ?k]
                           [(ground [0 1 2]) [?h ...]]]]
          (is (= expected (d/q (conj prefix producer) db)))))
      (testing "an earlier call can depend on a later producer"
        (is (= expected
               (d/q '[:find ?n :where [?e :name ?n] [(str ?h) ?x]
                      (not [?e :name ?x] [?e :level ?h])
                      [(ground 1) ?h]]
                    db)))))))

(deftest partial-calls-respect-guards
  (with-open [^Closeable conn (d/create-conn nil {} {:wal? false})]
    (d/transact! conn [{:i 0} {:i 1} {:i 2}])
    (let [db @conn]
      (doseq [producer '[[?e :i ?i] [(ground [0 1 2]) [?i ...]]]
              guard    '[(not [(zero? ?i)])
                         (not-join [?i] [(zero? ?i)])
                         (or [(= ?i 1)] [(= ?i 2)])]]
        (let [q (conj '[:find ?i :in $ :where] producer guard
                      '[(= (/ 10 ?i) 10)])]
          (is (= #{[1]} (d/q q db)) (pr-str q))))
      (is (= #{[1]}
             (d/q '[:find ?i :in $ :where
                    [(ground ["bad" 1 2]) [?i ...]]
                    (not [(string? ?i)]) [(odd? ?i)]]
                  db))))))

(deftest predicates-guard-other-columns-of-the-same-row
  (let [schema {:i    {:db/valueType :db.type/long}
                :flag {:db/valueType :db.type/boolean}}
        rows   [[1 :i 0] [2 :i 1] [3 :i 2]
                [1 :flag false] [2 :flag true] [3 :flag true]]]
    (with-open [^Closeable conn (d/create-conn nil schema {:wal? false})]
      (d/transact! conn (mapv #(into [:db/add] %) rows))
      (doseq [guard ['[(not= ?e 1)] '[(true? ?flag)] '[(= ?flag true)]]
              [call expected] [['[(= (/ 10 ?i) 10)] #{[1]}]
                               ['[(/ 10 ?i) ?v] #{[1] [2]}]]]
        (let [q (conj '[:find ?i :where [?e :i ?i] [?e :flag ?flag]]
                      guard call)]
          (is (= expected (d/q q rows) (d/q q @conn)
                 ((d/prepare-q @conn q) [])
                 (:result (d/explain {:run? true} q @conn)))
              (pr-str q))))
      (testing "a forward reference waits for the intervening zero check"
        (doseq [checks ['[[(true? ?flag)] [(/ 10 ?i) ?v]]
                        '[[(true? ?ok)] [(/ 10 ?i) ?v]
                          [(identity ?flag) ?ok]]]]
          (let [q (into '[:find ?i :where [?e :i ?i] [?e :flag ?flag]
                          [(pos? ?v)]] checks)]
            (is (= #{[1] [2]} (d/q q rows) (d/q q @conn)
                   ((d/prepare-q @conn q) [])
                   (:result (d/explain {:run? true} q @conn)))))))
      (testing "a surviving zero still raises the arithmetic error"
        (is (thrown? ArithmeticException
              (d/q '[:find ?i :where [?e :i ?i] [?e :flag ?flag]
                     [(false? ?flag)] [(= (/ 10 ?i) 10)]]
                   @conn)))))))

(deftest disjunction-waits-for-required-inputs
  (let [schema {:parent {:db/valueType :db.type/ref}}
        rules  '[[(label ?e ?x) [?e :name ?x]]
                 [(label ?e ?x) [?e :parent ?p] (label ?p ?x)]
                 [(need [?x] ?y) [(str ?x "!") ?y]]
                 [(alt [?x] ?y) [(str ?x "?") ?y]]]
        prefix '[:find ?n :in $ % :where [?e :name ?n] (label ?e ?x)]]
    (with-open [^Closeable conn (d/create-conn nil schema {:wal? false})]
      (d/transact! conn [{:name "a" :level 1} {:name "b"}])
      (testing "a required rule argument is an input to its branch"
        (doseq [branch '[(or (need ?x ?y) (alt ?x ?y))
                         (or-join [?x ?y] (need ?x ?y) (alt ?x ?y))
                         (or-join [[?x] ?y] (need ?x ?y) (alt ?x ?y))]]
          (let [q (conj '[:find ?n ?y :in $ % :where [?e :name ?n]
                          (label ?e ?x)]
                        branch)]
            (is (= #{["a" "a!"] ["a" "a?"] ["b" "b!"] ["b" "b?"]}
                   (d/q q @conn rules))))))
      (testing "only outputs produced in every arm are guaranteed"
        (doseq [branch '[(or [?e :name ?x] [?e :level 1])
                         (or-join [?e ?x] [?e :name ?x] [?e :level 1])]]
          (is (= #{["a"] ["b"]} (d/q (conj prefix branch) @conn rules))))))))

(deftest nested-correlations-and-guard-inputs
  (with-open [^Closeable conn (d/create-conn nil {} {:wal? false})]
    (d/transact! conn [{:name "a" :level 1 :i 0}
                       {:name "b" :i 1}
                       {:name "c" :i 2}])
    (let [db @conn]
      (testing "a later scan cannot capture a name inside a disjunct"
        (is (= #{["b"] ["c"]}
               (d/q '[:find ?n :where [?e :name ?n]
                      (or (not [?e :level ?h])
                          (not [?e :level ?h]))
                      [?p :i ?h]]
                    db))))
      (testing "negation also respects indirect producer inputs"
        (is (= #{["b"] ["c"]}
               (d/q '[:find ?n :where [?e :name ?n] [(identity ?g) ?x]
                      (not [?e :i ?x] [?e :level ?h])
                      [(dec ?h) ?g] [(ground 1) ?h]]
                    db))))
      (testing "a guard on the entity restricts the scanned value"
        (is (= #{[1]}
               (d/q '[:find ?i :where [?e :i ?i]
                      (not [?e :level ?h]) [(= (/ 10 ?i) 10)]]
                    db))))
      (testing "a partial function waits for the guard's other input"
        (is (= #{[5] [10]}
               (d/q '[:find ?r :in $ :where [(ground [0 1 2]) [?i ...]]
                      (not [(= ?i ?z)]) [(/ 10 ?i) ?r] [(ground 0) ?z]]
                    db)))))))

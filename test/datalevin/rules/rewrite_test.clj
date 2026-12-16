(ns datalevin.rules.rewrite-test
  (:require
   [clojure.test :refer [deftest is]]
   [datalevin.core :as d]
   [datalevin.rules :as rules]
   [datalevin.util :as u]))

(deftest expansion-preserves-input-function-arguments
  (with-open [conn (d/create-conn nil {} {:background-sampling? false})]
    (d/transact! conn [{:db/id 1 :value 3} {:db/id 2 :value 5}])
    (let [program '[[(point ?i ?v) [?i :value ?v]]]]
      (is (= #{[1 [3 1]] [2 [5 1]]}
             (d/q '[:find ?i ?z :in $ % ?f
                    :where (point ?i ?v) [(?f ?v 1) ?z]]
                  @conn program vector)))
      (is (= #{[2]}
             (d/q '[:find ?i :in $ % ?pred
                    :where (point ?i ?v) [(?pred ?v)]]
                  @conn program #(= 5 %)))))))

(deftest expansion-reuses-call-local-stratification-state
  (doseq [[program where]
          [['[[(large ?e) [?e :value ?v] [(>= ?v 60)]]]
            '[(large ?e)]]
           ['[[(shift [?x] ?y) [(inc ?x) ?y]]]
            '[(shift 1 ?y)]]
           ['[[(reach ?x ?y) [?x :edge ?y]]
              [(reach ?x ?y) [?x :edge ?z] (reach ?z ?y)]]
            '[(reach ?x ?y)]]]]
    (let [grouped   (rules/parse-rules program)
          deps      (rules/dependency-graph grouped)
          strata    (rules/dependency-sccs deps)
          rewritten (rules/rewrite {:rules grouped :rules-deps deps
                                    :parsed-q {:qorig-where where}})]
      (is (identical? deps (:rules-deps rewritten)))
      (is (identical? strata (rules/dependency-sccs (:rules-deps rewritten))))
      (is (seq (get-in rewritten [:parsed-q :qwhere]))))))

(deftest expansion-builds-missing-dependency-state
  (let [grouped (rules/parse-rules '[[(shift [?x] ?y) [(inc ?x) ?y]]])
        where   '[(shift 1 ?y)]
        rewritten
        (rules/rewrite {:rules grouped :parsed-q {:qorig-where where}})]
    (is (= {'shift #{}} (:rules-deps rewritten)))
    (is (= #{#{'shift}} (set (rules/dependency-sccs (:rules-deps rewritten)))))
    (is (= where (get-in rewritten [:parsed-q :qorig-where])))))

(deftest expanded-call-local-variables-do-not-capture-each-other
  (let [program '[[(f ?in ?out) [(inc ?in) ?local] [(inc ?local) ?out]]
                  [(g ?in ?out) (f ?in ?middle) (f ?middle ?out)]]]
    (is (= #{[999 3 4]}
           (d/q '[:find ?local ?a ?b :in % ?local
                  :where (f 1 ?a) (f 2 ?b)] program 999)))
    (is (= #{[999 5 6]}
           (d/q '[:find ?local ?a ?b :in % ?local
                  :where (g 1 ?a) (g 2 ?b)] program 999)))))

(deftest ignored-rule-arguments-keep-independent-body-joins
  (let [facts   [[1 :left 10] [1 :right 20]
                 [2 :left 11] [2 :right 20]
                 [10 :valid true] [20 :valid true]]
        program '[[(matching ?e ?left ?right)
                   [?e :left ?left] [?left :valid true]
                   [?e :right ?right] [?right :valid true]]]]
    (is (= #{[1]}
           (d/q '[:find ?e :in $ % :where (matching ?e _ _)]
                facts program)))))

(defn- rule-heads-in
  [clauses]
  (into #{}
        (keep #(when (and (seq? %) (symbol? (first %))) (first %)))
        (tree-seq coll? seq clauses)))

(defn- rewritten-where
  [program where]
  (let [grouped (rules/parse-rules program)]
    (get-in (rules/rewrite {:rules grouped :parsed-q {:qorig-where where}})
            [:parsed-q :qorig-where])))

(deftest projecting-rule-over-inlinable-rule-is-inlined
  (let [program '[[(author ?d ?c) [?d :cid ?c]]
                  [(adv ?x ?y) [?x :advised ?d] (author ?d ?y)]]
        where   (rewritten-where program '[(adv ?x ?y)])]
    (is (= 2 (count where)))
    (is (every? vector? where))
    (is (empty? (rule-heads-in where)))))

(deftest projecting-rule-over-set-valued-rule-keeps-boundary
  (let [program '[[(author ?d ?c) [?d :cid ?c]]
                  [(author ?d ?c) [?d :coauthor ?c]]
                  [(adv ?x ?y) [?x :advised ?d] (author ?d ?y)]]
        heads   (rule-heads-in (rewritten-where program '[(adv ?x ?y)]))]
    (is (contains? heads 'adv))))

(deftest inlined-projecting-rule-keeps-set-answers
  (let [dir  (str "/tmp/datalevin-rewrite-test-" (random-uuid))
        conn (d/create-conn dir {:advised {:db/valueType   :db.type/ref
                                           :db/cardinality
                                           :db.cardinality/many}
                                 :cid     {:db/valueType :db.type/ref}})]
    (try
      (d/transact! conn [{:db/id 1 :name "a"}
                         {:db/id 2 :name "b"}
                         {:db/id 10 :cid 2}
                         {:db/id 11 :cid 2}
                         {:db/id 1 :advised [10 11]}])
      (is (= #{[1 2]}
             (d/q '[:find ?x ?y :in $ % :where (adv ?x ?y)]
                  (d/db conn)
                  '[[(author ?d ?c) [?d :cid ?c]]
                    [(adv ?x ?y) [?x :advised ?d] (author ?d ?y)]])))
      (finally
        (d/close conn)
        (u/delete-files dir)))))

(deftest negated-rule-bodies-inline-as-one-distributed-union
  (let [program '[[(place ?t ?p) [$src ?t :zip ?z] [?s :zip ?z] [?s :place ?p]]
                  [(place ?t ?p) [$src ?t :city ?c] (not [$src ?t :zip _])
                   [?s :city ?c] (not [?s :zip _]) [?s :place ?p]]]
        out     (rules/inline-calls
                  program '[[$src ?t :time ?ts] [(< ?ts ?hi)] (place ?t ?p)
                            [?p :key ?k]])
        [union] out
        [op vars & branches] union]
    ;; Every outer clause joins each body, so each branch stands alone.
    (is (= 1 (count out)))
    (is (list? union))
    (is (= 'or-join op))
    (is (= '[?hi ?k ?p ?t ?ts] vars))
    (is (= 2 (count branches)))
    (is (every? #(and (list? %) (= 'and (first %))) branches))
    (is (every? #(= '[[$src ?t :time ?ts] [(< ?ts ?hi)]] (take 2 (rest %)))
                branches))
    (is (every? #(= '[?p :key ?k] (last %)) branches))
    (is (some #(some #{'(not [$src ?t :zip _])} %) branches)))
  (is (nil? (rules/inline-calls
              '[[(place ?t ?p) [?t :city ?c] [(str ?c) ?s] [?s :place ?p]]]
              '[(place ?t ?p)])))
  (is (nil? (rules/inline-calls
              '[[(place ?t ?p) [?t :city ?p]]
                [(place ?t ?p) [?t :town ?p]]]
              '[(place ?t "x")]))))

(deftest rule-bodies-with-functions-inline-when-outputs-are-fresh
  (let [program '[[(customer-key ?t ?k) [$s ?t :card ?c] [$s ?t :dt ?dt]
                   [(quot ?dt 86400) ?day] [(tuple ?c ?day) ?k]]]
        out     (rules/inline-calls program '[(customer-key ?t ?k)])]
    ;; Each output is bound by its function alone, as through the call.
    (is (= 4 (count out)))
    (is (= ['tuple '?k]
           (let [[call output] (last (filter #(seq? (first %)) out))]
             [(first call) output])))
    ;; A pattern also binding an output would meet it bound.
    (is (nil? (rules/inline-calls program
                                  '[(customer-key ?t ?k) [$m ?x :key ?k]])))
    ;; So would two calls joined on their output.
    (is (nil? (rules/inline-calls program
                                  '[(customer-key ?t ?k)
                                    (customer-key ?t2 ?k)])))))

(deftest negated-multi-body-calls-inline-as-one-negation-per-body
  (let [program '[[(retailer-of ?v ?r) [$s ?v :channel "A"]
                   [(ground "AMAZON") ?r]]
                  [(retailer-of ?v ?r) [$s ?v :channel "W"]
                   [(ground "WALMART") ?r]]
                  [(linked ?x ?y) [$s ?x :a ?y] [$s ?z :b ?y]]]
        out     (rules/inline-calls
                  program '[[$s ?v :type "R"] (not (retailer-of ?v _))])
        outputs (map #(second (last %)) (rest out))]
    ;; No row matches the union when none matches a body.
    (is (= 3 (count out)))
    (is (every? #(= 'not (first %)) (rest out)))
    ;; Each body's `_` is its own fresh variable.
    (is (= 2 (count (set outputs))))
    (is (not-any? #{'_ '?r} outputs))
    ;; One `_` keeps joining the clauses of its body.
    (let [[_ [op & body]] (rules/inline-calls
                            program '[[$s ?v :type "R"] (not (linked ?v _))])
          [[_ _ _ y] [_ _ _ y']] body]
      (is (= 'not op))
      (is (= y y'))
      (is (not= '_ y)))))

(deftest multi-body-rules-inline-only-as-a-capture-free-whole-union
  (let [program '[[(named ?e ?v) [?e :value ?v]]
                  [(named ?e ?v) [?e :label ?v]]]]
    ;; A negation among the other clauses keeps the union from
    ;; distributing, so the call keeps its own scope.
    (is (nil? (rules/inline-calls
                program '[[$c ?id :value ?v] (named ?id ?v)
                          (not [?id :value "x"])])))
    (is (some? (rules/inline-calls program
                                   '[[$c ?id :value ?v] (named ?id ?v)]))))
  ;; A branch's own ?id is not the outer ?id: the union stays in place.
  (is (= '[(or-join [?tag] (and [$seed ?id _] [(ground :a) ?tag]))
           [$s ?id :value ?v]]
         (rules/inline-calls
           '[[(named ?e ?v) [?e :value ?v]]]
           '[(or-join [?tag] (and [$seed ?id _] [(ground :a) ?tag]))
             ($s named ?id ?v)]))))

(deftest rule-calls-inside-not-inline-with-private-variables
  (let [program '[[(used ?k) [$txn ?t :card ?k] [?u :code ?k]]]
        out     (rules/inline-calls
                  program '[[$cards ?k :user ?r] (not (used ?k))])
        [_ negation] out
        [op & body] negation
        private  (into #{} (comp (mapcat #(filter symbol? %))
                                 (filter #(.startsWith (name %) "?")))
                       body)]
    (is (= 'not op))
    (is (= 2 (count body)))
    ;; ?k is the caller's; ?t and ?u are fresh inside the negation.
    (is (contains? private '?k))
    (is (not-any? '#{?t ?u} private))
    (is (= 3 (count private))))
  (with-open [conn (d/create-conn nil {} {:background-sampling? false})]
    (d/transact! conn [{:db/id 1 :card 7} {:db/id 2 :card 8}
                       {:db/id 3 :code 7}])
    ;; Card 7 is used and has a code; card 8 has none; card 9 is unused.
    (is (= #{[8] [9]}
           (d/q '[:find ?k :in $ [?k ...] % :where (not (used ?k))]
                (d/db conn) [7 8 9]
                '[[(used ?k) [?t :card ?k] [?u :code ?k]]])))))

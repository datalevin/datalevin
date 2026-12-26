(ns datalevin.query.source-rule-union-test
  (:require
   [clojure.test :refer [deftest is testing]]
   [datalevin.core :as d]
   [datalevin.query.source :as source]
   [datalevin.query.source.control :as control]
   [datalevin.query.source.fake :as fake]
   [datalevin.query.source.pre-aggregate :as pre]
   [datalevin.query.source.value :as value]
   [datalevin.rules :as rules]))

(def ^:private query
  '{:find [?id] :in [$s %] :where [(match ?id)]})

(def ^:private rules
  '[[(match ?id) [$s ?id :row/value "a"]]
    [(match ?id) [$s ?id :row/value "b"]]])

(deftest constant-rule-arguments-stay-at-the-rule-boundary
  (let [q       '[:find ?id :in $s % :where (p ?id 1)]
        program '[[(p ?id ?v) [$s ?id :row/value ?x] [(- ?x 4) ?v]]
                  [(p ?id ?v) [$s ?id :row/value ?v]]]
        info    (fake/row-info :long)
        facts   (fake/row-facts [[1 5] [2 6] [4 1]])
        store   (fake/source info facts)
        calls   (atom 0)
        acquire (fn [{:keys [control]}]
                  (when (= 1 (swap! calls inc))
                    (source/reserve! control {:retained-bytes Long/MAX_VALUE})))
        limited (fake/source info facts {:hooks {:acquire acquire}})]
    (is (= #{[1] [4]} (set (d/q q store program))))
    (is (nil? (pre/rule-unions q [info program])))
    (testing "other calls can expand while the constant call keeps its rules"
      (let [mixed (conj q '(p ?id _))
            plans (pre/rule-unions mixed [info program])]
        (is (= 2 (count plans)))
        (doseq [{:keys [query arguments]} plans]
          (is (= '(p ?id 1) (first (:where query))))
          (is (= '[$s %] (:in query)))
          (is (= [info program] arguments)))))
    (let [error (try (d/q q limited program)
                     (catch clojure.lang.ExceptionInfo e (ex-data e)))]
      (is (= :query-source/limit (:error error)))
      (is (= :retained-bytes (:category error)))
      (is (= 1 @calls)))))

(deftest rule-calls-check-arity
  (let [store   (fake/source (fake/row-info :long)
                             (fake/row-facts [[1 5] [2 6] [4 1]]))
        program '[[(p ?id ?v) [$s ?id :row/value ?v]]
                  [(q ?id) (p ?id 1)]]
        run     (fn [clause program]
                  (try (set (d/q (conj '[:find ?id :in $s % :where] clause)
                                 store program))
                       (catch clojure.lang.ExceptionInfo e
                         (:error (ex-data e)))))]
    (is (= #{[4]} (run '(p ?id 1) program)))
    (is (= #{[4]} (run '(q ?id) program)))
    (is (= :query-source/invalid (run '(p ?id) program)))
    (is (= :query-source/invalid (run '(p ?id ?v ?extra) program)))
    (is (= :query-source/invalid
           (run '(q ?id) (conj program '[(q ?id) (p ?id)]))))))

(deftest aggregate-expansion-checks-single-and-multiple-bodies
  (let [info    {:logical-schema {:attributes {:key {:cardinality :one}}}}
        sources {'$s info}
        program '[[(p ?id ?v) [$s ?id :a ?v]]
                  [(p ?id ?v) [$s ?id :b ?v] (not [$s ?id :a _])]]
        q       '{:find [?key (count ?id)] :in [$s $lookup %]
                  :where [(p ?id 1) [$s ?id :key ?key]
                          [$lookup ?e :key ?key]]}
        single  [info [] [(first program)]]
        multi   [info [] program]]
    (is (nil? (pre/split sources q single)))
    (is (nil? (pre/variants sources q multi)))
    (doseq [call '[(p ?id _) (p ?id ?v)]]
      (let [eligible (assoc-in q [:where 0] call)]
        (is (some? (pre/split sources eligible single)))
        (is (= 2 (count (:variants (pre/variants sources eligible multi)))))))))

(deftest rule-expansion-preserves-literal-collections
  (let [facts '[[1 :row/value ?v] [2 :row/value ?other]]
        info  (fake/row-info :symbol)]
    (doseq [[program expected]
            [['[[(match ?v) [$s 1 :row/value ?x] [(ground [?x]) ?v]]
                [(match ?v) [$s 2 :row/value ?x] [(ground [?x]) ?v]]]
              '#{[[?x]]}]
             ['[[(match ?v) [$s 1 :row/value ?v] [(in ?v #{?v})]]
                [(match ?v) [$s 2 :row/value ?v] [(in ?v #{?v})]]]
              '#{[?v]}]]
            caller '[?v ?result]]
      (let [q        {:find [caller] :in '[$s %] :where [(list 'match caller)]}
            attempts (atom 0)
            acquire! (fn [{:keys [control]}]
                       (when (= 1 (swap! attempts inc))
                         (source/reserve! control
                                          {:retained-bytes Long/MAX_VALUE})))
            limited  (fake/source info facts {:hooks {:acquire acquire!}})]
        (is (= expected (set (d/q q (fake/source info facts) program))))
        (is (= expected (set (d/q q limited program))))
        (is (= 2 @attempts))))))

(deftest rule-expansion-substitutes-only-variable-positions
  (let [program '[[(match ?head)
                   [$s ?head :row/value [:key ?head]]
                   (not-join [?head] [$s ?head :row/value #{?head}])
                   [(ground [{?head [?head]}]) [?local]]
                   [(= (identity ?local) ?head)]]]
        ctx     {:rules (rules/parse-rules program)}
        body    (rules/expand-nonrecursive-rule-call-for-planning
                  ctx '(match ?caller))
        local   (get-in body [2 1 0])]
    (is (not= '?local local))
    (is (= '[$s ?caller :row/value [:key ?head]] (first body)))
    (is (= '(not-join [?caller] [$s ?caller :row/value #{?head}])
           (second body)))
    (is (= '(ground [{?head [?head]}]) (get-in body [2 0])))
    (is (= [(list '= (list 'identity local) '?caller)] (last body))))
  (testing "aligning branch heads preserves rule arguments and join literals"
    (let [program '[[(p ?a ?b) [?a :attr ?b]]
                    [(p ?x ?y)
                     (or-join [[?x] ?y]
                       (and [?x :attr ?y] [(in ?y #{?y})])
                       (q ?x ?y [?x ?y]))]]
          clauses (get (rules/parse-rules program) 'p)]
      (is (= '(or-join [[?a] ?b]
                (and [?a :attr ?b] [(in ?b #{?y})])
                (q ?a ?b [?x ?y]))
             (get-in clauses [1 1]))))))

(defn- run-union [rows limits explain-options & clauses]
  (let [first?   (atom true)
        opened   (atom [])
        acquire! (fn [{:keys [control]}]
                   ;; Force only the original plan over its memory limit.
                   (when (compare-and-set! first? true false)
                     (source/reserve! control
                                      {:retained-bytes Long/MAX_VALUE})))
        open!    (fn [{:keys [control]}]
                   (swap! opened conj [control (control/usage control)]))
        provider (fake/source (fake/row-info) (fake/row-facts rows)
                              {:hooks {:acquire acquire! :open open!}})
        q        (-> query
                     (update :where into clauses)
                     (assoc :query-source {:limits limits}))
        result   (try
                   (if explain-options
                     (d/explain explain-options q provider rules)
                     (d/q q provider rules))
                   (catch clojure.lang.ExceptionInfo e (ex-data e)))]
    (doseq [[ctl] @opened]
      (is (every? zero? (map (control/usage ctl)
                             [:result-rows :result-bytes :retained-bytes]))))
    [result (mapv second @opened)]))

(deftest rule-variant-explanations-redact-literal-arguments
  (doseq [run? [false true]]
    (let [[plan] (run-union [[1 "a"] [2 "b"]] {} {:run? run?}
                            '[(ground [1 :private/secret]) ?pair]
                            '[(ground secret-sym) ?sym]
                            '(not-join [?id] [$s ?id :row/value "hidden"]))
          variants (:rule-variants plan)]
      (is (= 2 (count variants)))
      (doseq [{:keys [query]} variants]
        (is (= '[[$s ?id :row/value _]
                 [(ground _) ?pair]
                 [(ground _) ?sym]
                 (not-join [?id] [$s ?id :row/value _])]
               (:where query))))
      (is (empty? (filter #{:private/secret 'secret-sym "hidden"}
                          (tree-seq coll? seq plan)))))))

(deftest executed-union-reports-distinct-rows-and-branch-counts
  (doseq [[rows branches total]
          [[[[1 "a"] [2 "a"] [3 "a"] [4 "b"]] [3 1] 4]
           [[[1 "a"] [2 "a"] [2 "b"] [3 "b"]] [2 2] 3]
           [[[1 "b"]] [0 1] 1]
           [[] [0 0] 0]]]
    (let [[result]      (run-union rows {} nil)
          [plan opened] (run-union rows {} {:run? true
                                            :intermediate-counts? false})]
      (is (= total (count result) (:result-rows plan)))
      (is (= branches (mapv #(get-in % [:plan :result-rows])
                             (:rule-variants plan))))
      (is (= 2 (count opened))))))

(deftest rule-union-owns-results-across-variants
  (let [rows   [[1 "a"] [2 "b"]]
        bytes  (+ 256 (long (value/copy-charge [1])))
        limits {:result-rows 2 :result-bytes (* 2 bytes)}
        [result usage] (run-union rows limits nil)]
    (is (= #{[1] [2]} result))
    (is (= [0 1] (mapv :result-rows usage)))
    (is (= [0 bytes] (mapv :result-bytes usage)))
    (let [[plan] (run-union rows limits {:run? true})]
      (is (= [1 1] (mapv #(get-in % [:plan :result-rows])
                         (:rule-variants plan)))))
    (testing "planning alone consumes no result quota"
      (let [[plan opened] (run-union rows {:result-rows 0} {:run? false})]
        (is (= 2 (count (:rule-variants plan))))
        (is (empty? opened))
        (is (not (contains? plan :result-rows)))))
    (testing "the next variant sees retained rows from the first"
      (let [[_ empty-first] (run-union [[1 "z"] [2 "b"]] limits nil)]
        (is (<= (+ bytes (long (:retained-bytes (second empty-first))))
                (long (:retained-bytes (second usage)))))))
    (doseq [options [nil {:run? true}]
            [category maximum] [[:result-rows 1] [:result-bytes bytes]]]
      (let [[error] (run-union rows {category maximum} options)]
        (is (= :query-source/limit (:error error)))
        (is (= category (:category error)))
        (is (= maximum (:maximum error)))))
    (testing "overlapping bodies charge both outputs before set union"
      (let [same [[1 "a"] [1 "b"]]]
        (is (= #{[1]} (first (run-union same {:result-rows 2} nil))))
        (is (= :result-rows
               (:category (first (run-union same {:result-rows 1} nil)))))))))

(ns datalevin.query.reference-cases
  "Generate safe queries together with schemas, facts and arguments. Every
  shrink is another complete, replayable example."
  (:require
   [clojure.test.check :as tc]
   [clojure.test.check.generators :as gen]
   [clojure.test.check.properties :as prop]
   [clojure.walk :as walk]
   [datalevin.constants :as c]
   [datalevin.core :as d]
   [datalevin.query :as q]
   [datalevin.query.corpus :as corpus]
   [datalevin.query.plan-cache :as pc]
   [datalevin.query.plan-cases :as plans]
   [datalevin.query.plan-invariants :as invariants]
   [datalevin.query.reference :as ref]
   [datalevin.query.replay :as replay]
   [datalevin.storage.scan :as scan]
   [datalevin.util :as u])
  (:import
   [datalevin.utl LRUCache]
   [java.io Closeable]))

(def ^:private number-gen (gen/choose -3 5))
(def ^:private id-gen (gen/choose 1 6))
(def ^:private text-gen
  (gen/elements ["" "a" "aa" "ab" "b" "B" "a_b" "a%" "!" "é" "💡" "a\nb"]))

(def ^:private domains
  {:db.type/long    number-gen
   :db.type/bigint  (gen/one-of [number-gen (gen/fmap bigint number-gen)])
   :db.type/ref     id-gen
   :db.type/boolean gen/boolean
   :db.type/string  text-gen})

(def ^:private ordered-types [:db.type/long :db.type/bigint :db.type/string])
(def ^:private scalar-type (gen/elements (conj ordered-types :db.type/boolean)))

(defn- attr [type many?]
  (cond-> {:db/valueType type}
    many? (assoc :db/cardinality :db.cardinality/many)))

(defn- values-for [{:db/keys [valueType cardinality]}]
  (let [values (domains valueType)]
    (if (= :db.cardinality/many cardinality)
      (gen/fmap distinct (gen/vector values 0 4))
      (gen/vector values 0 1))))

(defn- facts-for [schema]
  ;; One generator per column keeps cardinality-one valid during shrinking.
  ;; Missing attributes are common. Keep the value domains small for joins.
  (let [attrs (vec (keys schema))
        row   (apply gen/tuple (map #(values-for (schema %)) attrs))]
    (gen/fmap
      (fn [rows]
        (vec (for [[i cells] (map-indexed vector rows)
                   [a vs]    (map vector attrs cells)
                   v         vs]
               [(inc (long i)) a v])))
      (gen/vector row 0 6))))

(defn- example
  ([schema query] (example schema query []))
  ([schema query args]
   (gen/let [datoms (facts-for schema)]
     {:schema schema :datoms datoms :query query :args args})))

(def repeated-attributes
  ;; #376 and #402. Projecting away either value must preserve existence.
  (gen/let [type    scalar-type
            many?   gen/boolean
            other?  gen/boolean
            same?   gen/boolean
            find    (gen/elements '[[?e] [?e ?x] [?e ?x ?z] [[?x ...]]])
            clauses (gen/shuffle [['?e :a '?x] ['?e :b (if same? '?x '?y)]
                                  '[?e :a ?z]])]
    (example {:a (attr type many?) :b (attr type other?)}
             {:find find :where clauses})))

(def entity-lookups
  ;; At most one value per entity keeps scalar and tuple answers unambiguous.
  (gen/let [id      id-gen
            field   scalar-type
            input?  gen/boolean
            find    (gen/elements '[[?v] [?v .] [[?v]] [[?v ...]]])
            label   (gen/elements [nil :keys :strs :syms])
            guard   (gen/elements '[nil < = >= not=])
            bound   number-gen]
    (let [where (cond-> [[(if input? '?id id) :a '?v]]
                  (and guard
                       (= field :db.type/long))
                  (conj [(list guard '?v bound)]))]
      (example {:a (attr field false)}
               (cond-> {:find find :where where}
                 (and label
                      (#{'[?v] '[[?v]]} find)) (assoc label '[value])
                 input? (assoc :in '[$ ?id]))
               (if input? [id] [])))))

(def bound-inputs
  (gen/let [type   scalar-type
            many?  gen/boolean
            x      (gen/one-of [(domains type) (gen/return nil)])
            y      (domains type)
            id     id-gen
            [input args]
            (gen/elements [['[?x] [x]]
                           ['[[?x ...]] [[x y]]]
                           ['[[?x ...]] [[nil x y]]]
                           ['[[[?e ?x]]] [[[id y]]]]
                           ['[[?e ?x]] [[id y]]]])
            clauses (gen/one-of
                      [(gen/shuffle '[[?e :a ?x] [?e :a ?v]])
                       (gen/return '[[?e :a ?v] [(= ?v ?x)]])])]
    (example {:a (attr type many?)}
             {:find '[?e ?v] :in (into '[$] input) :where clauses}
             args)))

(defn- restriction [type]
  (gen/let [op (gen/elements (cond-> '[< <= > >= = not= in not-in]
                               (= type :db.type/string) (conj 'like 'not-like)))
            arg (case op
                  (in not-in) (gen/vector (domains type) 1 5)
                  (like not-like)
                  (gen/elements ["%" "_" "a%" "%a%" "a_" "%!%" "%!_" "!!"])
                  (domains type))]
    [(list op '?v arg)]))

(def intersections
  ;; #405. Shrink the number, order and operands of additional predicates.
  (gen/let [type   (gen/elements ordered-types)
            many?  gen/boolean
            points (gen/vector (domains type) 1 6)
            more   (gen/vector (restriction type) 1 3)
            tests  (gen/shuffle (conj more [(list 'in '?v points)]))
            fields (gen/elements '[[?e ?v] [?v] [?e]])]
    (example {:a (attr type many?)}
             {:find fields :where (into '[[?e :a ?v]] tests)})))

(def correlations
  ;; #400. Both join variables are already bound. The ?p in the final arm
  ;; is private even when it has the same name as an outer variable.
  (gen/let [type (gen/elements [:db.type/ref :db.type/long :db.type/string])
            many? gen/boolean
            arm (gen/elements
                  '[(or-join [?e ?x] [?e :b ?x])
                    (or-join [?e ?x] [?e :b ?x] [?e :c ?x])
                    (or-join [?e ?x] [?e :b ?x]
                      (and [?p :c ?x] [?e :edge ?p]))])
            fields (gen/elements '[[?e] [?e ?x] [?e ?p]])]
    (example {:a (attr type many?) :b (attr type true)
              :c (attr type false) :edge (attr :db.type/ref true)}
             {:find fields
              :where ['[?e :a ?x] '[?e :edge ?p] arm]})))

(def functions-and-negation
  (gen/let [n       number-gen
            many?   gen/boolean
            call    (gen/elements [(list 'ground n) '(inc ?v)
                                   (list '+ '?v n) '(identity ?v)])
            consume (gen/elements '[(not [?e :b ?x])
                                    (not-join [?e ?x] [?e :b ?x])
                                    (not [(= ?x ?v)])
                                    [?e :b ?x] [?other :b ?x]])
            fields  (gen/elements '[[?e ?x] [?v] [?e]])]
    (example {:a (attr :db.type/long many?) :b (attr :db.type/long true)}
             {:find fields :where ['[?e :a ?v] [call '?x] consume]})))

(def reference-joins
  (gen/let [many?    gen/boolean
            boundary number-gen
            patterns (gen/shuffle '[[?e :edge ?f] [?e :a ?v] [?f :a ?v]])
            tests    (gen/shuffle
                       [[(list '> '?v boundary)] [(list '> '?e boundary)]])]
    (example {:edge (attr :db.type/ref true) :a (attr :db.type/long many?)}
             {:find '[?e ?f] :where (into patterns tests)})))

(def ^:private operation
  (gen/tuple (gen/elements [:add :ground :lookup :predicate :not :or])
             (gen/elements [:a :b]) number-gen))

(defn- append-operation
  "Compile after shrinking. Removing a producer rewires later references
  to the preceding value, so no shrink can leave an unbound variable."
  [[clauses v] [op attr n]]
  (let [out     (symbol (str "?v" (count clauses)))
        pattern ['?e attr v]
        clause  (case op
                  :add       [(list '+ v n) out]
                  :ground    [(list 'ground n) out]
                  :lookup    ['?e attr out]
                  :predicate [(list 'not= v n)]
                  :not       (list 'not pattern)
                  :or        (list 'or-join ['?e v] pattern
                                   (list 'and ['?e :a '_] [(list '= v n)])))]
    [(conj clauses clause) (if (#{:add :ground :lookup} op) out v)]))

(def mixed-clauses
  (gen/let [a-many?  gen/boolean
            b-many?  gen/boolean
            ops      (gen/vector operation 1 5)
            grouped? gen/boolean]
    (let [[where v] (reduce append-operation ['[[?e :a ?v]] '?v] ops)
          fields    (if grouped? ['?e (list 'count v)] ['?e v])]
      (example {:a (attr :db.type/long a-many?)
                :b (attr :db.type/long b-many?)}
               {:find fields :where where}))))

(def recursive-rules
  (gen/let [recursive (gen/elements
                        '[[(path ?x ?y) [?x :edge ?m] (path ?m ?y)]
                          [(path ?x ?y) (path ?x ?m) (path ?m ?y)]])
            [find call] (gen/elements
                          '[[[?x ?y] (path ?x ?y)]
                            [[?x] (path ?x _)]
                            [[?y] (path 1 ?y)]
                            [[?x] (linked ?x)]])
            filtered? gen/boolean]
    ;; Keep single calls and also exercise clause permutations around them.
    (let [v     (first find)
          where (cond-> [call]
                  filtered? (conj [(list 'not= v 2)] [(list '<= v 5)]))]
      (example {:edge (attr :db.type/ref true)}
               {:find find :in '[$ %] :where where}
               [['[(path ?x ?y) [?x :edge ?y]] recursive
                 '[(linked ?x) (path ?x _)]]]))))

(def aggregates
  (gen/let [group? gen/boolean
            with?  gen/boolean
            shape  (gen/elements [:relation :scalar :tuple])
            many?  gen/boolean
            calls  (gen/vector-distinct
                     (gen/elements '[(count ?v) (sum ?v) (min ?v) (max ?v)
                                     (min -1 ?v) (max -1 ?v)
                                     (min 0 ?v) (max 0 ?v)
                                     (min 2 ?v) (max 2 ?v)
                                     (count-distinct ?v) (avg ?v)])
                     {:min-elements 1 :max-elements 3})]
    (example (cond-> {:a (attr :db.type/long many?)}
               group? (assoc :group (attr :db.type/long false)))
             (cond-> {:find (cond
                              group? (into '[?g] calls)
                              (= shape :scalar) [(first calls) '.]
                              (= shape :tuple) [calls]
                              :else calls)
                      :where '[[?e :a ?v]]}
               group? (update :where conj '[?e :group ?g])
               with? (assoc :with '[?e])))))

(def skewed-ranges
  ;; Keep whole postings at both bounds even after shrinking. Include
  ;; neighbors on both sides and enough interior values for rank splits.
  (gen/let [lo     number-gen
            width  (gen/choose 2 6)
            left   (gen/elements '[< <=])
            right  (gen/elements '[< <=])
            n      (gen/choose 16 51)
            values (gen/shuffle
                     (let [lo (long lo)
                           hi (+ lo (long width))]
                       (into [(dec lo) lo (inc lo) (dec hi) hi (inc hi)]
                             (take (- (long n) 6)
                                   (cycle [lo lo lo hi (inc lo)])))))]
    {:chunks 4
     :schema {:a (attr :db.type/long false)}
     :datoms (mapv (fn [i v] [i :a v]) (iterate inc 1) values)
     :query  {:find '[?e ?v] :in '[$ ?lo ?hi]
              :where ['[?e :a ?v] [(list left '?lo '?v)]
                      [(list right '?v '?hi)]]}
     :args   [lo (+ (long lo) (long width))]}))

(def threshold-joins
  ;; Cross the eager execution threshold with live rows. Estimates alone
  ;; cannot change the population used for sampling.
  (gen/let [limit (gen/elements [16 32])
            delta (gen/elements [-1 0 1])
            bound number-gen
            arms  (gen/shuffle '[[?e :edge ?f] [?f :a ?v]])]
    (let [n     (+ (long limit) (long delta))
          bound (long bound)]
      {:threshold limit
       :planning  {0.0 {} 1.0e12 {}}
       :schema    {:edge (attr :db.type/ref false)
                   :a    (attr :db.type/long false)}
       :datoms    (into []
                        (mapcat (fn [^long i v]
                                  [[i :edge (inc (rem i n))] [i :a v]])
                                (range 1 (inc n))
                                (cycle [bound bound (dec bound) (inc bound)])))
       :query     {:find '[?e ?f ?v] :where arms}
       :args      []})))

(def planning-joins
  (gen/let [n       (gen/choose 2 16)
            example (gen/elements (corpus/planning-cases n))]
    example))

(def issue-variants
  ;; Rename both the query and its independent work probe. Keep the
  ;; original ID in shrunk counterexamples.
  (gen/let [seed   (gen/elements corpus/seeds)
            facts  (gen/shuffle (:datoms seed))
            suffix (gen/choose 0 99)]
    (let [rename (fn [x]
                   (if (and (symbol? x)
                            (.startsWith (name x) "?"))
                     (symbol (str x "-" suffix))
                     x))]
      (merge (assoc seed :datoms facts)
             (walk/postwalk rename (select-keys seed [:query :probe-query]))))))

(def bound-rules
  (gen/let [n     number-gen
            input (gen/elements '[[?e :a ?x] [(ground 2) ?x]])
            rules (gen/elements
                    '[[[(shift [?x] ?y) [(inc ?x) ?y]]]
                      [[(shift ?x ?y) [(inc ?x) ?y]]]
                      [[(shift [?x] ?y) (add ?m ?y) (add ?x ?m)]
                       [(add [?x] ?y) [(inc ?x) ?y]]]])]
    (example {:a (attr :db.type/long true)}
             {:find '[?x ?y] :in '[$ %]
              :where [input '(shift ?x ?y) [(list '> '?y n)]]}
             [rules])))

(defn- shuffled [generator]
  (gen/let [{:keys [query] :as sample} generator
            q (gen/return (ref/query-map query))
            clauses (gen/shuffle (:where q))]
    (assoc sample :query (assoc q :where (ref/shuffle-clauses q clauses)))))

(def families
  (mapv (fn [[family generator]] [family (shuffled generator)])
        [[:repeated repeated-attributes] [:inputs bound-inputs]
         [:entity-lookup entity-lookups]
         [:intersection intersections] [:correlation correlations]
         [:function functions-and-negation] [:join reference-joins]
         [:rule recursive-rules] [:bound-rule bound-rules]
         [:aggregate aggregates] [:mixed mixed-clauses]
         [:skewed-range skewed-ranges] [:threshold-join threshold-joins]
         [:planning-join planning-joins]
         [:issue issue-variants]]))

(def smoke-seeds [402 406])
(def smoke-trials 10)

(defn smoke-cases
  "Collect the same sequences that quick-check gives CI, including its
  size progression. A separate gen/generate call uses a different stream."
  []
  (for [[family generator] families
        seed smoke-seeds
        :let [examples (volatile! [])
              record   (fn [x] (vswap! examples conj x) true)
              result   (tc/quick-check smoke-trials
                                       (prop/for-all* [generator] record)
                                       :seed seed)
              _        (when-not (:pass? result)
                         (throw (ex-info "Corpus generation failed" result)))]
        [i example] (map-indexed vector @examples)]
    (assoc example :id (str (name family) "/" seed "/" (inc (long i))))))

(defn answers-agree? [query expected actual]
  (if (#{:relation :collection} (ref/result-shape query))
    (and (coll? actual)
         (= (frequencies expected) (frequencies actual)))
    (= expected actual)))

(defn- probe-verdict
  [{:keys [query pair-limit]} expected
   {:keys [calls probe-answer] :as result}]
  (cond
    (nil? pair-limit) :ok
    (or (not (contains? result :probe-answer))
        (not (nat-int? calls))) :incomplete
    (not (answers-agree? query expected probe-answer)) :wrong-probe-answer
    (not (<= 1 (long calls) (long pair-limit))) :excess-work
    :else :ok))

(defn verdict
  "Check the portable worker's answers and any instrumented join."
  [{:keys [query runs] :or {runs 1} :as example} expected
   {:keys [answers error] :as result}]
  (replay/validate! example)
  (let [probe (probe-verdict example expected result)]
    (cond
      error :exception
      (or (= :incomplete probe)
          (not (vector? answers))
          (not= runs (count answers))) :incomplete
      (not-every? #(answers-agree? query expected %) answers) :wrong-answer
      :else probe)))

(defn- triage [{:keys [id query datoms args] :as example} old new]
  (let [expected (apply ref/q query datoms args)
        before   (verdict example expected old)
        after    (verdict example expected new)]
    (when-not (= :ok before after)
      {:id id :before before :after after
       :status (cond (or (= before :incomplete)
                         (= after :incomplete)) :incomplete
                     (= after :ok) :fixed
                     (= before :ok) :regression
                     :else :unresolved)
       :expected expected :baseline old :candidate new})))

(defn compare-replays
  "Require a complete ordered replay on both sides before comparing answers."
  [examples baseline candidate]
  (let [ids (mapv :id examples)]
    (when-not (and (seq ids)
                   (every? some? ids)
                   (= (count ids) (count (set ids)))
                   (= ids (mapv :id baseline) (mapv :id candidate)))
      (throw (ex-info "Missing, duplicate or out-of-order query results"
                      {:expected (count ids) :baseline (count baseline)
                       :candidate (count candidate)})))
    (into [] (keep identity) (map triage examples baseline candidate))))

(defn check-with!
  "Check one case and optionally visit each verified estimate replay.
  Run additional checks against the same database and reference answer
  before a planning refresh can change the facts."
  [{:keys [schema datoms query args chunks threshold runs estimates pair-limit
           planning planning-retract]
    :or   {runs 1 estimates [1 20000]}
    :as   example}
   {:keys [visit-plan! check-db! cache-limit] :or {cache-limit 0}}]
  (replay/validate! example)
  (with-open [^Closeable conn
              (replay/facts-conn schema datoms
                                 {:wal? false :cache-limit cache-limit})]
    (binding [q/*cache?*                  false
              pc/*plan-cache*             (LRUCache. 16)
              u/*reservoir-sampling-seed* 404
              c/init-exec-size-threshold
              (or threshold c/init-exec-size-threshold)
              scan/*ave-scan-participants* (when chunks (constantly chunks))]
      (let [db       @conn
            ;; Keep the first execution cold even after inspecting the plan.
            plan     (binding [pc/*plan-cache* (LRUCache. 16)]
                       (apply d/explain {:run? false :clause-schedule? true}
                              query db args))
            _        (invariants/check-plan! query args schema plan)
            expected (apply ref/q query datoms args)
            _        (when-some [answer (:answer example)]
                       (when-not (answers-agree? query answer expected)
                         (throw (ex-info "Reference evaluator mismatch"
                                         {:answer answer
                                          :expected expected}))))
            verify   (fn [expected actual estimates decisions]
                       (when-not (answers-agree? query expected actual)
                         (throw (ex-info "Datalog result mismatch"
                                         {:expected expected :actual actual
                                          :estimates estimates
                                          :decisions decisions}))))
            verify-report
            (fn [report estimate datoms expected]
              (if (:planning-price report)
                (invariants/check-plan! query args schema report)
                (invariants/check-schedule! report query args))
              (verify expected (:result report) estimate (:decisions report))
              (invariants/check-peak! query datoms report))]
        (dotimes [_ runs]
          (verify expected (apply d/q query db args) nil nil))
        (when pair-limit
          (let [probe   (replay/probe db example)
                outcome (probe-verdict example expected probe)]
            (when-not (= :ok outcome)
              (throw (ex-info "Join work probe failed"
                              (assoc probe :outcome outcome
                                     :expected expected :limit pair-limit))))))
        (let [report (apply d/explain {:run? true :clause-schedule? true
                                      :intermediate-counts? true}
                            query db args)]
          (verify-report report nil datoms expected))
        (when planning
          (plans/visit-planning-costs!
            planning query db args #(verify-report % nil datoms expected)))
        (doseq [n estimates]
          (plans/visit-plans!
            {:cardinality-estimates n :max-plans 8 :clause-schedule? true
             :intermediate-counts? true}
            query db args
            (fn [report]
              (verify-report report n datoms expected)
              (when visit-plan! (visit-plan! n report)))))
        (when check-db! (check-db! db expected))
        (when planning-retract
          (let [facts   (filterv #(not= planning-retract %) datoms)
                changed (apply ref/q query facts args)
                commit! (fn []
                          (d/transact! conn
                                       [(into [:db/retract] planning-retract)])
                          @conn)]
            (when (answers-agree? query expected changed)
              (throw (ex-info "Retraction must change the reference answer"
                              {:datom planning-retract})))
            (plans/visit-plan-refresh!
              query db args commit!
              #(if (= :before (:planning-pass %))
                 (verify-report % nil datoms expected)
                 (verify-report % nil facts changed))))))))
  true)

(defn check!
  "Replay one case. Compare unordered relations as bags so duplicate output
  rows cannot disappear. Return true or throw with both answers."
  [example]
  (check-with! example {}))

(defn failure
  "Run a family with shrinking. On failure, return an executable replay
  form containing the smallest failing example, including database input.
  A custom checker must supply its corresponding replay symbol."
  ([generator trials seed]
   (failure generator trials seed check! `check!))
  ([generator trials seed check replay]
   (let [property (prop/for-all* [generator] check)
         result   (tc/quick-check trials property :seed seed)]
     (when-not (:pass? result)
       (let [shrunk  (:shrunk result)
             example (first (or (:smallest shrunk) (:fail result)))
             error   (or (:result shrunk) (:result result))]
         {:seed   (:seed result)
          :trial  (:num-tests result)
          :replay (list replay (list 'quote example))
          :error  (ex-message error)
          :data   (ex-data error)})))))

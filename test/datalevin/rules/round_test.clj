(ns datalevin.rules.round-test
  (:require
   [clojure.test :refer [deftest is testing]]
   [datalevin.core :as d]
   [datalevin.interface :as i]
   [datalevin.query :as query]
   [datalevin.query.execute.pipeline :as pipeline]
   [datalevin.rules :as rules]
   [datalevin.rules.edge :as edge]
   [datalevin.rules.fusion :as fusion]
   [datalevin.rules.round :as round])
  (:import
   [datalevin.storage Store]))

(defn- close?
  [expected actual]
  (and (double? actual)
       (if (or (zero? expected) (zero? actual))
         (.equals ^Double expected actual)
         (< (abs (- expected actual)) 1.0e-12))))

(def ^:private regression
  '[[(model ?t ?p)
     [(ground 0) ?t]
     [(ground 0.01) ?p]]
    [(gradient ?t (avg ?g) :with ?id)
     (model ?t ?p)
     [?id :time ?x]
     [?id :mass ?y]
     [(* ?x ?p) ?prediction]
     [(- ?prediction ?y) ?error]
     [(* 2.0 ?error ?x) ?g]]
    [(model ?next ?updated)
     (model ?t ?p)
     (gradient ?t ?g)
     [(< ?t 100)]
     [(inc ?t) ?next]
     [(* 0.001 ?g) ?step]
     [(- ?p ?step) ?updated]]])

(def ^:private samples [[5 40] [7 120] [12 180] [16 210] [20 240]])

(defn- update-slope
  [p]
  (let [gradients (for [[x y] samples] (* 2.0 (- (* x p) y) x))]
    (- p (* 0.001 (/ (reduce + gradients) (count samples))))))

(deftest linear-regression
  (let [rows     (vec (mapcat (fn [i [x y]] [[i :time x] [i :mass y]])
                              (range 1 6) samples))
        q        '[:find ?t ?p :in $ % :where (model ?t ?p)]
        states   (into {} (d/q q rows regression))
        expected (take 101 (iterate update-slope 0.01))]
    (is (= 101 (count states)))
    (doseq [[t slope] (map-indexed vector expected)]
      (is (close? slope (states t)) (str "slope after " t " updates")))
    (is (close? (last expected)
                (d/q '[:find ?p . :in $ % :where (model 100 ?p)]
                     rows regression)))
    (is (empty? (d/q '[:find ?p :in $ % :where (model 101 ?p)]
                     rows regression)))
    (is (= #{[0 0.01]} (d/q q [] regression)))
    (with-open [conn (d/create-conn nil {:time {:db/valueType :db.type/long}
                                         :mass {:db/valueType :db.type/long}}
                                    {:background-sampling? false})]
      (d/transact! conn (mapv #(into [:db/add] %) rows))
      (let [actual (into {} (d/q q @conn regression))]
        (is (= (set (keys states)) (set (keys actual))))
        (is (every? #(close? (states %) (actual %)) (keys states)))))))

(deftest compiled-gradient
  (let [q       '[:find ?t ?p :in $ % :where (model ?t ?p)]
        rows    (mapv (fn [i [x y]]
                        {:db/id (inc i)
                         :time  (if (zero? (mod i 17)) (double x) x)
                         :mass  y})
                      (range 4000) (cycle samples))
        runs    (volatile! [])
        layouts (volatile! #{})]
    (with-open [conn (d/create-conn nil {} {:background-sampling? false})]
      (d/transact! conn rows)
      (binding [query/*cache?* false
                fusion/*observe-loop*
                (fn [run rel]
                  (vswap! layouts conj (set (keys (:attrs rel))))
                  (vswap! runs conj run))]
        (testing "a short run cannot amortize compilation"
          (let [short (assoc-in regression [2 3] '[(< ?t 2)])]
            (is (= 3 (count (d/q q @conn short))))
            (is (empty? @runs))))
        (let [expected (binding [round/*compile-suffixes?* false]
                         (d/q q @conn regression))]
          (is (empty? @runs))
          (doseq [capture? [false true]]
            (vreset! runs [])
            (vreset! layouts #{})
            (binding [fusion/*compile-singletons?* capture?]
              (is (= expected (d/q q @conn regression))))
            (is (= 100 (count @runs)))
            (is (every? #(identical? (first @runs) %) @runs))
            (is (= #{(if capture? '#{?id ?x ?y} '#{?id ?x ?y ?p ?t})}
                   @layouts))))))))

(deftest invariant-gradient
  (let [q       '[:find ?t ?p :in $ % :where (model ?t ?p)]
        program (assoc-in regression [2 3] '[(< ?t 12)])
        rows    (mapv (fn [i [x y]]
                        {:db/id (inc i) :time x :mass y})
                      (range 1000) (cycle samples))
        runs    (volatile! [])]
    (with-open [conn (d/create-conn nil {} {:background-sampling? false
                                            :columnar-memory-mib 0})]
      (d/transact! conn rows)
      (let [^Store store (:store @conn)
            pool         (.-column-pool store)
            run          #(d/q q @conn program)]
        (binding [query/*cache?* false
                  fusion/*observe-loop*
                  (fn [_ rel] (vswap! runs conj rel))]
          (let [expected (run)]
            (is (empty? @runs))
            (i/assoc-opt store :columnar-memory-mib 1)
            (testing "one retained fact relation and fresh slopes"
              (is (= expected (run)))
              (is (= 12 (count @runs)))
              (is (every? #(identical? (first @runs) %) @runs))
              (is (= 0 (:reserved @pool))))
            (testing "aborting a loop returns the allowance"
              (binding [fusion/*observe-loop*
                        (fn [_ _]
                          (is (pos? (:reserved @pool)))
                          (throw (InterruptedException.)))]
                (is (thrown? InterruptedException (run))))
              (is (= 0 (:reserved @pool))))
            (testing "a commit between rounds invalidates the packed input"
              (vreset! runs [])
              (binding [round/*observe-round*
                        (fn [t _ _]
                          (when (zero? t)
                            (d/transact! conn [{:db/id 1 :mass 1000}])))]
                (let [changed (into {} (run))]
                  (is (= 1 (count @runs)))
                  (is (= (get (into {} expected) 1) (changed 1)))
                  (is (not= (get (into {} expected) 2) (changed 2)))))
              (is (= 0 (:reserved @pool)))
              (let [fresh (run)]
                (is (not= expected fresh))
                (is (= fresh (binding [round/*compile-suffixes?* false]
                               (run))))))))))))

(def ^:private gradients
  '[[(model ?t ?p ?b)
     [(ground 0) ?t] [(ground 0.01) ?p] [(ground 0.0) ?b]]
    [(slope ?t (avg ?g) :with ?id)
     (model ?t ?p ?b)
     [?id :time ?x] [?id :mass ?y]
     [(* ?x ?p) ?v] [(+ ?v ?b) ?pred] [(- ?pred ?y) ?err]
     [(* 2.0 ?err ?x) ?g]]
    [(bias ?t (avg ?g) :with ?row)
     (model ?t ?p ?b)
     [?row :time ?a] [?row :mass ?m]
     [(* ?a ?p) ?v] [(+ ?v ?b) ?pred] [(- ?pred ?m) ?err]
     [(* 2.0 ?err) ?g]]
    [(model ?next ?p1 ?b1)
     (model ?t ?p ?b) (slope ?t ?dp) (bias ?t ?db)
     [(< ?t 10)] [(inc ?t) ?next]
     [(* 0.001 ?dp) ?sp] [(- ?p ?sp) ?p1]
     [(* 0.001 ?db) ?sb] [(- ?b ?sb) ?b1]]])

(deftest shared-gradient-input
  (with-open [conn (d/create-conn nil {} {:background-sampling? false})]
    (d/transact! conn
                 (mapv (fn [i [x y]]
                         {:db/id (inc i) :time x :mass y :other (inc y)})
                       (range 1000) (cycle samples)))
    (let [pool   (.-column-pool ^Store (:store @conn))
          runs   (volatile! [])
          q      '[:find ?t ?p ?b :in $ % :where (model ?t ?p ?b)]
          run    #(d/q q @conn %)
          oracle #(binding [round/*compile-suffixes?* false] (run %))
          record (fn [_ rel]
                   (vswap! runs conj [(:tuples rel) (:reserved @pool)]))]
      (binding [query/*cache?* false
                fusion/*observe-loop* record]
        (testing "both consumers share one reservation despite local names"
          (binding [round/*fuse-reductions?* false]
            (is (= (oracle gradients) (run gradients))))
          (is (= 20 (count @runs)))
          (let [[rows bytes] (first @runs)]
            (is (pos? bytes))
            (is (every? #(identical? rows (first %)) @runs))
            (is (every? #(= bytes (second %)) @runs)))
          (is (zero? (:reserved @pool))))
        (testing "both gradients run in one traversal per update"
          (vreset! runs [])
          (is (= (oracle gradients) (run gradients)))
          (is (= 10 (count @runs)))
          (is (every? #(identical? (ffirst @runs) (first %)) @runs))
          (is (zero? (:reserved @pool))))
        (testing "explain shows the one compiled stage without sample values"
          (let [report (d/explain {:run? true} q @conn gradients)
                [stage & more] (:rule-pipelines report)
                {:keys [input operators sink]} (:physical-ir stage)]
            (is (empty? more))
            (is (= '#{slope bias} (set (:rules stage))))
            (is (= :packed (:layout stage)))
            (is (= :jvm (:pipeline stage)))
            (is (= :rule-input (:op input)))
            (is (:invariant? input))
            (is (= '#{?t ?p ?b} (set (map :variable (:parameters input)))))
            (is (= 6 (count operators)))
            (is (= [:key :avg :avg] (mapv first (:outputs sink))))
            (is (= 1 (count (:witnesses sink)))))
          (binding [pipeline/*backend* :interpreter]
            (is (= (oracle gradients) (run gradients)))))
        (testing "the last round may need just one of the two rules"
          (doseq [query ['[:find ?t ?v :in $ % :where (bias ?t ?v)]
                         '[:find ?t ?v :in $ % :where (slope ?t ?v)]]]
            (vreset! runs [])
            (let [result (d/q query @conn gradients)]
              (is (= 11 (count result)))
              (is (= result (binding [round/*compile-suffixes?* false]
                              (d/q query @conn gradients))))
              (is (= 11 (count @runs))))))
        (testing "the arithmetic can diverge and the reducers can differ"
          (vreset! runs [])
          (let [rules (-> gradients
                          (assoc-in [2 0] '(bias ?t (sum ?g) :with ?row))
                          (assoc-in [2 5] '[(+ ?v 0.5) ?pred])
                          (assoc-in [3 8] '[(* 0.000001 ?db) ?sb]))]
            (is (= (oracle rules) (run rules)))
            (is (= 10 (count @runs)))))
        (testing "different facts or a different scan order stay separate"
          (doseq [rules [(assoc-in gradients [2 3 1] :other)
                         (assoc gradients 2
                                (assoc (gradients 2)
                                       2 (get-in gradients [2 3])
                                       3 (get-in gradients [2 2])))]]
            (vreset! runs [])
            (is (= (oracle rules) (run rules)))
            (is (= 20 (count @runs)))
            (is (not (identical? (ffirst @runs) (first (second @runs)))))
            (is (zero? (:reserved @pool)))))
        (testing "an exception in the second consumer releases the owner"
          (vreset! runs [])
          (binding [round/*fuse-reductions?* false
                    fusion/*observe-loop*
                    (fn [code rel]
                      (record code rel)
                      (when (= 2 (count @runs))
                        (throw (InterruptedException.))))]
            (is (thrown? InterruptedException (run gradients))))
          (is (zero? (:reserved @pool))))
        (testing "a new snapshot invalidates both reads"
          (vreset! runs [])
          (binding [round/*observe-round*
                    (fn [t _ _]
                      (when (zero? t)
                        (d/transact! conn [{:db/id 1 :mass 1000}])))]
            (run gradients))
          (is (= 1 (count @runs)))
          (is (zero? (:reserved @pool)))
          (is (= (oracle gradients) (run gradients))))))))

(deftest independent-gradient-contributions
  ;; The bias ignores the model intercept and the measured mass. Its sum
  ;; would double if either produced two rows in a joint contribution.
  (let [base (-> gradients
                 (assoc-in [2 0] '(bias ?t (sum ?g) :with ?row))
                 (assoc-in [2 5] '[(+ ?v 1.0) ?pred])
                 (assoc-in [2 6] '[(- ?pred 40.0) ?err])
                 (assoc-in [3 4] '[(< ?t 2)]))
        many {:mass {:db/cardinality :db.cardinality/many
                     :db/valueType   :db.type/long}}
        fork (-> base
                 (assoc-in [3 0] '(model ?next ?p1 ?adjusted))
                 (update 3 into '[[(ground [0.0 1.0]) [?delta ...]]
                                  [(+ ?b1 ?delta) ?adjusted]]))
        q    '[:find ?t ?v :in $ % :where (bias ?t ?v)]]
    (binding [query/*cache?* false]
      (doseq [[rules schema mass]
              [[fork {} 40]
               [base many [40 41]]
               [(assoc-in base [2 0] '(bias ?t (sum ?g))) {} 40]]]
        (with-open [conn (d/create-conn nil schema
                                       {:background-sampling? false})]
          (d/transact! conn [{:db/id 1 :time 5 :mass mass}
                             {:db/id 2 :time 5 :mass mass}])
          (let [expected (binding [round/*compile-suffixes?* false]
                           (d/q q @conn rules))]
            (is (= 3 (count expected)))
            (is (= expected (d/q q @conn rules)))))))))

(deftest multiple-samples-per-entity
  (let [q       '[:find ?t ?p :in $ % :where (model ?t ?p)]
        program (assoc-in regression [2 3] '[(< ?t 12)])
        schema  {:time {:db/cardinality :db.cardinality/many
                        :db/valueType   :db.type/long}}]
    (with-open [conn (d/create-conn nil schema {:background-sampling? false})]
      (d/transact! conn
                   (mapv #(hash-map :db/id % :time [5 7] :mass 40)
                         (range 1 501)))
      (let [pool (.-column-pool ^Store (:store @conn))]
        (binding [query/*cache?* false]
          (let [expected (binding [round/*compile-suffixes?* false]
                           (d/q q @conn program))]
            (binding [round/*observe-round*
                      (fn [_ _ _]
                        (is (zero? (or (:reserved @pool) 0))))]
              (is (= expected (d/q q @conn program))))))))))

(def ^:private multifeature
  '[[(weight ?t ?f ?w)
     [_ :feature ?f] [(ground 0) ?t] [(ground 0.0) ?w]]
    [(prediction ?t ?s (sum ?part) :with ?f)
     (weight ?t ?f ?w)
     [?i :feature ?f] [?i :sample ?s] [?i :value ?x]
     [(* ?x ?w) ?part]]
    [(gradient ?t ?f (avg ?g) :with ?s)
     (prediction ?t ?s ?p)
     [?s :target ?y] [?i :sample ?s] [?i :feature ?f] [?i :value ?x]
     [(- ?p ?y) ?err] [(* 2.0 ?err ?x) ?g]]
    [(weight ?next ?f ?updated)
     (weight ?t ?f ?w) (gradient ?t ?f ?g)
     [(inc ?t) ?next] [(< ?t 10)]
     [(* 0.01 ?g) ?step] [(- ?w ?step) ?updated]]])

(deftest multifeature-regression
  (let [data [[1 2 3] [2 1 4] [1 2 3]]
        rows (vec (mapcat
                    (fn [s [x y target]]
                      (let [a (+ 100 s)
                            b (+ 200 s)]
                        [[s :target target]
                         [a :sample s] [a :feature :x] [a :value x]
                         [b :sample s] [b :feature :y] [b :value y]]))
                    (range) data))
        step (fn [[a b]]
               (let [errors (for [[x y z] data] (- (+ (* a x) (* b y)) z))
                     update-one
                     (fn [w f]
                       (let [sum (reduce + (map * errors (map f data)))]
                         (- w (* 0.01 (/ (* 2.0 sum) (count data))))))]
                 [(update-one a first) (update-one b second)]))
        states (take 11 (iterate step [0.0 0.0]))
        actual (d/q '[:find ?t ?f ?w :in $ % :where (weight ?t ?f ?w)]
                    rows multifeature)]
    (is (= 22 (count actual)))
    (doseq [[t f w] actual]
      (is (close? (({:x first :y second} f) (nth states t)) w)))
    (is (close? (first (nth states 7))
                (d/q '[:find ?w . :in $ % :where (weight 7 :x ?w)]
                     rows multifeature)))))

(def ^:private pagerank
  '[[(size (count ?v))
     [?v :node/id _]]
    [(degree ?v (count ?dst))
     [?v :edge/to ?dst]]
    [(rank ?t ?v ?r)
     [?v :node/id _]
     (size ?n)
     [(ground 0) ?t]
     [(/ 1.0 ?n) ?r]]
    [(incoming ?t ?dst (sum ?part) :with ?src)
     (rank ?t ?src ?r)
     [?src :edge/to ?dst]
     (degree ?src ?d)
     [(/ ?r ?d) ?part]]
    [(incoming ?t ?dst (sum ?part) :with ?src)
     (rank ?t ?dst ?r)
     [(ground :zero) ?src]
     [(ground 0.0) ?part]]
    [(dangling ?t (sum ?part) :with ?src)
     (rank ?t ?src ?part)
     (not [?src :edge/to _])]
    [(dangling ?t (sum ?part) :with ?src)
     (rank ?t ?v ?r)
     [(ground :zero) ?src]
     [(ground 0.0) ?part]]
    [(rank ?next ?v ?updated)
     (incoming ?t ?v ?in)
     (dangling ?t ?mass)
     (size ?n)
     [(< ?t 20)]
     [(inc ?t) ?next]
     [(/ ?mass ?n) ?share]
     [(+ ?in ?share) ?total]
     [(* 0.85 ?total) ?weighted]
     [(/ 0.15 ?n) ?base]
     [(+ ?base ?weighted) ?updated]]])

(defn- rank-step
  [out ranks]
  (let [n     (count ranks)
        mass  (reduce + 0.0 (for [[v r] ranks :when (empty? (out v))] r))
        score (fn [v]
                (let [in (for [[src links] out :when (links v)]
                           (/ (ranks src) (count links)))]
                  (+ (/ 0.15 n)
                     (* 0.85 (+ (/ mass n) (reduce + 0.0 in))))))]
    (into {} (for [v (keys out)] [v (score v)]))))

(deftest pagerank-rounds
  (doseq [out [{1 #{2} 2 #{1 3} 3 #{} 4 #{}}
               {1 #{2} 2 #{3} 3 #{1}}
               {1 #{} 2 #{} 3 #{}}
               {1 #{3} 2 #{3} 3 #{1 2}}]]
    (testing (str out)
      (let [rows (into (mapv #(vector % :node/id %) (keys out))
                       (for [[v links] out w links] [v :edge/to w]))
            start (zipmap (keys out) (repeat (/ 1.0 (count out))))
            expected (take 21 (iterate (partial rank-step out) start))
            result (d/q '[:find ?t ?v ?r :in $ % :where (rank ?t ?v ?r)]
                        rows pagerank)
            actual (group-by first result)]
        (is (= (* 21 (count out)) (count result)))
        (doseq [[t ranks] (map-indexed vector expected)]
          (let [scores (into {} (map (fn [[_ v r]] [v r])) (actual t))]
            (is (= (set (keys ranks)) (set (keys scores))))
            (is (close? 1.0 (reduce + (vals scores))))
            (doseq [[v r] ranks]
              (is (close? r (scores v)) (str "vertex " v " at " t)))))
        (is (close? (get (last expected) 1)
                    (d/q '[:find ?r . :in $ % :where (rank 20 1 ?r)]
                         rows pagerank))))))
  (is (empty? (d/q '[:find ?r :in $ % :where (rank 20 1 ?r)] [] pagerank))))

(deftest native-pagerank
  (let [schema {:node/id {:db/valueType :db.type/long}
                :edge/to {:db/valueType :db.type/ref
                          :db/cardinality :db.cardinality/many}}
        out    {1 #{2} 2 #{1 3} 3 #{} 4 #{}}
        start  (zipmap (keys out) (repeat 0.25))
        states (vec (take 21 (iterate (partial rank-step out) start)))]
    (with-open [conn (d/create-conn nil schema {:background-sampling? false})]
      (d/transact! conn [{:db/id 1 :node/id 1 :edge/to [2]}
                         {:db/id 2 :node/id 2 :edge/to [1 3]}
                         {:db/id 3 :node/id 3}
                         {:db/id 4 :node/id 4}])
      (let [result (d/q '[:find ?t ?v ?r :in $ % :where (rank ?t ?v ?r)]
                        @conn pagerank)]
        (is (= 84 (count result)))
        (doseq [[t v r] result]
          (is (close? (get-in states [t v]) r)))))))

(deftest compiled-pagerank
  (let [schema {:edge/to {:db/valueType :db.type/ref
                          :db/cardinality :db.cardinality/many}}
        rows   (mapv (fn [i]
                       {:db/id   (inc i)
                        :node/id (inc i)
                        :edge/to (mapv #(inc (mod (+ i %) 256)) (range 24))})
                     (range 256))
        runs   (volatile! [])
        q      '[:find ?t ?v ?r :in $ % :where (rank ?t ?v ?r)]]
    (with-open [conn (d/create-conn nil schema {:background-sampling? false})]
      ;; This edge has no rank. The missing key must skip the contribution.
      (d/transact! conn (conj rows {:db/id 300 :edge/to [1]}))
      (binding [query/*cache?* false
                edge/*observe-join* (fn [run _] (vswap! runs conj run))]
        (let [expected (binding [edge/*compile-joins?* false]
                         (d/q q @conn pagerank))]
          (is (empty? @runs))
          (is (= expected (d/q q @conn pagerank)))
          (is (= 20 (count @runs)))
          (is (every? #(identical? (first @runs) %) @runs)))
        (testing "a selective first join reverses the second probe order"
          ;; Only 24 edges survive the first rank lookup. Degree has 257
          ;; rows, so the ordinary second join drives from degree instead.
          (d/transact! conn (mapv (fn [i] [:db/retract i :node/id i])
                                  (range 2 257)))
          (vreset! runs [])
          (is (= (binding [edge/*compile-joins?* false]
                   (d/q q @conn pagerank))
                 (d/q q @conn pagerank)))
          (is (= 19 (count @runs))))))))

(def ^:private bounded
  '[[(state [?n] ?t ?x) [(ground 0) ?t] [(ground 1) ?x]]
    [(total [?n] ?t (sum ?x)) (state ?n ?t ?x)]
    [(state [?n] ?next ?x)
     (total ?n ?t ?x) [(< ?t ?n)] [(+ ?t 1) ?next]]])

(defn- observed-query
  [query & args]
  (let [trace (volatile! [])
        watch (fn [_ history carry]
                (vswap! trace conj [(count history) (set (keys carry))]))]
    (binding [round/*observe-round* watch]
      [(apply d/q query args) @trace])))

(deftest retained-rounds
  (doseq [[query inputs sizes]
          [['[:find ?x :in % :where (state 4 4 ?x)]
            [] [0 0 0 0 1]]
           ['[:find ?x :in % :where (state 4 1 ?x)]
            [] [0 1 1 1 1]]
           ['[:find ?x :in % :where (state 4 5 ?x)]
            [] [0 0 0 0 0]]
           ['[:find ?t ?x :in % [?t ...] :where (state 4 ?t ?x)]
            [[1 3 3 8]] [0 1 1 2 2]]
           ['[:find ?t ?x :in % :where (state 4 ?t ?x)]
            [] [1 2 3 4 5]]
           ['[:find ?x :in % :where (state 4 _ ?x)]
            [] [1 2 3 4 5]]
           ['[:find ?x :in % ?n :where (total ?n ?n ?x)]
            [4] [0 0 0 0 1]]]]
    (let [[result trace] (apply observed-query query bounded inputs)]
      (is (= (binding [rules/*keep-temporal-intermediates* true]
               (apply d/q query bounded inputs))
             result))
      (is (= sizes (mapv first trace)))
      (is (= (repeat 4 '#{total}) (map second (butlast trace)))))))

(deftest invariant-counts-per-run
  (let [nodes [[1 :node/id 1] [2 :node/id 2]]
        query '[:find ?v ?r :in $ % :where (rank 20 ?v ?r)]]
    (doseq [data [nodes (conj nodes [1 :edge/to 2])]]
      (let [[scores trace] (observed-query query data pagerank)]
        (is (= (binding [rules/*keep-temporal-intermediates* true]
                 (d/q query data pagerank))
               scores))
        (is (= (repeat 20 [0 '#{size degree incoming dangling}])
               (butlast trace)))
        (is (= [2 #{}] (last trace)))))))

(deftest dependent-counts-stay-in-the-loop
  (let [program '[[(state ?t ?x) [(ground 0) ?t] [(ground 1) ?x]]
                  [(matches [?x] (count ?v)) [?v :value ?x]]
                  [(total ?t (sum ?n)) (state ?t ?x) (matches ?x ?n)]
                  [(state ?next ?x)
                   (total ?t ?x) [(< ?t 3)] [(inc ?t) ?next]]]
        data    [[1 :value 1] [2 :value 1] [3 :value 2]]
        [result trace]
        (observed-query '[:find ?t ?x :in $ % :where (state ?t ?x)]
                        data program)]
    (is (= #{[0 1] [1 2] [2 1] [3 2]} result))
    (is (= (repeat 3 '#{total}) (map second (butlast trace))))))

(deftest invariant-count-arity
  (let [program '[[(degree ?v (count ?w)) [?v :edge/to ?w]]
                  [(state ?t ?x) [(ground 0) ?t] [(ground 1) ?x]]
                  [(total ?t (sum ?x)) (state ?t ?x) (degree ?x)]
                  [(state ?next ?x)
                   (total ?t ?x) [(< ?t 3)] [(inc ?t) ?next]]]]
    (doseq [keep? [true false]]
      (binding [rules/*keep-temporal-intermediates* keep?]
        (is (thrown-with-msg? clojure.lang.ExceptionInfo
                              #"Arity mismatch for aggregate rule degree"
                              (d/q '[:find ?t ?x :in $ % :where (state ?t ?x)]
                                   [[1 :edge/to 2]] program)))))))

(deftest source-specific-counts
  (let [program '[[(size (count ?v)) [?v :value _]]
                  [(state ?t ?x) [(ground 0) ?t] [(ground 0) ?x]]
                  [(total ?t (sum ?n))
                   (state ?t ?x) (size ?a) ($b size ?b) [(+ ?a ?b ?x) ?n]]
                  [(state ?next ?x)
                   (total ?t ?x) [(< ?t 3)] [(inc ?t) ?next]]]
        [result trace]
        (observed-query '[:find ?x :in $ $b % :where (state 3 ?x)]
                        [[1 :value 1]] [[1 :value 1] [2 :value 1]] program)]
    (is (= #{[9]} result))
    (is (= (repeat 3 '#{total}) (map second (butlast trace))))))

(deftest required-round-bound
  (doseq [n [0 1 5]]
    (is (= (set (for [i (range (inc n))] [i 1]))
           (d/q '[:find ?t ?x :in % ?n :where (state ?n ?t ?x)] bounded n)))
    (is (= #{[1]}
           (d/q '[:find ?x :in % ?n :where (total ?n ?n ?x)] bounded n))))
  (doseq [n [-1 1.5 nil]]
    (is (thrown? clojure.lang.ExceptionInfo
                 (d/q '[:find ?x :in % ?n :where (state ?n 1 ?x)] bounded n))))
  (is (thrown? clojure.lang.ExceptionInfo
               (d/q '[:find ?x :in % [?n ...] :where (state ?n 1 ?x)]
                    bounded [1 2])))
  (is (= :query/timeout
         (try
           (d/q (conj '[:find ?t :in % :where (state 10000000 ?t 1)]
                      :timeout 50)
                bounded)
           (catch clojure.lang.ExceptionInfo e (:type (ex-data e)))))))

(deftest same-and-previous-call-to-one-predicate
  (let [program '[[(state ?t ?x) [(ground 0) ?t] [(ground 1) ?x]]
                  [(state ?next ?x)
                   (total ?t ?x) [(inc ?t) ?next] [(< ?t 5)]]
                  [(total ?t (sum ?x) :with ?id)
                   (state ?t ?x) [(ground :now) ?id]]
                  [(total ?next (sum ?prev) :with ?source)
                   (state ?t ?prev) (state ?next ?current)
                   [(< ?t 5)] [(inc ?t) ?next] [(ground :previous) ?source]]]]
    (is (= #{[0 1] [1 1] [2 2] [3 3] [4 5] [5 8]}
           (d/q '[:find ?t ?x :in % :where (state ?t ?x)] program)))
    (is (= #{[0 1] [1 2] [2 3] [3 5] [4 8] [5 13]}
           (d/q '[:find ?t ?x :in % :where (total ?t ?x)] program)))
    (is (= #{[2 2] [5 8]}
           (d/q '[:find ?t ?x :in % [?t ...] :where (state ?t ?x)]
                program [2 5])))))

(deftest direct-aggregate-recursion
  (let [program '[[(total ?t (sum ?x)) [(ground 0) ?t] [(ground 2) ?x]]
                  [(total ?next (sum ?new))
                   (total ?t ?x) [(+ 1 ?t) ?next]
                   [(* 2 ?x) ?new] [(< ?t 3)]]]]
    (is (= #{[0 2] [1 4] [2 8] [3 16]}
           (d/q '[:find ?t ?x :in % :where (total ?t ?x)] program)))
    (is (= #{[2]} (d/q '[:find ?t :in % :where (total ?t 8)] program)))))

(deftest zero-updates-skip-unused-aggregates
  (let [program '[[(state ?t ?x) [(ground 0) ?t] [(ground 0) ?x]]
                  [(total ?t (sum ?v)) (state ?t ?x) [(/ 1 ?x) ?v]]
                  [(state ?next ?x)
                   (total ?t ?x) [(< ?t 0)] [(inc ?t) ?next]]]]
    (is (= #{[0 0]} (d/q '[:find ?t ?x :in % :where (state ?t ?x)] program)))
    (is (thrown? ArithmeticException
                 (d/q '[:find ?x :in % :where (total 0 ?x)] program)))))

(deftest reject-invalid-rounds-before-execution
  (let [seed  '[(state ?t ?x) [(ground 0) ?t] [(ground 1) ?x]]
        total '[(total ?t (sum ?x)) (state ?t ?x)]
        step  '[(state ?n ?y) (total ?t ?y) [(< ?t 2)] [(inc ?t) ?n]]]
    (doseq [program
            [[total step]
             [(assoc seed 1 '[(ground 1) ?t]) total step]
             [seed total (assoc step 2 '[(< ?t -1)])]
             [seed total (assoc step 2 '[(< ?t ?unbound)])]
             [seed total (assoc step 2 '[(<= ?t 2)])]
             [seed total (assoc step 3 '[(+ ?t 2) ?n])]
             [seed total (assoc step 3 '[(inc ?y) ?n])]
             [seed total step (assoc step 2 '[(< ?t 3)])]
             [seed total (conj step '(not (state ?t ?y)))]
             [seed total (conj step '(total ?n ?other))]
             [seed total (conj step '(total ?t ?y ?extra))]
             [seed total '[(state ?t ?x) (total ?t ?x)]]]]
      (is (thrown-with-msg? clojure.lang.ExceptionInfo
                            #"Invalid bounded aggregate recursion"
                            (rules/parse-rules program))
          (pr-str program)))))

(def ^:private nearest
  '[[(seed ?t ?k ?c)
     [(ground 0) ?t] [(ground [[0 0.0] [1 10.0]]) [[?k ?c]]]]
    [(score ?t ?id ?k ?sq)
     (seed ?t ?k ?c) [?id :v ?v]
     [(- ?v ?c) ?diff] [(* ?diff ?diff) ?sq]]
    [(means ?t ?k (avg ?v) :with ?id)
     (score ?t ?id 0 ?a) (score ?t ?id 1 ?b)
     [(< ?b ?a) ?right] [(get {false 0 true 1} ?right) ?k]
     [?id :v ?v]]
    [(seed ?next ?k ?v)
     (means ?t ?k ?v) [(< ?t 2)] [(inc ?t) ?next]]])

(deftest paired-scalar-rule
  (let [means '[:find ?t ?k ?v :in $ % :where (means ?t ?k ?v)]
        score '[:find ?k ?s :in $ % :where (score 0 3 ?k ?s)]
        opts  {:background-sampling? false}]
    (with-open [conn (d/create-conn nil {} opts)]
      (d/transact! conn [{:db/id 1 :v 1} {:db/id 2 :v 1} {:db/id 3 :v 5}])
      (testing "ties, identical points, then a missing center"
        (is (= #{[0 0 (double (/ 7 3))]} (d/q means @conn nearest)))
        (is (= #{[0 25.0] [1 25.0]} (d/q score @conn nearest))))
      (testing "a third, unrequested score must still be evaluated"
        (let [extra '[(ground [[0 0.0] [1 10.0] [2 :bad]]) [[?k ?c]]]]
          (is (thrown? ClassCastException
                       (d/q means @conn (assoc-in nearest [0 2] extra))))))
      (d/transact! conn [{:db/id 4 :v 9}])
      (testing "all rounds agree with materialized scores"
        (binding [query/*cache?* false]
          (is (= (binding [rules/*keep-temporal-intermediates* true]
                   (d/q means @conn nearest))
                 (d/q means @conn nearest))))))
    (with-open [conn (d/create-conn nil {:v {:db/cardinality
                                             :db.cardinality/many}} opts)]
      (d/transact! conn [{:db/id 1 :v [1 9]}])
      (testing "an entity can contribute independent scores and values"
        (is (= #{[0 0 5.0] [0 1 5.0] [1 0 5.0]}
               (d/q means @conn nearest)))))))

(deftest native-edge-contribution-keys
  (let [schema  {:edge {:db/valueType :db.type/ref}
                 :weight {:db/valueType :db.type/long
                          :db/cardinality :db.cardinality/many}}
        program '[[(state ?t ?s ?r)
                   [?s :weight ?r] [(ground 0) ?t]]
                  [(parts ?t ?d (count ?q) :with ?s)
                   (state ?t ?s ?r) [?s :edge ?d] [(* ?r 0) ?q]]
                  [(parts ?t ?d (count ?q) :with ?s)
                   (state ?t ?d ?v) [(ground :zero) ?s] [(ground 0) ?q]]
                  [(state ?next ?s ?r)
                   (parts ?t ?s ?r) [(< ?t 1)] [(inc ?t) ?next]]]
        query   '[:find ?n . :in $ % :where (parts 0 2 ?n)]]
    (with-open [conn (d/create-conn nil schema {:background-sampling? false})]
      (d/transact! conn [{:db/id 1 :edge 2 :weight [7]}
                         {:db/id 2 :edge 2 :weight [8]}])
      (is (= 3 (d/q query @conn program)))
      (testing "a second weight for one source cannot double its contribution"
        (d/transact! conn [[:db/add 1 :weight 9]])
        (is (= 3 (d/q query @conn program))))
      (testing "a numeric witness can overlap the edge branch"
        (is (= 2 (d/q query @conn
                      (assoc-in program [2 2] '[(ground 1) ?s]))))))))

(deftest compiled-edge-weights
  (let [schema  {:edge {:db/valueType :db.type/ref
                        :db/cardinality :db.cardinality/many}
                 :weight {:db/cardinality :db.cardinality/many}}
        program '[[(state ?t ?s ?x)
                   [?s :weight ?x] [(ground 0) ?t]]
                  [(mix ?t ?dst (sum ?part) :with ?s)
                   (state ?t ?s ?x)
                   [?s :edge ?dst]
                   [(+ ?x 1) ?y]
                   [(/ ?y 3) ?part]]
                  [(state ?next ?s ?x)
                   (mix ?t ?s ?x) [(< ?t 8)] [(inc ?t) ?next]]]
        q       '[:find ?t ?s ?x :in $ % :where (state ?t ?s ?x)]
        rows    (mapv (fn [i]
                        {:db/id i :weight [1]
                         :edge (mapv #(inc (mod (+ i %) 256)) (range 32))})
                      (range 1 257))
        runs    (volatile! [])]
    (with-open [conn (d/create-conn nil schema {:background-sampling? false})]
      (d/transact! conn rows)
      (binding [query/*cache?* false
                edge/*observe-join* (fn [_ n] (vswap! runs conj n))]
        (let [expected (binding [edge/*compile-joins?* false]
                         (d/q q @conn program))]
          (is (= expected (d/q q @conn program)))
          (is (contains? expected [1 1 64/3]))
          (is (= (repeat 8 8192) @runs)))
        (testing "duplicate source keys prevent fusion in the first round"
          (d/transact! conn [[:db/add 1 :weight 2]])
          (vreset! runs [])
          (is (= (binding [edge/*compile-joins?* false]
                   (d/q q @conn program))
                 (d/q q @conn program)))
          (is (= 7 (count @runs))))))))

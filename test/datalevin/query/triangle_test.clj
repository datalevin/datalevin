(ns datalevin.query.triangle-test
  (:require
   [clojure.test :refer [deftest is testing use-fixtures]]
   [datalevin.core :as d]
   [datalevin.query :as q]
   [datalevin.query.execute.triangle :as triangle]
   [datalevin.query.execute.triangle-index :as index]
   [datalevin.test.core :refer [db-fixture]]
   [datalevin.timeout :as timeout])
  (:import
   [java.util Random]))

(use-fixtures :each db-fixture)

(def ^:private transitive
  '[:find (count ?a) :with ?b ?c :in $edges :where
    [$edges ?a ?b] [$edges ?b ?c] [$edges ?a ?c]])

(def ^:private cyclic
  '[:find (count ?c) . :with ?a ?b :in $edges :where
    [$edges ?c ?a] [$edges ?b ?c] [$edges ?a ?b]])

(def ^:private cycle-rows
  '[:find ?c ?b ?a :in $edges :where
    [$edges ?c ?a] [$edges ?b ?c] [$edges ?a ?b]])

(def ^:private transitive-rows
  '[:find ?c ?a ?b :in $edges :where
    [$edges ?a ?c] [$edges ?b ?c] [$edges ?a ?b]])

(defn- pad [edges]
  (into (vec edges) (for [i (range 256)] [(+ 1000 i) (+ 2000 i)])))

(defn- ordinary [form rows]
  (binding [triangle/*enabled?* false
            q/*cache?*          false]
    (d/q form rows)))

(deftest enumerate-directed-triples
  (let [edges (pad [[1 2] [2 3] [3 1] [1 3] [1 2] [-1 -1]])
        rows  (mapv object-array edges)]
    (doseq [[query kind expected]
            [[cycle-rows :cycle #{[3 2 1] [1 3 2] [2 1 3] [-1 -1 -1]}]
             [transitive-rows :transitive #{[3 1 2] [-1 -1 -1]}]]]
      (let [plan (d/explain {:run? true} query rows)]
        (is (= expected (:result plan) (ordinary query rows) (d/q query rows)))
        (is (= :triangle-join (get-in plan [:executed-plan-alternative :kind])))
        (is (= kind (get-in plan [:plan :orientation])))
        (is (= (count expected) (get-in plan [:plan :triangles])))
        (is (nil? (:fused-aggregation plan)))))
    (let [query (into cycle-rows '[:order-by [0 :asc] :offset 1 :limit 2])]
      (is (= (ordinary query edges) (d/q query edges))))
    (let [query (into transitive-rows '[:keys c a b])]
      (is (= (set (ordinary query edges)) (set (d/q query edges)))))
    (is (empty? (d/q cycle-rows (pad []))))))

(deftest enumerate-compared-with-binary-joins
  (doseq [seed (range 5)]
    (let [rng   (Random. seed)
          edges (vec (repeatedly 300
                                 #(vector (.nextInt rng 35)
                                          (.nextInt rng 35))))]
      (doseq [form [cycle-rows transitive-rows
                    '[:find ?x ?z ?y :in $r :where
                      [$r ?z ?y] [$r ?x ?y] [$r ?x ?z]]]]
        (let [plan (d/explain {:run? true} form edges)]
          (is (= :triangle-join (get-in plan [:plan :operator])))
          (is (= (ordinary form edges) (:result plan))))))))

(deftest enumeration-fallback
  (let [edges (pad [[1 2] [2 3] [3 1]])]
    (doseq [[form data]
            [[cycle-rows (subvec edges 0 3)]
             [cycle-rows (conj edges [:a :b] [:b :c] [:c :a])]
             [(into cycle-rows '[[(odd? ?a)]]) edges]
             ['[:find ?a ?c :in $r :where
                [$r ?a ?b] [$r ?b ?c] [$r ?c ?a]] edges]]]
      (let [plan (d/explain {:run? true} form data)]
        (is (not= :triangle-join (get-in plan [:executed-plan-alternative
                                               :kind])))
        (is (= (ordinary form data) (:result plan)))))))

(deftest filtered-relation-triangles
  (let [edges (pad [[1 2] [2 3] [3 1] [1 2] [2 2]])
        form  (conj cycle-rows '[(< ?a ?b)] '[(< ?a ?c)])
        plan  (d/explain {:run? true} form edges)]
    (is (= :triangle-join (get-in plan [:plan :operator])))
    (is (= #{[3 2 1]} (ordinary form edges) (:result plan)))
    (is (= 4 (get-in plan [:plan :triangles])))
    (is (= 1 (get-in plan [:plan :retained-tuples])))
    (doseq [form [(conj cyclic '[(not= ?a ?c)])
                  (conj cyclic '[(< ?b 0)])
                  (conj cycle-rows '[(>= ?a 2)])]]
      (let [plan (d/explain {:run? true} form edges)]
        (is (= :triangle-join (get-in plan [:plan :operator])))
        (is (= (ordinary form edges) (:result plan)))))
    (let [form '[:find ?a ?b ?c ?x ?y :in $edges $labels :where
                 [$edges ?c ?a] [$edges ?a ?b] [$edges ?b ?c]
                 [$labels ?x ?y]]
          plan (d/explain {:run? true} form edges [[8 9]])]
      (is (not= :triangle-join (get-in plan [:plan :operator])))
      (is (= 4 (count (:result plan)))))
    (let [form '[:find ?a ?label :in $edges $labels :where
                 [$labels ?c ?label] [$edges ?c ?a]
                 [$edges ?a ?b] [$edges ?b ?c] [(< ?a ?b)]]
          tags [[3 "one"] [3 "two"] [3 "two"]]
          plan (d/explain {:run? true} form edges tags)]
      (is (= :triangle-join (get-in plan [:plan :operator])))
      (is (= #{[1 "one"] [1 "two"]} (:result plan)
             (binding [triangle/*enabled?* false]
               (d/q form edges tags)))))))

(deftest directed-triples
  (let [edges (pad [[5 1] [1 -2] [5 -2] [5 -2] [-2 5]
                    [Long/MAX_VALUE Long/MAX_VALUE]])]
    (doseq [[form kind answer] [[transitive :transitive [[2]]]
                                [cyclic :cycle 4]]]
      (let [plan (d/explain {:run? true} form edges)]
        (is (= answer (ordinary form edges) (d/q form edges)))
        (is (= :triangle-count
               (get-in plan [:executed-plan-alternative :kind])))
        (is (= kind (get-in plan [:fused-aggregation :orientation])))
        (is (= 261 (get-in plan [:fused-aggregation :edge-count])))))
    (testing "HAVING and limit see the final aggregate"
      (let [form (into transitive '[:having [(> (count ?a) 2)] :limit 1])]
        (is (= [] (ordinary form edges) (d/q form edges))))))
  (testing "a missing match preserves empty aggregate semantics"
    (let [edges (pad [])]
      (is (empty? (d/q transitive edges)))
      (is (nil? (d/q cyclic edges))))))

(deftest compare-with-ordinary-joins
  (doseq [seed (range 5)]
    (let [rng   (Random. seed)
          edges (vec (repeatedly 300
                                 #(vector (.nextInt rng 52)
                                          (.nextInt rng 52))))]
      (doseq [form [cyclic transitive
                    '[:find (count ?z) :with ?x ?y :in $r :where
                      [$r ?z ?y] [$r ?x ?y] [$r ?x ?z]]]]
        (let [plan (d/explain {:run? true} form edges)]
          (is (= :triangle-count (get-in plan [:fused-aggregation :operator])))
          (is (= (ordinary form edges) (d/q form edges))))))))

(deftest high-fanout-hub
  ;; Every negative ID reaches every positive ID through zero. Only the
  ;; diagonal closes, so 4,194,304 paths contribute 2,048 triples.
  (let [edges (into [] (mapcat (fn [i] [[(- i) 0] [0 i] [(- i) i]]))
                    (range 1 2049))
        plan  (d/explain {:run? true} transitive (mapv object-array edges))]
    (is (= :triangle-count (get-in plan [:fused-aggregation :operator])))
    (is (= (set (map (fn [i] [i (- i) 0]) (range 1 2049)))
           (d/q transitive-rows edges)))
    (is (= [[2048]] (:result plan)))))

(deftest sources-and-bindings
  (let [data  (pad [[1 2] [2 3] [1 3]])
        other (pad [[2 4]])
        form  '[:find (count ?a) :with ?b ?c :in $r $s :where
                [$r ?a ?b] [$s ?b ?c] [$r ?a ?c]]
        plan  (d/explain {:run? true} form data other)]
    (is (= :triangle-count (get-in plan [:plan :operator])))
    (is (empty? (:result plan)))
    (let [rows '[:find ?c ?b ?a :in $r $s :where
                 [$r ?a ?b] [$s ?b ?c] [$r ?a ?c]]
          plan (d/explain {:run? true} rows data other)]
      (is (= :triangle-join (get-in plan [:plan :operator])))
      (is (empty? (:result plan))))
    (testing "a prepared query uses the relation supplied on each call"
      (with-open [conn (d/create-conn nil)]
        (let [query '[:find (count ?a) :with ?b ?c :in $ $r :where
                      [$r ?a ?b] [$r ?b ?c] [$r ?a ?c]]
              read! (d/prepare-q @conn query)]
          (is (= [[1]] (read! [data])))
          (is (empty? (read! [other])))
          (is (= [[2]] (read! [(conj data [1 4] [2 4])]))))
        (let [query '[:find ?b ?c ?a :in $ $r :where
                      [$r ?a ?b] [$r ?b ?c] [$r ?c ?a]]
              read! (d/prepare-q @conn query)]
          (is (empty? (read! [data])))
          (is (= #{[2 3 1] [3 1 2] [1 2 3]} (read! [(conj data [3 1])])))
          (is (empty? (read! [other]))))))))

(deftest different-relations
  (let [ab (pad [[1 2] [1 2] [4 4]])
        bc (pad [[2 3] [4 4]])
        ca (pad [[3 1] [4 4] [3 1]])
        q  '[:find ?c ?a ?b :in $ab $bc $ca :where
             [$bc ?b ?c] [$ab ?a ?b] [$ca ?c ?a]]
        p  (d/explain {:run? true} q ab bc ca)]
    (is (= :triangle-join (get-in p [:plan :operator])))
    (is (= #{[3 1 2] [4 4 4]} (:result p)))
    (is (= (:result p)
           (binding [triangle/*enabled?* false] (d/q q ab bc ca))))
    (let [p (d/explain {:run? true} q ab bc (conj ca [:a :b]))]
      (is (not= :triangle-join (get-in p [:executed-plan-alternative :kind])))
      (is (= #{[3 1 2] [4 4 4]} (:result p))))))

(def ^:private many-ref
  {:db/valueType :db.type/ref :db/cardinality :db.cardinality/many})

(def ^:private db-cycle
  '[:find ?c ?a ?b :where
    [?b :r/bc ?c] [?c :r/ca ?a] [?a :r/ab ?b]])

(def ^:private db-transitive
  '[:find ?c ?a ?b :where
    [?a :r/ac ?c] [?b :r/bc ?c] [?a :r/ab ?b]])

(defn- check-access [db form access]
  (let [expected (ordinary form db)]
    (doseq [mode [nil :hash :postings]]
      (binding [index/*access* mode
                q/*cache?*     false]
        (let [p (d/explain {:run? true} form db)]
          (is (= (or mode access) (get-in p [:plan :access])))
          (is (= expected (d/q form db))))))))

(deftest indexed-triangles
  (with-open [conn (d/create-conn nil {:r/ab {:db/valueType :db.type/ref}
                                       :r/bc many-ref
                                       :r/ca many-ref
                                       :r/ac many-ref
                                       :r/n  {:db/valueType :db.type/long}})]
    (d/transact! conn
                 (mapv (fn [i]
                         {:db/id i :r/ab i :r/n i
                          :r/bc [i (+ i 1)] :r/ca [i 1]
                          :r/ac [i (+ i 2)]})
                       (range 1 301)))
    (let [db @conn]
      (is (= 300 (count (ordinary db-transitive db))))
      (check-access db db-transitive :postings)
      (check-access db db-cycle :postings)
      (check-access db '[:find (count ?a) . :with ?b ?c :where
                         [?a :r/ab ?b] [?b :r/bc ?c] [?c :r/ca ?a]]
                    :postings)
      (check-access db '[:find ?b ?c ?a :where
                         [?a :r/bc ?b] [?b :r/bc ?c] [?a :r/bc ?c]]
                    :hash)
      (doseq [form [(into db-cycle '[[(odd? ?a)]])
                    (assoc db-cycle 7 '[?a :r/n ?b])
                    '[:find ?a ?b :where
                      [?a :r/ab ?b] [?b :r/bc ?c] [?c :r/ca ?a]]]]
        (let [p (d/explain {:run? true} form db)]
          (is (not= :triangle-join (get-in p [:plan :operator])))
          (is (= (ordinary form db) (:result p))))))))

(deftest indexed-random-graphs
  (with-open [conn (d/create-conn nil {:r/ab many-ref :r/bc many-ref
                                       :r/ca many-ref :r/ac many-ref})]
    (let [rng (Random. 42)]
      (d/transact! conn (vec (for [attr [:r/ab :r/bc :r/ca :r/ac]
                                   _    (range 400)]
                               [:db/add (inc (.nextInt rng 48)) attr
                                (inc (.nextInt rng 48))]))))
    (doseq [form [db-transitive db-cycle
                  '[:find (count ?b) :with ?a ?c :where
                    [?c :r/ca ?a] [?b :r/bc ?c] [?a :r/ab ?b]]
                  '[:find ?a ?c ?b :where
                    [?b :r/ab ?c] [?a :r/ab ?b] [?c :r/ab ?a]
                    :order-by [0 :asc 1 :asc 2 :asc] :offset 2 :limit 10]]]
      (check-access @conn form :hash))))

(deftest indexed-subgraphs
  (with-open [conn (d/create-conn nil {:r/link many-ref
                                       :r/parent {:db/valueType :db.type/ref}
                                       :r/tag {:db/valueType :db.type/long
                                               :db/cardinality
                                               :db.cardinality/many}})]
    (d/transact! conn
                 (mapv (fn [i]
                         (let [j (inc (mod i 300))]
                           {:db/id    i
                            :r/link   [i j (inc (mod j 300))]
                            :r/parent j
                            :r/tag    [i (mod i 2)]}))
                       (range 1 301)))
    (let [db     @conn
          edges  '[[?a :r/link ?b] [?b :r/link ?c] [?a :r/link ?c]]
          rows   (into '[:find ?c ?a ?b :where] edges)
          branch (into '[:find ?name ?a :where
                         [?p :r/tag ?name] [?b :r/parent ?p]] edges)
          countq (into '[:find ?a (count ?name) :with ?c :where
                         [?b :r/tag ?name]] edges)]
      (doseq [form [(conj rows '[(< ?a ?c)])
                    (conj rows '[?b :r/tag 1])
                    branch
                    (conj branch '[(> ?name 2)])
                    (into branch '[[(< ?a ?b)] :order-by [0 :asc 1 :desc]
                                   :offset 2 :limit 10])
                    (conj countq '[(< ?b ?c)])]]
        (check-access db form :hash))
      (testing "a selective seed and non-tree residuals keep ordinary joins"
        (doseq [form [(conj rows '[?b :r/tag 183])
                      (conj rows '[?b :r/parent ?a])
                      (conj rows '[?a :r/parent ?p] '[?p :r/parent ?b])]]
          (let [p (d/explain {:run? true} form db)]
            (is (not= :triangle-join (get-in p [:plan :operator])))
            (is (= (ordinary form db) (:result p)))))))))

(deftest indexed-snapshot-and-fallback
  (let [form '[:find ?a ?b ?c :where
               [?a :r/link ?b] [?b :r/link ?c] [?c :r/link ?a]]
        rows (mapv (fn [i] {:db/id i :r/link [i]}) (range 1 301))]
    (with-open [conn (d/create-conn nil {:r/link many-ref})]
      (d/transact! conn (subvec rows 0 3))
      (is (not= :triangle-join (get-in (d/explain {} form @conn)
                                       [:plan :operator])))
      (d/transact! conn (subvec rows 3))
      (let [read! (d/prepare-q @conn form)]
        (is (= 300 (count (read! []))))
        (d/with-transaction [tx conn]
          (d/transact! tx [[:db/retract 1 :r/link 1]])
          (let [p (d/explain {:run? true} form @tx)]
            (is (not= :triangle-join (get-in p [:plan :operator])))
            (is (= 299 (count (:result p)))))
          (d/abort-transact tx))
        (is (= 300 (count (read! []))))
        (d/transact! conn [[:db/retract 2 :r/link 2]])
        (is (= 299 (count (read! []))))))
    (with-open [conn (d/create-conn nil {:r/link {:db/valueType :db.type/ref}})]
      (d/transact! conn (mapv #(assoc % :r/link (:db/id %)) rows))
      (let [p (d/explain {:run? true} form @conn)]
        (is (not= :triangle-join (get-in p [:plan :operator])))
        (is (= 300 (count (:result p))))))))

(deftest ordinary-fallback
  (let [data (pad [[1 2] [2 3] [1 3] [1 4] [2 4]])]
    (doseq [[form rows]
            [[transitive (subvec data 0 5)]
             [transitive (conj data [:other :node])]
             [transitive (conj data [8 9 10])]
             [(into transitive '[[(< ?b ?c)]]) data]
             ['[:find (count ?a) :with ?b :in $r :where
                [$r ?a ?b] [$r ?b ?c] [$r ?a ?c]] data]
             ['[:find (count ?a) :with ?b ?c :in $r :where
                [$r ?a ?b] [$r ?b ?a] [$r ?a ?c]] data]
             [(assoc transitive 1 '(count-distinct ?a)) data]]]
      (let [plan (d/explain {:run? true} form rows)]
        (is (nil? (:fused-aggregation plan)))
        (is (= (ordinary form rows) (d/q form rows)))))))

(deftest shared-selection
  (with-open [conn (d/create-conn nil {:e/a {:db/valueType :db.type/long}
                                       :e/b {:db/valueType :db.type/long}})]
    (d/transact! conn (mapv (fn [[a b]] {:e/a a :e/b b})
                             (pad [[1 2] [2 3] [1 3] [2 4] [1 4] [1 4]])))
    (let [query '[:find ?x ?y :in $ ?limit :where
                  [?e :e/a ?x] [?e :e/b ?y] [(< ?y ?limit)]]
          edges (list 'q query '$ 3000)
          form  (into '[:find (count ?a) :with ?b ?c :in $ :where]
                      [[edges '[[?a ?b]]] [edges '[[?b ?c]]]
                       [edges '[[?a ?c]]]])
          plan  (d/explain {:run? true} form @conn)]
      (is (= [{:rows 261 :consumers 3}] (:shared-independent-relations plan)))
      (is (= :triangle-count (get-in plan [:fused-aggregation :operator])))
      (is (= [[2]] (:result plan) (ordinary form @conn) (d/q form @conn)))
      (let [form (into '[:find ?c ?a ?b :in $ :where] (take-last 3 form))
            plan (d/explain {:run? true} form @conn)]
        (is (= :triangle-join (get-in plan [:executed-plan-alternative :kind])))
        (is (= #{[3 1 2] [4 1 2]} (ordinary form @conn) (:result plan))))
      (testing "an empty shared selection produces no group"
        (let [none (list 'q query '$ 0)
              form (into '[:find (count ?a) :with ?b ?c :in $ :where]
                         [[none '[[?a ?b]]] [none '[[?b ?c]]]
                          [none '[[?a ?c]]]])]
          (is (empty? (d/q form @conn))))))))

(deftest checks-query-deadline
  (is (thrown-with-msg?
        clojure.lang.ExceptionInfo #"too long"
        (binding [timeout/*deadline* 0]
          (triangle/execute {:sources {'$edges (pad [])}}
                            {:source '$edges :summary {}})))))

(def ^:private overlapping-cycles
  '[:find ?d ?b ?a ?c :in $r :where
    [$r ?c ?a] [$r ?b ?d] [$r ?b ?c] [$r ?a ?b] [$r ?d ?a]])

(deftest overlapping-relation-triangles
  (let [edges  (pad [[1 2] [2 3] [3 1] [2 4] [4 1] [4 1] [5 5]])
        query  overlapping-cycles
        plan   (d/explain {:run? true} query edges)
        countq (into '[:find (count ?c) . :with ?d ?a ?b :in $r]
                     (drop 7 query))]
    (is (true? (get-in plan [:plan :reuse?])))
    (is (= [7 7] (get-in plan [:plan :side-rows])))
    (is (= 9 (get-in plan [:plan :assignments])))
    (is (= (ordinary query edges) (:result plan)))
    (is (= 9 (ordinary countq edges) (d/q countq edges)))
    (is (nil? (d/q countq (pad []))))
    (is (empty? (d/q query (pad []))))
    (let [window (into query '[:order-by [0 :asc 1 :desc 2 :asc 3 :asc]
                               :offset 1 :limit 3])]
      (is (= (ordinary window edges) (d/q window edges))))
    (let [short (into '[:find ?a ?b ?c :in $r] (drop 7 query))
          plan  (d/explain {:run? true} short edges)]
      (is (nil? (get-in plan [:plan :shared-edge])))
      (is (= (ordinary short edges) (:result plan))))))

(deftest overlapping-distinct-relations
  (let [form '[:find ?c ?a ?d ?b :in $r $s :where
               [$r ?a ?b] [$r ?a ?c] [$r ?b ?c] [$s ?a ?d] [$s ?b ?d]]
        r    (pad [[1 2] [2 3] [1 3]])
        s    (pad [[1 4] [2 4] [2 4]])
        plan (d/explain {:run? true} form r s)]
    (is (false? (get-in plan [:plan :reuse?])))
    (is (= #{[3 1 4 2]} (:result plan)
           (binding [triangle/*enabled?* false] (d/q form r s))))
    (let [plan (d/explain {:run? true} form r (conj s [:x :y]))]
      (is (nil? (get-in plan [:plan :shared-edge])))
      (is (= #{[3 1 4 2]} (:result plan))))))

(deftest overlapping-indexed-triangles
  (with-open [conn (d/create-conn nil {:edge many-ref})]
    (let [rng (Random. 76)]
      (d/transact! conn
                   (vec (repeatedly 350
                                    #(vector :db/add (inc (.nextInt rng 37))
                                             :edge (inc (.nextInt rng 37)))))))
    (let [edges '[[?c :edge ?a] [?a :edge ?b] [?b :edge ?d]
                  [?b :edge ?c] [?a :edge ?d]]]
      (doseq [end ['[?a :edge ?d] '[?d :edge ?a]]
              head ['[:find ?a ?d ?b ?c :where]
                    '[:find (count ?d) . :with ?a ?b ?c :where]]]
        (let [form (into head (assoc edges 4 end))
              plan (d/explain {:run? true} form @conn)]
          (is (= (= '?d (first end)) (get-in plan [:plan :reuse?])))
          (check-access @conn form :hash))))))

(deftest restricted-vertex-domains
  (with-open [conn (d/create-conn nil {:edge many-ref
                                       :owner {:db/valueType :db.type/ref}
                                       :group {:db/valueType :db.type/long}
                                       :score {:db/valueType :db.type/long
                                               :db/cardinality
                                               :db.cardinality/many}})]
    (d/transact! conn
                 (mapv (fn [i]
                         {:db/id i :owner i :edge [i (inc (mod i 300))]
                          :group (mod i 2) :score [i (+ i 1000)]})
                       (range 1 301)))
    (let [edges  '[[?a :edge ?b] [?b :edge ?c] [?c :edge ?a]]
          query  (into '[:find ?c ?a ?b :where] edges)
          form   (conj query '[?b :group 1])
          rangeq (conj query '[?c :score ?s] '[(>= ?s 150)])
          countq (into '[:find (count ?b) . :with ?c ?a :where]
                       (conj edges '[?a :group 1]))]
      (doseq [[q sym n] [[form '?b 150] [rangeq '?c 300] [countq '?a 150]]]
        (let [plan (d/explain {:run? true} q @conn)]
          (is (= sym (get-in plan [:plan :domain-variable])))
          (is (= n (get-in plan [:plan :domain-size])))
          (is (= (ordinary q @conn) (:result plan)
                 (binding [triangle/*push-domains?* false] (d/q q @conn))))))
      (let [q '[:find ?b ?a ?c :where
                [?a :owner ?b] [?b :edge ?c] [?a :edge ?c] [?b :group 1]]
            p (d/explain {:run? true} q @conn)]
        (is (= :postings (get-in p [:plan :access])))
        (is (= '?b (get-in p [:plan :domain-variable])))
        (is (= 150 (get-in p [:plan :domain-size])))
        (is (= (ordinary q @conn) (:result p))))
      (let [read! (d/prepare-q @conn form)]
        (is (= 150 (count (read! []))))
        (d/transact! conn [[:db/add 1 :group 0]])
        (is (= 149 (count (read! [])))))
      (let [q (into '[:find ?s ?a ?b ?c :where]
                    (conj edges '[?c :score ?s] '[(>= ?s 150)]))
            p (d/explain {:run? true} q @conn)]
        (is (nil? (get-in p [:plan :domain-variable])))
        (is (= (ordinary q @conn) (:result p)))))))

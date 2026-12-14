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
    (is (= :generic-join (get-in plan [:plan :operator])))
    (is (= (count edges) (get-in plan [:plan :input-rows])))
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
      (is (= 3 (get-in plan [:plan :projected])))
      (is (= (ordinary short edges) (:result plan))))))

(deftest overlapping-distinct-relations
  (let [form '[:find ?c ?a ?d ?b :in $r $s :where
               [$r ?a ?b] [$r ?a ?c] [$r ?b ?c] [$s ?a ?d] [$s ?b ?d]]
        r    (pad [[1 2] [2 3] [1 3]])
        s    (pad [[1 4] [2 4] [2 4]])
        plan (d/explain {:run? true} form r s)]
    (is (= (+ (count r) (count s)) (get-in plan [:plan :input-rows])))
    (is (= #{[3 1 4 2]} (:result plan)
           (binding [triangle/*enabled?* false] (d/q form r s))))
    (let [plan (d/explain {:run? true} form r (conj s [:x :y]))]
      (is (nil? (get-in plan [:plan :assignments])))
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
          (is (= :ave (get-in plan [:plan :index])))
          (is (= (ordinary form @conn) (:result plan))))))))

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

(deftest filtered-overlapping-triangles
  (let [rows (pad [[1 2] [2 3] [3 1] [2 4] [4 1] [5 5]])
        form (conj overlapping-cycles '[(< ?a ?b)])
        plan (d/explain {:run? true} form rows)]
    (is (= :generic-join (get-in plan [:plan :operator])))
    (is (= '[[(< ?a ?b)]] (get-in plan [:plan :path-filters])))
    (is (= 6 (get-in plan [:plan :assignments])))
    (is (= (ordinary form rows) (:result plan)))
    (let [outside (conj overlapping-cycles '[(< ?c ?d)])
          p       (d/explain {:run? true} outside rows)]
      (is (= :generic-join (get-in p [:plan :operator])))
      (is (= (ordinary outside rows) (:result p)))))
  (with-open [conn (d/create-conn nil {:link many-ref
                                       :kind {:db/valueType :db.type/long}})]
    (d/transact! conn
                 (mapv (fn [i]
                         {:db/id i :link [i (inc (mod i 300))]
                          :kind (mod i 2)})
                       (range 1 301)))
    (let [db    @conn
          edges '[[?a :link ?b] [?c :link ?a] [?b :link ?c]
                  [?b :link ?d] [?d :link ?a]]
          head  '[:find (count ?b) . :with ?a ?c ?d :where]
          form  (into head (conj edges '[?b :kind 1]))
          plan  (d/explain {:run? true} form db)]
      (is (= '?b (get-in plan [:plan :domain-variable])))
      (is (= 150 (get-in plan [:plan :domain-size])))
      (is (= 150 (ordinary form db) (:result plan)))
      (let [mixed (into '[:find ?d ?a ?c ?b :where]
                        (conj (assoc edges 4 '[?a :link ?d]) '[(<= ?a ?b)]))
            p     (d/explain {:run? true} mixed db)]
        (is (= :generic-join (get-in p [:plan :operator])))
        (is (= (ordinary mixed db) (:result p)))))))

(def ^:private ring
  '[:find ?d ?b ?a ?c :in $r :where
    [$r ?c ?d] [$r ?a ?b] [$r ?d ?a] [$r ?b ?c]])

(deftest four-cycle-bindings
  (let [edges (pad [[1 2] [1 2] [2 3] [3 4] [4 1] [0 0] [-1 -1]])
        form  (into '[:find (count ?a) . :with ?d ?b ?c :in $r]
                    (drop 7 ring))
        plan  (d/explain {:run? true} ring edges)]
    (is (= :generic-join (get-in plan [:plan :operator])))
    (is (= 6 (get-in plan [:plan :assignments])))
    (is (= (ordinary ring edges) (:result plan)))
    (is (= :generic-count (get-in (d/explain {} form edges) [:plan :operator])))
    (is (= 6 (ordinary form edges) (d/q form edges)))
    (is (nil? (d/q form (pad []))))
    (is (empty? (d/q ring (pad []))))
    (let [window (into ring '[:order-by [0 :asc 1 :asc 2 :asc 3 :asc]
                              :offset 1 :limit 3])]
      (is (= (ordinary window edges) (d/q window edges))))
    (let [query (conj ring '[(< ?a ?b)] '[(< ?c ?d)])
          p     (d/explain {:run? true} query edges)]
      (is (= :generic-join (get-in p [:plan :operator])))
      (is (= (ordinary query edges) (:result p))))
    (doseq [[q input] [[ring (subvec edges 0 7)]
                       [ring (conj edges [:a :a])]
                       [(into '[:find ?b ?c :in $r]
                              (conj (vec (drop 7 ring)) '[(< ?a ?c)]))
                        edges]
                       [(conj ring '[(< ?a ?b)]) (subvec edges 0 7)]]]
      (let [p (d/explain {:run? true} q input)]
        (is (not= :generic-join (get-in p [:plan :operator])))
        (is (= (ordinary q input) (:result p)))))))

(deftest four-cycle-directions
  (let [rng   (Random. 81)
        rows  (vec (repeatedly 300
                               #(vector (.nextInt rng 51) (.nextInt rng 51))))
        pairs '[[?a ?b] [?b ?c] [?c ?d] [?d ?a]]]
    (doseq [mask (range 16)]
      (let [patterns (map-indexed
                       (fn [i [a b]]
                         (if (bit-test mask i) ['$r b a] ['$r a b]))
                       pairs)
            form     (into '[:find ?b ?a ?d ?c :in $r :where] patterns)
            plan     (d/explain {:run? true} form rows)]
        (is (= :generic-join (get-in plan [:plan :operator])))
        (is (= (ordinary form rows) (:result plan)))))))

(deftest indexed-four-cycle
  (with-open [conn (d/create-conn nil {:first many-ref :second many-ref})]
    (let [rng (Random. 831)]
      (d/transact! conn (vec (for [attr [:first :second]
                                   _    (range 400)]
                               [:db/add (inc (.nextInt rng 54)) attr
                                (inc (.nextInt rng 54))]))))
    (let [edges '[[?d :first ?a] [?b :second ?c]
                  [?b :first ?a] [?c :second ?d]]
          form  (into '[:find ?c ?d ?b ?a :where] edges)
          total (into '[:find (count ?d) . :with ?a ?b ?c :where] edges)
          p     (d/explain {:run? true} form @conn)]
      (is (= :generic-join (get-in p [:plan :operator])))
      (is (= (ordinary form @conn) (:result p)))
      (is (= (count (:result p)) (ordinary total @conn) (d/q total @conn)))
      (d/with-transaction [tx conn]
        (is (not= :generic-count (get-in (d/explain {} total @tx)
                                       [:plan :operator])))
        (d/abort-transact tx)))))

(deftest four-cycle-separate-relations
  (let [query '[:find ?d ?b ?a ?c :in $ab $bc $dc $ad :where
                [$bc ?b ?c] [$ad ?a ?d] [$ab ?a ?b] [$dc ?d ?c]]
        ab    (pad [[1 2] [1 3] [1 2]])
        bc    (mapv object-array (pad [[2 7] [3 7] [3 8]]))
        dc    (pad [[4 7] [5 7] [4 8]])
        ad    (pad [[1 4] [1 5]])
        plan  (d/explain {:run? true} query ab bc dc ad)]
    (is (= :generic-join (get-in plan [:plan :operator])))
    (is (= #{[4 2 1 7] [4 3 1 7] [5 2 1 7] [5 3 1 7] [4 3 1 8]}
           (:result plan)
           (binding [triangle/*enabled?* false]
             (d/q query ab bc dc ad))))
    (is (empty? (d/q query ab bc (pad []) ad)))
    (let [reordered (assoc query 1 '?b 2 '?c 3 '?d 4 '?a)
          choice    (:plan (d/explain {} reordered ab bc dc ad))]
      (is (= (+ (count ab) (count bc) (count dc) (count ad))
             (:input-rows choice))))))

(deftest four-cycle-high-fanout
  (let [n     2048
        edges (into [] (mapcat (fn [i] [[1 i] [i 2]])) (range 3 (+ 3 n)))
        query '[:find (count ?a) . :with ?b ?c ?d :in $r :where
                [$r ?a ?b] [$r ?b ?c] [$r ?a ?d] [$r ?d ?c]]
        plan  (d/explain {:run? true} query edges)]
    (is (= :generic-count (get-in plan [:plan :operator])))
    (is (= (* n n) (:result plan)))))

(deftest alternating-four-cycle-skew
  (let [query '[:find ?a ?d ?c ?b :in $r :where
                [$r ?a ?b] [$r ?c ?b] [$r ?c ?d] [$r ?a ?d]]
        total (into '[:find (count ?a) . :with ?b ?c ?d :in $r]
                    (drop 7 query))
        rows  (pad [[1 9] [2 9] [3 9] [1 9] [2 8]])]
    (doseq [[edges starts] [[rows '#{?b ?d}]
                            [(mapv (comp vec rseq) rows) '#{?a ?c}]]]
      (let [plan (d/explain {:run? true} query edges)
            nums (d/explain {:run? true} total edges)]
        (is (starts (first (get-in nums [:plan :variable-order]))))
        (is (= [2 2] (get-in nums [:plan :path-lengths])))
        (is (= (ordinary query edges) (:result plan)))
        (is (= (count (:result plan)) (ordinary total edges)
               (:result nums)))))
    (let [edge     (conj query '[(< ?a ?b)])
          opposite (conj total '[(< ?a ?c)])
          rotated  (d/explain {:run? true} edge rows)
          fixed    (d/explain {:run? true} opposite rows)]
      (is (= :generic-join (get-in rotated [:plan :operator])))
      (is (= (ordinary edge rows) (:result rotated)))
      (is (= :generic-count (get-in fixed [:plan :operator])))
      (is (nil? (get-in fixed [:plan :path-lengths])))
      (is (= (ordinary opposite rows) (:result fixed))))))

(deftest four-cycle-path-comparisons
  (let [rng   (Random. 154)
        rows  (vec (repeatedly 300
                               #(vector (.nextInt rng 45) (.nextInt rng 45))))
        total (into '[:find (count ?c) . :with ?a ?d ?b :in $r]
                    (drop 7 ring))]
    (doseq [checks ['[[(< ?a ?b)]] '[[(>= ?b ?d)]]
                    '[[(not= ?a ?c)] [(< ?c ?b)]]
                    '[[(< ?c 0)]]]
            query  [ring total]]
      (let [form (into query checks)
            p    (d/explain {:run? true} form rows)]
        (is (= checks (get-in p [:plan :path-filters])))
        (is (= (ordinary form rows) (:result p)))))))

(deftest four-cycle-vertex-domains
  (let [schema {:link many-ref
                :kind {:db/valueType :db.type/long}
                :age  {:db/valueType   :db.type/long
                       :db/cardinality :db.cardinality/many}}
        edges  '[[?a :link ?b] [?b :link ?c] [?c :link ?d] [?d :link ?a]]
        query  (into '[:find ?d ?a ?c ?b :where] edges)
        total  (into '[:find (count ?a) . :with ?b ?c ?d :where] edges)]
    (with-open [conn (d/create-conn nil schema)]
      (d/transact!
        conn
        (mapv (fn [i]
                {:db/id i :link [i (inc (mod i 300))]
                 :kind (mod i 2) :age [i (+ 100 i)]})
              (range 1 301)))
      (doseq [[checks vertex size] [['[[?c :kind 1]] '?c 150]
                                    ['[[?b :age ?v] [(>= ?v 151)]] '?b 250]]
              head                 [query total]]
        (let [form (into head checks)
              p    (d/explain {:run? true} form @conn)]
          (is (= vertex (get-in p [:plan :domain-variable])))
          (is (= size (get-in p [:plan :domain-size])))
          (is (= (ordinary form @conn) (:result p)))))
      (doseq [form [(conj query '[?c :kind 7])
                    (conj query '[?c :age ?v] '[(< ?v ?d)])]]
        (let [p (d/explain {:run? true} form @conn)]
          (is (nil? (get-in p [:plan :domain-variable])))
          (is (= (ordinary form @conn) (:result p))))))))

(deftest two-relation-cycle-skew
  (let [query '[:find ?p ?u ?f ?t :in $a $b :where
                [$a ?p ?t] [$b ?f ?t] [$a ?p ?u] [$b ?f ?u]]
        total (into '[:find (count ?p) . :with ?t ?f ?u :in $a $b]
                    (drop 8 query))
        a     (pad (conj (mapv #(vector % 7) (range 100)) [1 7] [1 8]))
        b     (pad (conj (mapv #(vector % 7) (range 100 210)) [110 8]))]
    (doseq [form [query total (conj query '[(< ?p ?t)])]]
      (let [p (d/explain {:run? true} form a b)]
        (is (= 4 (get-in p [:plan :patterns])))
        (is (= (binding [triangle/*enabled?* false
                         q/*cache?*          false]
                 (d/q form a b))
               (:result p)))))
    (let [base (pad [])]
      (is (= 256 (d/q total base base))))))

(deftest repeated-path-counts
  (let [query '[:find (count ?a) . :with ?b ?c ?d :in $ab $bc :where
                [$ab ?a ?b] [$bc ?b ?c] [$ab ?a ?d] [$bc ?d ?c]]
        ab    (pad [[1 2] [1 3] [1 4] [5 2] [6 8]])
        bc    (pad [[2 0] [2 0] [2 1] [3 0] [4 0] [4 1]])
        check (conj query '[(< ?b 4)])]
    ;; Start 1 contributes 3² + 2², start 5 contributes two singletons.
    (is (= 15 (d/q query ab bc)))
    (is (= 10 (d/q check ab bc)))
    (doseq [form [query check]]
      (let [p (d/explain {:run? true} form ab bc)]
        (is (= :generic-count (get-in p [:plan :operator])))
        (is (= (binding [triangle/*enabled?* false
                         q/*cache?*          false]
                 (d/q form ab bc))
               (:result p)))))))

(def ^:private pentagon
  '[:find ?d ?c ?e ?b ?a :in $r :where
    [$r ?c ?d] [$r ?e ?a] [$r ?d ?e] [$r ?a ?b] [$r ?b ?c]])

(deftest five-cycle-bindings
  (let [rows  (pad [[1 2] [2 3] [3 4] [4 5] [5 1] [1 2] [0 0] [-1 -1]])
        total (into '[:find (count ?a) . :with ?c ?d ?e ?b :in $r]
                    (drop 8 pentagon))
        p     (d/explain {:run? true} pentagon rows)]
    (is (= 5 (get-in p [:plan :patterns])))
    (is (= 7 (get-in p [:plan :assignments])))
    (is (= (ordinary pentagon rows) (:result p)))
    (is (= 7 (ordinary total rows) (d/q total rows)))
    (is (nil? (d/q total (pad []))))
    (is (empty? (d/q pentagon (pad []))))
    (doseq [form [(conj pentagon '[(< ?a ?d)])
                  (conj total '[(not= ?b ?d)])]]
      (let [plan (d/explain {:run? true} form rows)]
        (is (= 5 (get-in plan [:plan :patterns])))
        (is (= (ordinary form rows) (:result plan)))))
    (doseq [[form chosen?]
            [[(into '[:find ?a ?b ?d :in $r] (drop 8 pentagon)) false]
             [(conj pentagon '[$r ?a ?d]) true]]]
      (let [plan (d/explain {:run? true} form rows)]
        (is (= chosen?
               (= :generic-join (get-in plan [:plan :operator]))))
        (is (= (ordinary form rows) (:result plan)))))))

(deftest five-cycle-directions
  (let [rng   (Random. 73)
        rows  (vec (repeatedly 270
                               #(vector (.nextInt rng 80) (.nextInt rng 80))))
        pairs '[[?c ?d] [?a ?b] [?e ?a] [?b ?c] [?d ?e]]]
    (doseq [mask (range 32)]
      (let [patterns (map-indexed
                       (fn [i [a b]]
                         (if (bit-test mask i) ['$r b a] ['$r a b]))
                       pairs)
            form     (into '[:find ?c ?a ?e ?b ?d :in $r :where] patterns)
            plan     (d/explain {:run? true} form rows)]
        (is (= 5 (get-in plan [:plan :patterns])))
        (is (= (ordinary form rows) (:result plan)))))))

(deftest separate-five-cycle-relations
  (let [form '[:find ?a ?b ?c ?d ?e :in $ab $bc $ec $ad $de :where
               [$ad ?a ?d] [$ab ?a ?b] [$bc ?b ?c] [$ec ?e ?c] [$de ?d ?e]]
        args [(pad [[1 2] [1 3]]) (pad [[2 4] [3 4]])
              (mapv object-array (pad [[6 4] [7 4] [8 9]]))
              (pad [[1 5]]) (pad [[5 6] [5 7] [5 8]])]
        p    (apply d/explain {:run? true} form args)]
    (is (= 5 (get-in p [:plan :patterns])))
    (is (= #{[1 2 4 5 6] [1 3 4 5 6] [1 2 4 5 7] [1 3 4 5 7]}
           (:result p)
           (binding [triangle/*enabled?* false
                     q/*cache?*          false]
             (apply d/q form args))))))

(deftest projected-cycle-witnesses
  (let [rng    (Random. 380)
        edges  (into [[0 0] [-1 -1] [0 0] [1 2] [2 2]]
                     (repeatedly 270
                                 #(vector (.nextInt rng 90)
                                          (.nextInt rng 90))))
        square '[:where [$r ?a ?b] [$r ?c ?b] [$r ?c ?d] [$r ?a ?d]]
        four   (drop 7 ring)
        five   (drop 8 pentagon)]
    (doseq [tail [four square five]
            [head kind] [['[:find ?a] :vertex]
                         ['[:find (count ?b) .] :vertex]
                         ['[:find ?b ?a] :edge]
                         ['[:find (count ?d) . :with ?c] :edge]
                         ['[:find ?c ?a] :endpoints]
                         ['[:find (count ?c) . :with ?a] :endpoints]
                         ['[:find ?b ?c ?a] :path]
                         ['[:find (count ?c) . :with ?b ?a] :path]
                         ['[:find ?e ?c ?a ?d] :long-path]
                         ['[:find (count ?d) . :with ?a ?c ?e] :long-path]]
            :when (or (= five tail) (not= kind :long-path))]
      (let [form (into (conj head :in '$r) tail)
            p    (d/explain {:run? true} form edges)]
        (is (= ({:vertex 1 :edge 2 :endpoints 2 :path 3 :long-path 4} kind)
               (get-in p [:plan :projected])) (str form))
        (is (= (ordinary form edges) (:result p)) (str form))))
    (let [form (into '[:find (count ?a) . :in $r] five)]
      (is (nil? (d/q form (pad [])))))))

(deftest independent-five-cycle-splits
  (let [ids   (range 256)
        pairs (mapv (juxt identity identity) ids)
        hub   (mapv #(vector % -1) ids)
        back  (mapv #(vector -1 %) ids)
        args  [hub back pairs pairs pairs]
        tail  '[:in $ab $bc $ad $de $ec :where
                [$ab ?a ?b] [$bc ?b ?c] [$ad ?a ?d]
                [$de ?d ?e] [$ec ?e ?c]]
        full  (into '[:find ?a ?b ?c ?d ?e] tail)
        total (into '[:find (count ?a) . :with ?b ?c ?d ?e] tail)]
    (doseq [form [full total (conj full '[(< ?b ?a)])
                  (into '[:find ?a ?b] tail)]]
      (let [p (apply d/explain {:run? true} form args)]
        (is (= 5 (get-in p [:plan :patterns])))
        (is (= 256 (get-in p [:plan :assignments])))
        (is (= (binding [triangle/*enabled?* false
                         q/*cache?*          false]
                 (apply d/q form args))
               (:result p)))))
    (doseq [head ['[:find ?a] '[:find ?c ?a] '[:find ?b ?a ?c]
                  '[:find (count ?c) . :with ?d ?e ?a]]]
      (let [form (into head tail)
            p    (apply d/explain {:run? true} form args)]
        (is (= 256 (get-in p [:plan :assignments])))
        (is (= (binding [triangle/*enabled?* false
                         q/*cache?*          false]
                 (apply d/q form args))
               (:result p)))))
    (let [p (apply d/explain {:run? true} total (repeat 5 pairs))]
      (is (= :generic-count (get-in p [:plan :operator])))
      (is (nil? (get-in p [:plan :path-lengths])))
      (is (= 256 (:result p))))))

(deftest collapsed-five-cycle-paths
  ;; Each of 256 left paths matches all 256 right paths. Duplicate
  ;; closing edges do not introduce new bindings.
  (let [ids  (range 256)
        args [(mapv #(vector 0 %) ids) (mapv #(vector % 1) ids)
              (mapv #(vector 0 %) ids) (mapv #(vector % 2) ids)
              (vec (repeat 256 [2 1]))]
        tail '[:in $ab $bc $ad $de $ec :where
               [$ab ?a ?b] [$bc ?b ?c] [$ad ?a ?d]
               [$de ?d ?e] [$ec ?e ?c]]]
    (doseq [[head expected]
            [['[:find (count ?a) .] 1]
             ['[:find (count ?a) . :with ?b] 256]
             ['[:find (count ?a) . :with ?c] 1]
             ['[:find (count ?a) . :with ?c ?b] 256]
             ['[:find (count ?a) . :with ?e ?d ?c] 256]
             ['[:find (count ?a) . :with ?b ?c ?d ?e] 65536]
             ['[:find ?e ?c ?a ?d] (set (map #(vector 2 1 0 %) ids))]]]
      (let [p (apply d/explain {:run? true} (into head tail) args)]
        (is (= 5 (get-in p [:plan :patterns])))
        (is (= expected (:result p)))))))

(deftest indexed-five-cycle
  (with-open [conn (d/create-conn nil {:link many-ref
                                       :kind {:db/valueType :db.type/long}})]
    (d/transact! conn
                 (mapv (fn [i]
                         {:db/id i :link [i (inc (mod i 300))]
                          :kind (mod i 2)})
                       (range 1 301)))
    (let [edges '[[?c :link ?d] [?e :link ?a] [?a :link ?b]
                  [?d :link ?e] [?b :link ?c]]
          form  (into '[:find (count ?a) . :with ?b ?c ?d ?e :where]
                      (conj edges '[?d :kind 0]))
          p     (d/explain {:run? true} form @conn)]
      (is (= 5 (get-in p [:plan :patterns])))
      (is (= 150 (get-in p [:plan :domain-size])))
      (is (= 150 (ordinary form @conn) (:result p)))
      (doseq [head ['[:find ?a] '[:find ?b ?a] '[:find ?a ?c]
                    '[:find ?a ?b ?c] '[:find ?a ?e ?d ?c]]]
        (let [q (into (conj head :where) edges)
              p (d/explain {:run? true} q @conn)]
          (is (= 5 (get-in p [:plan :patterns])))
          (is (= (ordinary q @conn) (:result p))))))))

(deftest independent-four-cycle-splits
  (let [rows  (fn [start hub]
                (pad (mapv #(vector (+ start %) hub) (range 128))))
        args  [(rows 1 7) (rows 201 7) (rows 1 9) (rows 201 9)]
        query '[:find ?a ?b ?c ?d :in $ab $cb $ad $cd :where
                [$ab ?a ?b] [$cb ?c ?b] [$ad ?a ?d] [$cd ?c ?d]]
        total (into '[:find (count ?c) . :with ?d ?b ?a] (drop 5 query))]
    (doseq [[form n] [[query 16640] [total 16640]
                      [(conj query '[(< ?a ?b)]) 1024]]]
      (let [p (apply d/explain {:run? true} form args)]
        (is (= 4 (get-in p [:plan :patterns])))
        (is (= n (get-in p [:plan :assignments])))
        (is (= (binding [triangle/*enabled?* false
                         q/*cache?*          false]
                 (apply d/q form args))
               (:result p)))))
    (let [fixed (conj query '[(< ?a ?c)])
          p     (apply d/explain {:run? true} fixed args)]
      (is (seq (get-in p [:plan :path-filters])))
      (is (= 16384 (count (:result p)))))
    (let [disjoint (assoc args 2 (rows 501 9))
          from-a   (apply d/explain {:run? true} query disjoint)
          from-c   (apply d/explain {:run? true} total disjoint)]
      (is (= 256 (count (:result from-a)) (:result from-c)))
      (is (= 4 (get-in from-a [:plan :patterns])))
      (is (= [2 2] (get-in from-c [:plan :path-lengths]))))))

(deftest projected-four-cycle
  (let [rng   (Random. 317)
        rows  (into [[0 0] [-1 -1] [0 0]]
                    (repeatedly 290
                                #(vector (.nextInt rng 60)
                                         (.nextInt rng 60))))
        other '[:where [$r ?a ?b] [$r ?c ?b] [$r ?c ?d] [$r ?a ?d]]]
    (doseq [tail [(drop 7 ring) other]
            [head kind] [['[:find ?a ?c] :endpoints]
                         ['[:find ?d ?b] :endpoints]
                         ['[:find ?b ?a ?c] :path]
                         ['[:find ?c ?a ?d] :path]
                         ['[:find (count ?c) . :with ?a] :endpoints]
                         ['[:find (count ?a) . :with ?d ?c] :path]]]
      (let [form (into (conj head :in '$r) tail)
            p    (d/explain {:run? true} form rows)]
        (is (= (if (= kind :endpoints) 2 3) (get-in p [:plan :projected])))
        (is (= (ordinary form rows) (:result p)))))
    (let [form (into '[:find ?a ?c :in $r] other)
          page (into form '[:order-by [0 :asc 1 :desc] :offset 3 :limit 9])]
      (is (= (ordinary page rows) (d/q page rows))))))

(deftest projected-separate-paths
  (let [args [(pad [[1 2] [1 3] [1 3] [1 9]])
              (pad [[2 5] [3 5] [3 6] [9 7]])
              (pad [[1 4] [1 8]])
              (mapv object-array (pad [[4 5] [8 5] [8 6]]))]
        tail '[:in $ab $bc $ad $dc :where
               [$ab ?a ?b] [$bc ?b ?c] [$ad ?a ?d] [$dc ?d ?c]]]
    (doseq [[head expected] [['[:find ?c ?a] #{[5 1] [6 1]}]
                             ['[:find ?b ?c ?a] #{[2 5 1] [3 5 1] [3 6 1]}]
                             ['[:find (count ?c) . :with ?a] 2]
                             ['[:find (count ?a) . :with ?b ?c] 3]]]
      (let [form (into head tail)
            p    (apply d/explain {:run? true} form args)]
        (is (= expected (:result p)))
        (is (= (if (number? expected) expected (count expected))
               (get-in p [:plan :assignments])))))
    (let [total (into '[:find (count ?a) . :with ?c] tail)]
      (is (nil? (apply d/q total (assoc args 2 (pad []))))))))

(deftest indexed-independent-cycle
  (let [attrs [:ab :cb :ad :cd]]
    (with-open [conn (d/create-conn nil (zipmap attrs (repeat many-ref)))]
      (d/transact!
        conn
        (vec (for [[attr base hub] [[:ab 1 701] [:cb 301 701]
                                    [:ad 1 702] [:cd 301 702]]
                   i (range 256)]
               [:db/add (+ base i) attr hub])))
      (let [where '[:where [?a :ab ?b] [?c :cb ?b] [?a :ad ?d] [?c :cd ?d]]
            total (into '[:find (count ?a) . :with ?b ?c ?d] where)
            pair  (into '[:find ?d ?b] where)
            path  (into '[:find (count ?b) . :with ?a ?d] where)
            p     (d/explain {:run? true} total @conn)]
        (is (= [2 2] (get-in p [:plan :path-lengths])))
        (is (= 65536 (:result p)))
        (is (= #{[702 701]} (ordinary pair @conn) (d/q pair @conn)))
        (is (= 256 (ordinary path @conn) (d/q path @conn)))
        (d/with-transaction [tx conn]
          (d/transact! tx [[:db/add 1 :ab 703] [:db/add 301 :cb 703]])
          (let [overlay (d/explain {:run? true} pair @tx)]
            (is (not= :generic-join (get-in overlay [:plan :operator])))
            (is (= #{[702 701] [702 703]} (:result overlay))))
          (d/abort-transact tx))))))

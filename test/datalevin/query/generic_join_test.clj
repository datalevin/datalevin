(ns datalevin.query.generic-join-test
  (:require
   [clojure.test :refer [deftest is use-fixtures]]
   [datalevin.core :as d]
   [datalevin.query :as q]
   [datalevin.query.cache :as cache]
   [datalevin.query.execute :as execute]
   [datalevin.query.execute.triangle :as triangle]
   [datalevin.query.optimizer.generic-join :as generic]
   [datalevin.test.core :refer [db-fixture]]
   [datalevin.timeout :as timeout])
  (:import
   [java.util Random]))

(use-fixtures :each db-fixture)

(defn- ordinary [form & inputs]
  (binding [triangle/*enabled?* false
            q/*cache?*          false]
    (apply d/q form inputs)))

(defn- ring [n]
  (let [xs (mapv #(symbol (str "?x" %)) (range n))]
    (mapv #(vector '$r %1 %2) xs (next (cycle xs)))))

(defn- form [head edges]
  (into (conj head :in '$r :where) edges))

(defn- count-all [edges]
  (let [[x & xs] (distinct (mapcat next edges))]
    (form (into [:find (list 'count x) '. :with] xs) edges)))

(defn- padded [rows]
  (into rows (for [i (range 256)] [(+ 100 i) (+ 500 i)])))

(deftest arbitrary-length-and-direction
  (let [pairs (padded [[-2 0] [0 1] [1 -2] [0 0] [1 2] [0 1] [2 1]])]
    (doseq [n [6 7 8 11]
            :let [edges (ring n)
                  mixed (mapv (fn [i [r a b]]
                                (if (= 1 (mod i 3)) [r b a] [r a b]))
                              (range) edges)]
            query [(count-all edges)
                   (form (into [:find] (reverse (map second edges))) mixed)
                   (form '[:find ?x1 ?x0] mixed)
                   (form '[:find (count ?x2) . :with ?x1 ?x3] mixed)]]
      (let [p (d/explain {:run? true} query pairs)]
        (is (#{:generic-count :generic-join} (get-in p [:plan :operator])))
        (is (= n (count (get-in p [:plan :variable-order]))))
        (is (= (ordinary query pairs) (:result p)))))
    ;; The traversal has a deterministic singleton
    ;; extension at every level on a diagonal relation.
    (let [query (count-all (ring 64))
          rows  (mapv (juxt identity identity) (range 256))]
      (is (= 256 (d/q query rows))))))

(deftest independent-relations-and-degree-order
  (let [ids    (range 256)
        pairs  (mapv (juxt identity identity) ids)
        inputs [(mapv #(vector % -1) ids)
                (mapv #(object-array [-1 %]) ids)
                pairs pairs pairs pairs]
        tail   '[:in $ab $bc $cd $de $ef $fa :where
                 [$ab ?a ?b] [$bc ?b ?c] [$cd ?c ?d]
                 [$de ?d ?e] [$ef ?e ?f] [$fa ?f ?a]]
        query  (into '[:find ?f ?b ?e ?c ?d ?a] tail)
        p      (apply d/explain {:run? true} query inputs)]
    (is (= :generic-join (get-in p [:plan :operator])))
    (is (= '?b (first (get-in p [:plan :variable-order]))))
    (is (= 256 (get-in p [:plan :assignments])))
    (is (= (set (map #(vector % -1 % % % %) ids))
           (apply ordinary query inputs) (:result p)))
    (let [total (into '[:find (count ?e) . :with ?d ?c ?b ?a ?f] tail)
          shift (assoc inputs 5 (mapv #(vector % (inc %)) ids))
          none  (assoc inputs 5 (mapv #(vector % (+ % 500)) ids))]
      (is (= 256 (apply d/q total inputs)))
      (is (= 255 (apply ordinary total shift) (apply d/q total shift)))
      (is (nil? (apply d/q total none)))
      (is (empty? (apply d/q query none))))))

(deftest multiple-witnesses
  (let [rows (padded (vec (for [i (range 5)
                                j (range 5)]
                            [i j])))
        tail '[:in $r :where [$r ?a ?b] [$r ?b ?c] [$r ?c ?a]
               [$r ?a ?d] [$r ?d ?e] [$r ?e ?a]]]
    (doseq [[head n] [['[:find (count ?a) .] 5]
                      ['[:find (count ?a) . :with ?c ?d] 125]
                      ['[:find (count ?e) . :with ?a ?d ?b ?c] 3125]
                      ['[:find ?d ?c ?a] 125]]]
      (let [query (into head tail)
            p     (d/explain {:run? true} query rows)]
        (is (= n (get-in p [:plan :assignments])))
        (is (= (ordinary query rows) (:result p)))))
    (let [page (into (into '[:find ?b ?a] tail)
                     '[:order-by [1 :asc 0 :desc] :offset 2 :limit 7])]
      (is (= (ordinary page rows) (d/q page rows))))))

(deftest clique-intersections
  (let [vars  '[?p ?q ?r ?s ?t]
        edges (vec (for [i (range 5)
                         j (range (inc i) 5)]
                     ['$edges (vars i) (vars j)]))
        rng   (Random. 117)
        rows  (vec (repeatedly 280
                               #(vector (.nextInt rng 38)
                                        (.nextInt rng 38))))]
    (doseq [head ['[:find ?t ?p ?s ?r ?q] '[:find ?q ?r]
                  '[:find (count ?p) . :with ?t ?q ?r ?s]]]
      (let [query (into (conj head :in '$edges :where) edges)
            p     (d/explain {:run? true} query rows)]
        (is (= 10 (get-in p [:plan :patterns])))
        (is (= (ordinary query rows) (:result p)))))))

(deftest mixed-source-directions
  (let [rng  (Random. 396)
        tail '[:in $a $b $c :where
               [$a ?p ?q] [$b ?s ?q] [$c ?s ?p]
               [$b ?u ?s] [$a ?u ?v] [$c ?v ?q]
               [$a ?q ?p]]
        data (fn []
               (vec (repeatedly 260
                                #(vector (.nextInt rng 45)
                                         (.nextInt rng 45)))))]
    (dotimes [_ 3]
      (let [inputs [(data) (mapv object-array (data)) (data)]]
        (doseq [head ['[:find ?s ?p ?q ?u ?v] '[:find ?v ?q]
                      '[:find (count ?v) . :with ?u ?s]]]
          (let [query (into head tail)
                p     (apply d/explain {:run? true} query inputs)]
            (is (= 7 (get-in p [:plan :patterns])))
            (is (= (apply ordinary query inputs) (:result p)))))))))

(deftest selection-and-fallback
  (let [rows  (padded [[1 2] [2 1] [0 0]])
        edges (ring 6)
        query (count-all edges)]
    (doseq [[form data]
            [[query (subvec rows 0 4)]
             [query (conj rows [:k :k])]
             [query (conj rows [7 7 7])]
             [(form '[:find ?x0 ?x2 ?x4] edges) rows]
             [(form '[:find ?x0] (conj edges '[$r ?x0 ?leaf])) rows]
             [(form '[:find (count-distinct ?x1) .] edges) rows]]]
      (let [p (d/explain {:run? true} form data)]
        (is (not (#{:generic-join :generic-count}
                    (get-in p [:plan :operator]))))
        (is (= (ordinary form data) (:result p)))))
    (doseq [n [3 4 5]]
      (let [q (count-all (ring n))
            p (d/explain {:run? true} q rows)
            g (binding [generic/*strategy* :force]
                (d/explain {:run? true} q rows))]
        (is (= (if (= 3 n) :triangle-count :generic-count)
               (get-in p [:plan :operator])))
        (is (= :generic-count (get-in g [:plan :operator])))
        (is (= (:result p) (:result g)))))
    (is (thrown-with-msg?
          clojure.lang.ExceptionInfo #"too long"
          (binding [timeout/*deadline* 0]
            (generic/prepare {:symbols []} {}))))))

(def ^:private many-ref
  {:db/valueType :db.type/ref :db/cardinality :db.cardinality/many})

(defn- indexed-ring [n]
  (mapv (fn [[_ a b]] [a :link b]) (ring n)))

(deftest indexed-cycles
  (with-open [conn (d/create-conn nil {:link many-ref})]
    (let [rows (padded [[1 2] [2 3] [3 1] [3 2] [1 1]])]
      (d/transact! conn (mapv (fn [[a b]] [:db/add a :link b]) rows))
      (doseq [n [6 7]
              :let [edges (indexed-ring n)
                    vars  (map first edges)]
              head [(into '[:find (count ?x0) . :with] (next vars))
                    (into [:find] (reverse vars))
                    '[:find ?x1 ?x0]
                    '[:find (count ?x1) . :with ?x0]]]
        (let [query (into (conj head :where) edges)
              p     (d/explain {:run? true} query @conn)
              info  (:plan p)]
          (is (= :ave (:index info)))
          (is (= [:link] (:attributes info)))
          (is (= (count rows) (:edge-count info)))
          (is (= n (count (:variable-order info))))
          (is (= (ordinary query @conn) (:result p))))))
    (let [page (into (into '[:find ?x1 ?x0 :where] (indexed-ring 6))
                     '[:order-by [0 :asc 1 :desc] :offset 1 :limit 2])]
      (is (= (ordinary page @conn) (d/q page @conn))))))

(deftest indexed-independent-edges
  (let [attrs [:ab :bc :cd :de :ef :fa]
        query '[:find ?b ?a ?c ?e ?f ?d :where
                [?a :ab ?b] [?c :bc ?b] [?c :cd ?d]
                [?d :de ?e] [?e :ef ?f] [?f :fa ?a]]]
    (with-open [conn (d/create-conn nil (zipmap attrs (repeat many-ref)))]
      (d/transact! conn
                   (vec (for [i (range 1 257)
                              a attrs]
                          [:db/add i a (if (#{:ab :bc} a) 500 i)])))
      (let [p (d/explain {:run? true} query @conn)]
        (is (= :generic-join (get-in p [:plan :operator])))
        (is (= (set attrs) (set (get-in p [:plan :attributes]))))
        (is (= (* 6 256) (get-in p [:plan :edge-count])))
        (is (= '?b (first (get-in p [:plan :variable-order]))))
        (is (= (set (for [i (range 1 257)] [500 i i i i i]))
               (:result p) (ordinary query @conn))))
      (d/transact! conn (mapv #(vector :db/add % :fa %) (range 257 2050)))
      (is (not= :generic-join (get-in (d/explain {} query @conn)
                                      [:plan :operator]))))))

(deftest indexed-snapshot-and-replanning
  (let [query (into '[:find ?x0 :where] (indexed-ring 6))
        rows  (mapv #(vector :db/add % :link %) (range 1 301))]
    (with-open [conn (d/create-conn nil {:link many-ref})]
      (d/transact! conn rows)
      (let [view    @conn
            read!   (d/prepare-q view query)
            context (execute/plan-context* (cache/parsed-q query) [view])
            choice  (::triangle/plan context)]
        (is (= :generic-join (get-in choice [:summary :operator])))
        (is (empty? (:plan context)))
        (is (= 300 (q/count-plan query view)))
        (is (= 300 (count (read! []))))
        (d/with-transaction [tx conn]
          (d/transact! tx [[:db/retract 1 :link 1]])
          (let [p (d/explain {:run? true} query @tx)]
            (is (not= :generic-join (get-in p [:plan :operator])))
            (is (= 299 (count (:result p)))))
          (d/abort-transact tx))
        (is (= 300 (count (read! []))))
        (d/update-schema conn {:extra {:db/valueType :db.type/long}})
        (d/transact! conn [[:db/retract 2 :link 2]])
        (is (nil? (triangle/execute context choice)))
        (is (= (ordinary query view)
               (#'execute/execute-planned-query
                 (assoc context :run? true) [view])))
        (is (= 299 (count (read! [])))))
      (let [pending (d/db-with @conn [[:db/add 301 :link 301]])]
        (is (= 300 (count (d/q query pending)))))
      (doseq [q [(conj query '[(odd? ?x0)])
                 (into '[:find ?x0 ?x2 ?x4 :where] (indexed-ring 6))]]
        (is (not= :generic-join (get-in (d/explain {} q @conn)
                                        [:plan :operator])))
        (is (= (ordinary q @conn) (d/q q @conn)))))
    (doseq [props [{:db/valueType :db.type/ref}
                   (assoc many-ref :db/valueType :db.type/long)]]
      (with-open [conn (d/create-conn nil {:link props})]
        (d/transact! conn rows)
        (is (not= :generic-join (get-in (d/explain {} query @conn)
                                        [:plan :operator])))))))

(deftest indexed-edge-entity
  (let [ref    {:db/valueType :db.type/ref}
        schema {:left ref :right ref :tag many-ref :group many-ref}
        edges  '[[?a :tag ?t] [?a :group ?g] [?g :tag ?t]
                 [?k :left ?a] [?k :right ?b] [?b :tag ?t]]
        full   (into '[:find (count ?a) . :with ?b ?g ?t ?k :where] edges)
        part   (into '[:find ?a ?t :where] edges)]
    (with-open [conn (d/create-conn nil schema)]
      (d/transact! conn
                   (mapv (fn [i]
                           {:db/id i :left i :right i
                            :tag [1000 1001] :group [i]})
                         (range 1 257)))
      (let [p (d/explain {:run? true} full @conn)]
        (is (= '?k (first (get-in p [:plan :variable-order]))))
        (is (= 512 (:result p) (ordinary full @conn))))
      (let [p (d/explain {:run? true} part @conn)]
        (is (= #{'?a '?t} (set (take 2 (get-in p [:plan :variable-order])))))
        (is (= (ordinary part @conn) (:result p)))))))

(deftest cycle-paths-of-arbitrary-length
  (let [rows (padded [[1 2] [2 3] [3 1] [1 3] [1 2] [1 1]])]
    (doseq [n [6 7 9]
            :let [edges (ring n)
                  total (count-all edges)
                  pair  (form '[:find ?x3 ?x0] edges)
                  countq (form '[:find (count ?x0) . :with ?x3] edges)]]
      (doseq [query [total pair countq]]
        (let [p (d/explain {:run? true} query rows)]
          (is (= n (reduce + (get-in p [:plan :path-lengths]))))
          (is (= (ordinary query rows) (:result p)))))
      (let [query (conj total '[(< ?x0 ?x1)] '[(not= ?x2 ?x3)])
            p     (d/explain {:run? true} query rows)]
        (is (= :generic-count (get-in p [:plan :operator])))
        (is (nil? (get-in p [:plan :path-lengths])))
        (is (= (ordinary query rows) (:result p)))))))

(deftest independent-tail-counts
  (let [rows  (padded [[1 2] [1 3] [1 4] [1 5] [2 3] [2 4] [2 5]])
        edges '[[$r ?a ?b] [$r ?a ?c] [$r ?b ?c]
                [$r ?a ?d] [$r ?b ?d] [$r ?a ?e] [$r ?b ?e]]
        full  (count-all edges)]
    (is (= 27 (d/q full rows)))
    (doseq [query [full (conj full '[(< ?c ?e)])
                   (form '[:find ?b ?c ?a] edges)
                   (form '[:find (count ?a) . :with ?b] edges)]]
      (is (= (ordinary query rows) (d/q query rows))))))

(deftest skewed-cycle-midpoint
  ;; Starting at ?a, either ?c or ?d can close this cycle. Expanding
  ;; through ?d would pair every incoming edge with 128 outgoing edges.
  (let [ids    (range 256)
        pairs  (mapv (juxt identity identity) ids)
        inputs [(mapv #(vector -1 %) ids)
                pairs
                (mapv #(vector % (mod % 2)) ids)
                (mapv #(vector (mod % 2) %) ids)
                (mapv #(vector % -1) ids)]
        head   '[:find (count ?a) . :with ?b ?c ?d ?e
                 :in $ab $bc $cd $de $ea :where]
        edges  '[[$ab ?a ?b] [$bc ?b ?c] [$cd ?c ?d]
                 [$de ?d ?e] [$ea ?e ?a]]]
    (doseq [order [edges (reverse edges)]]
      (let [form (into head order)
            p    (apply d/explain {:run? true} form inputs)]
        (is (= [2 3] (get-in p [:plan :path-lengths])))
        (is (= '[?a ?e ?d ?c ?b] (get-in p [:plan :variable-order])))
        (is (= 32768 (:result p) (apply ordinary form inputs)))))))

(deftest distinct-cycle-output
  (let [rows (padded [[-1 0] [0 -1] [1 0] [0 1] [0 0] [0 1]])]
    (doseq [n [4 5 8]
            :let [edges (ring n)
                  pair  (form '[:find ?x2 ?x0] edges)
                  total (form '[:find (count ?x2) . :with ?x0] edges)
                  value (d/q pair rows)]]
      (is (= (ordinary pair rows) value))
      (is (= (count value) (d/q total rows)))
      (is (contains? value [0 0])))
    ;; Exercise result vectors beyond the width of a single vector tail.
    (let [edges (ring 33)
          query (form (into [:find] (map second edges)) edges)
          data  (mapv (juxt identity identity) (range 256))
          value (d/q query data)]
      (is (= (set (for [i (range 256)] (vec (repeat 33 i)))) value)))))

(deftest independent-counts-respect-edge-sources
  ;; The first two extensions share both inputs. The third has its own
  ;; endpoint domain even when it is bound from the same variables.
  (let [rows  (padded [[1 2] [1 3] [1 4] [1 5] [2 3] [2 4] [2 5]])
        other (padded [[1 6] [2 6] [1 7] [2 7]])
        form  '[:find (count ?a) . :with ?b ?c ?d ?e :in $r $s
                :where [$r ?a ?b] [$r ?a ?c] [$r ?b ?c]
                [$r ?a ?d] [$r ?b ?d] [$s ?a ?e] [$s ?b ?e]]]
    (is (= 18 (ordinary form rows other) (d/q form rows other)))
    (is (nil? (d/q form rows (padded []))))
    (let [filtered (conj form '[(< ?c ?d)])]
      (is (= 6 (ordinary filtered rows other) (d/q filtered rows other))))))

(deftest functional-prefix-directs-index-builds
  (let [schema {:moderator {:db/valueType :db.type/ref}
                :tag       many-ref
                :interest  many-ref}
        edges  '[:where [?p :interest ?x] [?f :tag ?y]
                 [?f :moderator ?p] [?f :tag ?x] [?p :interest ?y]]
        full   (into '[:find ?y ?p ?x ?f] edges)
        total  (into '[:find (count ?x) . :with ?y ?p ?f] edges)
        part   (into '[:find ?p ?x] edges)]
    (with-open [conn (d/create-conn nil schema)]
      (d/transact! conn
                   (vec (mapcat (fn [i]
                                  [{:db/id i :interest [901 902]}
                                   {:db/id (+ 300 i) :moderator i
                                    :tag [901 902]}])
                                (range 1 257))))
      (doseq [form [full total]]
        (let [p (d/explain {:run? true} form @conn)]
          (is (= '[?f ?p] (take 2 (get-in p [:plan :variable-order]))))
          (is (= 3 (get-in p [:plan :adjacency-count])))
          (is (= 1024 (get-in p [:plan :assignments])))
          (is (= (ordinary form @conn) (:result p)))))
      (let [p (d/explain {:run? true} part @conn)]
        (is (= 6 (get-in p [:plan :adjacency-count])))
        (is (= 512 (count (:result p))))
        (is (= (ordinary part @conn) (:result p)))))))

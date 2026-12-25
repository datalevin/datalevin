(ns datahike-bench.workloads
  "Read workloads adapted from Datahike's benchmark.datascript-bench."
  (:import
   [java.util Random]))

(def people-schema
  {:name      {:db/valueType :db.type/string :db/index true}
   :last-name {:db/valueType :db.type/string :db/index true}
   :sex       {:db/valueType :db.type/keyword :db/index true}
   :age       {:db/valueType :db.type/long :db/index true}
   :salary    {:db/valueType :db.type/long :db/index true}
   :follows   {:db/valueType   :db.type/ref
               :db/cardinality :db.cardinality/many}})

(defn people []
  (let [rng    (Random. 42)
        pick   (fn [xs] (nth xs (.nextInt rng (count xs))))
        names  ["Ivan" "Petr" "Sergei" "Oleg" "Yuri" "Dmitry" "Fedor" "Denis"]
        family ["Ivanov" "Petrov" "Sidorov" "Kovalev" "Kuznetsov" "Voronoi"]]
    (mapv (fn [id]
            (cond-> {:db/id     (str id)
                     :name      (pick names)
                     :last-name (pick family)
                     :sex       (pick [:male :female])
                     :age       (long (.nextInt rng 100))
                     :salary    (long (.nextInt rng 100000))}
              (.nextBoolean rng)
              (assoc :follows (str (inc (.nextInt rng 20000))))))
          (range 1 20001))))

(def queries
  '[[:q1 [:find ?e :where [?e :name "Ivan"]]]
    [:q2 [:find ?e ?a :where [?e :name "Ivan"] [?e :age ?a]]]
    [:q2-switch [:find ?e ?a :where [?e :age ?a] [?e :name "Ivan"]]]
    [:q3 [:find ?e ?a
          :where [?e :name "Ivan"] [?e :age ?a] [?e :sex :male]]]
    [:q4 [:find ?e ?l ?a
          :where [?e :name "Ivan"] [?e :last-name ?l]
                 [?e :age ?a] [?e :sex :male]]]
    [:q5 [:find ?e1 ?l ?a
          :where [?e :name "Ivan"] [?e :age ?a]
                 [?e1 :age ?a] [?e1 :last-name ?l]]]
    [:qpred1 [:find ?e ?s :where [?e :salary ?s] [(> ?s 50000)]]]
    [:qpred2 [:find ?e ?s :in $ ?min_s
              :where [?e :salary ?s] [(> ?s ?min_s)]]
     [50000]]
    [:q-or [:find ?e :where (or [?e :name "Ivan"] [?e :name "Petr"])]]
    [:q-not [:find ?e ?a :where [?e :age ?a] (not [?e :sex :male])]]
    [:q-or-join [:find ?e ?a
                 :where [?e :age ?a]
                        (or-join [?e] [?e :name "Ivan"] [?e :name "Petr"])]]
    [:q-not-join [:find ?e ?a
                  :where [?e :age ?a] (not-join [?e] [?e :sex :male])]]
    [:q-pred-range [:find ?e ?s
                    :where [?e :salary ?s] [(> ?s 50000)] [(< ?s 80000)]]]
    [:q-5-merge [:find ?e ?n ?l ?a ?s
                 :where [?e :name ?n] [?e :last-name ?l] [?e :age ?a]
                        [?e :salary ?s] [?e :sex :male]]]
    [:q-rule [:find ?e1 ?e2 :in $ % :where (follow ?e1 ?e2)]
     [[[(follow ?e1 ?e2) [?e1 :follows ?e2]]]]]])

(def aggregates
  '[[:q-agg-avg [:find (avg ?s) :where [?e :salary ?s]]]
    [:q-agg-group [:find ?sex (avg ?s) (count ?e)
                   :where [?e :sex ?sex] [?e :salary ?s]]]
    [:q-agg-filter [:find (avg ?s) (min ?s) (max ?s)
                    :where [?e :salary ?s] [?e :sex :male]]]
    [:q-agg-pred [:find ?sex (avg ?s)
                  :where [?e :salary ?s] [?e :sex ?sex] [(> ?s 50000)]]]
    [:q-agg-multi [:find ?sex ?n (avg ?s)
                   :where [?e :sex ?sex] [?e :name ?n] [?e :salary ?s]]]
    [:q-agg-stats [:find (avg ?s) (variance ?s) (stddev ?s) (median ?s)
                   :where [?e :salary ?s]]]])

(def join-schema
  {:p/name   {:db/valueType :db.type/string}
   :p/dept   {:db/valueType :db.type/ref :db/index true}
   :p/salary {:db/valueType :db.type/long :db/index true}
   :d/name   {:db/valueType :db.type/string}
   :d/budget {:db/valueType :db.type/long :db/index true}
   :d/div    {:db/valueType :db.type/ref}
   :div/name {:db/valueType :db.type/string}})

(defn organization []
  ;; Link by tempid so query iteration order cannot affect the graph.
  (let [rng  (Random. 42)
        div  #(str "div-" (mod % 10))
        dept #(str "dept-" (mod % 100))]
    (vec
     (concat
      (for [i (range 10)]
        {:db/id (div i) :div/name (div i)})
      (for [i (range 100)]
        {:db/id    (dept i)
         :d/name   (dept i)
         :d/budget (* i 5000)
         :d/div    (div i)})
      (for [i (range 20000)]
        {:p/name   (str "p-" i)
         :p/dept   (dept i)
         :p/salary (+ 30000 (.nextInt rng 70000))})))))

(def joins
  '[[:q-join-ref-1 [:find ?pn ?dn
                   :where [?d :d/name "dept-99"] [?d :d/budget ?b]
                          [?e :p/dept ?d] [?e :p/name ?pn] [?d :d/name ?dn]]]
    [:q-join-ref-10 [:find ?pn ?dn
                    :where [?d :d/budget ?b] [(> ?b 450000)]
                           [?d :d/name ?dn] [?e :p/dept ?d] [?e :p/name ?pn]]]
    [:q-join-pred [:find ?pn ?dn
                   :where [?d :d/budget ?b] [(> ?b 400000)]
                          [?d :d/name ?dn] [?e :p/dept ?d] [?e :p/name ?pn]]]
    [:q-join-chain [:find ?pn ?dn ?divn
                    :where [?e :p/name ?pn] [?e :p/dept ?d] [?d :d/name ?dn]
                           [?d :d/div ?div] [?div :div/name ?divn]]]
    [:q-join-selective [:find ?pn ?dn
                        :where [?e :p/salary ?s] [(> ?s 90000)]
                               [?e :p/name ?pn] [?e :p/dept ?d]
                               [?d :d/name ?dn]]]])

(defn- node [id children]
  (cond-> {:db/id (str id) :name "Ivan"}
    (seq children) (assoc :follows (mapv str children))))

(defn- tree [depth width]
  (letfn [(walk [id level]
            (let [children (when (pos? level)
                             (map #(+ (* id width) %) (range width)))]
              (cons (node id children)
                    (mapcat #(walk % (dec level)) children))))]
    (vec (walk 1 depth))))

(defn- chains [depth width]
  (vec (for [i (range width)
             j (range (inc depth))
             :let [id (+ (* i (inc depth)) j)]]
         (node id (when (< j depth) [(inc id)])))))

(defn- rule-fixture [id generate]
  {:schema people-schema
   :data   generate
   :cases  [{:id         id
             :group      :rules
             :id-columns [0 1]
             :query      '[:find ?e ?e2 :in $ % :where (follows ?e ?e2)]
             :args       '[[[(follows ?x ?y) [?x :follows ?y]]
                            [(follows ?x ?y)
                             [?x :follows ?t] (follows ?t ?y)]]]}]})

(defn- cases [group entries]
  (for [[id query args] entries]
    {:id         id
     :group      group
     :query      query
     :args       args
     :id-columns (when (= group :queries)
                   (if (= id :q-rule) [0 1] [0]))}))

(def fixtures
  [{:schema people-schema
    :data   people
    :cases  (concat (cases :queries queries) (cases :aggregates aggregates))}
   {:schema          join-schema
    :data            organization
    :attribute-refs? false
    :cases           (cases :joins joins)}
   (rule-fixture :rules-wide-3x3 #(tree 3 3))
   (rule-fixture :rules-wide-5x3 #(tree 5 3))
   (rule-fixture :rules-wide-7x3 #(tree 7 3))
   (rule-fixture :rules-wide-4x6 #(tree 4 6))
   (rule-fixture :rules-long-10x3 #(chains 10 3))
   (rule-fixture :rules-long-30x3 #(chains 30 3))
   (rule-fixture :rules-long-30x5 #(chains 30 5))])

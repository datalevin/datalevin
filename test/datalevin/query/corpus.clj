(ns datalevin.query.corpus
  "Issue seeds shared by generation, deterministic replay and jar comparison.
  IDs start with the issue number and, for #402, its numbered example. An
  optional :answer, derived by hand, also checks the reference evaluator.")

(def ^:private many {:db/cardinality :db.cardinality/many})
(def ^:private unique-name {:db/unique :db.unique/identity})
(def ^:private number-attr {:db/valueType :db.type/long})
(def ^:private reference {:db/valueType :db.type/ref})
(def ^:private refs (merge reference many))

(defn- examples [schema rows queries]
  (let [facts (vec (for [[i row] (map-indexed vector rows)
                         [a v]   (dissoc row :db/id)
                         x       (if (vector? v) v [v])]
                     [(or (:db/id row) (inc (long i))) a x]))]
    (for [[id query args opts] queries]
      (merge {:id id :schema schema :datoms facts :query query
              :args (or args [])}
             opts))))

(defn- chain [^long size]
  (for [^long i (range 1 (inc size))]
    (cond-> {:name (str i)}
      (< i size) (assoc :child [(inc i)]))))

(def ^:private ancestor
  '[[(anc ?p ?c) [?p :child ?c]]
    [(anc ?p ?c) [?p :child ?x] (anc ?x ?c)]])

(def ^:private links
  '[[(kid ?u ?v) [?u :child ?v]]
    [(link ?a ?b) (kid ?a ?b)]
    [(link ?a ?b) (kid ?b ?a)]])

(def ^:private issue-402
  (concat
    (examples
      {:a (merge many number-attr)} []
      [["402.01/empty" '[:find ?e ?v :in $ ?x :where
                         [?e :a ?x] [?e :a ?v]] [2]]])
    (examples
      {:tag many}
      [{:tag ["a" "b"]} {:tag ["a"]} {:tag ["b" "c"]}
       {:tag ["a" "c" "d"]}]
      [["402.01/inputs"
        '[:find ?e :in $ ?x ?z :where [?e :tag ?x] [?e :tag ?z]] ["a" "c"]]
       ["402.01/literals" '[:find ?e :where [?e :tag "a"] [?e :tag "c"]]]
       ["402.01/input-var"
        '[:find ?e ?y :in $ ?x :where [?e :tag ?x] [?e :tag ?y]] ["a"]]
       ["402.01/literal-var"
        '[:find ?e ?y :where [?e :tag "a"] [?e :tag ?y]]]
       ["402.01/count"
        '[:find (count ?e) . :in $ ?x :where [?e :tag ?x] [?e :tag ?y]]
        ["a"]]])
    (examples
      {:name unique-name} [{:name "a"} {:name "b"} {:name "c"}]
      [["402.02/collection" '[:find ?e :in $ [?x ...] :where [?e :name ?x]]
        [[nil]]]
       ["402.02/scalar" '[:find ?e :in $ ?x :where [?e :name ?x]] [nil]]
       ["402.02/equality"
        '[:find ?e :in $ ?x :where [?e :name ?n] [(= ?n ?x)]] [nil]]])
    (examples
      {:age number-attr :name unique-name} [{:name "alice" :age 10}]
      [["402.03/entity" '[:find ?a :where [1 :age ?a] [(> ?a 15)] [(< ?a 12)]]]
       ["402.03/lookup"
        '[:find ?a :where [[:name "alice"] :age ?a] [(> ?a 15)] [(< ?a 12)]]]
       ["402.03/inputs"
        '[:find ?a :in $ ?e ?lo ?hi :where
          [?e :age ?a] [(> ?a ?lo)] [(< ?a ?hi)]] [1 15 12]]
       ["402.03/variable"
        '[:find ?a :where [?e :age ?a] [(> ?a 15)] [(< ?a 12)]]]])
    (examples
      {:child refs} (chain 3)
      [["402.04/wildcard" '[:find [?p ...] :in $ % :where (anc ?p _)]
        [ancestor]]
       ["402.04/variable" '[:find [?p ...] :in $ % :where (anc ?p ?c)]
        [ancestor]]
       ["402.04/link" '[:find [?s ...] :in $ % :where (link ?s _)] [links]]
       ["402.04/nested" '[:find [?s ...] :in $ % :where (linked ?s)]
        [(conj links '[(linked ?s) (link ?s _)])]]])
    (examples
      {:age number-attr :rank number-attr :mentor reference}
      (for [^long i (range 1 61)]
        (cond-> {:age (mod i 7)}
          (zero? (rem i 3)) (assoc :rank (mod i 5))
          (< 1 i) (assoc :mentor (dec i))))
      [["402.05/cold-warm"
        '[:find ?e ?m :where [?e :rank ?r] [?e :age ?a] [?e :mentor ?m]
          [?m :age ?ma] [(> ?e 50)]] [] {:runs 3}]])
    (let [query '[:find ?f ?x :where [?f :kind "k"] [?f :age ?a]
                  [?f :friend ?x] [?x :age ?a]]]
      (examples
        {:friend reference}
        (concat [{:kind "k" :age 40 :friend 2} {:age 40}
                 {:kind "k" :age 20 :friend 4} {:age 40}
                 {:kind "k" :age 30 :friend 6} {:age 30}]
                (for [i (range 100 700)] {:db/id i :age 40}))
        [["402.06/filtered" (conj query '[(> ?a 5)])]
         ["402.06/unfiltered" query]]))
    (let [rows [{:db/id 10 :name "Ann"} {:db/id 11 :name "Bob"}
                {:db/id 1 :name "Cy" :friend 11}
                {:db/id 2 :name "Di" :friend 11}
                {:db/id 3 :name "Ed" :friend 10}]]
      (concat
        (examples
          {:friend reference} (assoc-in rows [3 :admin] true)
          [["402.07/scope"
            '[:find ?p :in $ ?a ?b :where [?p :friend ?f]
              (or-join [?f ?a ?b] [(= ?f ?a)]
                (and [(= ?f ?b)] [?p :admin true]))] [10 11]]])
        (examples
          {:friend reference :name unique-name} rows
          [["402.07/vector"
            '[:find ?p :in $ ?a ?b :where [?p :friend ?f]
              (or-join [?f ?a ?b] [(= ?f ?a)] [(= ?f ?b)])]
            [[:name "Bob"] 10]]
           ["402.07/plain" '[:find ?p :in $ ?a :where
                             [?p :friend ?f] [(= ?f ?a)]] [[:name "Bob"]]]])))
    (let [query '[:find [?b ...] :in $ % :where (anc 1 ?b)]]
      (examples
        {:child refs} (chain 5)
        [["402.08/nonlinear" query
          [[(first ancestor) '[(anc ?a ?b) (anc ?a ?x) (anc ?x ?b)]]]]
         ["402.08/linear" query [ancestor]]]))
    (let [rules '[[(path ?x ?y) [?x :edge ?y]]
                  [(path ?x ?y) (path ?x ?m) (path ?m ?y)]
                  [(linked ?e) (path ?e _)]]]
      (examples
        {:edge refs} [{:edge [2]} {:edge [3]} {:edge [1]}]
        [["402.08/cycle" '[:find ?x ?y :in $ % :where (path ?x ?y)] [rules]]
         ["402.04/cycle" '[:find ?x :in $ % :where (linked ?x)] [rules]]]))
    (examples
      {:home reference :work reference :name unique-name}
      [{:db/id 10 :name "Paris"} {:db/id 11 :name "Oslo"}
       {:db/id 1 :name "ann" :home 10 :work 10}
       {:db/id 2 :name "bob" :home 10 :work 11}
       {:db/id 3 :name "cy" :home 11 :work 10}]
      [["402.09/shared"
        '[:find ?name :where [?p :home ?c] [?p :work ?c] [?p :name ?name]]]
       ["402.09/city" '[:find ?name ?city :where [?p :home ?c] [?p :work ?c]
                        [?p :name ?name] [?c :name ?city]]]])
    (examples
      {} [{:open false} {:open true} {:open false}]
      [["402.10/right" '[:find ?e :where [?e :open ?o] [(= ?o false)]]]
       ["402.10/left" '[:find ?e :where [?e :open ?o] [(= false ?o)]]]
       ["402.10/input" '[:find ?e :in $ ?x :where [?e :open ?o] [(= ?o ?x)]]
        [false]]])
    (examples
      {:friend refs}
      [{:name "Ann" :friend [2 3] :banned true} {:name "Bob"} {:name "Cy"}
       {:name "Di" :friend [5]} {:name "Ed"}]
      [["402.11/wildcard"
        '[:find ?f :in $ ?p :where [?p :friend ?f] (not [?p :banned _])] [4]]
       ["402.11/variable"
        '[:find ?f :in $ ?p :where [?p :friend ?f] (not [?p :banned ?b])] [4]]
       ["402.11/string"
        '[:find ?f :in $ ?n :where [?p :friend ?f]
          (not [?x :name ?n] [?x :banned true])] ["Di"]]
       ["402.11/explicit"
        '[:find ?f :in $ ?p :where [?p :friend ?f]
          (not-join [?p] [?p :banned _])] [4]]])
    (examples
      {:name unique-name :boss reference :likes refs :age number-attr}
      [{:db/id 1 :name "ann"} {:db/id 500 :name "bob"}
       {:db/id 2 :boss 1} {:db/id 3 :boss 500}
       {:db/id 4 :likes [1 500] :age 30}]
      [["402.12/greater"
        '[:find ?e :where [?m :name "ann"] [?e :boss ?m] [(> ?m 100)]]]
       ["402.12/unequal"
        '[:find ?e :where [?m :name "ann"] [?e :boss ?m] [(not= ?m 1)]]]
       ["402.12/many"
        '[:find ?m ?e :where [?m :name "ann"] [?e :likes ?m] [?e :age ?a]
          [(> ?m 100)]]]])))

(defn range-cases [^long equal ^long greater]
  (let [id    (str "404/" equal "-" greater)
        above (for [^long v (range 1 (inc greater))] [(+ equal v) v])]
    (examples
      {:n number-attr}
      (map #(hash-map :n %) (concat (repeat equal 0) (range 1 (inc greater))))
      [[(str id "/open") '[:find ?e ?v :where [?e :n ?v] [(> ?v 0)]]
        [] {:chunks 4 :answer (set above)}]
       [(str id "/exclude")
        '[:find ?e :where [?e :n ?v] [(>= ?v 0)] [(not= ?v 0)]]
        [] {:answer (into #{} (map (comp vector first)) above)}]])))

(defn computed-joins [n]
  (let [body  '[[?x :t ?a] [?x :p ?p] [(+ ?a 1) ?b] [?y :t2 ?b] [?y :q ?q]]
        base  (into '[:find ?x ?y :where] body)
        probe (into '[:find ?x ?y :in $ ?keep :where] body)]
    (examples
      (zipmap [:t :t2 :p :q] (repeat number-attr))
      (concat (for [i (range n)] {:t i :p (mod i 7)})
              (for [i (range n)] {:t2 i :q (mod i 5)}))
      [["406/linked" base]
       ["406/filtered" (conj base '[(not= ?p ?q)]) []
        {:pair-limit n :probe-query (conj probe '[(?keep ?p ?q)])}]])))

(defn planning-cases [^long n]
  (let [pair {:planning-retract [1 :a 1]
              :planning {0.0    {:join-search :explore}
                         1.0e12 {:join-search   :execute
                                 :replan-search :execute}}}
        ;; Price the forward search between the remaining lookup work
        ;; and the cost of running both stages on the next invocation.
        paid (assoc-in pair [:planning (* 16.0 n)]
                       {:join-search :execute :replan-search :explore})]
    (concat
      ;; Two more edges than flags make the starting side unambiguous.
      (examples
        {:edge reference :a number-attr :v number-attr}
        (for [^long i (range 1 (+ n 3))]
          (cond-> {:edge (if (odd? i) 1 2) :v i}
            (<= i n) (assoc :a 1)))
        [["planning/forward"
          '[:find ?e ?v :where [?e :a 1] [?e :edge ?f] [?f :v ?v]] [] paid]
         ["planning/reverse"
          '[:find ?e ?v :where [?f :a 1] [?e :edge ?f] [?e :v ?v]] [] pair]])
      ;; A single star isolates the trial from join order. The middle
      ;; price admits discovery but the seed cost rules out the trial.
      (examples
        {:id (merge number-attr unique-name)
         :x number-attr :y number-attr :z number-attr}
        (for [^long i (range 1 (inc n))]
          {:id i :x i :y (- i) :z (inc i)})
        [["planning/producer"
          '[:find ?x ?y ?z :with ?e :where
            [?e :id 1] [?e :x ?x] [?e :y ?y] [?e :z ?z]]
          [] {:planning {0.0    {:producer-search :explore
                                 :producer-trial :explore}
                         10.0   {:producer-search :explore
                                 :producer-trial :execute}
                         1.0e12 {:producer-search :execute}}}]]))))

(def seeds
  (vec
    (concat
      (examples
        {} [{:job/completed-at "today"} {:job/completed-at "yesterday"}]
        [["371/count" '[:find (count ?j) :where [?j :job/completed-at _]]
          [] {:estimates [0 20000]}]
         ["371/bound" '[:find (count ?j) :in $ ?v :where
                         [?j :job/completed-at ?v]] ["today"]]])
      (examples
        {} [{:name "Ann" :email "a@x"} {:name "Bob"}]
        [["376/two" '[:find ?e :where [?e :name ?x] [?e :email ?y]]]
         ["376/repeat" '[:find ?e :where [?e :name ?x] [?e :name ?z]]]
         ["376/third" '[:find ?e :where [?e :name ?x] [?e :email ?y]
                        [?e :name ?z]]]])
      (examples
        {:uid unique-name :page reference :refs refs :text {}}
        [{:db/id 10 :uid "page"} {:db/id 11 :uid "todo"}
         {:db/id 1 :uid "a" :page 10 :refs [11] :text "TODO buy milk"}
         {:db/id 2 :uid "b" :page 10 :text "plain"}
         {:db/id 3 :uid "c" :page 10 :refs [10] :text "links to its page"}]
        [["400/reference" '[:find ?u :where [?b :uid ?u] [?b :page ?x]
                            (or-join [?b ?x] [?b :refs ?x])]]
         ["400/text"
          '[:find ?u :where [?b :uid ?u] [?b :text ?s]
            (or-join [?b ?s]
              (and [?t :uid "todo"] [?b :refs ?t]
                   [(clojure.string/includes? ?s "TODO")]))]]])
      issue-402
      (examples
        {} [{:name "Ann" :note "TODO call"} {:name "Bob" :note "DONE call"}
            {:name "Cy" :note "lunch"}]
        [["403/regex" '[:find ?n :where [?e :name ?n] [?e :note ?s]
                        [(re-pattern "TODO|DONE") ?re]
                        (not [(re-find ?re ?s)])]]
         ["403/function" '[:find ?n :where [?e :name ?n]
                           [(str "Ann") ?x] (not [?e :name ?x])]]])
      (examples
        {:child refs :tag refs :link refs}
        [{:name "root" :child [2 4]} {:name "a" :tag [1] :child [3]}
         {:name "b" :tag [5]} {:name "c" :tag [1]} {:name "d"}]
        [["403/branches"
          '[:find ?e ?n :in $ % :where [?e :name] (anc-name ?e ?n)
            (or (and [?e :tag ?t] (not [?t :name ?n]))
                (and [?e :link ?t] (not [?t :name ?n])))]
          ['[[(anc-name ?e ?n) [?p :child ?e] [?p :name ?n]]
             [(anc-name ?e ?n) [?p :child ?e] (anc-name ?p ?n)]]]]])
      (examples
        {:parent reference} [{:name "a" :level 1} {:name "b"}]
        [["403/later"
          '[:find ?n :in $ % :where [?e :name ?n] (label ?e ?x)
            (not [?t :name ?x] [?t :level ?h]) [(ground 2) ?h]]
          ['[[(label ?e ?s) [?e :name ?s]]
             [(label ?e ?s) [?e :parent ?p] (label ?p ?s)]]]]])
      (range-cases 32 16)
      (examples
        {:n number-attr} (map #(hash-map :n %) (range 6))
        (for [[id filters values]
              '[["points" [[(in ?v [1 3 4 5])]] [1 3 4 5]]
                ["lower" [[(in ?v [1 3 4 5])] [(>= ?v 3)]] [3 4 5]]
                ["upper" [[(in ?v [1 3 4 5])] [(<= ?v 4)]] [1 3 4]]
                ["intersection" [[(in ?v [1 3 4 5])] [(in ?v [3 4 5])]]
                 [3 4 5]]
                ["exclude" [[(in ?v [1 3 4 5])] [(not-in ?v [3])]] [1 4 5]]
                ["superset" [[(in ?v [1 3])] [(>= ?v 0)]] [1 3]]
                ["range" [[(>= ?v 1)] [(<= ?v 4)]] [1 2 3 4]]]]
          [(str "405/" id) (into '[:find ?v :where [?e :n ?v]] filters) []
           {:answer (into #{} (map vector) values)}]))
      (computed-joins 40)
      (planning-cases 2)
      (examples
        {:a number-attr} [{:a 1} {:a 2} {:a 4}]
        [["bounded-extrema/nonpositive"
          '[:find (min 0 ?a) (max 0 ?a) (min -1 ?a) (max -1 ?a)
            :where [?e :a ?a]]
          [] {:answer [[[] [] [] []]]}]])
      (examples
        {:parent refs :nation refs :role refs}
        [{:parent [2 3]} {:nation [2 3] :role [4 5]} {:nation [2] :role [5]}]
        [["posting/driving-keys"
          '[:find ?country ?e :where [1 :parent ?country]
            [?e :nation ?country] [?e :role 4]]
          [] {:answer #{[2 2] [3 2]}}]
         ["posting/independent-witnesses"
          '[:find ?e ?r :where [?e :nation 2] [?e :role 4] [?e :role ?r]]
          [] {:answer #{[2 4] [2 5]}}]])
      (let [rules '[[(kind ?e ?k) [?e :a _] [(ground "A") ?k]]
                    [(kind ?e ?k) [?e :b _] [(ground "B") ?k]]]]
        (examples
          {} [{:a 1} {:b 1}]
          [["408/variable" '[:find ?e ?k :in $ % :where (kind ?e ?k)]
            [rules]]
           ["408/constant" '[:find ?e :in $ % :where (kind ?e "A")] [rules]]
           ["408/input" '[:find ?e :in $ % ?k :where (kind ?e ?k)] [rules "A"]]
           ["408/filter" '[:find ?e :in $ % :where (kind ?e ?k) [(= ?k "A")]]
            [rules]]
           ["408/single" '[:find ?e :in $ % :where (kind ?e "A")]
            [[(first rules)]]]]))
      (examples
        {:n number-attr :to reference :kind {:db/valueType :db.type/string}}
        [{:n 3 :to 2} {:n 2 :kind "user"} {:n 7 :to 2}]
        [["411/ground" '[:find ?e :where
                         [(ground [3 7]) [?n ...]] [?e :n ?n]]
          [] {:answer #{[1] [3]}}]
         ["411/attributes" '[:find ?e ?a :in $ ?w [?a ...]
                             :where [?e ?a ?w]]
          [2 [:to :kind]] {:answer #{[1 :to] [3 :to]}}]])
      (examples
        {:n {:db/valueType :db.type/bigint}}
        [{:n 1} {:n 5} {:n 9223372036854775808N}]
        [["409/literal" '[:find ?e :where [?e :n 5]] [] {:answer #{[2]}}]
         ["409/input" '[:find ?e :in $ ?n :where [?e :n ?n]]
          [9223372036854775808N] {:answer #{[3]}}]
         ["409/predicates" '[:find ?e :where [?e :n ?v]
                             [(> ?v 2N)] [(in ?v [1 5 6])]]
          [] {:answer #{[2]}}]])
      (examples
        {:open {:db/valueType :db.type/boolean}} [{:open false}]
        [["cache/false" '[:find ?v . :where [1 :open ?v]]
          [] {:answer false}]
         ["return-map/empty" '[:find [?v] :keys value :where [2 :open ?v]]]
         ["return-map/false" '[:find [?v] :keys value :where [1 :open ?v]]
          [] {:answer {:value false}}]]))))

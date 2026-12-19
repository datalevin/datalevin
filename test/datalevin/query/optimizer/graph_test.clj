(ns datalevin.query.optimizer.graph-test
  (:require
   [clojure.test :refer [deftest is testing use-fixtures]]
   [datalevin.core :as d]
   [datalevin.query.optimizer.evidence :as evidence]
   [datalevin.query.optimizer.existence-placement :as placement]
   [datalevin.test.core :refer [db-fixture]])
  (:import
   [java.io Closeable]))

(use-fixtures :each db-fixture)

(defn- blocks []
  (let [schema {:uid  {:db/unique :db.unique/identity}
                :page {:db/valueType :db.type/ref}
                :refs {:db/valueType   :db.type/ref
                       :db/cardinality :db.cardinality/many}
                :text {}}
        conn   (d/create-conn nil schema {:wal? false :cache-limit 0})]
    (d/transact! conn [{:db/id 10 :uid "page"}
                       {:db/id 11 :uid "todo"}
                       {:db/id 1 :uid "a" :page 10 :refs [11] :text "TODO milk"}
                       {:db/id 2 :uid "b" :page 10 :text "plain"}
                       {:db/id 3 :uid "c" :page 10 :refs [10] :text "links"}])
    conn))

(deftest or-join-retains-outer-constraints
  (with-open [^Closeable conn (blocks)]
    (let [db @conn]
      (testing "a link to the same entity must still filter it (issue 400)"
        (is (= #{["c"]}
               (d/q '[:find ?u :where [?b :uid ?u] [?b :page ?x]
                      (or-join [?b ?x] [?b :refs ?x])]
                    db)))
        (is (= #{["a"]}
               (d/q '[:find ?u :where [?b :uid ?u] [?b :text ?s]
                      (or-join [?b ?s]
                        (and [?t :uid "todo"] [?b :refs ?t]
                             [(clojure.string/includes? ?s "TODO")])
                        (and [?t :uid "done"] [?b :refs ?t]
                             [(clojure.string/includes? ?s "DONE")]))]
                    db))))
      (testing "the page reference and the disjunction must both hold"
        (is (= #{["c"]}
               (d/q '[:find ?u :where [?b :uid ?u] [?b :page ?p]
                      [?p :uid ?name]
                      (or-join [?b ?name]
                        (and [?b :refs ?ref] [?ref :uid ?name]))]
                    db))))
      (testing "a predicate consumes the outer value from another entity"
        (is (= #{["a" "TODO milk"]}
               (d/q '[:find ?u ?s :where [?b :uid ?u] [?v :text ?s]
                      (or-join [?b ?s]
                        (and [?t :uid "todo"] [?b :refs ?t]
                             [(clojure.string/includes? ?s "TODO")]))]
                    db))))
      (testing "a rule can also filter two columns of the same entity"
        (is (= #{["c"]}
               (d/q '[:find ?u :in $ %
                      :where [?b :uid ?u] [?b :page ?x] (links ?b ?x)]
                    db
                    '[[(links ?b ?x) [?b :refs ?x]]
                      [(links ?b ?x) [?b :other ?x]]]))))
      (testing "a later predicate can read a second output of the join"
        (is (= #{["a" "TODO milk"]}
               (d/q '[:find ?u ?s :where [?a :uid ?u] [?p :uid ?name]
                      (or-join [?a ?name ?s]
                        (and [?a :page ?x] [?x :uid ?name] [?a :text ?s]))
                      [(clojure.string/includes? ?s "TODO")]]
                    db))))
      (testing "two disjunctions can constrain the same target"
        (is (= #{["c" "page"]}
               (d/q '[:find ?u ?name :where [?b :uid ?u] [?p :uid ?name]
                      (or-join [?b ?name]
                        (and [?b :page ?x] [?x :uid ?name]))
                      (or-join [?b ?name]
                        (and [?b :refs ?y] [?y :uid ?name]))]
                    db))))
      (testing "two independent starting entities can reach the same page"
        (is (= 9 (count
                   (d/q '[:find ?s ?t ?name
                          :where
                          [?a :text ?s] [?b :text ?t] [?p :uid ?name]
                          (or-join [?a ?name]
                            (and [?a :page ?x] [?x :uid ?name]))
                          (or-join [?b ?name]
                            (and [?b :page ?y] [?y :uid ?name]))]
                        db))))))))

(deftest repeated-value-on-one-entity
  (with-open [^Closeable conn (blocks)]
    (d/transact! conn [[:db/add 3 :refs 11] [:db/add 3 :refs 3]])
    (let [db @conn]
      (is (= #{["c" 10]}
             (d/q '[:find ?u ?x :where [?b :uid ?u]
                    [?b :page ?x] [?b :refs ?x]]
                  db)))
      (is (= #{["c"]}
             (d/q '[:find ?u :where [?b :uid ?u]
                    [?b :refs ?x] [?b :page ?x]]
                  db)))
      (is (= 1 (d/q '[:find (count ?b) . :where
                      [?b :page ?x] [?b :refs ?x]]
                    db)))
      (is (= #{["c"]}
             (d/q '[:find ?__scan2_0 :where [?b :uid ?__scan2_0]
                    [?b :page ?x] [?b :refs ?x]]
                  db)))
      (is (= #{[3]} (d/q '[:find ?b :where [?b :refs ?b]] db))))))

(defn- check-rows [db query expected]
  (is (= expected (set (d/q query db))))
  (is (= expected (set ((d/prepare-q db query) []))))
  (is (= expected (set (:result (d/explain {:run? true} query db))))))

(deftest repeated-variable-after-materialization
  (let [schema {:k {:db/valueType :db.type/keyword}
                :c {:db/valueType :db.type/ref}}
        query  '[:find ?v :where [?v :k :bar] [?v :c ?v]]]
    (with-open [^Closeable conn (d/create-conn nil schema {:cache-limit 0})]
      (d/transact! conn (mapv (fn [^long i]
                                {:db/id i :k :bar :c (inc (rem i 4))})
                              (range 1 5)))
      (d/with-read-transaction [db conn]
        (check-rows db query #{}))
      (d/transact! conn [[:db/add 2 :c 2]])
      (let [high (evidence/with-estimator
                   @conn :high
                   (fn [{:keys [quantity]}]
                     (case quantity :scan-entries 3000 :star-rows 2000 nil)))]
        (doseq [db [@conn high]]
          (check-rows db query #{[2]})
          (is (= #{[2]} (set (d/q '[:find ?v :in $ [?v ...]
                                     :where [?v :c ?v]]
                                   db [1 2 3 4])))))))))

(deftest inequalities-match-collection-order-without-pagination
  ;; JVM strings compare UTF-16 units. UUIDs compare two signed longs.
  (doseq [[vt values]
          [[:db.type/string ["😀" "Ａ"]]
           [:db.type/uuid [#uuid "80000000-0000-0000-0000-000000000000"
                           #uuid "00000000-0000-0000-8000-000000000000"
                           #uuid "00000000-0000-0000-0000-000000000000"]]]]
    (let [schema {:v {:db/valueType vt}}
          ids    (range 1 (inc (count values)))
          data   (mapv #(vector %1 :v %2) ids values)]
      (with-open [^Closeable conn (d/create-conn nil schema {:cache-limit 0})]
        (d/transact! conn (mapv #(into [:db/add] %) data))
        (doseq [op    '[< <= > >=]
                bound values
                pred  [(list op '?v bound) (list op bound '?v)]]
          (testing (pr-str pred)
            (let [query [:find '?v :where '[?e :v ?v] [pred]]]
              (check-rows @conn query (set (d/q query data))))))))))

(deftest chained-comparisons-preserve-every-operand
  (let [schema {:x {:db/valueType :db.type/long}}
        all    #{[1] [2] [3] [4]}]
    (with-open [^Closeable conn (d/create-conn nil schema {:cache-limit 0})]
      (d/transact! conn (mapv #(hash-map :x %) (range 1 5)))
      (doseq [[pred rows] [['(< ?v 3 5) #{[1] [2]}]
                           ['(> 5 3 ?v) #{[1] [2]}]
                           ['(< 0 ?v ?v 5) #{}]
                           ['(<= ?v ?v) all]
                           ['(>= 4 ?v 2) #{[2] [3] [4]}]]]
        (check-rows @conn (conj '[:find ?v :where [?u :x ?v]] [pred]) rows)))))

(deftest sample-binds-each-occurrence-of-a-many-attribute
  (let [schema {:a {:db/valueType :db.type/ref
                    :db/cardinality :db.cardinality/many}
                :c {:db/valueType :db.type/ref}}
        query  '[:find ?u ?w ?v
                 :where [?u :a ?w] [?w :c ?v] [?u :a ?v]
                 (not-join [?v] [?v :c 999])]
        rows   (set (map #(vector 1 % 3) (range 2 7)))]
    (with-open [^Closeable conn (d/create-conn nil schema {:cache-limit 0})]
      (d/transact! conn (into [{:db/id 1 :a [2 3 4 5 6]}]
                              (map #(hash-map :db/id % :c 3) (range 2 102))))
      (d/with-read-transaction [db conn]
        (check-rows db query rows)
        (is (= :cost (get-in (d/explain {} query db)
                             [:existence-placement 0 :strategy])))
        (binding [placement/*strategy* :late]
          (is (= rows (set (d/q query db)))))))))

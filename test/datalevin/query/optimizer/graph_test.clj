(ns datalevin.query.optimizer.graph-test
  (:require
   [clojure.test :refer [deftest is testing use-fixtures]]
   [datalevin.core :as d]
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
      (testing "two disjunctions can constrain the same target"
        (is (= #{["c" "page"]}
               (d/q '[:find ?u ?name :where [?b :uid ?u] [?p :uid ?name]
                      (or-join [?b ?name]
                        (and [?b :page ?x] [?x :uid ?name]))
                      (or-join [?b ?name]
                        (and [?b :refs ?y] [?y :uid ?name]))]
                    db)))))))

(deftest repeated-value-on-one-entity
  (with-open [^Closeable conn (blocks)]
    (d/transact! conn [[:db/add 3 :refs 11]])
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
                    db))))))

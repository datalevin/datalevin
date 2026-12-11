(ns datalevin.rules.eav-specialize-test
  (:require
   [clojure.test :refer [deftest is testing]]
   [datalevin.core :as d]
   [datalevin.query :as q]))

(def ^:private sg-rules
  '[[(sg ?x ?y) [?x :sib ?y]]
    [(sg ?x ?y) [?x :par ?z] (sg ?z ?z1) [?y :par ?z1]]])

(defn- cyclic-sg-datoms
  "A strongly connected par graph over `n` nodes, so a bound query demands
   every node, with sibling edges on a few nodes."
  [^long n]
  (concat
    (for [i (range 1 (inc n))]
      [:db/add i :par (inc (mod i n))])
    (for [i (range 1 (inc n))]
      [:db/add i :par (inc (mod (+ i 7) n))])
    (for [i (range 1 (inc n) 5)]
      [:db/add i :sib (inc (mod (+ i 3) n))])))

(deftest bound-synchronized-matches-filtered-full-result
  (doseq [n [40 300]]
    (let [conn (d/create-conn
                 nil
                 {:par {:db/valueType   :db.type/ref
                        :db/cardinality :db.cardinality/many}
                  :sib {:db/valueType   :db.type/ref
                        :db/cardinality :db.cardinality/many}}
                 {:kv-opts {:inmemory? true}})]
      (try
        (d/transact! conn (cyclic-sg-datoms n))
        (binding [q/*cache?* false]
          (let [db   (d/db conn)
                full (d/q '[:find ?x ?y :in $ % :where (sg ?x ?y)]
                          db sg-rules)]
            (testing (str n " nodes")
              (is (seq full))
              (doseq [b [1 2 17]]
                (is (= (set (keep (fn [[x y]] (when (= x b) [y])) full))
                       (d/q '[:find ?y :in $ % ?b :where (sg ?b ?y)]
                            db sg-rules b)))
                (is (= (set (keep (fn [[x y]] (when (= y b) [x])) full))
                       (d/q '[:find ?x :in $ % ?b :where (sg ?x ?b)]
                            db sg-rules b)))))))
        (finally
          (d/close conn))))))

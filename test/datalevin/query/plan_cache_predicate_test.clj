(ns datalevin.query.plan-cache-predicate-test
  (:require
   [clojure.test :refer [deftest is]]
   [datalevin.core :as d]
   [datalevin.query :as q])
  (:import
   [datalevin.utl LRUCache]))

(def ^:dynamic *accept-name* (constantly false))

(deftest pushed-predicate-cache-identity
  (with-open [^java.io.Closeable conn
              (d/create-conn nil {:name {:db/valueType :db.type/string}}
                                  {:kv-opts {:inmemory? true}})]
    (d/transact! conn [{:name "ABC1"} {:name "ABC2"} {:name "ABC3"}])
    (let [cache    (LRUCache. 32)
          run-like (fn [pattern]
                     (d/q '[:find ?v :in $ ?pat :where [?e :name ?v]
                            [(like ?v ?pat)]] @conn pattern))
          custom   '[:find ?v :where [?e :name ?v]
                     [(datalevin.query.plan-cache-predicate-test/*accept-name*
                        ?v)]]]
      (binding [q/*cache?*     false
                q/*plan-cache* cache]
        (is (= #{["ABC1"]} (run-like "ABC%1")))
        (is (= #{["ABC2"]} (run-like "ABC%2")))
        (let [entries (mapv (fn [k] [k (.get cache k)]) (.keys cache))]
          (is (= 2 (count entries)))
          (is (= #{["ABC1"]} (run-like "ABC%1")))
          (is (= 2 (count (.keys cache))))
          (is (every? (fn [[k v]] (identical? v (.get cache k))) entries)))
        (let [queries (doall (for [pattern (take 16 (cycle ["ABC%1" "ABC%2"]))]
                               (future (run-like pattern))))]
          (is (= (take 16 (cycle [#{["ABC1"]} #{["ABC2"]}]))
                 (map deref queries))))
        (let [run-or (fn [pattern]
                       (d/q '[:find ?v :in $ ?p :where [?e :name ?v]
                              [(or (like ?v ?p) (like ?v "ABC%3"))]] @conn
                            pattern))]
          (is (= #{["ABC1"] ["ABC3"]} (run-or "ABC%1")))
          (is (= #{["ABC2"] ["ABC3"]} (run-or "ABC%2")))
          (is (= #{["ABC1"] ["ABC3"]} (run-or "ABC%1"))))
        (doseq [name ["ABC2" "ABC3" "ABC1"]]
          (binding [*accept-name* #(= % name)]
            (is (= #{[name]} (d/q custom @conn)))))
        (is (not-any? fn? (tree-seq coll? seq (vec (.keys cache)))))))))

(deftest disjunctive-like-ranges-preserve-matches
  (with-open [conn (d/create-conn nil {:label {:db/valueType :db.type/string}})]
    (let [values ["A" "Ab" "Ab\u0000" "Ab_z" "Abc" "Ac" "B" "Bé" "C" "zAb"]
          run    (fn [pred]
                   (d/explain {:run? true}
                     [:find '?e '?x :where '[?e :label ?x] [pred]] @conn))]
      (d/transact! conn (map-indexed (fn [i s] {:db/id (inc i) :label s})
                                     values))
      (let [plan (run '(or (like ?x "Ab%") (like ?x "Ab!_%") (like ?x "B%")))]
        (is (= #{[2 "Ab"] [3 "Ab\u0000"] [4 "Ab_z"] [5 "Abc"] [7 "B"] [8 "Bé"]}
               (set (:result plan))))
        (is (re-find #"by range" (pr-str (:plan plan)))))
      ;; One unbounded arm requires the full scan.
      (is (= #{[2 "Ab"] [3 "Ab\u0000"] [4 "Ab_z"] [5 "Abc"] [10 "zAb"]}
             (set (:result (run '(or (like ?x "Ab%") (like ?x "%Ab"))))))))))

(deftest repeated-string-postings-use-the-current-read-view
  (with-open [conn (d/create-conn nil {:label {:db/valueType :db.type/string}}
                                 {:background-sampling? false})]
    (let [stem     (apply str (repeat 640 "x"))
          giant    (str stem "-hit")
          query    '[:find ?e ?label :where [?e :label ?label]
                     [(like ?label "%hit%")] [(not-like ?label "%omit%")]]
          ids-only '[:find ?e :where [?e :label ?label]
                     [(like ?label "%hit%")] [(not-like ?label "%omit%")]]
          cache    (LRUCache. 32)]
      (d/transact! conn
        (concat (for [id (range 10 4110)] {:db/id id :label "miss"})
                [{:db/id 1 :label giant}
                 {:db/id 2 :label (str stem "-omit-hit")}
                 {:db/id 3 :label "hit"} {:db/id 4 :label "hit"}]))
      (binding [q/*cache?*     false
                q/*plan-cache* cache]
        (let [plan (d/explain {:run? true} query @conn)]
          (is (re-find #"filtering distinct values" (pr-str (:plan plan))))
          (is (= #{[1 giant] [3 "hit"] [4 "hit"]} (set (:result plan)))))
        (is (= #{[1] [3] [4]} (d/q ids-only @conn)))
        (d/transact! conn [[:db/retract 3 :label "hit"]
                           {:db/id 5 :label "new-hit"}])
        (is (= #{[1] [4] [5]} (d/q ids-only @conn)))
        (is (= #{[1 giant] [4 "hit"] [5 "new-hit"]} (d/q query @conn)))))))

(ns datalevin.query.plan-cache-predicate-test
  (:require [clojure.test :refer [deftest is]]
            [datalevin.core :as d]
            [datalevin.query :as q])
  (:import [datalevin.utl LRUCache]))

(def ^:dynamic *accept-name* (constantly false))

(deftest pushed-predicate-cache-identity
  (with-open [^java.io.Closeable conn (d/create-conn nil {:name {:db/valueType :db.type/string}}
                                  {:kv-opts {:inmemory? true}})]
    (d/transact! conn [{:name "ABC1"} {:name "ABC2"} {:name "ABC3"}])
    (let [cache (LRUCache. 32)
          run-like (fn [pattern]
                     (d/q '[:find ?v :in $ ?pat :where [?e :name ?v]
                            [(like ?v ?pat)]] @conn pattern))
          custom '[:find ?v :where [?e :name ?v]
                   [(datalevin.query.plan-cache-predicate-test/*accept-name* ?v)]]]
      (binding [q/*cache?* false q/*plan-cache* cache]
        (is (= #{["ABC1"]} (run-like "ABC%1")))
        (is (= #{["ABC2"]} (run-like "ABC%2")))
        (let [entries (mapv (fn [k] [k (.get cache k)]) (.keys cache))]
          (is (= 2 (count entries)))
          (is (= #{["ABC1"]} (run-like "ABC%1")))
          (is (= 2 (count (.keys cache))))
          (is (every? (fn [[k v]] (identical? v (.get cache k))) entries)))
        (let [queries (doall (for [pattern (take 16 (cycle ["ABC%1" "ABC%2"]))]
                               (future (run-like pattern))))]
          (is (= (take 16 (cycle [#{["ABC1"]} #{["ABC2"]}])) (map deref queries))))
        (let [run-or (fn [pattern]
                       (d/q '[:find ?v :in $ ?p :where [?e :name ?v]
                              [(or (like ?v ?p) (like ?v "ABC%3"))]] @conn pattern))]
          (is (= #{["ABC1"] ["ABC3"]} (run-or "ABC%1")))
          (is (= #{["ABC2"] ["ABC3"]} (run-or "ABC%2")))
          (is (= #{["ABC1"] ["ABC3"]} (run-or "ABC%1"))))
        (doseq [name ["ABC2" "ABC3" "ABC1"]]
          (binding [*accept-name* #(= % name)]
            (is (= #{[name]} (d/q custom @conn)))))
        (is (not-any? fn? (tree-seq coll? seq (vec (.keys cache)))))))))

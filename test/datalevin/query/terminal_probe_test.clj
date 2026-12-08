(ns datalevin.query.terminal-probe-test
  (:require
   [clojure.string :as str]
   [clojure.test :refer [deftest is use-fixtures]]
   [datalevin.core :as d]
   [datalevin.db :as db]
   [datalevin.query :as q]
   [datalevin.query.optimizer.terminal-probe :as probe]
   [datalevin.util :as u])
  (:import
   [datalevin.utl LRUCache]))

(def ^:private chain
  '[:find ?a ?b ?c :in $ ?group :where
    [?a :a/group ?group] [?b :b/a ?a] [?c :c/b ?b] [?c :c/keep true]])

(def ^:private schema
  {:a/group {:db/valueType :db.type/long}
   :b/a     {:db/valueType :db.type/ref}
   :c/b     {:db/valueType :db.type/ref}
   :c/keep  {:db/valueType :db.type/boolean}})

(def ^:private n 256)
(def ^:private hot-degree 2048)

(defn- group-id [i] (case (mod i 32) 0 1 1 2 0))

(defn- children [i]
  (let [first-child (+ (* 2 n) 1 (* i hot-degree))]
    (range first-child (+ first-child (if (= 1 (group-id i)) hot-degree 1)))))

(defn- fixture-datoms []
  (mapcat (fn [i]
            (let [a (inc i)
                  b (+ n a)]
              (concat [(d/datom a :a/group (group-id i)) (d/datom b :b/a a)]
                      (mapcat (fn [j c]
                                [(d/datom c :c/b b)
                                 (d/datom c :c/keep (zero? (mod j 64)))])
                              (range) (children i)))))
          (range n)))

(def ^:dynamic *database* nil)

(use-fixtures :once
  (fn [f]
    (let [database (d/init-db (fixture-datoms) nil schema
                              {:background-sampling? false})]
      (try (binding [*database* database] (f))
           (finally (d/close-db database))))))

(defn- init-step [database group]
  (get-in (d/explain {} chain database group) [:plan '$ 0 0 :steps 0]))

(deftest terminal-probe-selection
  (let [on       *database*
        off      (db/with-runtime-opts on {:terminal-join-probe? false})
        explicit (db/with-runtime-opts on {:terminal-join-probe? true})]
    (binding [q/*cache?*                  false
              q/*plan-cache*              (LRUCache. 20)
              u/*reservoir-sampling-seed* 396]
      (is (nil? (probe/query-budget [off])))
      (doseq [[view g attr] [[off 1 :a/group] [on 1 :c/keep] [on 2 :a/group]
                             [off 1 :a/group] [explicit 1 :c/keep]
                             [on 1 :c/keep]]]
        (is (str/includes? (str (init-step view g)) (str attr)))
        (is (= (into #{} (for [i (range n) :when (= g (group-id i))
                               c (take-nth 64 (children i))]
                           [(inc i) (+ n (inc i)) c]))
               (d/q chain view g)))))))

(deftest terminal-probe-cache-and-budget
  (let [on     *database*
        budget (probe/query-budget [1 on])]
    (binding [probe/*budget*              budget
              q/*cache?*                  false
              q/*plan-cache*              (LRUCache. 20)
              u/*reservoir-sampling-seed* 396]
      (is (identical? budget (probe/query-budget [on])))
      (d/explain {} '[:find ?a ?b :where [?a :a/group 1] [?b :b/a ?a]] on)
      (is (.get ^java.util.concurrent.atomic.AtomicBoolean budget))
      (is (str/includes? (str (init-step on 1)) ":c/keep"))
      (is (false? (.get ^java.util.concurrent.atomic.AtomicBoolean budget)))
      (is (str/includes? (str (init-step on 1)) ":c/keep"))
      (binding [q/*plan-cache* (LRUCache. 20)]
        (is (str/includes? (str (init-step on 1)) ":a/group"))))))

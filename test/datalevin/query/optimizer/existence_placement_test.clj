(ns datalevin.query.optimizer.existence-placement-test
  (:require
   [clojure.test :refer [deftest is testing use-fixtures]]
   [datalevin.constants :as c]
   [datalevin.core :as d]
   [datalevin.query :as q]
   [datalevin.query.optimizer.existence-placement :as placement]
   [datalevin.test.core :refer [db-fixture]]
   [datalevin.util :as u])
  (:import
   [datalevin.utl LRUCache]
   [java.io Closeable]))

(use-fixtures :each db-fixture)

(def ^:private schema
  {:a       {:db/valueType :db.type/long}
   :b       {:db/valueType :db.type/long}
   :c       {:db/valueType :db.type/long}
   :copies  {:db/valueType :db.type/long}
   :except  {:db/valueType :db.type/ref}
   :block   {:db/valueType :db.type/boolean}
   :other   {:db/valueType :db.type/boolean}
   :private {:db/valueType :db.type/long}})

(defn- fixture [f]
  (with-open [^Closeable conn (d/create-conn nil schema
                                            {:background-sampling? false
                                             :cache-limit 0})]
    (d/transact! conn
      (concat
        (for [^long i (range 96)] {:db/id (inc i) :a i :copies i})
        (for [^long i (range 96)] {:db/id (+ 101 i) :copies i})
        (for [^long i (range 100)
              :let [keep? (zero? (rem i 13))]]
          (cond-> {:db/id (+ 201 i) :b i :block (not keep?) :other keep?}
            (< i 96)    (assoc :except (inc i))
            (not keep?) (assoc :private -1)))
        (for [^long i (range 100)] {:db/id (+ 301 i) :c i})))
    ;; Exercise the search on small, exhaustively enumerable inputs.
    (binding [c/init-exec-size-threshold 64
              u/*reservoir-sampling-seed* 396
              q/*cache?* false
              q/*plan-cache* (LRUCache. 64)]
      (f conn))))

(def ^:private two '[:find ?x ?y :where [?x :a ?v] [?y :b ?v]])
(def ^:private three
  '[:find ?x ?y ?z :where [?x :a ?v] [?y :b ?v] [?z :c ?v]])
(def ^:private anti '(not-join [?y] [?y :block true]))
(def ^:private weak '(not-join [?y] [?y :other true]))
(def ^:private semi '(not-join [?y] (not-join [?y] [?y :other true])))

(defn- explain [query database]
  (let [info (d/explain {:run? true} query database)]
    [(first (:existence-placement info)) (:result info)]))

(defn- oracle [base check]
  (set (for [^long i (range 96)
             :when (= (not= check weak) (zero? (rem i 13)))]
         (cond-> [(inc i) (+ 201 i)]
           (= base three) (conj (+ 301 i))))))

(defn- legal-placements [orders]
  (set (for [{:keys [order alternatives]} orders
             {:keys [site]}               alternatives]
         [(mapv peek order) site])))

(deftest compare-orders-and-sites
  (fixture
    (fn [conn]
      (doseq [base  [two three]
              check [anti weak semi]]
        (let [query (conj base check)
              [choice result] (explain query @conn)
              orders  (:orders choice)
              first?  (not= check weak)
              exact   (binding [placement/*min-improvement* 1.0
                                placement/*max-orders* 6
                                placement/*sample-size* 768]
                        (first (explain query @conn)))
              prices  (mapcat :alternatives (:orders exact))
              optimal (apply min (map :cost prices))]
          (is (= (oracle base check) (set result)))
          (is (= :cost (:strategy choice)))
          (is (= optimal (:cost exact)))
          (is (= 2 (count orders)))
          (is (= (if (= two base) 0 4) (:untried choice)))
          (is (zero? (long (:untried exact))))
          (is (= (:sample-work choice) (reduce + (map :sample-work orders))))
          (is (<= (:sample-work choice) placement/*max-rows*))
          (is (= (if first? 0 (dec (count (:order choice)))) (:site choice)))
          (is (= first? (= '[?y] (first (:order choice)))))
          (is (= first? (not= (:order choice) (:order (first orders)))))
          (testing "every permutation and every prefix binding ?y"
            (let [perms (if (= base two)
                          '[[?x ?y] [?y ?x]]
                          '[[?x ?y ?z] [?x ?z ?y] [?y ?x ?z]
                            [?y ?z ?x] [?z ?x ?y] [?z ?y ?x]])]
              (is (= (set (for [order perms
                                site  (range (count order))
                                :let  [prefix (take (inc (long site)) order)]
                                :when (some #{'?y} prefix)]
                            [order site]))
                     (legal-placements (:orders exact))))))
          (is (= (set result)
                 (binding [placement/*strategy* :late]
                   (set (d/q query @conn))))))))))

(deftest scope-and-multiplicity
  (fixture
    (fn [conn]
      (let [db @conn]
        (testing "private ?x cannot capture a :with witness"
          (let [query '[:find ?v :with ?x
                        :where [?x :copies ?v] [?y :b ?v]
                        (not-join [?y] [?y :private ?x])]
                [decision rows] (explain query db)]
            (is (= (frequencies (mapcat #(repeat 2 [%]) (range 0 96 13)))
                   (frequencies rows)))
            (is (= 0 (:site decision)))))
        (testing "correlation with the second key rules out the first site"
          (let [query '[:find ?x ?y
                        :where [?x :copies ?v] [?y :b ?v]
                        (not-join [?y ?x] [?y :except ?x])]
                [decision rows] (explain query db)]
            (is (= 1 (:site decision)))
            (is (= (set (for [^long i (range 96)] [(+ 101 i) (+ 201 i)]))
                   (set rows)))))
        (testing "a guarded division stays after its guard"
          (let [query '[:find ?v ?r
                        :where [?x :a ?v] [?y :b ?v]
                        (not-join [?y] [?y :other true])
                        [(/ 1 ?v) ?r]]
                [decision rows] (explain query db)]
            (is (nil? (:orders decision)))
            (is (= (set (for [^long i (range 96) :when (pos? (rem i 13))]
                          [i (/ 1 i)]))
                   (set rows)))))))))

(deftest placement-reuse-and-decline
  (fixture
    (fn [conn]
      (let [query (conj two anti)
            [choice rows] (explain query @conn)
            [cached again] (explain query @conn)]
        (is (:cache-hit? cached))
        (is (= (:orders choice) (:orders cached)))
        (is (= (set rows) (set again)))
        (is (not-any? #(and (map? %)
                            (some (partial contains? %) [:plan :tuples :rel]))
                      (tree-seq coll? seq cached)))
        (binding [c/init-exec-size-threshold 1000]
          (let [[small actual] (explain query @conn)]
            (is (nil? (:orders small)))
            (is (= (set rows) (set actual)))))
        (binding [placement/*max-rows* 1]
          (let [[decision actual] (explain query @conn)]
            (is (= :sample-budget (:reason decision)))
            (is (= 1 (:site decision)))
            (is (= (set rows) (set actual)))))
        (testing "an exhausted rival preserves the priced incumbent"
          (let [work (get-in choice [:orders 0 :sample-work])]
            (binding [placement/*max-rows* work]
              (let [[decision actual] (explain query @conn)]
                (is (= :sample-budget (get-in decision [:orders 1 :reason])))
                (is (= (:order decision) (get-in decision [:orders 0 :order])))
                (is (= work (:sample-work decision)))
                (is (= (set rows) (set actual)))))))
        (d/transact! conn [{:db/id 201 :block true}])
        (let [[fresh actual] (explain query @conn)]
          (is (not (:cache-hit? fresh)))
          (is (= (disj (set rows) [1 201]) (set actual))))))))

(ns datalevin.query.execute.ordered-count-test
  (:require
   [clojure.test :refer [deftest is use-fixtures]]
   [datalevin.constants :as c]
   [datalevin.core :as d]
   [datalevin.parser :as dp]
   [datalevin.query :as q]
   [datalevin.query.aggregate :as aggregate]
   [datalevin.query.execute :as execute]
   [datalevin.query.execute.ordered-count :as ordered]
   [datalevin.query.optimizer.memo :as memo]
   [datalevin.query.optimizer.requirements :as req]
   [datalevin.query.plan-cache :as pc]
   [datalevin.relation :as r]
   [datalevin.test.core :refer [db-fixture]])
  (:import
   [datalevin.utl LRUCache]
   [java.io Closeable]))

(use-fixtures :each db-fixture)

(def ^:private by-key
  '[:find ?k (count ?a) :where [?a :a ?k] [?b :b ?k] :order-by [?k :asc]])

(def ^:private with-witness
  '[:find ?k (count ?a) :with ?b
    :where [?a :a ?k] [?b :b ?k] :order-by [?k :asc]])

(deftest ordered-join-groups-keep-the-complete-basis
  (let [schema (zipmap [:a :b :c] (repeat {:db/valueType :db.type/long}))
        cache  (LRUCache. 8)]
    (with-open [^Closeable conn (d/create-conn nil schema
                                               {:wal? false :cache-limit 0})]
      (d/transact! conn [{:db/id 1 :a -1 :b -1 :c -1}
                         {:db/id 2 :a -1 :b -1}
                         {:db/id 3 :a 0 :b 0 :c 0}
                         {:db/id 4 :a 7 :b 7 :c 7}
                         {:db/id 5 :a 7 :b 7}
                         {:db/id 6 :a 7}])
      (binding [q/*cache?*        false
                pc/*plan-cache*   cache
                c/plan-search-max 1]
        (let [db       @conn
              counts   [[-1 2] [0 1] [7 3]]
              pairs    [[-1 4] [0 1] [7 6]]
              reordered
              '[:find (count ?a) ?k
                :where [?a :a ?k] [?b :b ?k] :order-by [?k :asc]]
              by-count (conj (pop by-key) [1 :asc])
              desc     (into (pop with-witness) '[[?k :desc] :limit 2])
              three
              '[:find ?k (count ?a)
                :where [?a :a ?k] [?b :b ?k] [?c :c ?k]
                :order-by [?k :asc]]]
          (doseq [[form expected] [[by-key counts] [with-witness pairs]
                                   [reordered [[2 -1] [1 0] [3 7]]]
                                   [three counts]]]
            (is (= expected (vec (d/q form db))))
            (let [info (d/explain {:run? true} form db)
                  agg  (:unique-group-aggregation info)]
              (is (= :ordered-count (:aggregation agg)))
              (is (:order-verified agg))
              (is (= 3 (:group-count agg)))))
          (is (= [[0 1]]
                 (vec (d/q (into with-witness [:limit 1 :offset 1]) db))))
          (is (= [[7 6] [0 1]] (vec (d/q desc db))))
          (is (= [[0 1] [-1 2] [7 3]] (vec (d/q by-count db))))
          (binding [aggregate/*unique-group-aggregation?* false]
            (let [info (d/explain {:run? true} with-witness db)]
              (is (nil? (:unique-group-aggregation info)))
              (is (= pairs (:result info)))))
          (is (= counts (vec (d/q by-key db)))))))))

(defn- planned [parsed]
  (let [consumer (req/grouped-count parsed)
        hint     (memo/opportunity consumer '{:ordering [?k :asc]})]
    {:plan {'$ [[{:prefix-opportunity hint}]]}}))

(deftest replay-the-entire-relation-on-a-failed-order-check
  (let [parsed  (dp/parse-query (into with-witness [:offset 1 :limit 1]))
        process (execute/result-processor parsed)
        rows    [[1 3 4] [2 1 2] [3 1 2] [2 1 3] [2 1 2]]
        rel     (r/relation! '{?k 0 ?a 1 ?b 2} (mapv object-array rows))
        context (assoc (planned parsed) :parsed-q parsed :rels [rel])]
    (is (nil? (ordered/aggregate parsed context rel)))
    (is (= [[2 2]] (vec (process parsed context))))
    (is (= rows (mapv vec (:tuples rel))))))

(deftest verify-realized-order-before-reusing-it
  (let [parsed  (dp/parse-query with-witness)
        context (planned parsed)
        run     (fn [rows]
                  (ordered/aggregate parsed context
                                     {:attrs  '{?k 0 ?a 1 ?b 2}
                                      :tuples (mapv object-array rows)}))]
    (is (= [[1 2] [2 1]] (:rows (run [[1 1 1] [1 1 2] [1 1 1] [2 1 2]]))))
    (is (= [] (:rows (run []))))
    (is (nil? (run [[1 2 3] [2 1 2] [1 1 1]])))
    (is (nil? (run [[1 2 3] [2.0 1 2]])))
    (is (nil? (run [[1 2 3] [2 1]])))
    (is (nil? (ordered/aggregate
                parsed (planned (dp/parse-query by-key))
                {:attrs '{?k 0 ?a 1 ?b 2} :tuples []})))
    (is (nil? (ordered/aggregate parsed context
                                 {:attrs '{?k 0 ?a 1} :tuples []})))
    (is (nil? (ordered/aggregate parsed context
                                 {:attrs '{?k 0 ?a 1 ?b 1} :tuples []})))
    (is (not (ordered/satisfies-order?
               {:aggregation :ordered-count :ordering [0 :asc]}
               '[?k :asc] '[?k ?a])))
    (is (not (ordered/satisfies-order?
               {:aggregation :ordered-count :order-verified true
                :ordering [1 :asc]}
               '[?k :asc] '[?k ?k])))))

(deftest group-key-alone-and-content-equal-witnesses
  (let [tuples  (mapv (fn [n] (object-array [0 (byte-array [n]) 4]))
                      [1 2 1])
        rel     {:attrs '{?k 0 ?a 1 ?b 2} :tuples tuples}
        run     (fn [query]
                  (let [parsed (dp/parse-query query)]
                    (ordered/aggregate parsed (planned parsed) rel)))]
    (is (= [[0 1]] (:rows (run '[:find ?k (count ?k)
                                 :where [?a :a ?k] [?b :b ?k]]))))
    (is (= [[0 2]] (:rows (run by-key))))
    (is (= [[0 2]] (:rows (run with-witness))))
    (is (nil? (run '[:find ?k (sum ?a)
                     :where [?a :a ?k] [?b :b ?k]])))
    (is (nil? (run '[:find ?k (count-distinct ?a)
                     :where [?a :a ?k] [?b :b ?k]])))))

(defn- count-oracle [rows key basis]
  (let [distinct-rows (into #{} (map #(select-keys % basis)) rows)]
    (sort-by first (frequencies (map key distinct-rows)))))

(deftest three-way-counts-agree-across-orders-and-search-budgets
  (let [groups  [[Long/MIN_VALUE [1 2] [3] [4 5]]
                 [-1 [2] [3 4] [5 6]]
                 [0 [1 2] [3 4] [5 6]]
                 [1 [2] [3] []]
                 [Long/MAX_VALUE [1] [4] [6]]]
        attrs   [:a :b :c]
        schema  (zipmap attrs (repeat {:db/valueType   :db.type/long
                                       :db/cardinality :db.cardinality/many}))
        facts   (vec (for [[k & sides] groups
                           [attr ids] (map vector attrs sides)
                           id ids]
                       [id attr k]))
        rows    (for [[k as bs cs] groups a as b bs c cs]
                  {'?k k '?a a '?b b '?c c})
        clauses '[[?a :a ?k] [?b :b ?k] [?c :c ?k]]]
    (with-open [^Closeable conn (d/create-conn nil schema
                                               {:cache-limit 0 :wal? false})]
      (d/transact! conn (mapv #(into [:db/add] %) facts))
      (doseq [[budget threshold] [[1 0] [10000 Long/MAX_VALUE]]]
        (binding [q/*cache?*                 false
                  pc/*plan-cache*            (LRUCache. 64)
                  c/plan-search-max          budget
                  c/hash-join-min-input-size threshold]
          (doseq [a clauses b clauses c clauses
                  :when (distinct? a b c)
                  [key v hidden] '[[?k ?a []] [?k ?a [?b]] [?k ?a [?b ?c]]
                                   [?a ?k [?b ?c]] [?k ?k []] [?k ?k [?b]]]]
            (let [form (vec (concat [:find key (list 'count v)]
                                    (when (seq hidden) (cons :with hidden))
                                    [:where a b c :order-by [key :asc]]))
                  want (count-oracle rows key (conj hidden key v))
                  slow (binding [aggregate/*unique-group-aggregation?* false]
                         (d/q form @conn))]
              (is (= want (d/q form facts) slow (d/q form @conn))
                  (pr-str budget threshold form)))))))))

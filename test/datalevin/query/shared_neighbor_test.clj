(ns datalevin.query.shared-neighbor-test
  (:require
   [clojure.test :refer [deftest is testing]]
   [datalevin.core :as d]
   [datalevin.query.execute.shared-neighbor :as shared]))

(def ^:private query
  '[:find ?id-a ?id-b (count ?friend)
    :in $edges
    :where [$edges ?a ?id-a ?friend]
    [$edges ?b ?id-b ?friend]
    [(not= ?a ?b)]
    (not-join [?a ?b] [$edges ?b _ ?a])
    :order-by [2 :desc 0 :asc 1 :asc]
    :limit 20])

(def ^:private tagged-query
  '[:find ?id-a ?id-b (count ?friend)
    :in $edges
    :where [$edges ?tag ?a ?id-a ?friend]
    [$edges ?tag ?b ?id-b ?friend]
    [(not= ?a ?b)]
    (not-join [?a ?b] [$edges _ ?b _ ?a])
    :order-by [2 :desc 0 :asc 1 :asc]
    :limit 20])

(defn- edges []
  (into [[10 300 99] [20 100 99] [30 200 99]
         [10 300 98] [20 100 98] [20 100 10]
         [10 300 30] [30 200 10] [10 300 98] [30 200 99]]
        (for [[node id] [[10 300] [20 100] [30 200]]
              friend (range 1000 1200)]
          [node id friend])))

(defn- ordinary [form rows]
  (binding [shared/*enabled?* false] (d/q form rows)))

(deftest counts-distinct-witnesses-and-checks-directional-absence
  (let [data     (edges)
        tagged   (mapv #(into [1] %) data)
        expected [[100 200 202] [100 300 202] [200 100 202]]]
    (doseq [[form rows] [[query data] [tagged-query tagged]]]
      (let [explain (d/explain {:run? true} form rows)]
        (is (= expected (d/q form rows) (ordinary form rows)))
        (is (= (set expected) (set (:result explain))))
        (is (= :shared-neighbor-count
               (get-in explain [:executed-plan-alternative :kind])))
        (is (= 3 (get-in explain [:fused-aggregation :pair-count])))))
    (testing "the ordinary result window and HAVING apply to the reduced rows"
      (let [form (into query '[:having [(>= (count ?friend) 202)] :offset 1])]
        (is (= (subvec expected 1) (d/q form data) (ordinary form data)))))
    (testing "the edge identity can be the projected key"
      (let [form '[:find ?a ?b (count ?friend) :in $edges
                   :where [$edges ?a ?friend] [$edges ?b ?friend]
                   [(not= ?a ?b)] (not-join [?a ?b] [$edges ?b ?a])
                   :order-by [2 :desc 0 :asc 1 :asc] :limit 20]
            rows (mapv (fn [[node _ friend]] [node friend]) data)
            plan (d/explain {:run? true} form rows)]
        (is (= [[20 10 202] [20 30 202] [30 20 202]]
               (d/q form rows) (ordinary form rows)))
        (is (= :shared-neighbor-count
               (get-in plan [:executed-plan-alternative :kind])))))))

(deftest declined-shapes-preserve-ordinary-aggregation
  (let [data   (edges)
        tagged (mapv #(into [1] %) data)]
    (doseq [[form rows]
            [[tagged-query (conj tagged [2 30 200 99])]
             [query (conj data [20 300 99])]
             [query (subvec data 0 8)]
             [(into query '[:with ?a]) data]]]
      (let [explain (d/explain {:run? true} form rows)]
        (is (nil? (:fused-aggregation explain)))
        (is (= (ordinary form rows) (d/q form rows)))))))

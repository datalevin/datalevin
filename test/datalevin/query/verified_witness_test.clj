(ns datalevin.query.verified-witness-test
  (:require
   [clojure.test :refer [deftest is testing]]
   [datalevin.core :as d]
   [datalevin.query.aggregate :as agg]
   [datalevin.relation :as r]))

(deftest cartesian-product-preserves-keys-across-singleton-bindings
  (let [rows
        (r/with-unique-key (r/relation! {'?id 0} (r/vertical-tuples [1 2]))
                           ['?id])
        relation #(r/relation! {%1 0} (r/vertical-tuples %2))
        scalar   (relation '?value [:value])]
    (is (r/unique-on? (r/prod-rel rows scalar) ['?id]))
    (is (r/unique-on? (r/prod-rel scalar rows) ['?id]))
    (is (not (r/unique-on? (r/prod-rel rows (relation '?value [:a :b]))
                           ['?id])))
    (is (not (r/unique-on? (r/prod-rel rows (relation '?id [3])) ['?id])))))

(deftest retained-integer-witness-proves-aggregate-input-distinct
  (let [q    '[:find ?group (sum ?value) (count ?value)
               :with ?id
               :in [[?id ?group ?value]]]
        n    32768
        rows (mapv (fn [id] [id :group 2]) (range n))]
    (testing "a distinct witness preserves rows with equal group and value"
      (let [plan (d/explain {:run? true} q rows)]
        (is (= #{[:group (* 2 n) n]} (set (:result plan))))
        (is (= '?id
               (get-in plan [:unique-group-aggregation :verified-witness])))))
    (testing "duplicate witnesses keep normal find/with deduplication"
      (let [rows (conj rows [0 :group 2] [0 :group 3])
            plan (d/explain {:run? true} q rows)]
        (is (= #{[:group (+ (* 2 n) 3) (inc n)]} (set (:result plan))))
        (is (nil? (:unique-group-aggregation plan)))))
    (testing "keys with equal low bits in separate blocks remain distinct"
      (let [rows     (conj rows [(bit-shift-left 1 32) :group 2])
            expected (binding [agg/*unique-group-aggregation?* false]
                       (d/q q rows))
            plan     (d/explain {:run? true} q rows)]
        (is (= (set expected) (set (:result plan))))
        (is (nil? (:unique-group-aggregation plan)))))))

(deftest grouped-find-expressions-preserve-witnesses-and-having
  (let [q        '[:find (+ (/ (sum ?x) (sum ?y)) 1) ?group (sum ?x)
                   :with ?id :in [[?id ?group ?x ?y]]
                   :having [(> (+ (/ (sum ?x) (sum ?y)) 1) 2)]]
        rows     (mapv (fn [id]
                         (if (even? id) [id :a 3 2] [id :b 1 2]))
                       (range 32768))
        expected #{[5/2 :a 49152]}
        explain  #(d/explain {:run? true} q %)]
    (let [plan (explain rows)]
      (is (= expected (set (:result plan))))
      (is (= '?id (get-in plan [:unique-group-aggregation :verified-witness]))))
    (let [plan (explain (conj rows (first rows)))]
      (is (= expected (set (:result plan))))
      (is (nil? (:unique-group-aggregation plan))))))

(deftest large-single-key-count-preserves-groups-through-mixed-types
  (let [keys       [0 -1 Long/MIN_VALUE Long/MAX_VALUE]
        n          32768
        rows       (mapv (fn [id] [id (keys (mod id (count keys)))]) (range n))
        mixed      (into rows [[n (int -1)] [(inc n) nil]
                               [(+ n 2) (byte-array [1 2])]
                               [(+ n 3) (byte-array [1 2])]
                               [(+ n 4) Long/MAX_VALUE]])
        normalized (fn [xs]
                     (into {} (map (fn [[k v]] [(if (bytes? k) (vec k) k) v]))
                           xs))]
    (doseq [[rows expected] [[rows (zipmap keys (repeat 8192))]
                             [mixed {0 8192 -1 8193 Long/MIN_VALUE 8192
                                     Long/MAX_VALUE 8193 nil 1 [1 2] 2}]]
            find '[[?key (count ?value)] [(count ?value) ?key]]]
      (let [q      (into [:find]
                         (concat find '[:with ?id :in [[?id ?key ?value]]]))
            plan   (d/explain {:run? true} q (mapv #(conj % :value) rows))
            result (:result plan)]
        (is
          (= '?id (get-in plan [:unique-group-aggregation :verified-witness])))
        (is (= expected (normalized (if (= '?key (first find))
                                      result (map reverse result)))))))))

(ns datalevin.query.join-jvm-test
  (:require
   [clojure.test :refer [deftest is testing]]
   [datalevin.core :as d]
   [datalevin.join :as j]
   [datalevin.query.join-jvm :as jvm]
   [datalevin.query-util :as qu]
   [datalevin.relation :as r]))

(defn- relation [attrs rows]
  (r/relation! attrs (mapv object-array rows)))

(deftest projected-rows
  (let [a      (byte-array [1 2])
        b      (byte-array [1 2])
        values [[1 -1] [(int 1) (short -1)]
                [1 4294967295] [1 4294967295]
                [0 0] [0 1] [0 0] [0 1]
                [Integer/MIN_VALUE Integer/MAX_VALUE]
                [Integer/MIN_VALUE (long Integer/MAX_VALUE)]
                [nil false] [nil false] [[a] 1] [[b] 1]
                [1M :d] [1.0M :d]]
        out    (java.util.ArrayList.)]
    (jvm/project! (mapv object-array values) identity [[0 0] [0 1]] 1 out)
    (is (= [[1 -1] [1 4294967295] [0 0] [0 1]
            [Integer/MIN_VALUE Integer/MAX_VALUE]
            [nil false] [[a] 1] [1M :d] [1.0M :d]]
           (mapv vec out)))))

(deftest compiled-distinct-join
  (binding [j/*projection-compile-threshold* 0]
    (testing "composite probe with reordered and hidden columns"
      (let [a (relation '{?x 3 ?k 0 ?z 2}
                        [[1 :hidden :a 3] [2 :hidden :b 3]
                         [3 :hidden :c 4] [2 :hidden :b 3]])
            b (relation '{?z 1 ?k 2 ?v 0}
                        [[:v :a (int 1)] [:v :b 2] [:other :c 1]])]
        (doseq [[left right] [[a b] [b a]]
                vars ['[?v ?x] '[?x ?v ?k] '[?x] '[?v ?z ?v] '[?z ?x ?v ?k]]]
          (let [result (j/hash-join-project-distinct left right vars)
                expect (r/project-distinct (j/hash-join left right) vars)]
            (is (= (:attrs expect) (:attrs result)))
            (is (r/unique-on? result vars))
            (is (= (mapv vec (:tuples expect)) (mapv vec (:tuples result))))))))
    (testing "a bucket may be skipped only when its values are invisible"
      (let [a (relation '{?id 0 ?v 1} [[1 :a] [1 :b]])
            b (relation '{?id 1 ?x 0} [[3 1] [4 2] [3 1] [5 1]])]
        (doseq [[left right] [[a b] [b a]]
                vars ['[?x] '[?x ?v] '[?id ?x]]]
          (let [result (j/hash-join-project-distinct left right vars)
                expect (r/project-distinct (j/hash-join left right) vars)]
            (is (= (mapv vec (:tuples expect))
                   (mapv vec (:tuples result))))))))))

(deftest projected-lookup-refs
  (with-open [conn (d/create-conn nil {:code {:db/unique :db.unique/identity}}
                                  {:background-sampling? false})]
    (d/transact! conn [{:db/id 1 :code "one"}])
    (binding [j/*projection-compile-threshold* 0
              qu/*implicit-source* @conn
              qu/*lookup-attrs* '#{?k}]
      (let [refs (relation '{?k 0 ?v 1} [[[:code "one"] :a]])
            ids  (relation '{?k 1 ?x 0} [[3 1] [4 2] [3 1] [5 1]])
            rows (fn [a b]
                   (mapv vec (:tuples (j/hash-join-project-distinct
                                        a b '[?k ?x ?v]))))]
        (is (= [[[:code "one"] 3 :a] [[:code "one"] 5 :a]] (rows refs ids)))
        (is (= [[1 3 :a] [1 5 :a]] (rows ids refs)))))))

(deftest mixed-bucket-projection
  (let [left  (relation '{?k 0 ?v 1}
                        [[1 :a] [1 :a] [1 :b] [2 :c] [3 :d]])
        right (relation '{?x 0 ?k 1}
                        [[0 2] [1 1] [1 1] [2 8] [3 2] [4 1] [5 3]])]
    (doseq [[a b] [[left right] [right left]]
            vars ['[?k ?x ?v] '[?x ?k] '[?x ?v] '[?x]]]
      (let [run (fn [limit]
                  (binding [j/*projection-compile-threshold* limit]
                    (mapv vec (:tuples (j/hash-join-project-distinct
                                         a b vars)))))]
        (is (= (run nil) (run 0)))))))

(ns datalevin.rules.suffix-jvm-test
  (:require
   [clojure.test :refer [deftest is testing]]
   [datalevin.rules.suffix-jvm :as jvm])
  (:import
   [datalevin.utl GroupedAggregate]
   [org.eclipse.collections.impl.map.mutable.primitive LongObjectHashMap]))

(defn- sum-by-key []
  (GroupedAggregate. (int-array [0 1])
                     (int-array [GroupedAggregate/KEY GroupedAggregate/SUM])))

(deftest guarded-projection
  (let [forms  '[[(- ?x ?c) ?d]
                 [(* 2.0 ?d ?d) ?s]
                 [(< ?s 10) ?small]
                 [(get {true false} ?small) ?k]]
        attrs  '{?x 0 ?c 1}
        row    (object-array [3 1.0])
        run    (jvm/compile-loop attrs forms '[?k ?s] row)
        sink   (sum-by-key)
        checks (volatile! 0)
        misses (volatile! [])
        slow   (fn [tuple]
                 (vswap! misses conj (vec tuple))
                 (.add sink (object-array [false 1.0])))
        check  #(vswap! checks inc)]
    (testing "guard failure does not replay a contribution or stop the loop"
      (run [row (object-array [2M 1.0]) row] attrs check sink slow)
      (is (= [[2M 1.0]] @misses)))
    (testing "reordered columns, a missing map key and a false binding"
      (run [(object-array [1.0 9]) (object-array [1.0 2])]
           '{?x 1 ?c 0} check sink slow)
      (is (= 5 @checks))
      (is (= [[false 19.0]] (mapv vec (.results sink)))))
    (testing "deadlines propagate without entering the fallback"
      (is (thrown? InterruptedException
                   (run [row] attrs #(throw (InterruptedException.))
                        sink slow)))
      (is (= 1 (count @misses))))))

(deftest preserve-numeric-tower
  (let [compile! #(jvm/compile-loop '{?x 0} % '[?v] (object-array [1]))]
    (doseq [forms ['[[(+ ?x 2) ?v]]
                   '[[(+ ?x 1 2.0) ?v]]
                   '[[(+ ?x 2M) ?v]]
                   '[[(/ ?x 2) ?v]]
                   '[[(- ?x) ?v]]
                   '[[(< ?x 3) ?b] [(get {true 1} ?b) ?a] [(+ ?a 1.0) ?v]]]]
      (is (nil? (compile! forms))))))

(deftest joined-scalar-bindings
  (let [join   '{:entity ?id
                 :layouts [{?dst 0 ?id 1} {?x 0 ?id 1} {?id 0 ?y 1}]}
        forms  '[[(/ ?x ?y) ?part]
                 [(< ?part 1) ?small]
                 [(get {true false} ?small) ?key]]
        run    (jvm/compile-join join forms '[?key ?part ?dst ?id])
        left   (doto (LongObjectHashMap.)
                 (.put 1 (object-array [1 1]))
                 (.put 2 (object-array [3 2]))
                 (.put 3 (object-array [7 3])))
        right  (doto (LongObjectHashMap.)
                 (.put 1 (object-array [1 3]))
                 (.put 2 (object-array [2 2])))
        rows   (mapv object-array [[5 1] [6 1] [5 2] [5 3] [5 4]])
        sink   (sum-by-key)
        checks (volatile! 0)]
    (run rows [left right] #(vswap! checks inc) sink)
    (is (= 5 @checks))
    (is (= [[false 2/3]] (mapv vec (.results sink))))
    (testing "only a complete match can raise an arithmetic error"
      (.put right 3 (object-array [3 0]))
      (is (thrown? ArithmeticException
                   (run rows [left right] (constantly nil) (sum-by-key)))))
    (is (thrown? InterruptedException
                 (run rows [left right] #(throw (InterruptedException.))
                      (sum-by-key))))
    (is (nil? (jvm/compile-join join '[[(* ?x 2 ?y) ?z]] '[?z])))))

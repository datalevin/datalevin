(ns datalevin.rules.suffix-jvm-test
  (:require
   [clojure.edn :as edn]
   [clojure.test :refer [deftest is testing]]
   [datalevin.built-ins :as built-ins]
   [datalevin.query.execute.pipeline :as pipeline]
   [datalevin.query.plan.physical-ir :as ir]
   [datalevin.query.resolve :as resolve]
   [datalevin.relation :as r]
   [datalevin.rules.fusion :as fusion]
   [datalevin.rules.suffix-jvm :as jvm])
  (:import
   [datalevin.utl GroupedAggregate]
   [org.eclipse.collections.impl.map.mutable.primitive LongObjectHashMap]))

(defn- sum-by-key []
  (GroupedAggregate. (int-array [0 1])
                     (int-array [GroupedAggregate/KEY GroupedAggregate/SUM])))

(deftest typed-rule-plan
  (let [forms '[[(< ?x ?cut) ?low]
                [(get {true false} ?low) ?key]
                [(* ?scale ?x 2) ?v]]
        plan  (ir/rule-plan '[[?id 101] [?x 3]]
                            '[[?cut 9] [?scale 1.5]]
                            forms '[?key ?v ?id] '[nil sum] true)
        {:keys [kernel loads guards]} (ir/analyze plan)]
    (is (= plan (edn/read-string (pr-str plan))))
    (is (= plan (ir/rule-plan '[[?id 40] [?x 7]]
                              '[[?cut 11] [?scale 3.0]]
                              forms '[?key ?v ?id] '[nil sum] true)))
    (is (= :rule-loop kernel))
    (is (= [1] (mapv :slot loads)))
    (is (= [1 2 3] (mapv :slot guards)))
    (is (= [4 5 6 7] (mapv :slot (:operators plan))))
    (is (= {:op :group-aggregate
            :outputs [[:key 5] [:sum 7]] :witnesses [0]}
           (:sink plan)))
    (doseq [bad [(assoc-in plan [:input :parameters 0 :slot] 0)
                 (assoc-in plan [:input :columns 0 :variable] '?cut)
                 (assoc-in plan [:operators 0 :expr 2] [:long :slot 6])
                 (assoc-in plan [:operators 1 :expr 2] [:boolean :slot 3])
                 (assoc-in plan [:operators 2 :expr 1] '/)
                 (assoc-in plan [:operators 3 :expr 2] [:long :slot 1])
                 (assoc-in plan [:sink :outputs 1] [:avg 8])
                 (assoc-in plan [:sink :witnesses] [9])]]
      (is (nil? (ir/analyze bad))))
    (testing "the same serialized plan drives both backends"
      (doseq [backend [:interpreter :jvm]]
        (let [attrs '{?id 1 ?x 0}
              rows  (mapv object-array [[2 1] [6 2] [10 3]])
              sink  (sum-by-key)
              slow  (volatile! [])
              step  #(vswap! slow conj (vec %))
              run   (binding [pipeline/*backend* backend]
                      (jvm/bind-rule (edn/read-string (pr-str plan))
                                     attrs rows nil nil))]
          (run rows attrs (constantly nil) sink step '{?cut 7 ?scale 1.5})
          (run rows attrs (constantly nil) sink step '{?cut 4 ?scale 2.0})
          (is (= [[false 32.0]] (mapv vec (.results sink))))
          (is (empty? @slow))
          (run rows attrs (constantly nil) sink step '{?cut 4 ?scale 2})
          (is (= (mapv vec rows) @slow))
          (is (= 3 (.inputCount sink)))
          (is (thrown? InterruptedException
                       (run rows attrs #(throw (InterruptedException.))
                            sink step '{?cut 4 ?scale 1.0}))))))))

(deftest primitive-comparisons
  (let [attrs '{?x 0 ?y 1}
        fail  (fn [_] (throw (AssertionError. "unexpected fallback")))]
    (doseq [op '[< <= > >=]
            [x y] [[0.0 -0.0] [##NaN 0.0] [1.0 ##NaN] [##Inf ##-Inf]
                   [9007199254740992 9007199254740993]
                   [9007199254740993 9007199254740992.0]
                   [Long/MAX_VALUE Long/MIN_VALUE] [(int -1) 0]
                   [##NaN (int 2)] [0.5 1]]]
      (let [forms [[(list op '?x '?y) '?b]
                   '[(get {true false false :other} ?b) ?key]
                   '[(get {true 1 false 2} ?b) ?value]]
            row   (object-array [x y])
            hit   ((built-ins/query-fns op) x y)
            run   (jvm/compile-loop attrs forms '[?b ?key ?value] row
                                    '[nil nil sum])
            sink  (GroupedAggregate.
                    (int-array [0 1 2])
                    (int-array [GroupedAggregate/KEY GroupedAggregate/KEY
                                GroupedAggregate/SUM]))]
        (run [row] attrs (constantly nil) sink fail)
        (is (= [[hit (if hit false :other) (if hit 1 2)]]
               (mapv vec (.results sink)))
            (str op " " x " " y))))))

(deftest selection-feeds-arithmetic
  (let [forms '[[(< ?x 0) ?negative]
                [(get {true -1.0 false 1.0} ?negative) ?factor]
                [(* ?factor ?x) ?abs]
                [(>= ?abs 2) ?large]
                [(get {true :large false :small} ?large) ?key]]
        attrs '{?x 0}
        rows  (mapv object-array [[-3] [2] [1] [-1]])
        run   (jvm/compile-loop attrs forms '[?key ?abs] (first rows)
                                '[nil sum])
        sink  (sum-by-key)]
    (run rows attrs (constantly nil) sink
         (fn [_] (throw (AssertionError. "unexpected fallback"))))
    (is (= #{[:small 2.0] [:large 5.0]} (into #{} (map vec) (.results sink))))))

(deftest guarded-selection
  (let [forms  '[[(>= ?x ?cutoff) ?large]
                 [(get {true :yes false nil} ?large) ?key]]
        attrs  '{?x 0}
        values '{?cutoff 2}
        rows   (mapv object-array [[1] [2] [3M] [4]])
        run    (jvm/compile-loop attrs forms '[?key ?x] (first rows)
                                 '[nil sum] values)
        sink   (sum-by-key)
        misses (volatile! [])
        slow   #(vswap! misses conj (vec %))]
    (run rows attrs (constantly nil) sink slow values)
    (run rows attrs (constantly nil) sink slow '{?cutoff 4})
    (run [(first rows)] attrs (constantly nil) sink slow '{?cutoff 1.0})
    (is (= [[3M] [3M] [1]] @misses))
    (is (= 3 (.inputCount sink)))
    (is (= [[:yes 10]] (mapv vec (.results sink))))))

(deftest guarded-projection
  (let [forms  '[[(- ?x ?c) ?d]
                 [(* 2.0 ?d ?d) ?s]
                 [(< ?s 10) ?small]
                 [(get {true false} ?small) ?k]]
        attrs  '{?x 0 ?c 1}
        row    (object-array [3 1.0])
        run    (jvm/compile-loop attrs forms '[?k ?s] row '[nil sum])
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

(deftest singleton-arguments
  (let [attrs  '{?x 1}
        forms  '[[(- ?x ?c) ?d] [(* ?d ?d) ?s] [(+ ?s 0.5) ?v]]
        row    (object-array [:hidden 3])
        values '{?c 1.0 ?k false}
        run    (jvm/compile-loop attrs forms '[?k ?v] row '[nil sum] values)
        sink   (sum-by-key)
        misses (volatile! [])
        slow   #(vswap! misses conj (vec %))
        check  (constantly nil)]
    (run [row] attrs check sink slow values)
    (testing "the same loop reloads keys, coefficients and column offsets"
      (run [(object-array [3]) (object-array [3M])] '{?x 0}
           check sink slow '{?k :new ?c 2.0})
      (is (= #{[false 4.5] [:new 1.5]} (into #{} (map vec) (.results sink))))
      (is (= [[3M]] @misses)))
    (testing "a changed coefficient type falls back before contributing"
      (run [row] attrs check sink slow '{?c 2 ?k :new})
      (is (= [[3M] [:hidden 3]] @misses))
      (is (= 2 (.inputCount sink))))))

(deftest changing-singleton-cardinality
  (let [forms   '[[:inputs]
                  [(+ ?x ?a ?b) ?p]
                  [(* ?p 2.0) ?q]
                  [(- ?q 1.0) ?v]]
        limit   200000
        ctx     {:rule-call-fn resolve/-call-fn
                 :rule-loop    {:limit  limit
                                :suffix (fusion/loop-planner limit '[nil sum])}}
        samples (r/relation! '{?x 2 ?id 0}
                             (mapv object-array [[1 :hidden 3] [2 :hidden 4]]))
        offset  (r/relation! '{?b 1} [(object-array [:hidden 1])])
        sink    (sum-by-key)
        runs    (volatile! [])
        batch
        (fn [values]
          (let [model (r/relation! '{?a 0} (mapv #(object-array [%]) values))
                start (fn [ctx _] (assoc ctx :rels [offset samples model]))]
            (fusion/evaluate ctx forms '[?b ?v ?id] start nil [sink nil])))]
    (binding [fusion/*observe-loop* (fn [run _] (vswap! runs conj run))]
      (is (nil? (batch [1.0])))
      (testing "a second multi-row input requires the full product"
        (is (= #{[1 9.0 1] [1 11.0 2] [1 11.0 1] [1 13.0 2]}
               (into #{} (map vec) (:tuples (batch [1.0 2.0]))))))
      (testing "an empty input contributes nothing"
        (batch [])
        (is (= 2 (.inputCount sink))))
      (testing "the original loop can resume with fresh values"
        (is (nil? (batch [2.0])))
        (is (= 2 (count @runs)))
        (is (identical? (first @runs) (last @runs)))
        (is (= [[1 44.0]] (mapv vec (.results sink))))))))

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
                 :ops [nil sum]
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

(deftest compiled-head-updates
  (let [attrs   '{?x 0 ?k 1 ?w 2 ?id 3}
        forms   '[[(* ?x 0.5) ?score]]
        outputs '[?w ?k ?score ?x ?id]
        cols    (int-array [0 1 2 3])
        ops     (int-array [GroupedAggregate/SUM GroupedAggregate/KEY
                            GroupedAggregate/AVG GroupedAggregate/COUNT])
        rows    (mapv object-array [[2 :a 9007199254740993 1]
                                    [4 :a (int 2) 2]
                                    [6 :a -9007199254740993 3]
                                    [2 :b 3 4]
                                    [4 :b 1/2 5]
                                    [6 :b 0.25 6]
                                    [8 :b (int 2) 7]])
        run     (jvm/compile-loop attrs forms outputs (first rows)
                                  '[sum nil avg count])
        sink    (GroupedAggregate. cols ops)
        fail    (fn [_] (throw (AssertionError. "unexpected fallback")))]
    (run rows attrs (constantly nil) sink fail)
    (is (= 7 (.inputCount sink)))
    (is (= #{[2 :a 2.0 3] [5.75 :b 2.5 4]}
           (into #{} (map vec) (.results sink))))
    (testing "checked integer overflow"
      (is (thrown? ArithmeticException
                   (run [(object-array [2 :a Long/MAX_VALUE 8])]
                        attrs (constantly nil) sink fail))))))

(deftest compiled-quotient-updates
  (let [join   '{:entity ?id :ops [nil sum]
                 :layouts [{?id 0 ?k 1} {?id 0 ?x 1 ?y 2}]}
        run    (jvm/compile-join join '[[(/ ?x ?y) ?v]] '[?k ?v ?id])
        table  (doto (LongObjectHashMap.)
                 (.put 1 (object-array [1 1.0 (int 2)]))
                 (.put 2 (object-array [2 2 (int 3)]))
                 (.put 3 (object-array [3 3.0 (int 0)]))
                 (.put 4 (object-array [4 1 6])))
        rows   (mapv object-array [[1 :a] [2 :b] [4 :b]])
        sink   (sum-by-key)]
    (run rows [table] (constantly nil) sink)
    (is (= #{[:a 0.5] [:b 5/6]} (into #{} (map vec) (.results sink))))
    (is (thrown? ArithmeticException
                 (run [(object-array [3 :a])] [table] (constantly nil) sink)))
    (is (= 3 (.inputCount sink)))))

(deftest compiled-and-ordinary-groups
  (let [left  (sum-by-key)
        right (sum-by-key)
        add   (fn [^GroupedAggregate sink n]
                (.addValue (.beginRow sink (object-array [:a])) 1 n))]
    (add left 3)
    (add right (int 4))
    (.merge left right)
    (is (= [[:a 7]] (mapv vec (.results left))))
    (.add right (object-array [:a 1/2]))
    (is (= [[:a 9/2]] (mapv vec (.results right))))
    (add right 0.5)
    (add right 1)
    (is (= [[:a 6.0]] (mapv vec (.results right))))))

(deftest packed-singleton-arguments
  (let [attrs  '{?id 0 ?x 1 ?y 2 ?k 3}
        forms  '[[(> ?x 9007199254740992) ?large]
                 [(get {true 2.0 false 1.0} ?large) ?w]
                 [(* ?w ?y ?c) ?v]]
        values '{?c 2.0}
        rows   (mapv object-array
                     [[1 9007199254740993 1.5 (int 7)]
                      [2 9007199254740992 2.5 (int 7)]])
        reads  (volatile! [])
        batch  (proxy [java.util.AbstractList] []
                 (size [] (count rows))
                 (get [i] (vswap! reads conj i) (rows i)))
        arrays (object-array (count attrs))
        run    (jvm/compile-loop attrs forms '[?k ?v ?id] (first rows)
                                 '[nil sum] values batch arrays)
        sink   (sum-by-key)
        misses (volatile! [])
        slow   #(vswap! misses conj (vec %))
        check  (constantly nil)]
    (vreset! reads [])
    (testing "a second loop can bind packed columns under new names"
      (let [layout '{?row 0 ?a 1 ?b 2 ?key 3}
            forms  '[[(* ?b ?c) ?v]]
            target (sum-by-key)
            other  (jvm/compile-loop layout forms '[?key ?v ?row]
                                     (first rows) '[nil sum] values
                                     batch arrays)]
        (other batch layout check target slow values)
        (is (= [[7 8.0]] (mapv vec (.results target))))
        (is (empty? @reads))
        (is (nil? (aget arrays 0)))))
    (run batch attrs check sink slow values)
    (run batch attrs check sink slow '{?c 1.0})
    (is (empty? @reads))
    (is (empty? @misses))
    (let [[k total] (first (.results sink))]
      (is (instance? Integer k))
      (is (= [7 16.5] [k total])))
    (testing "a changed model type fetches each original row exactly once"
      (run batch attrs check sink slow '{?c 1})
      (is (= [0 1] @reads))
      (is (= (mapv vec rows) @misses))
      (is (= 4 (.inputCount sink))))
    (is (thrown? InterruptedException
                 (run batch attrs #(throw (InterruptedException.))
                      sink slow values)))))

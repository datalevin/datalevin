(ns datalevin.query.row-jvm-test
  (:require
   [clojure.test :refer [deftest is testing]]
   [datalevin.bits :as bits]
   [datalevin.built-ins :as built-ins]
   [datalevin.core :as d]
   [datalevin.query :as q]
   [datalevin.query.execute.fused-aggregate :as fused]
   [datalevin.query.execute.row-jvm :as row-jvm]
   [datalevin.query.optimizer.parallel :as parallel]
   [datalevin.storage.scan :as scan])
  (:import
   [datalevin.utl GroupedAggregate]
   [java.nio ByteBuffer]
   [java.util.function ToIntBiFunction ToIntFunction]))

(deftest projected-double-codec
  (let [encoded (fn [v t]
                  (ByteBuffer/wrap
                    (bits/indexable-bytes (bits/indexable 1 12 v t 0))))]
    (doseq [v [0.0 -0.0 -1.25 42.5 Double/MIN_VALUE Double/MAX_VALUE
               ##Inf ##-Inf]]
      (let [^ByteBuffer buf (encoded v :db.type/double)]
        (is (bits/inline-double? buf))
        (is (= (Double/doubleToRawLongBits
                 (bits/avg->inline-value (.duplicate buf)))
               (Double/doubleToRawLongBits (bits/avg->double buf))))
        (is (zero? (.position buf)))))
    (is (not (bits/inline-double? (encoded 1 :db.type/long))))
    (is (not (bits/inline-double? (ByteBuffer/allocate 0))))
    (doseq [i [4 13 14]]
      (let [^ByteBuffer buf (encoded 1.0 :db.type/double)]
        (.put buf (int i) (byte 17))
        (is (not (bits/inline-double? buf)))))))

(deftest composite-keys-keep-query-equality
  (let [make-acc #(GroupedAggregate.
                    (int-array [0 1 2])
                    (int-array [GroupedAggregate/KEY GroupedAggregate/KEY
                                GroupedAggregate/COUNT]))
        ^GroupedAggregate a (make-acc)
        ^GroupedAggregate b (make-acc)]
    ;; The strings collide. Equal byte arrays are distinct objects.
    (doseq [s ["Aa" "BB"]]
      (.add a (object-array [s (byte-array [1]) 1]))
      (.add b (object-array [s (byte-array [1]) 2])))
    (.add a (object-array [(int 7) :x 3]))
    (.add b (object-array [(long 7) :x 4]))
    (.merge a b)
    (is (= 6 (.inputCount a)))
    (is (= 3 (.groupCount a)))
    (is (= {"Aa" 2 "BB" 2 7 2}
           (into {} (map (juxt first last)) (.results a))))))

(deftest guarded-row-program
  (let [^ToIntFunction program
        (row-jvm/compile-program
          '{?x 0 ?y 1} '{?x :long ?y :double}
          '[[?a 2 (* ?x 2)] [?b 3 (+ ?a ?y)] [nil nil (> ?b 3.0)]])
        row (object-array [1 1.0 nil nil])]
    (is (.isHidden (class program)))
    (is (zero? (.applyAsInt program row)))
    (aset row 1 2.0)
    (is (= 1 (.applyAsInt program row)))
    (is (= [1 2.0 2 4.0] (vec row)))
    (testing "a later type mismatch leaves all scratch cells untouched"
      (aset row 0 Long/MAX_VALUE)
      (aset row 1 2)
      (is (= -1 (.applyAsInt program row)))
      (is (= [Long/MAX_VALUE 2 2 4.0] (vec row))))
    (aset row 1 1.0)
    (is (thrown? ArithmeticException (.applyAsInt program row))))
  (doseq [expr '[(+ ?x 1N) (/ ?x 2) (* ?x ?unknown) (identity ?x)
                 (+ ?x (* ?x (identity ?x)))]]
    (is (nil? (row-jvm/compile-program
                '{?x 0} '{?x :long} [['?a 1 expr]])))))

(deftest arithmetic-overloads
  (doseq [op '[+ - *]
          [ka a] [[:long 9] [:double 9.5]]
          [kb b] [[:long 3] [:double 3.5]]]
    (let [^ToIntFunction program
          (row-jvm/compile-program
            '{?a 0 ?b 1} {'?a ka '?b kb} [['?x 2 (list op '?a '?b)]])
          row      (object-array [a b nil])
          expected ((built-ins/query-fns op) a b)]
      (is (= 1 (.applyAsInt program row)))
      (is (= expected (aget row 2)))
      (is (= (class expected) (class (aget row 2)))))))

(deftest mixed-comparisons
  (testing "two longs retain every bit and compare without subtraction"
    (doseq [op '[< > <= >=]]
      (let [^ToIntFunction program
            (row-jvm/compile-program
              '{?x 0 ?y 1} '{?x :long ?y :long} [[nil nil (list op '?x '?y)]])]
        (doseq [[x y] [[9007199254740992 9007199254740993]
                       [Long/MAX_VALUE Long/MIN_VALUE] [0 0]]]
          (is (= ((built-ins/query-fns op) x y)
                 (= 1 (.applyAsInt program (object-array [x y])))))))))
  (doseq [op '[< > <= >=]
          bound [0 24 9007199254740993]
          reverse? [true false]]
    (let [args (if reverse? #(list op bound %) #(list op % bound))
          ^ToIntFunction program
          (row-jvm/compile-program
            '{?x 0} '{?x :double} [[nil nil (args '?x)]])]
      (doseq [x [##NaN ##Inf ##-Inf -0.0 0.0 23.9 24.0 9007199254740992.0]]
        (is (= (apply (built-ins/query-fns op) (rest (args x)))
               (= 1 (.applyAsInt program (object-array [x])))))))))

(deftest double-order-and-signed-zero
  (doseq [op '[< > <= >=]]
    (let [^ToIntFunction program
          (row-jvm/compile-program
            '{?x 0} '{?x :double} [[nil nil (list op '?x 0.0)]])
          pred (built-ins/query-fns op)]
      (doseq [x [##NaN ##Inf ##-Inf -0.0 0.0 1.5 -1.5]]
        (is (= (pred x 0.0)
               (= 1 (.applyAsInt program (object-array [x]))))))))
  (let [^ToIntFunction program
        (row-jvm/compile-program
          '{?x 0} '{?x :double} '[[?a 1 (* ?x -0.0)]])
        row (object-array [1.0 nil])]
    (is (= 1 (.applyAsInt program row)))
    (is (= (Double/doubleToRawLongBits -0.0)
           (Double/doubleToRawLongBits (aget row 1))))))

(def schema
  {:g     {:db/valueType :db.type/string}
   :v     {:db/valueType :db.type/long}
   :price {:db/valueType :db.type/double}
   :day   {:db/valueType :db.type/string}})

(deftest direct-group-updates
  (let [cols (int-array [0 4 4 2 3])
        ops  (int-array [GroupedAggregate/KEY GroupedAggregate/SUM
                         GroupedAggregate/AVG GroupedAggregate/SUM
                         GroupedAggregate/COUNT])
        plan {:aggregate-columns cols :aggregate-operations ops}
        run  (fn [plan]
               (row-jvm/compile-program
                 '{?g 0 ?v 1 ?raw 2} '{?v :long ?raw :double}
                 '[[?a 3 (+ ?v 1)] [?b 4 (* ?a 0.5)] [nil nil (> ?b 0.0)]]
                 plan))
        ^ToIntBiFunction program (run plan)
        acc  (GroupedAggregate. cols ops)
        ref  (GroupedAggregate. cols ops)
        row  (object-array ["a" 0 0.5 :untouched :untouched])
        step (fn [v]
               (aset row 1 v)
               (.applyAsInt program row acc))]
    (testing "filters, guard misses and arithmetic errors precede lookup"
      (is (= 0 (step -1)))
      (is (= -1 (step 1N)))
      (is (thrown? ArithmeticException (step Long/MAX_VALUE)))
      (aset row 2 1)
      (is (= -1 (step 3)))
      (is (zero? (.groupCount acc)))
      (aset row 2 0.5))
    (testing "ordinary rows before and after primitive promotion"
      (dotimes [i 65]
        (let [v      (if (#{0 5 42} i) (bigint i) (long i))
              a      (inc v)
              b      (* a 0.5)
              tuple  (object-array ["a" v 0.5 a b])
              result (step v)]
          (is (= (if (instance? Long v) 1 -1) result))
          (when (= -1 result) (.add acc tuple))
          (.add ref tuple)
          (when (#{0 1 5 6 31 32 42 64} i)
            (is (= (mapv vec (.results ref)) (mapv vec (.results acc)))))))
      (is (= [:untouched :untouched] (subvec (vec row) 3))))
    (testing "mixed direct updates can consume raw and computed longs"
      (doseq [columns [[0 4 4 1 3] [0 4 4 3 3]]]
        (let [cols (int-array columns)
              ^ToIntBiFunction f (run (assoc plan :aggregate-columns cols))
              acc (GroupedAggregate. cols ops)
              ref (GroupedAggregate. cols ops)]
          (doseq [v [3 5 9]]
            (let [row (object-array ["x" v 0.5 (inc v) (* 0.5 (inc v))])]
              (.add ref row)
              (is (= 1 (.applyAsInt f row acc)))))
          (is (= (mapv vec (.results ref)) (mapv vec (.results acc)))))))
    (testing "computed keys and wide results stay boxed"
      (is (instance? ToIntFunction
                     (run (assoc plan :aggregate-columns
                                 (int-array [3 4 4 2 3])))))
      (is (instance? ToIntFunction
                     (run {:aggregate-columns (int-array 33 4)
                           :aggregate-operations
                           (int-array 33 GroupedAggregate/SUM)}))))))

(deftest direct-double-order
  (let [cols (int-array [0 2 2])
        ops  (int-array [GroupedAggregate/KEY GroupedAggregate/SUM
                         GroupedAggregate/AVG])
        ^ToIntBiFunction program
        (row-jvm/compile-program
          '{?g 0 ?x 1} '{?x :double} '[[?v 2 (* ?x 1.0)]]
          {:aggregate-columns cols :aggregate-operations ops})]
    (doseq [values [[-0.0] [##NaN] [##Inf ##-Inf]
                    [Double/MAX_VALUE Double/MAX_VALUE]
                    [Double/MAX_VALUE (- Double/MAX_VALUE) (- Double/MAX_VALUE)]
                    [1.0e16 1.0 -1.0e16 0.5]]]
      (let [acc  (GroupedAggregate. cols ops)
            ref  (GroupedAggregate. cols ops)
            bits (fn [^GroupedAggregate reducer]
                   (mapv #(Double/doubleToLongBits (double %))
                         (rest (first (.results reducer)))))]
        (doseq [x values]
          (is (= 1 (.applyAsInt program (object-array [:a x]) acc)))
          (.add ref (object-array [:a x (* x 1.0)])))
        (is (= (bits ref) (bits acc)))))))

(deftest fused-query-execution
  (with-open [conn (d/create-conn nil schema {:background-sampling? false})]
    (d/transact! conn [{:g "a" :v 2 :price 1.5 :day "2025"}
                       {:g "a" :v 2 :price 1.5 :day "2025"}
                       {:g "b" :v 3 :price 2.5 :day "2026"}
                       {:g "b" :v Long/MAX_VALUE :price 1.0 :day "2027"}
                       {:g "c" :v 1 :day "2025"}])
    (binding [q/*cache?* false
              fused/*min-input* 0
              fused/*min-scan-fraction* 0]
      (let [query '[:find ?g (sum ?total) (avg ?total) (count ?e)
                    :order-by [0 :asc]
                    :where [?e :g ?g] [?e :day ?day]
                    [?e :v ?v] [?e :price ?p]
                    [(* ?v 2) ?twice]
                    [(* ?p (- ?twice 1)) ?total]
                    [(<= ?day "2026")]]
            plan  #(:fused-aggregation (d/explain {:run? true} % @conn))
            rows  (d/q query @conn)]
        (is (= [["a" 9.0 4.5 2] ["b" 12.5 12.5 1]] rows))
        (is (nil? (:row-execution (plan query))))
        (binding [fused/*compile-min-input* 0]
          (is (= :jvm (:row-execution (plan query))))
          (is (true? (:direct-updates (plan query))))
          (is (= rows (d/q query @conn)))
          (binding [fused/*direct-updates?* false]
            (is (= :jvm (:row-execution (plan query))))
            (is (nil? (:direct-updates (plan query))))
            (is (= rows (d/q query @conn))))
          (binding [fused/*compile-rows?* false]
            (is (nil? (:row-execution (plan query)))))
          (let [scale '[:find ?g (sum ?x) :with ?e :in $ ?factor
                        :order-by [0 :asc]
                        :where [?e :g ?g] [?e :price ?p]
                        [(* ?p ?factor) ?x]]]
            (doseq [factor [2 3.5 4N]]
              (is (= [["a" (* 3.0 factor)] ["b" (* 3.5 factor)]]
                     (d/q scale @conn factor)))))
          (let [division '[:find ?g (sum ?x) :with ?e
                           :where [?e :g ?g] [?e :price ?p] [(/ ?p 2) ?x]]
                summary  (plan division)]
            (is (= :hash (:aggregation summary)))
            (is (nil? (:row-execution summary)))
            (is (= #{["a" 1.5] ["b" 1.75]} (set (d/q division @conn))))))))))

(deftest primitive-inputs-exclude-group-keys
  (let [spec (assoc schema :tax {:db/valueType :db.type/double})
        form '[:find ?g ?price (sum ?total) (avg ?tax) (count ?e)
               :where [?e :g ?g] [?e :price ?price] [?e :tax ?tax]
               [(* ?price (+ 1.0 ?tax)) ?total]]]
    (with-open [conn (d/create-conn nil spec {:background-sampling? false})]
      (d/transact! conn
        (conj (vec (mapcat (fn [_]
                            [{:g "a" :price 1.0 :tax 0.5}
                             {:g "a" :price 2.0 :tax 0.25}
                             {:g "a" :price 1.0 :tax -0.5}])
                          (range 64)))
              {:g "b" :price 3.0}))
      (binding [q/*cache?* false
                fused/*min-input* 0
                fused/*min-scan-fraction* 0
                fused/*compile-min-input* 0
                parallel/*scan-rows-per-worker* 1]
        (doseq [mode [:ordinary :full :selective]
                strings? [false true]]
          (binding [scan/*project-entity-rows?* (not= mode :ordinary)
                    scan/*selective-materialization?* (= mode :selective)
                    scan/*cache-string-values?* strings?]
            (let [db       @conn
                  plan     (:fused-aggregation (d/explain {:run? true} form db))
                  expected #{["a" 1.0 128.0 0.0 128]
                             ["a" 2.0 160.0 0.25 64]}]
              (is (= 192 (:input-tuples plan)))
              (is (= 2 (:group-count plan)))
              (is (= (when (not= :ordinary
                                 (get-in plan [:eav-materialization :mode]))
                       1)
                     (:primitive-inputs plan)))
              (is (= expected (set (d/q form db))))
              (binding [fused/*primitive-inputs?* false]
                (is (= expected (set (d/q form db))))))))))))

(deftest compiled-numeric-choices
  (let [^ToIntFunction p
        (row-jvm/compile-program
          '{?v 0} '{?v :long}
          '[[?a 1 (dec ?v)] [?b 2 (inc ?a)]
            [?c 3 (get {true 2 false -2} (<= ?a 0))]
            [?d 4 (get {true 0.5 false 1.5} (> ?b 1))]])]
    (doseq [v [-5 1 2 Long/MAX_VALUE]]
      (let [row (object-array [v nil nil nil nil])]
        (is (= 1 (.applyAsInt p row)))
        (is (= [v (dec v) v (if (<= v 1) 2 -2) (if (> v 1) 0.5 1.5)]
               (vec row)))))
    (let [row (object-array [Long/MIN_VALUE nil nil nil nil])]
      (is (thrown? ArithmeticException (.applyAsInt p row))))
    (is (nil? (row-jvm/compile-program
                '{?v 0} '{?v :long} '[[?c 1 (get {true 1} (< ?v 1))]])))))

(deftest long-sum-overflow
  (let [cols (int-array [1])
        ops  (int-array [GroupedAggregate/SUM])
        plan {:aggregate-columns cols :aggregate-operations ops}
        acc  (GroupedAggregate. cols ops)
        ^ToIntBiFunction p
        (row-jvm/compile-program '{?v 0} '{?v :long}
                                 '[[?a 1 (+ ?v 0)]] plan)]
    (is (= 1 (.applyAsInt p (object-array [Long/MAX_VALUE nil]) acc)))
    (is (thrown? ArithmeticException
                 (.applyAsInt p (object-array [1 nil]) acc)))))

(deftest conditional-grouping
  (with-open [conn (d/create-conn nil schema {:background-sampling? false})]
    (d/transact! conn [{:v 1} {:v 2} {:v 3} {:v 4}])
    (let [query '[:find ?g (sum ?n) (count ?e) :with ?v
                  :where [?e :v ?v]
                  [(get {true 1 false 0} (< ?v 3)) ?g]
                  [(get {true 1 false 0} (>= ?v 2)) ?n]]]
      (binding [q/*cache?* false
                fused/*min-input* 0
                fused/*min-scan-fraction* 0
                fused/*compile-min-input* 0]
        (let [ex (d/explain {:run? true} query @conn)]
          (is (= :jvm (get-in ex [:fused-aggregation :row-execution])))
          (is (= #{[1 1 2] [0 2 2]} (set (:result ex))))
          (is (= (:result ex)
                 (binding [fused/*enabled?* false] (d/q query @conn)))))))))

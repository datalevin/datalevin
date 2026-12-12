(ns datalevin.query.row-jvm-test
  (:require
   [clojure.test :refer [deftest is testing]]
   [datalevin.built-ins :as built-ins]
   [datalevin.core :as d]
   [datalevin.query :as q]
   [datalevin.query.execute.fused-aggregate :as fused]
   [datalevin.query.execute.row-jvm :as row-jvm])
  (:import
   [datalevin.utl GroupedAggregate]
   [java.util.function ToIntBiFunction ToIntFunction]))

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
                 (+ ?x (* ?x (inc ?x)))]]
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
    (testing "computed keys, long sums and wide results stay boxed"
      (doseq [columns [[3 4 4 2 3] [0 4 4 1 3] [0 4 4 3 3]]]
        (is (instance? ToIntFunction
                       (run (assoc plan :aggregate-columns
                                   (int-array columns))))))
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

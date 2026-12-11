(ns datalevin.query.numeric-aggregate-test
  (:require
   [clojure.edn :as edn]
   [clojure.java.io :as io]
   [clojure.test :refer [deftest is testing]]
   [datalevin.built-ins :as built-ins]
   [datalevin.core :as d]))

(def ^:private cases
  (edn/read-string (slurp (io/resource "data/numeric-aggregates.edn"))))

(defn- check-aggregates
  [inputs [sum avg minimum maximum]]
  ;; Boxed equals checks type and zero sign and canonicalizes NaNs.
  ;; Only the reducer has a specified input order for tied extrema.
  (doseq [[op expected] [['sum sum] ['avg avg] ['min minimum] ['max maximum]]]
    (is (.equals ^Object expected ((built-ins/aggregates op) inputs))
        (str op " over " inputs)))
  (let [rows (mapv vector (range) inputs)
        [s a]
        (d/q '[:find [(sum ?x) (avg ?x)] :with ?id :in [[?id ?x]]] rows)]
    (is (.equals ^Object sum s))
    (is (.equals ^Object avg a))))

(deftest numeric-aggregate-results
  (doseq [[inputs [s a lo hi :as expected]] (:floating cases)]
    (testing (str "double " inputs)
      (check-aggregates inputs expected))
    (testing (str "float " inputs)
      (let [narrow #(.floatValue ^Number %)]
        (check-aggregates (mapv narrow inputs) [s a (narrow lo) (narrow hi)]))))
  (doseq [[inputs expected] (:long cases)]
    (check-aggregates inputs expected)))

(deftest local-statistics
  (doseq [[inputs expected] (:statistics cases)]
    (let [rows   (mapv vector (range) inputs)
          actual
          (d/q '[:find [(variance ?x) (stddev ?x) (median ?x)]
                 :with ?id :in [[?id ?x]]]
               rows)]
      (is (= 3 (count actual)))
      (doseq [[want got] (map vector expected actual)]
        (is (.equals ^Object want got) (str inputs))))))

(deftest floating-sum-encounter-order
  (is (.equals 0.0 (built-ins/sum [1.0e16 1.0 -1.0e16])))
  (is (.equals 1.0 (built-ins/sum [1.0e16 -1.0e16 1.0]))))

(deftest numeric-aggregate-overflow
  (doseq [op     [built-ins/sum built-ins/avg]
          inputs (:long-overflow cases)]
    (is (thrown? ArithmeticException (op inputs))))
  (let [m Double/MAX_VALUE]
    (is (= (- m) (built-ins/sum [m (- m) (- m)])))
    (is (= ##Inf (built-ins/sum [m m])))
    (is (= ##Inf (built-ins/avg [m m])))))

(deftest signed-zero-distinctness
  (is (= [2 1]
         (d/q '[:find [(count ?x) (count-distinct ?x)] :in [?x ...]]
              [-0.0 0.0]))))

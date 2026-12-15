(ns datalevin.query.scalar-run-test
  (:require
   [clojure.test :refer [deftest is]]
   [datalevin.core :as d]
   [datalevin.query :as q]
   [datalevin.query.execute :as execute]))

(deftest guarded-scalar-clauses
  (let [form '[:find ?p ?net :in [[?p ?d]]
               :where [(< ?d 0.5)] [(- 1.0 ?d) ?factor]
               [(* ?p ?factor) ?net] [(>= ?net 2)]]
        rows [[3 0.25] [4 0.5] [9 0.0] [3 0.25]]
        run  (fn [input]
               (binding [q/*cache?* false execute/*scalar-compile-min* 1]
                 (d/explain {:run? true} form input)))
        plan (run rows)
        ;; A guard miss can leave a shorter, homogeneous suffix eligible.
        path #(some (fn [{:keys [strategy clauses]}]
                      (and (= :compiled-scalar strategy)
                           (= 4 (count clauses))))
                    (:late-clause-decisions %))]
    (is (path plan))
    (is (= #{[3 2.25] [9 9.0]} (set (:result plan))))
    (doseq [input [(conj rows [10N 0.0]) (conj rows [10 0]) []]]
      (let [fallback (run input)]
        (is (nil? (path fallback)))
        (is (= (d/q form input) (:result fallback)))))))

(deftest rebound-scalar-output
  (binding [q/*cache?* false execute/*scalar-compile-min* 1]
    (is (= #{[1]}
           (d/q '[:find ?a :in [[?a ?b]]
                  :where [(inc ?a) ?b] [(> ?b 1)]]
                [[1 2] [3 0]])))))

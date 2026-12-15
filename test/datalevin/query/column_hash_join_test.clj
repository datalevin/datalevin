(ns datalevin.query.column-hash-join-test
  (:require
   [clojure.test :refer [deftest is testing]]
   [datalevin.bits :as b]
   [datalevin.join :as join]
   [datalevin.relation :as r])
  (:import
   [datalevin.cpp ColumnFilter ColumnHashJoin ColumnInput EavColumns]
   [java.util ArrayList]
   [java.util.concurrent.atomic AtomicLong]))

(defn- part [rows]
  (let [input (EavColumns. (int-array [ColumnInput/LONG 16])
                           (AtomicLong. 1048576))
        put!  (.recorder input (int-array [1 2]) identity)]
    (doseq [row rows] (put! row))
    (is (.seal input))
    input))

(defn- records [start n]
  (mapv (fn [i]
          (object-array [i (mod i 17) (["x" "a" "m"] (mod i 3))]))
        (range start (+ start n))))

(def ^:private noop (constantly nil))
(def ^:private slots (int-array [ColumnInput/ENTITY 0 1]))

(defn- oracle [left right]
  (let [output (ArrayList.)]
    (join/hash-join-into (r/relation! '{?i 0 ?k 1} left)
                         (r/relation! '{?e 0 ?k 1 ?s 2} right)
                         output)
    (mapv vec output)))

(deftest selected-hash-join
  (let [groups [(records 1 8500) (records 10002 34) (records 20000 4177)]
        parts  (into-array ColumnInput (map part groups))
        all    (into [] cat groups)]
    (testing "late build choice preserves duplicate order and partition gaps"
      (doseq [domain [nil #{1 4 13} #{3} #{31} (set (range 17))]
              :let [tests (when domain
                            (into-array ColumnFilter
                              [(ColumnFilter/member 1 (b/bitmap64 domain) noop)
                               (ColumnFilter. 2 ">=" "m")]))
                    keep? (fn [^objects row]
                            (and (domain (aget row 1))
                                 (not= "a" (aget row 2))))
                    right (if domain (filterv keep? all) all)
                    n     (count right)]
              size (distinct [1 8 (max 1 (dec n)) n (inc n)])
              :let [left (mapv (fn [i] (object-array [i (mod i 1009)]))
                               (range size))
                    out  (ArrayList.)]]
        (is (ColumnHashJoin/join left 2 1 parts slots 1 tests out noop))
        (is (= (oracle left right) (mapv vec out)))))
    (let [left  [(object-array [0 1])]
          tests (into-array ColumnFilter [(ColumnFilter. 1 "=" 1)])
          out   (ArrayList.)]
      (testing "reject the entire input before emitting a prefix"
        (doseq [bad [[1] [1 "key"] [1 nil]]]
          (is (false? (ColumnHashJoin/join (conj left (object-array bad))
                                           2 1 parts slots 1 tests out noop)))
          (is (.isEmpty out))))
      (testing "interruption after the first block propagates"
        (let [check #(when (pos? (.size out))
                       (throw (InterruptedException.)))]
          (is (thrown? InterruptedException
                       (ColumnHashJoin/join left 2 1 parts slots 1
                                            tests out check)))
          (is (pos? (.size out))))))))

(ns datalevin.query.plan-cases-test
  (:require
   [clojure.test :refer [deftest is testing use-fixtures]]
   [datalevin.constants :as c]
   [datalevin.core :as d]
   [datalevin.query.execute.fused-aggregate :as fused]
   [datalevin.query.plan-cases :as plans]
   [datalevin.query.plan-cache :as pc]
   [datalevin.storage.scan :as scan]
   [datalevin.test.core :refer [db-fixture]])
  (:import
   [datalevin.utl LRUCache]
   [java.io Closeable]))

(use-fixtures :each db-fixture)

(def ^:private opts {:wal? false :cache-limit 0})
(def ^:private schema {:a {:db/valueType :db.type/long}
                       :b {:db/valueType :db.type/long}})

(defn- first-attr [report]
  (get-in report [:plan '$ 0 0 :physical-ir :input :attribute]))

(deftest estimates-change-the-driver-only-for-one-explain
  (with-open [^Closeable conn (d/create-conn nil schema opts)]
    (d/transact! conn [{:a 1 :b 10} {:a 2 :b 20} {:a 3}])
    (binding [pc/*plan-cache* (LRUCache. 16)]
      (let [db    @conn
            query '[:find ?a ?b :where [?e :a ?a] [?e :b ?b]]
            base  #(first-attr (d/explain {} query db))]
        (is (= :b (base)))
        (doseq [[attr estimates] [[:a {:a 0 :b 20000}] [:b {:a 20000}]]]
          (let [opts   {:cardinality-estimates estimates :run? true}
                report (d/explain opts query db)]
            (is (= attr (first-attr report)))
            (is (= #{[1 10] [2 20]} (:result report)))
            (is (= :b (base)))))
        (is (thrown? clojure.lang.ExceptionInfo
                     (d/explain {:cardinality-estimates {:a -1}} query db)))))))

(deftest replay-retained-orders-and-physical-roots
  (with-open [^Closeable conn (d/create-conn nil schema opts)]
    (d/transact! conn (mapv (fn [i] {:a i :b i}) (range 50)))
    (doseq [limit [49 50 51]
            n     [1 20000]]
      (binding [c/init-exec-size-threshold limit]
        (let [seen (atom #{})]
          (plans/visit-plans!
            {:cardinality-estimates n :evidence? true}
            '[:find ?v :where [?x :a ?v] [?y :b ?v]] @conn []
            (fn [{:keys [result evidence] :as report}]
              (is (= (set (map vector (range 50))) result))
              (let [priced? (some #(and (= :explain (:source %))
                                        (= :star-rows (:quantity %))
                                        (= n (:value %)))
                                  (:observations evidence))]
                (is (= (< (long limit) 50) (boolean priced?))))
              (swap! seen conj (first-attr report))))
          (is (= #{:a :b} @seen)))))
    (binding [fused/*min-input* 16]
      (doseq [limit [1 nil]]
        (let [seen (atom [])]
          (plans/visit-plans!
            {:max-plans limit}
            '[:find ?a (sum ?x) :with ?e
              :where [?e :a ?a] [?e :b ?b] [(* ?b 2) ?x]] @conn []
            (fn [{:keys [result executed-plan-alternative]}]
              (is (= (frequencies (for [^long i (range 50)] [i (* 2 i)]))
                     (frequencies result)))
              (swap! seen conj (:kind executed-plan-alternative))))
          (if limit
            (is (= 1 (count @seen)))
            (is (= #{:fused-aggregate :conventional} (set @seen)))))))))

(deftest independent-scan-choices-compose
  ;; Three independent nodes allow the planner to price scans on workers.
  (with-open [^Closeable conn (d/create-conn nil schema opts)]
    (d/transact! conn [{:a 1 :b 2} {:a 3 :b 4}])
    (let [seen   (atom [])
          expect (set (for [x [1 3] y [1 3] z [1 3]] [x y z]))]
      (plans/visit-plans!
        {}
        '[:find ?x ?y ?z :where
          [?p :a ?x] [?p :b ?u]
          [?q :a ?y] [?q :b ?v]
          [?r :a ?z] [?r :b ?w]]
        @conn []
        (fn [{:keys [result plan]}]
          (is (= expect result))
          (swap! seen conj
                 (mapv #(get-in % [0 :physical-ir :input :attribute])
                       (get plan '$)))))
      (is (= 8 (count @seen) (count (set @seen)))))))

(deftest split-after-an-excluded-posting
  ;; #404. The excluded posting is larger than the entire open range.
  (with-open [^Closeable conn (d/create-conn nil schema opts)]
    (let [values (concat (repeat 32 0) (range 1 17))
          query  '[:find ?e ?v :in $ ?lo :where [?e :a ?v] [(> ?v ?lo)]]
          expect (set (map vector (range 33 49) (range 1 17)))]
      (d/transact! conn (mapv (fn [e v] {:db/id e :a v})
                              (iterate inc 1) values))
      (doseq [n [1 20000]]
        (testing (str "estimate " n)
          (let [sizes (atom [])]
            (binding [scan/*ave-scan-participants*
                      (fn [size] (swap! sizes conj size) 4)]
              (plans/visit-plans!
                {:cardinality-estimates n} query @conn [0]
                #(is (= expect (:result %)))))
            (is (some #{16} @sizes))))))))

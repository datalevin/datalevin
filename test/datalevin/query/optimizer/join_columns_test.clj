(ns datalevin.query.optimizer.join-columns-test
  (:require
   [clojure.test :refer [deftest is testing]]
   [datalevin.core :as d]
   [datalevin.interface :as i]
   [datalevin.query.optimizer.join-columns :as joins]
   [datalevin.storage.columns :as columns]
   [datalevin.timeout :as timeout])
  (:import
   [datalevin.cpp EavColumns]
   [datalevin.storage Store]))

(defn- sample [n span]
  {:visits 3 :age 0 :lo 1 :hi span :rows (* 3 n) :nanos (* 1500 n)})

(deftest promotion-cost
  (let [attrs [:discount :price :date]
        small (sample 76000 6000000)
        hot   (sample 650000 6000000)
        plan  #(#'joins/candidate [attrs %])]
    (testing "repetition alone cannot make a sparse lookup profitable"
      (is (nil? (plan small)))
      (is (nil? (plan (assoc small :visits 300
                             :rows 22800000 :nanos 11400000000)))))
    (testing "cheap reads and a single large query stay on EAV"
      (is (nil? (plan (assoc hot :nanos 1000))))
      (is (nil? (plan (assoc hot :visits 1)))))
    (testing "extrapolate progress against the expected savings"
      (is (not (#'joins/over-budget? 5e7 8e8 0 100)))
      (is (not (#'joins/over-budget? 2e8 8e8 25 100)))
      (is (#'joins/over-budget? 3e8 8e8 25 100)))
    (testing "shared columns pay only the incremental build cost"
      (let [a [:price :date]
            b [:price :flag]
            x (sample 300000 100000)
            y (sample 40000 100000)
            p (#'joins/candidate [a x])]
        (is p)
        (is (= [a b] (:groups (#'joins/share p {b y}))))
        (is (= p (#'joins/share p {b (assoc y :lo 50000)})))
        (is (= p (#'joins/share p {b (assoc y :nanos 10)})))
        (is (= p (#'joins/share p {b (assoc y :visits 1)})))))))

(deftest bounded-history
  (let [samples (into {} (map (fn [j] [[j] (sample 1000 1000)]) (range 64)))
        history (#'joins/history nil samples)]
    (is (= 32 (count history)))
    (is (empty? (nth (iterate #(#'joins/history % {}) history) 33)))))

(defn- read-batch [store rows]
  (i/eav-scan-v-list store rows 0 [[:v {:skip? false}]]))

(deftest automatic-lookup
  (with-open [conn (d/create-conn nil {:v {:db/valueType :db.type/long}}
                                  {:background-sampling? false})]
    (d/transact! conn [{:db/id 1 :v 10} {:db/id 2 :v 20}])
    (let [^Store store (:store @conn)
          pool         (.-column-pool store)
          rows         (vec (take 32768 (cycle (map object-array [[2] [1]]))))
          batch        #(read-batch store rows)
          run          #(joins/execute [42 @conn] batch)
          projected?   #(some :lookup? (:entries @pool))]
      (testing "a failed query and writer do not contribute demand"
        (is (thrown? InterruptedException
                     (joins/execute [@conn]
                                    #(do (batch)
                                         (throw (InterruptedException.))))))
        (d/with-transaction [tx conn]
          (joins/execute [@tx] #(read-batch (:store @tx) rows))
          (d/abort-transact tx))
        (is (empty? (:demand @pool))))
      (testing "discard observations if the snapshot changed during a query"
        (joins/execute [@conn]
                       #(do (batch)
                            (d/transact! conn [{:db/id 3 :v 30}])))
        (is (empty? (:demand @pool))))
      (testing "a tight deadline defers the build and preserves the result"
        (run)
        (binding [timeout/*deadline* (timeout/to-deadline 50)]
          (is (= 32768 (count (run)))))
        (is (not (projected?))))
      (testing "a complete query can promote a group without an aggregate"
        (run)
        (is (projected?))
        (let [actual (run)]
          (is (= 32768 (count actual)))
          (is (= [1 10] (vec (first actual))))
          (is (= [2 20] (vec (last actual)))))
        (is (zero? (:users @pool))))
      (testing "new snapshot starts with no demand from the old one"
        (d/transact! conn [{:db/id 1 :v 15}])
        (is (= [1 15] (vec (first (run)))))
        (is (not (projected?)))
        (is (= 1 (get-in @pool [:demand [:v] :visits])))
        (run)
        (is (projected?)))
      (testing "disabling columns clears both groups and history"
        (i/assoc-opt store :columnar-memory-mib 0)
        (dotimes [_ 3] (run))
        (is (empty? (:demand @pool)))
        (is (empty? (:entries @pool)))))))

(deftest rejected-lookup
  (with-open [conn (d/create-conn nil {:v {:db/valueType :db.type/string}}
                                  {:background-sampling? false})]
    (let [^Store store (:store @conn)
          pool         (.-column-pool store)
          rows         (vec (repeat 32768 (object-array [1])))
          run          #(joins/execute [@conn] (fn [] (read-batch store rows)))
          value        (apply str (repeat 32 "x"))]
      (d/transact! conn [{:db/id 1 :v value}])
      (run)
      (is (= [1 value] (vec (first (run)))))
      (is (true? (get-in @pool [:demand [:v] :tried?])))
      (is (zero? (:users @pool)))
      (is (empty? (:entries @pool))))))

(deftest dense-build-accounting
  (let [pool   (columns/pool {:columnar-memory-mib 1})
        layout (int-array [EavColumns/LONG])
        size   (EavColumns/denseBytes layout 4097)
        build  #(columns/build-lookup!
                  pool 1 [:v] [[1 4098]] layout (int-array [1]) %)
        fail   (fn [_] (throw (InterruptedException.)))]
    (swap! pool assoc :version 1)
    (is (columns/reserve! pool (inc (- 1048576 size))))
    (is (nil? (build fail)))
    (columns/unreserve! pool (inc (- 1048576 size)))
    (is (thrown? InterruptedException (build fail)))
    (is (zero? (:users @pool)))
    (is (empty? (:entries @pool)))
    (testing "a competing builder cannot claim the same bytes"
      (is (= :bypass
             (:mode (build (fn [_]
                             (is (nil? (build fail)))
                             (is (not (columns/reserve! pool 1)))
                             [nil])))))
      (is (zero? (:users @pool))))
    (let [fill (fn [skip]
                 (fn [p]
                   (let [row   (object-array 2)
                         read! (fn [_ consume _]
                                 (doseq [id (range 1 4098)
                                         :when (not= skip id)]
                                   (consume (object-array [id id])))
                                 true)]
                     [(columns/fold p [1 4098] row identity identity
                                    false read!)])))]
      (testing "even one internal hole prevents publication"
        (is (= :bypass (:mode (build (fill 1888)))))
        (is (empty? (:entries @pool))))
      (testing "partial last block is charged and duplicate builds decline"
        (is (= size (:bytes (build (fill nil)))))
        (is (nil? (build fail)))
        (is (zero? (:users @pool))))
      (testing "lookup intervals cannot substitute for a whole scan"
        (let [plan {:summary {:attributes [:v]}
                    :column-layout layout :scan-columns (int-array [1])}
              scan #(second (columns/run pool nil 1 [[1 4098]] plan %))]
          (is (= :observe (:mode (scan (constantly [true])))))
          (is (= :build (:mode (scan (fill nil))))))))))

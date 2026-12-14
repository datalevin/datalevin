(ns datalevin.query.columns-test
  (:require
   [clojure.test :refer [deftest is testing]]
   [datalevin.core :as d]
   [datalevin.interface :as i]
   [datalevin.query :as q]
   [datalevin.query.cache :as cache]
   [datalevin.query.execute.fused-aggregate :as fused]
   [datalevin.query.optimizer.parallel :as parallel]
   [datalevin.query.predicate :as pred]
   [datalevin.storage.columns :as columns])
  (:import
   [datalevin.cpp EavColumns]
   [datalevin.storage Store]
   [java.util.concurrent.atomic AtomicLong]))

(def schema
  {:group {:db/valueType :db.type/string}
   :v     {:db/valueType :db.type/long}
   :price {:db/valueType :db.type/double}})

(def wide
  '[:find ?g (sum ?x) (count ?e)
    :where [?e :group ?g] [?e :price ?p] [?e :v ?v]
    [(* ?p ?v) ?x]])

(def narrow
  '[:find ?g (sum ?p) (count ?e)
    :where [?e :group ?g] [?e :price ?p]])

(defn- run [db query]
  (get-in (d/explain {:run? true} query db) [:fused-aggregation :columnar]))

(defmacro ^{:clj-kondo/lint-as 'clojure.core/let} with-scans
  [[conn opts] & body]
  `(with-open [~conn (d/create-conn nil schema
                                  (assoc ~opts :background-sampling? false))]
     (binding [q/*cache?* false
               cache/*cache?* false
               fused/*min-input* 0
               fused/*columnar-min-input* 0
               fused/*min-scan-fraction* 0
               fused/*compile-min-input* 0]
       ~@body)))

(deftest same-snapshot
  (with-scans [conn {}]
    (is (= 256 (:columnar-memory-mib (d/opts conn))))
    (d/transact! conn [{:db/id 1 :group "a" :v 3 :price 1.5}
                       {:db/id 2 :group "a" :v 4 :price 2.0}
                       {:db/id 3 :group "b" :v 1 :price -3.0}])
    (is (= :observe (:mode (run @conn wide))))
    (let [built (run @conn wide)]
      (is (= :build (:mode built)))
      (is (= 3 (:rows built) (:total built)))
      (is (< 0 (:bytes built) (* 256 1048576))))
    (is (= :reuse (:mode (run @conn narrow))))
    (is (= #{["a" 3.5 2] ["b" -3.0 1]} (set (d/q narrow @conn))))
    (testing "a writer sees its own data and cannot populate shared columns"
      (d/with-transaction [tx conn]
        (d/transact! tx [[:db/add 1 :price 5.0]])
        (is (nil? (run @tx wide)))
        (is (= #{["a" 23.0 2] ["b" -3.0 1]} (set (d/q wide @tx))))
        (d/abort-transact tx))
      (is (= #{["a" 12.5 2] ["b" -3.0 1]} (set (d/q wide @conn)))))
    (let [scaled '[:find ?g (sum ?x) :with ?e :in $ ?factor
                   :where [?e :group ?g] [?e :price ?p] [?e :v ?v]
                   [(* ?p ?v ?factor) ?x]]]
      (is (= #{["a" 25.0] ["b" -6.0]} (set (d/q scaled @conn 2.0)))))
    (testing "writes invalidate even if all scanned entities still exist"
      (d/transact! conn [[:db/add 1 :price 10.0]])
      (is (= :observe (:mode (run @conn wide))))
      (is (= #{["a" 38.0 2] ["b" -3.0 1]} (set (d/q wide @conn))))
      (is (= :reuse (:mode (run @conn wide)))))
    (testing "a wider sparse scan cannot answer the narrower query"
      (d/transact! conn [{:group "a" :price 5.0}])
      (is (= :observe (:mode (run @conn wide))))
      (is (= :build (:mode (run @conn wide))))
      (is (= :observe (:mode (run @conn narrow))))
      (is (= #{["a" 17.0 3] ["b" -3.0 1]} (set (d/q narrow @conn)))))))

(deftest disabled-and-invalid
  (is (thrown? Exception
               (with-open [conn (d/create-conn nil schema
                                              {:columnar-memory-mib -1})]
                 (d/opts conn))))
  (with-scans [conn {:columnar-memory-mib 0}]
    (d/transact! conn [{:group "a" :v 3 :price 1.5}])
    (dotimes [_ 3] (is (nil? (run @conn wide))))
    (let [store (:store @conn)]
      (doseq [v [nil -1 0.5 "256" Long/MAX_VALUE]]
        (is (thrown? Exception (i/assoc-opt store :columnar-memory-mib v))))
      (i/assoc-opt store :columnar-memory-mib 1)
      (is (= :observe (:mode (run @conn wide))))
      (is (= :build (:mode (run @conn wide))))
      (i/assoc-opts store {:columnar-memory-mib 0})
      (is (nil? (run @conn wide)))
      (is (empty? (:entries @(.-column-pool ^Store store)))))))

(deftest entity-dependent-scan
  (with-scans [conn {}]
    (let [by-id '[:find ?g (sum ?x) :with ?e
                  :where [?e :group ?g] [?e :price ?p] [(* ?p ?e) ?x]]]
      (d/transact! conn [{:db/id 1 :group "a" :price 2.0}
                         {:db/id 9 :group "a" :price 3.0}])
      (is (= :observe (:mode (run @conn narrow))))
      (is (= :build (:mode (run @conn narrow))))
      (is (= :observe (:mode (run @conn by-id))))
      (is (= :build (:mode (run @conn by-id))))
      (is (= :reuse (:mode (run @conn by-id))))
      (is (= #{["a" 29.0]} (set (d/q by-id @conn)))))))

(def scalar
  '[:find (sum ?x) . :with ?e
    :where [?e :price ?p] [?e :v ?v] [(< ?p 24)] [(* ?p ?v) ?x]])

(deftest scalar-reuse
  (with-scans [conn {}]
    (d/transact! conn [{:group "a" :v 2 :price 1.5}
                       {:group "a" :v 2 :price 1.5}
                       {:group "b" :v 3 :price 24.0}])
    (dotimes [_ 2] (is (nil? (run @conn scalar))))
    (is (= :observe (:mode (run @conn wide))))
    (is (= :build (:mode (run @conn wide))))
    (let [plan (:fused-aggregation (d/explain {:run? true} scalar @conn))]
      (is (= :reuse (get-in plan [:columnar :mode])))
      (is (= :jvm (:row-execution plan)))
      (is (= 6.0 (d/q scalar @conn))))
    (let [average (assoc scalar 1 '(avg ?x))]
      (is (= :reuse (:mode (run @conn average))))
      (is (= 3.0 (d/q average @conn))))
    (let [distinct-sum '[:find (sum ?x) .
                         :where [?e :price ?p] [?e :v ?v]
                         [(< ?p 24)] [(* ?p ?v) ?x]]]
      (is (nil? (run @conn distinct-sum)))
      (is (= 3.0 (d/q distinct-sum @conn))))
    (testing "a new snapshot with an extra qualifying entity"
      (d/transact! conn [{:price 4.0 :v 2}])
      (is (nil? (run @conn scalar)))
      (is (= 14.0 (d/q scalar @conn)))
      (dotimes [_ 2] (run @conn wide))
      (is (nil? (run @conn scalar)))
      (is (= 14.0 (d/q scalar @conn))))))

(deftest selective-scalar
  (with-scans [conn {}]
    (d/transact! conn (mapv (fn [n] {:group "a" :v 1 :price (double n)})
                            (range 1000)))
    (dotimes [_ 2] (run @conn wide))
    (is (nil? (run @conn scalar)))
    (is (= 276.0 (d/q scalar @conn)))))

(deftest dense-join
  (with-scans [conn {}]
    (d/transact! conn [{:db/id 1 :group "a" :v 2 :price 1.5}
                       {:db/id 2 :group "b" :v 3 :price 2.0}
                       {:db/id 3 :group "c" :v 4 :price 3.0}])
    (let [^Store store (:store @conn)
          pool         (.-column-pool store)
          lmdb         (.-lmdb store)
          active       (atom [])
          check        (pred/shareable-predicate
                         (fn [x]
                           (swap! active conj (:users @pool))
                           (< x 3.0)))
          batch        (mapv object-array [[2 3] [1 2] [1 0] [1 2] [3 4]])
          read!        (fn [s]
                         (mapv vec (i/eav-scan-v-list
                                     s batch 0
                                     [[:price {:pred check :skip? false}]
                                      [:v {:fidx 1 :skip? true}]])))
          expected     (read! store)]
      (is (= [[1 2 1.5] [1 2 1.5] [2 3 2.0]] expected))
      (dotimes [_ 2] (run @conn wide))
      (reset! active [])
      (is (= expected (read! store)))
      (is (= #{1} (set @active)))
      (let [fail (pred/shareable-predicate
                   (fn [_] (throw (ex-info "predicate failed" {}))))]
        (is (thrown? Exception
                     (i/eav-scan-v-list store batch 0
                                        [[:v {:pred fail :skip? true}]]))))
      (is (zero? (:users @pool)))
      (d/with-transaction [tx conn]
        (d/transact! tx [[:db/add 2 :price 2.5]])
        (is (= [2 3 2.5] (last (read! (:store @tx)))))
        (d/abort-transact tx))
      (let [rtx (i/get-rtx lmdb)]
        (try
          (d/transact! conn [[:db/add 2 :price 2.75]])
          (is (= expected (read! store)))
          (finally (i/return-rtx lmdb rtx))))
      (reset! active [])
      (is (= [2 3 2.75] (last (read! store))))
      (is (= #{0} (set @active))))))

(deftest sparse-join
  (with-scans [conn {}]
    (d/transact! conn [{:db/id 1 :group "a" :v 2 :price 1.5}
                       {:db/id 2 :price 8.0}
                       {:db/id 4 :group "b" :v 3 :price 2.0}])
    (dotimes [_ 2] (run @conn wide))
    (let [rows (fn [ids]
                 (mapv vec (i/eav-scan-v-list
                             (:store @conn) (mapv object-array ids) 0
                             [[:price {:skip? false}]])))]
      (is (= [[1 1.5] [2 8.0] [4 2.0]] (rows [[4] [2] [3] [1]])))
      (is (= [[4 2.0]] (rows [[4] [5]]))))))

(deftest join-coverage-across-partitions
  (let [layout (int-array [EavColumns/LONG])
        part   (fn [ids]
                 (let [limit (AtomicLong. (EavColumns/minimumBytes layout))
                       block (EavColumns. layout limit)
                       feed  (.recorder block (int-array [1]) identity)]
                   (doseq [id ids] (feed (object-array [id id])))
                   (is (.seal block))
                   block))
        prefix (part (range 1 4098))
        parts  (into-array EavColumns
                           [prefix (part []) (part [4098 4099]) (part [4100])])]
    (is (= 4096 (.size ^EavColumns prefix)))
    (is (EavColumns/covers parts 1 4096))
    (is (not (EavColumns/covers parts 4096 4098)))
    (is (EavColumns/covers parts 4098 4100))
    (is (not (EavColumns/covers parts 4100 4101)))))

(deftest parallel-prefix
  (with-scans [conn {:columnar-memory-mib 1}]
    (binding [parallel/*scan-rows-per-worker* 1]
      (let [n 65536]
        (d/transact! conn (vec (repeat n {:group "a" :v 2 :price 0.5})))
        (is (= :observe (:mode (run @conn wide))))
        (let [built (run @conn wide)]
          (is (= :build (:mode built)))
          (is (< 0 (:rows built) n))
          (is (= n (:total built)))
          (is (<= (:bytes built) 1048576)))
        (is (= :reuse (:mode (run @conn wide))))
        (is (= :reuse (:mode (run @conn scalar))))
        (is (= (double n) (d/q scalar @conn)))
        (is (= #{["a" (double n) n]} (set (d/q wide @conn))))
        (is (= #{["a" (* 0.5 n) n]} (set (d/q narrow @conn))))))))

(deftest abandoned-build
  (let [pool (columns/pool {:columnar-memory-mib 1})
        plan {:summary {:attributes [:group]}
              :column-layout (int-array [1]) :scan-columns (int-array [1])}
        call #(columns/run pool nil 1 [nil] plan %)]
    (call (constantly [true]))
    (is (thrown? InterruptedException
                 (call (fn [_] (throw (InterruptedException.))))))
    (is (zero? (:users @pool)))
    (is (empty? (:entries @pool)))
    (let [part (EavColumns. (int-array [1]) (AtomicLong. 1048576))
          rows (atom [])
          feed (.recorder part (int-array [1]) #(swap! rows conj (vec %)))]
      (doseq [row [[1 "a"] [2 "b"] [3 "a"]]] (feed (object-array row)))
      (is (= [[1 "a"] [2 "b"] [3 "a"]] @rows))
      (is (false? (.seal part))))))

(deftest pinned-column-read
  (let [pool (columns/pool {:columnar-memory-mib 1})
        plan {:summary {:attributes [:v]}
              :column-layout (int-array [EavColumns/LONG])
              :scan-columns (int-array [1])}
        call (fn [version execute]
               (second (columns/run pool nil version [nil] plan execute)))
        read! (fn [_ consume _] (consume (object-array [1 42])) true)
        build (fn [p]
                [(columns/fold p nil (object-array 2) identity identity
                               false read!)])
        skip (constantly [true])]
    (is (= :observe (:mode (call 1 skip))))
    (is (= :build (:mode (call 1 build))))
    (let [read-old
          (fn [p]
            (is (= :reuse (:mode (call 1 skip))))
            (is (= :bypass (:mode (call 2 skip))))
            (columns/configure! pool {:columnar-memory-mib 2})
            (is (= :bypass (:mode (call 2 skip))))
            (let [row (object-array 2)]
              (columns/fold p nil row identity (fn []) false nil)
              (is (= 42 (aget row 1))))
            [true])]
      (is (= :reuse (:mode (call 1 read-old)))))
    (is (= :observe (:mode (call 2 skip))))
    (is (= :bypass (:mode (call 1 skip))))
    (is (= :bypass (:mode (call 2 (constantly [nil])))))
    (is (= :build (:mode (call 2 build))))
    (columns/close! pool)
    (is (nil? @pool))))

(deftest shared-column-budget
  (let [pool (columns/pool {:columnar-memory-mib 1})
        plan {:summary {:attributes [:v]}
              :column-layout (int-array [EavColumns/LONG])
              :scan-columns (int-array [1])}
        call #(columns/run pool nil 1 [nil] plan %)
        skip (constantly [true])]
    (is (columns/reserve! pool 1048576))
    (is (not (columns/reserve! pool 1)))
    (is (= :observe (:mode (second (call skip)))))
    (is (= :bypass (:mode (second (call skip)))))
    (columns/configure! pool {:columnar-memory-mib 2})
    (is (not (columns/reserve! pool 1048577)))
    (columns/unreserve! pool 1048576)
    (call skip)
    (call (fn [p]
            (is (:parts p))
            (is (not (columns/reserve! pool 1)))
            [nil]))
    (is (columns/reserve! pool 2097152))
    (columns/close! pool)
    (columns/unreserve! pool 2097152)
    (is (nil? @pool))))

(ns datalevin.query.columns-test
  (:require
   [clojure.test :refer [deftest is testing]]
   [datalevin.bits :as b]
   [datalevin.constants :as c]
   [datalevin.core :as d]
   [datalevin.interface :as i]
   [datalevin.pipe :as pipe]
   [datalevin.query :as q]
   [datalevin.query.cache :as cache]
   [datalevin.query.execute.column-scan :as column-scan]
   [datalevin.query.execute.fused-aggregate :as fused]
   [datalevin.query.optimizer.parallel :as parallel]
   [datalevin.query.plan :as plan]
   [datalevin.query.plan.hash-join :as hash-join]
   [datalevin.query.predicate :as pred]
   [datalevin.storage.columns :as columns])
  (:import
   [datalevin.cpp ColumnFilter ColumnInput EavColumns]
   [datalevin.storage Store]
   [java.util ArrayList Date]
   [java.util.concurrent.atomic AtomicLong]
   [org.eclipse.collections.impl.list.mutable FastList]))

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
      (is (= :jvm (get-in plan [:columnar :pipeline])))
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
        (let [^Store store (:store @conn)
              filtered
              '[:find ?g (sum ?x) (count ?e)
                :where [?e :group ?g] [?e :v ?v] [?e :price ?p]
                [(>= ?v 2)] [(< ?p 1.0)] [(* ?p ?v) ?x]]]
          (let [report (run @conn filtered)]
            (is (= 2 (:filters report)))
            (is (nil? (:pipeline report))))
          (is (= #{["a" (double n) n]} (set (d/q filtered @conn))))
          (is (nil? (columns/with-input
                      (.-column-pool store) store (.-lmdb store)
                      [:v :group] (constantly :unexpected)))))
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

(deftest instant-column
  (let [spec   {:date {:db/valueType :db.type/instant}}
        layout (columns/layout spec [:date] nil false)
        part   (EavColumns. layout (AtomicLong. 1048576))
        record (.recorder part (int-array [1]) identity)
        source (Date. -1234)
        slots  (int-array [0])
        row    (object-array 1)]
    (record (object-array [9 source]))
    (is (.seal part))
    (.setTime source 0)
    (is (= ColumnInput/INSTANT (.kind part 0)))
    (is (= -1234 (.longValue (.block part 0) 0 0)))
    (.fold part slots slots row identity (fn []))
    (is (= (Date. -1234) (aget row 0)))
    (.setTime ^Date (aget row 0) 1)
    (is (= (Date. -1234) (.value (.block part 0) 0 0)))
    (let [joined (EavColumns/join
                   (into-array EavColumns [part]) [(object-array [9])] 0
                   slots (object-array 1) (object-array 1) (boolean-array 1)
                   1 (fn []))]
      (is (= [9 (Date. -1234)] (vec (first joined)))))))

(deftest sealed-column-input
  (let [part   (EavColumns. (int-array [300 ColumnInput/LONG
                                        ColumnInput/DOUBLE])
                            (AtomicLong. 1048576))
        record (.recorder part (int-array [1 2 3]) identity)
        base   9007199254740992
        tuple  (fn [i]
                 (object-array [(inc i) (str (mod (+ 100 i) 300)) (+ base i)
                                (case i 4096 ##NaN 4097 -0.0 0.0)]))]
    (dotimes [i 4098] (record (tuple i)))
    (is (thrown? IllegalStateException (.block part 0)))
    (is (.seal part))
    (is (thrown? IllegalStateException (record (tuple 4098))))
    (is (= 2 (.blockCount part)))
    (let [block (.block part 1)]
      (is (= 2 (.-size block)))
      (is (= 4097 (.longValue block ColumnInput/ENTITY 0)))
      (is (= "296" (.value block 0 0)))
      (is (thrown? IndexOutOfBoundsException (.longValue block 1 2))))
    (doseq [[op expected] [["<" []] [">" []] ["<=" [4097 4098]]
                           [">=" [4097 4098]]]]
      (let [seen (atom [])
            tests
            (into-array ColumnFilter
                        [(ColumnFilter. 0 ">" (+ base 4095))
                         (ColumnFilter. 1 ">=" "296")
                         (ColumnFilter. 2 op 0.0)])]
        (.fold part (int-array [1 0 2 ColumnInput/ENTITY])
               (int-array [0 1 2 3]) (object-array 4)
               #(swap! seen conj (aget ^objects % 3)) (fn []) tests)
        (is (= expected @seen))))))

(deftest compiled-column-filters
  (with-scans [conn {}]
    (d/transact! conn [{:group "a" :v 4 :price 2.0}
                       {:group "b" :v 3 :price 1.5}
                       {:group "c" :v 2 :price 2.0}
                       {:group "c" :v 5 :price 2.5}])
    (let [query '[:find ?g (sum ?x) (count ?e)
                  :where [?e :group ?g] [?e :price ?p] [?e :v ?v]
                  [(>= ?g "b")] [(< ?p 2.5)] [(> ?v 1)]
                  [(* ?p ?v) ?x]]
          result #{["b" 4.5 1] ["c" 4.0 1]}]
      (is (= result (set (d/q query @conn))))
      (is (= :build (:mode (run @conn query))))
      (is (= 3 (:filters (run @conn query))))
      (is (= result (set (d/q query @conn))))
      (is (= #{["a" 8.0 1] ["b" 4.5 1] ["c" 16.5 2]}
             (set (d/q wide @conn))))
      (binding [fused/*compile-rows?* false]
        (is (nil? (:filters (run @conn query))))
        (is (= result (set (d/q query @conn))))))))

(def ^:private target-steps
  [(plan/map->InitStep {:attr :v :vars '[?e ?v] :mcount 3
                        :cols '[?e #{:v ?v}]})
   (plan/map->MergeScanStep
     {:index 0 :attrs-v [[:group {:skip? false}]] :vars '[?g]
      :cols '[?e #{:v ?v} #{:group ?g}]})])

(deftest column-hash-input
  (with-scans [conn {}]
    (d/transact! conn [{:db/id 1 :group "a" :v 3 :price 1.5}
                       {:db/id 2 :group "b" :v 2 :price 2.0}
                       {:db/id 3 :group "c" :v 3 :price 3.0}])
    (let [db     @conn
          pool   (.-column-pool ^Store (:store db))
          cols   '[?label ?v]
          rows   (plan/execute-steps nil db target-steps)
          target #(plan/column-hash-target db cols %)]
      (is (nil? (target target-steps)))
      (dotimes [_ 2] (run db wide))
      (binding [plan/*explain* (volatile! {})]
        (let [input [(object-array [:x 3])]
              rows  (plan/hash-join-execute db cols target-steps input)
              ir    (first (:column-pipelines @plan/*explain*))]
          (is (= 2 (count rows)))
          (is (= :column-scan (get-in ir [:input :op])))
          (is (= {:op :hash-join :key 1 :build :smaller :outputs [0 2]
                  :left {:op :tuple-input :width 2 :key 1 :type :long}}
                 (:sink ir)))))
      (doseq [input [[[:x 3] [:y 3]]
                     [[:x 3] [:y 3] [:z 2]]
                     [[:z 2] [:a 0] [:x 3] [:y 3]]]]
        (let [tuples   (mapv object-array input)
              expected (mapv vec (plan/hash-join-execute-into
                                   cols rows tuples (ArrayList.)))
              out      (ArrayList.)
              pipeline (ArrayList.)]
          (is (true? (hash-join/column-join-into (target target-steps)
                                                 tuples out)))
          (is (= expected (mapv vec out)))
          (is (= expected (mapv vec (plan/hash-join-execute
                                      db cols target-steps tuples))))
          (plan/normal-hash-join-execute-pipe
            db cols target-steps (pipe/list-tuple-pipe tuples) pipeline)
          (is (= expected (mapv vec pipeline)))))
      (is (nil? (target (assoc-in target-steps [0 :range] [:bounded]))))
      (is (nil? (target (assoc-in target-steps [1 :attrs-v 0 1 :pred] odd?))))
      (is (nil? (plan/column-hash-target db '[?v ?g] target-steps)))
      (let [out (ArrayList.)
            bad (mapv object-array [[:x 3] [:y 3.5]])]
        (is (not (hash-join/column-join-into (target target-steps) bad out)))
        (is (.isEmpty out)))
      (is (thrown? UnsupportedOperationException
                   (hash-join/column-join-into
                     (target target-steps) [(object-array [:x 3])] [])))
      (is (zero? (:users @pool)))
      (d/transact! conn [[:db/add 1 :v 4]])
      (let [input [(object-array [:x 3])]]
        (is (not (hash-join/column-join-into
                   (target target-steps) input (ArrayList.))))
        (is (= [[:x 3 3 "c"]]
               (mapv vec (plan/hash-join-execute
                           @conn cols target-steps input))))))))

(deftest column-hash-coverage
  (with-scans [conn {}]
    (d/transact! conn [{:db/id 1 :group "z" :v 3 :price 1.5}
                       {:db/id 4 :group "a" :v 2 :price 2.0}
                       {:db/id 5 :v 1}])
    (let [db      @conn
          input   (mapv object-array [[4] [1] [5]])
          steps   [(first target-steps)]
          attempt (fn [steps tuples]
                    (let [sink   (ArrayList.)
                          target (plan/column-hash-target db '[?e] steps)]
                      (when (hash-join/column-join-into target tuples sink)
                        (mapv vec sink))))
          by-id   '[:find ?g (sum ?e) :with ?v
                    :where [?e :group ?g] [?e :v ?v]]]
      (dotimes [_ 2] (run db wide))
      (testing "implicit entity offsets cannot cross gaps"
        (is (nil? (attempt target-steps input))))
      (dotimes [_ 2] (run db by-id))
      (testing "explicit entity IDs cover exactly the conjunction"
        (is (= [[4 2 "a"] [1 3 "z"]] (attempt target-steps input))))
      (testing "the extra group attribute excludes a required entity"
        (is (nil? (attempt steps input)))
        (is (= [[4 2] [1 3] [5 1]]
               (mapv vec (plan/hash-join-execute db '[?e] steps input)))))
      (let [priority [(plan/map->InitStep
                        {:attr :group :mcount 2 :vars '[?e ?g]
                         :cols '[?e #{:group ?g}]})]]
        (testing "a single AVE scan is safe only as a unique build"
          (is (= [[4 "a"] [1 "z"]] (attempt priority input)))
          (is (nil? (attempt priority [(object-array [1])])))))
      (d/with-transaction [tx conn]
        (is (nil? (plan/column-hash-target @tx '[?e] target-steps)))
        (d/abort-transact tx)))))

(def ^:private id-query
  '[:find [?e ...] :where [?e :price ?p] [?e :group ?g] [?e :v ?v]
    [(>= ?g "b")] [(> ?v 1)] [(<= ?p 2.0)]])

(deftest filtered-column-results
  (with-scans [conn {}]
    (d/transact! conn [{:db/id 1 :group "b" :v 2 :price 2.0}
                       {:db/id 2 :group "a" :v 3 :price 1.5}
                       {:db/id 3 :group "b" :v 2 :price 2.0}
                       {:db/id 4 :group "c" :v 1 :price 2.5}])
    (let [db       @conn
          prep     (d/prepare-q db id-query)
          rows     (into '[:find ?g ?e ?p ?v] (drop 2 id-query))
          selected #(get-in (d/explain {:run? true} % db)
                            [:executed-plan-alternative :kind])]
      (is (not= :column-scan (selected id-query)))
      (dotimes [_ 2] (run db wide))
      (is (= :column-scan (selected id-query) (selected rows)))
      (doseq [[form format outputs] [[id-query :entities [0]]
                                     [rows :tuples [2 0 1 3]]]]
        (let [path [:column-scan :physical-ir]
              ir   (get-in (d/explain {} form db) path)]
          (is (= ir (get-in (d/explain {:run? true} form db) path)))
          (is (= [:select :select :select] (mapv :op (:operators ir))))
          (is (= {:op :project :format format :outputs outputs} (:sink ir)))))
      (is (= [1 3] (sort (d/q id-query db))
             (sort (d/execute-prepared prep []))))
      (is (= #{["b" 1 2.0 2] ["b" 3 2.0 2]} (set (d/q rows db))))
      (is (= (binding [column-scan/*enabled?* false] (d/q rows db))
             (d/q rows db)))
      (doseq [query [(assoc id-query 1 '[?g ...])
                     (conj id-query '[(even? ?e)])
                     (into id-query '[:order-by [?e :desc]])
                     (into id-query [:limit 1])]]
        (is (not= :column-scan (selected query))))
      (is (= ["b"] (vec (d/q (assoc id-query 1 '[?g ...]) db))))
      (is (empty? (d/q (conj id-query '[(even? ?e)]) db)))
      (d/with-transaction [tx conn]
        (d/transact! tx [[:db/add 1 :v 1]])
        (is (= [3] (vec (d/q id-query @tx))))
        (d/abort-transact tx))
      (d/transact! conn [[:db/add 2 :group "b"]])
      (is (= [1 2 3] (sort (d/q id-query @conn)))))))

(deftest column-sip
  (with-scans [conn {}]
    (d/transact! conn [{:db/id 1 :group "a" :v 3 :price 1.5}
                       {:db/id 2 :group "b" :v 2 :price 2.0}
                       {:db/id 3 :group "c" :v 3 :price 3.0}])
    (let [db       @conn
          cols     '[?label ?v]
          link     {:type :_ref :attr :v}
          input    (mapv object-array [[:x 3] [:y 3] [:a 4]])
          domain   (b/bitmap64 [3 4])
          join     #(plan/sip-hash-join-execute db link '?v cols
                                                target-steps input)
          expected (mapv vec (join))]
      (is (= [[:x 3 1 "a"] [:x 3 3 "c"] [:y 3 1 "a"] [:y 3 3 "c"]]
             expected))
      (dotimes [_ 2] (run db wide))
      (let [target (plan/column-hash-target db cols target-steps)
            scan   #(hash-join/column-sip-relation
                      target target-steps :v domain 2)]
        (is (nil? (scan)))
        (binding [c/sip-range-threshold 1]
          (is (= [[1 3 "a"] [3 3 "c"]] (mapv vec (:tuples (scan)))))
          (doseq [keys [[-1 3] [1 Long/MAX_VALUE] [4 5]]]
            (is (nil? (hash-join/column-sip-relation
                        target target-steps :v (b/bitmap64 keys) 2))))
          (is (= expected (mapv vec (join))))
          (binding [plan/*explain* (volatile! {})]
            (is (= expected (mapv vec (join))))
            (let [[ir] (:column-pipelines @plan/*explain*)
                  scan (get-in ir [:input :source])]
              (is (= :batch-input (get-in ir [:input :op])))
              (is (= [{:op :membership :slot 1 :domain :sip}]
                     (:operators scan)))
              (is (= {:op :emit-batch :layout :selection} (:sink scan)))
              (is (= :hash-join (get-in ir [:sink :op])))))
          (let [stream #(hash-join/column-sip-relation
                          target target-steps :v domain 2 %1 %2)
                out    (ArrayList.)
                left   (FastList. ^java.util.Collection input)]
            (is (= ::hash-join/joined (stream input out)))
            (is (= expected (mapv vec out)))
            (.clear out)
            (plan/sip-execute-pipe db link '?v cols target-steps left out)
            (is (= expected (mapv vec out)))
            (testing "a mixed key input preserves the tuple fallback"
              (.clear out)
              (let [mixed  (conj input (object-array [:z 1.5]))
                    report (volatile! {})
                    result (hash-join/column-sip-relation
                             (assoc target :explain report) target-steps
                             :v domain 2 mixed out)]
                (is (= 2 (count (:tuples result))))
                (is (= [:project] (mapv #(get-in % [:sink :op])
                                         (:column-pipelines @report)))))
              (is (.isEmpty out)))
            (testing "the count sink retains its cardinality-only path"
              (let [total (volatile! 0)]
                (plan/sip-execute-pipe db link '?v cols target-steps left
                                       (hash-join/->HashJoinCountSink total))
                (is (= 4 @total))))
            (testing "never retry a sink failure"
              (let [sink (proxy [ArrayList] []
                           (add [row]
                             (if (.isEmpty out)
                               (.add out row)
                               (throw (IllegalStateException. "stop")))))]
                (is (thrown-with-msg? IllegalStateException #"stop"
                                      (plan/sip-execute-pipe
                                        db link '?v cols target-steps
                                        left sink)))
                (is (= [(first expected)] (mapv vec out))))))
          (is (= expected (mapv vec (plan/reusable-sip-hash-join-execute
                                      db :v cols target-steps input domain))))
          (let [out (ArrayList.)]
            (plan/reusable-sip-hash-join-execute-pipe
              db :v cols target-steps (pipe/list-tuple-pipe input) out domain)
            (is (= expected (mapv vec out)))))
        (is (zero? (:users @(.-column-pool ^Store (:store db)))))))))

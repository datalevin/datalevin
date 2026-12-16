(ns datalevin.query.column-pipeline-test
  (:require
   [clojure.edn :as edn]
   [clojure.test :refer [deftest is testing]]
   [datalevin.core :as d]
   [datalevin.query.columns-test :refer [with-scans]]
   [datalevin.query.execute.fused-aggregate :as fused]
   [datalevin.query.execute.pipeline :as pipeline]
   [datalevin.query.plan.physical-ir :as ir])
  (:import
   [datalevin.cpp ColumnAggregate ColumnBuild ColumnExpansion ColumnInput
    ColumnLookupJoin EavColumns]
   [datalevin.utl GroupedAggregate]
   [java.util.concurrent.atomic AtomicLong]
   [org.eclipse.collections.impl.map.mutable.primitive LongLongHashMap]))

(deftest reference-frequency
  (let [schema {:date {:db/valueType :db.type/long}
                :ref  {:db/valueType :db.type/ref}
                :by   {:db/valueType :db.type/ref}}
        freq   {:op :reference-frequency :entity 0 :reference 1
                :window {:slot 3 :lower 5 :upper 6} :slot 4 :type :long}
        sink   {:op :group-aggregate :outputs [[:key 2] [:count] [:sum 4]]}
        plan   (ir/terminal-plan schema [:ref :by :date] true [freq] nil sink)
        part   (fn [kind rows]
                 (let [layout (int-array [kind ColumnInput/LONG
                                          ColumnInput/LONG])
                       p      (EavColumns. layout (AtomicLong. 1048576))
                       add    (.recorder p (int-array [1 2 3]) identity)]
                   (doseq [row rows] (add (object-array row)))
                   (is (.seal p))
                   p))
        roots  (part ColumnInput/LONG [[10 5 7 10] [11 4 8 10]])
        facts  (part ColumnInput/LONG [[20 6 8 10] [21 5 8 11]])
        parts  (into-array ColumnInput [roots facts])
        slots  (int-array [ColumnInput/ENTITY 2 1 0])
        kernel (pipeline/prepare plan slots parts)
        counts {:threads (LongLongHashMap.) :messages (LongLongHashMap.)}]
    (testing "dense IDs, reordered fields and references across partitions"
      (is (= 3 (pipeline/reference-counts kernel parts 16 counts)))
      (is (= 1 (.get ^LongLongHashMap (:threads counts) 7)))
      (is (= 2 (.get ^LongLongHashMap (:messages counts) 7)))
      (is (zero? (.get ^LongLongHashMap (:messages counts) 8))))
    (testing "every partition must agree on types and implicit IDs"
      (doseq [bad [(part ColumnInput/DOUBLE [[20 6.0 8 10]])
                   (part ColumnInput/LONG [[20 6 8 10] [22 5 8 11]])]]
        (is (nil? (pipeline/prepare plan slots [roots bad])))))
    (testing "the kernel must implement the entire plan"
      (doseq [bad [(assoc-in plan [:operators 0 :slot] 3)
                   (assoc-in plan [:operators 0 :reference] 0)
                   (assoc-in plan [:operators 0 :window :lower] 7)
                   (assoc-in plan [:operators 0 :window :upper] 6.0)
                   (assoc-in plan [:sink :outputs 2] [:sum 1])
                   (assoc-in plan [:sink :weight] 4)
                   (assoc plan :operators
                          [{:op :select :slot 1 :comparison '> :bound 0}
                           freq])]]
        (is (nil? (ir/analyze bad)))))))

(deftest grouped-pipeline
  (with-scans [conn {}]
    (d/update-schema conn {:kind {:db/valueType :db.type/string}})
    (d/transact! conn [{:group "a" :kind "A" :price 2.0 :v 3}
                       {:group "a" :kind "A" :price 1.0 :v 4}
                       {:group "a" :kind "B" :price 1.0 :v 3}
                       {:group "b" :kind "A" :price 1.0 :v 3}
                       {:group "c" :kind "A" :price 9.0 :v 0}])
    (let [query '[:find ?g ?k (sum ?x) (avg ?p) (count ?e)
                  :where [?e :group ?g] [?e :price ?p]
                  [?e :kind ?k] [?e :v ?v]
                  [(< ?g "c")] [(>= ?v 1)] [(* ?p ?v) ?x]]
          db    @conn
          plan  (fn [form]
                  (get-in (d/explain {:run? true} form db)
                          [:fused-aggregation :columnar]))
          want  #{["a" "A" 10.0 1.5 2] ["a" "B" 3.0 1.0 1]
                  ["b" "A" 3.0 1.0 1]}]
      (dotimes [_ 2] (is (nil? (:pipeline (plan query)))))
      (is (= {:pipeline :jvm :filters 2}
             (select-keys (plan query) [:pipeline :filters])))
      (is (= want (set (d/q query db))))
      (let [physical (:physical-ir (plan query))]
        (is (= physical (edn/read-string (pr-str physical))))
        (is (= [:select :select :compute]
               (mapv :op (:operators physical))))
        (is (= [:key :key :sum :avg :count]
               (mapv first (get-in physical [:sink :outputs]))))
        (binding [pipeline/*backend* :interpreter]
          (is (= :interpreter (:pipeline (plan query))))
          (is (= physical (:physical-ir (plan query))))
          (is (= want (set (d/q query db))))))
      (binding [fused/*compile-columns?* false]
        (is (nil? (:pipeline (plan query))))
        (is (= want (set (d/q query db)))))
      (testing "a predicate on the computed value still runs"
        (let [residual (conj query '[(> ?x 3.0)])]
          (is (= :jvm (:pipeline (plan residual))))
          (is (= :filter (-> (plan residual) :physical-ir :operators peek :op)))
          (is (= #{["a" "A" 10.0 1.5 2]} (set (d/q residual db)))))))))

(deftest direct-grouped-scan
  (with-scans [conn {}]
    (d/transact! conn [{:v 2 :price 1.0}
                       {:v 2 :price 2.0}
                       {:v 8 :price 3.0}])
    (let [form '[:find ?v (sum ?v) (avg ?price) (count ?e)
                 :where [?e :v ?v] [?e :price ?price]]
          db   @conn]
      (dotimes [_ 2] (d/q form db))
      (doseq [backend [:jvm :interpreter]]
        (binding [pipeline/*backend* backend]
          (let [out (d/explain {:run? true} form db)
                col (get-in out [:fused-aggregation :columnar])]
            (is (= backend (:pipeline col)))
            (is (= [] (get-in col [:physical-ir :operators])))
            (is (= #{[2 4 1.5 2] [8 8 3.0 1]} (set (:result out))))))))))

(def selected
  (let [plan {:aggregate-columns (int-array [0 4 4 1])
              :aggregate-operations
              (int-array [GroupedAggregate/KEY GroupedAggregate/SUM
                          GroupedAggregate/AVG GroupedAggregate/COUNT])
              :scan-columns (int-array [0 1 2])
              :summary {:attributes [:group :number :price]}}
        row  (ir/row-plan
               '{?k 0 ?x 1 ?p 2} '{?k :string ?x :long ?p :double}
               '[[nil nil (< ?k "z")] [?d 3 (inc ?x)] [?v 4 (* ?p ?d)]]
               plan)]
    (ir/physical-plan row plan)))

(deftest slot-validation
  (is (= [:string :long :double]
         (mapv :type (get-in selected [:input :columns]))))
  (is (= [:select :compute :compute] (mapv :op (:operators selected))))
  (is (= [1 2] (mapv :slot (:loads (ir/analyze selected)))))
  (doseq [bad [(assoc-in selected [:input :columns 0 :slot] 1)
               (assoc-in selected [:operators 0 :slot] 4)
               (assoc-in selected [:operators 1 :slot] 0)
               (assoc-in selected [:operators 2 :expr 2] [:double :slot 1])
               (assoc-in selected [:operators 2 :expr 1] '/)
               (assoc-in selected [:operators 1 :expr 0] :double)
               (assoc-in selected [:operators 0 :bound] 7)
               (update selected :operators reverse)
               (assoc-in selected [:sink :outputs 1] [:sum 0])
               (assoc-in selected [:sink :outputs 0] [:key 2])]]
    (is (nil? (ir/analyze bad)))))

(deftest terminal-slots
  (let [schema {:id {:db/valueType :db.type/long}
                :name {:db/valueType :db.type/string}
                :v {:db/valueType :db.type/double}}
        attrs  [:name :v :id]
        make   #(ir/terminal-plan schema attrs true [] nil %)
        page   (make {:op :top-k :order [[2 :desc] [0 :asc]]
                      :offset 3 :limit 10 :outputs [1 0 2]})
        rows   (make {:op :project :format :tuples :outputs [1 0 2]})
        counts (ir/terminal-plan
                 schema attrs false [] nil
                 {:op :group-aggregate
                  :outputs [[:key 0] [:count-distinct 2]]})]
    (is (= [:top-k :project :counts]
           (mapv (comp :kernel ir/analyze) [page rows counts])))
    (doseq [plan [page rows counts]]
      (is (= plan (edn/read-string (pr-str plan))))
      (is (nil? (ir/analyze
                  (update plan :operators conj
                          {:op :compute :slot 5 :expr [:long :literal 1]})))))
    (doseq [bad [(assoc-in rows [:sink :outputs] [1 2])
                 (assoc-in rows [:sink :format] :entities)
                 (assoc-in page [:sink :outputs] [0 2 9])
                 (assoc-in page [:sink :order 1] [2 :asc])
                 (assoc-in page [:sink :limit] 65536)
                 (assoc-in page [:sink :offset] Long/MAX_VALUE)
                 (assoc-in page [:sink :offset] -1)
                 (assoc-in counts [:sink :outputs 1] [:count-distinct 1])
                 (assoc-in counts [:sink :outputs 0] [:key 2])]]
      (is (nil? (ir/analyze bad))))))

(defn- scan-plan! [plan rows]
  (let [part (EavColumns. (int-array [ColumnInput/LONG ColumnInput/DOUBLE 16])
                          (AtomicLong. 1048576))
        feed (.recorder part (int-array [1 2 3]) identity)]
    (doseq [[i [k x p]] (map-indexed vector rows)]
      (feed (object-array [(inc i) x p k])))
    (is (.seal part))
    (is (not (ColumnAggregate/supported part (int-array [0]))))
    (is (nil? (pipeline/prepare plan (int-array [2 0]) [part])))
    (is (nil? (pipeline/prepare plan (int-array [2 1 0]) [part])))
    (let [kernel (pipeline/prepare plan (int-array [2 0 1]) [part])]
      (when (= :jvm pipeline/*backend*)
        (is (.isHidden (class (:program kernel)))))
      (pipeline/scan kernel part (constantly nil)))))

(defn- scan! [rows]
  (scan-plan! selected rows))

(deftest checked-long-expressions
  (doseq [backend [:jvm :interpreter]
          [op x y] [['+ Long/MAX_VALUE 1]
                    ['- Long/MIN_VALUE 1]
                    ['* Long/MIN_VALUE -1]]]
    (testing (str backend " " op)
      (binding [pipeline/*backend* backend]
        (let [expr [:long op [:long :slot 1] [:long :literal y]]
              plan (assoc-in selected [:operators 1 :expr] expr)]
          (is (thrown? ArithmeticException
                       (scan-plan! plan [["a" x 1.0]]))))))))

(deftest conditional-contributions
  (let [expr '[:double :choice [<= [:double :slot 2] [:long :slot 3]]
               {true 1.0 false -1.0}]
        plan (assoc-in selected [:operators 2 :expr] expr)
        rows [["a" 0 1.0] ["a" 1 3.0] ["a" 0 ##NaN] ["b" -1 -0.0]]]
    (doseq [backend [:jvm :interpreter]]
      (binding [pipeline/*backend* backend]
        (let [^GroupedAggregate out (scan-plan! plan rows)]
          (is (= #{["a" 1.0 (/ 1.0 3) 3] ["b" 1.0 1.0 1]}
                 (set (map vec (.results out))))))))))

(deftest selected-column-loop
  (doseq [backend [:jvm :interpreter]]
    (binding [pipeline/*backend* backend]
      (testing "keys merge by value across differently encoded partitions"
        (let [^GroupedAggregate a (scan! [["a" 2 1.0] ["b" 3 2.0]])
              b (scan! [["b" 1 1.0] ["a" 1 0.5] ["z" Long/MAX_VALUE 1.0]])]
          (.merge a b)
          (is (= 4 (.inputCount a)))
          (is (= #{["a" 4.0 2.0 2] ["b" 10.0 5.0 2]}
                 (set (map vec (.results a)))))))
      (is (zero? (.inputCount ^GroupedAggregate (scan! [["z" 0 1.0]]))))
      (testing "special doubles and accumulation order match direct updates"
        (let [^GroupedAggregate result
              (scan! [["a" 0 ##Inf] ["a" 0 ##-Inf] ["b" 0 -0.0]
                      ["c" 0 1.0e30] ["c" 0 -1.0e30] ["c" 0 1.0]])
              sums (into {} (map (juxt first second)) (.results result))]
          (is (Double/isNaN (sums "a")))
          (is (zero? (Double/doubleToRawLongBits (sums "b"))))
          (is (= 1.0 (sums "c")))))
      (is (thrown? ArithmeticException (scan! [["a" Long/MAX_VALUE 1.0]]))))))

(def probe-plan
  {:input {:op :column-scan
           :columns [{:slot 0 :attribute :owner :type :long}
                     {:slot 1 :attribute :number :type :long}]}
   :operators [{:op :hash-probe :key 0 :type :long :slot 2
                :build {:op :unique-hash-build :path [:code] :limit 3}}
               {:op :compute :slot 3
                :expr '[:long + [:long :slot 1] [:long :literal 1]]}
               {:op :compute :slot 4
                :expr '[:double * [:long :slot 3] [:double :literal 1.0]]}]
   :sink {:op :group-aggregate :outputs [[:key 2] [:sum 4]]}})

(deftest compiled-probe
  (let [part   (EavColumns. (int-array [ColumnInput/LONG ColumnInput/LONG])
                            (AtomicLong. 1048576))
        feed   (.recorder part (int-array [1 2]) identity)
        parts  (into-array ColumnInput [part])
        noop   (constantly nil)]
    (feed (object-array [1 Long/MAX_VALUE 1]))
    (feed (object-array [2 5 2]))
    (feed (object-array [3 7 3]))
    (is (.seal part))
    (is (nil? (ir/analyze (assoc-in probe-plan [:operators 0 :key] 2))))
    (doseq [backend [:jvm :interpreter]]
      (binding [pipeline/*backend* backend]
        (let [kernel (pipeline/prepare probe-plan (int-array [1 0]) parts)
              run!   (fn [build check]
                       (let [lookup (ColumnLookupJoin/build
                                      (mapv object-array build) 0 1 3 noop)
                             ^GroupedAggregate out
                             (pipeline/join kernel parts lookup check)]
                         (mapv vec (.results out))))]
          (is (empty? (run! [] noop)))
          (is (= #{[Long/MIN_VALUE 6.0] [Long/MAX_VALUE 8.0]}
                 (set (run! [[2 Long/MIN_VALUE] [3 Long/MAX_VALUE]] noop))))
          (is (thrown? ArithmeticException (run! [[1 0]] noop)))
          (is (thrown? InterruptedException
                       (run! [[2 0]] #(throw (InterruptedException.))))))))))

(deftest exact-inputs
  (let [plan (assoc selected :operators []
                    :sink {:op :group-aggregate
                           :outputs [[:key 0] [:sum 1] [:avg 1] [:count]]})
        run  (fn [xs]
               (let [rows (mapv #(vector "g" % 0.0) xs)
                     ^GroupedAggregate out (scan-plan! plan rows)]
                 (mapv vec (.results out))))]
    (doseq [backend [:jvm :interpreter]]
      (binding [pipeline/*backend* backend]
        (is (= [["g" 9007199254740993 3002399751580331.0 3]]
               (run [9007199254740992 1 0])))
        (is (thrown? ArithmeticException (run [Long/MAX_VALUE 1])))))))

(def expansion
  {:input (:input probe-plan)
   :operators [{:op :hash-expand :key 0
                :build {:op :multi-hash-build :path [:key :price]
                        :limit 10000
                        :columns [{:slot 2 :type :long}
                                  {:slot 3 :type :double}]}}
               {:op :batch :layout :index-pairs :capacity ColumnInput/ROWS}]
   :sink {:op :group-aggregate :outputs [[:sum 3] [:count]]}})

(deftest batch-expansion
  (let [part  (EavColumns. (int-array [ColumnInput/LONG ColumnInput/LONG])
                           (AtomicLong. 1048576))
        feed  (.recorder part (int-array [1 2]) identity)
        parts (into-array ColumnInput [part])
        noop  (constantly nil)
        types (int-array [ColumnInput/LONG ColumnInput/DOUBLE])
        rows  (mapv #(object-array [% 7 1.0]) (range 9000))
        build (ColumnExpansion/build rows types 10000 noop)]
    (feed (object-array [1 7 3]))
    (feed (object-array [2 8 5]))
    (is (.seal part))
    (is (nil? (ColumnExpansion/build rows types 8999 noop)))
    (is (nil? (ColumnExpansion/build [(object-array [2 7 1])] types 2 noop)))
    (doseq [bad [(update expansion :operators pop)
                 (assoc-in expansion [:operators 1 :capacity] 4097)
                 (assoc-in expansion [:operators 1 :layout] :tuple)
                 (assoc-in expansion [:operators 0 :build :columns 1 :slot] 0)
                 (assoc-in expansion [:operators 0 :build :columns 0 :type]
                           :double)]]
      (is (nil? (ir/analyze bad))))
    (doseq [backend [:jvm :interpreter]]
      (binding [pipeline/*backend* backend]
        (let [kernel (pipeline/prepare expansion (int-array [0 1]) parts)
              ^GroupedAggregate out (pipeline/join kernel parts build noop)
              calls  (atom 0)
              check! #(when (= 3 (swap! calls inc))
                        (throw (InterruptedException.)))]
          (is (= [[9000.0 9000]] (mapv vec (.results out))))
          (is (thrown? InterruptedException
                       (pipeline/join kernel parts build check!))))))))

(deftest frequency-probe
  (let [op     {:op :hash-probe :key 0 :type :long :slot 2
                :build {:op :frequency-hash-build :path [:owner]
                        :limit 50000}}
        plan   {:input (:input probe-plan) :operators [op]
                :sink {:op :group-aggregate :weight 2 :outputs [[:count]]}}
        part   (EavColumns. (int-array [ColumnInput/LONG ColumnInput/LONG])
                            (AtomicLong. 2097152))
        feed   (.recorder part (int-array [1 2]) identity)
        parts  (into-array ColumnInput [part])
        noop   (constantly nil)
        rows   (mapv #(object-array [% 7]) (range 50000))
        lookup (ColumnLookupJoin/frequencies rows 50000 noop)]
    (dotimes [i 50000] (feed (object-array [(inc i) 7 i])))
    (feed (object-array [50001 8 0]))
    (is (.seal part))
    (doseq [bad [(update plan :sink dissoc :weight)
                 (assoc-in plan [:sink :weight] 0)
                 (assoc-in plan [:sink :outputs] [[:count] [:key 2]])
                 (assoc-in plan [:sink :outputs] [[:sum 2]])
                 (assoc-in plan [:operators 0 :build :op] :unique-hash-build)]]
      (is (nil? (ir/analyze bad))))
    (doseq [backend [:jvm :interpreter]]
      (binding [pipeline/*backend* backend]
        (let [kernel (pipeline/prepare plan (int-array [0 1]) parts)
              ^GroupedAggregate out (pipeline/join kernel parts lookup noop)]
          (is (= 2500000000 (.inputCount out)))
          (is (= [[2500000000]] (mapv vec (.results out)))))))))

(deftest borrowed-build-partitions
  (let [types (int-array [ColumnInput/LONG ColumnInput/LONG ColumnInput/DOUBLE])
        slots (int-array [ColumnInput/ENTITY 1 0])
        block (fn [start n price]
                (let [layout (int-array [ColumnInput/DOUBLE ColumnInput/LONG])
                      part   (EavColumns. layout (AtomicLong. 1048576))
                      feed   (.recorder part (int-array [1 2]) identity)]
                  (dotimes [i n]
                    (feed (object-array [(+ start i) price Long/MIN_VALUE])))
                  (is (.seal part))
                  part))
        parts (into-array ColumnInput [(block 1 3 2.0) (block 100 4097 3.0)])
        noop  (constantly nil)
        input (ColumnBuild/borrow parts slots types 4100 noop)
        probe (EavColumns. (int-array [ColumnInput/LONG ColumnInput/LONG])
                           (AtomicLong. 1048576))
        feed  (.recorder probe (int-array [1 2]) identity)
        facts (into-array ColumnInput [probe])
        plan  (update expansion :operators conj
                      '{:op :filter :comparison > :left [:long :slot 2]
                        :right [:long :literal 1]})]
    (feed (object-array [1 Long/MIN_VALUE 42]))
    (is (.seal probe))
    (is (nil? (ColumnBuild/borrow parts slots types 4099 noop)))
    (is (nil? (ColumnBuild/borrow parts (int-array [-1 0 1]) types 4100 noop)))
    (is (thrown? InterruptedException
                 (.expand input #(throw (InterruptedException.)))))
    (doseq [backend [:jvm :interpreter]]
      (binding [pipeline/*backend* backend]
        (let [kernel (pipeline/prepare plan (int-array [0 1]) facts)
              ^GroupedAggregate out
              (pipeline/join kernel facts (.expand input noop) noop)]
          (is (= [[12295.0 4099]] (mapv vec (.results out)))))))))

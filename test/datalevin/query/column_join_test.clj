(ns datalevin.query.column-join-test
  (:require
   [clojure.test :refer [deftest is testing]]
   [datalevin.core :as d]
   [datalevin.query :as q]
   [datalevin.query.cache :as cache]
   [datalevin.query.execute.column-join :as join]
   [datalevin.query.execute.counts :as counts]
   [datalevin.query.execute.fused-aggregate :as fused]
   [datalevin.query.execute.pipeline :as pipeline]
   [datalevin.query.optimizer.parallel :as workers])
  (:import
   [datalevin.cpp ColumnFilter ColumnInput ColumnInput$Batch ColumnLookupJoin
    ColumnTopKHeap EavColumns]
   [datalevin.storage Store]
   [java.util.concurrent.atomic AtomicLong]
   [java.util.function Predicate]))

(def schema
  {:owner  {:db/valueType :db.type/ref}
   :score  {:db/valueType :db.type/double}
   :number {:db/valueType :db.type/long :db/unique :db.unique/value}
   :label  {:db/valueType :db.type/string}
   :region {:db/valueType :db.type/ref}
   :code   {:db/valueType :db.type/long}})

(def warm
  '[:find ?l (count ?f)
    :where [?f :number ?id] [?f :owner ?o] [?f :score ?s] [?f :label ?l]])

(def ranked
  '{:find [?k ?id ?s ?l]
    :order-by [[?s :desc ?id :asc]] :offset 8 :limit 41
    :where [[?o :region ?r] [?f :owner ?o] [?r :code ?k] [?f :score ?s]
            [?f :label ?l] [?f :number ?id] [(< ?l "c")]]})

(def grouped
  '{:find [?k (count ?f)]
    :where [[?f :owner ?o] [?r :code ?k] [?o :region ?r]
            [?f :score ?s] [(>= ?s 5.0)]]})

(def weighted
  (-> grouped
      (assoc :find '[?k (sum ?x) (avg ?s) (count ?f)])
      (update :where conj '[(* ?s ?k) ?x])))

(def total
  '[:find (sum ?x) . :with ?f
    :where [?f :score ?s] [?f :owner ?o] [?o :region ?r] [?r :code ?k]
    [(* ?s ?k) ?x]])

(defn- records [n]
  (concat
    (for [i (range 1 201)]
      (d/datom i :region (+ 300 (mod i 5))))
    ;; Region 304 and owner 201 are deliberately absent.
    (for [i (range 300 304)]
      (d/datom i :code (- i 302)))
    (mapcat (fn [i]
              (let [id (+ 1000 (* 3 i))]
                [(d/datom id :number i)
                 (d/datom id :owner (inc (mod i 201)))
                 (d/datom id :score (double (mod i 11)))
                 (d/datom id :label (["a" "b" "c"] (mod i 3)))]))
            (range n))))

(defn- access [plan]
  (:access (or (:column-top-k plan) (:fused-aggregation plan))))

(defn- verify [db form]
  (let [expected (binding [join/*enabled?* false] (d/q form db))
        _        (dotimes [_ 2] (d/q warm db))
        actual   (d/explain {:run? true} form db)
        norm     (if (:order-by form) identity sort)]
    (is (= :column-join (access (d/explain {} form db)) (access actual)))
    (is (= (norm expected) (norm (:result actual)) (norm (d/q form db))
           (norm ((d/prepare-q db form) []))))
    actual))

(deftest joined-consumers
  (with-open [conn (d/create-conn nil schema {:background-sampling? false})]
    (d/fill-db @conn (vec (records 9000)))
    (binding [q/*cache?* false
              cache/*cache?* false
              join/*min-rows* 0
              fused/*min-input* 0
              fused/*columnar-min-input* 0
              fused/*min-scan-fraction* 0
              fused/*compile-min-input* 0]
      (let [db   @conn
            pool (.-column-pool ^Store (:store db))]
        (doseq [form [ranked grouped weighted total]]
          (is (not= :column-join (access (d/explain {} form db)))))
        (testing "correct order and projection across block boundaries"
          (let [plan (:column-top-k (verify db ranked))
                ir   (:physical-ir plan)]
            (is (= 41 (:decoded plan)))
            (is (= [:select :hash-probe] (mapv :op (:operators ir))))
            (is (= {:op :top-k :order [[1 :desc] [3 :asc]]
                    :outputs [4 3 1 2] :offset 8 :limit 41}
                   (:sink ir))))
          (testing "payload follows all physical fields on a wider lease"
            (verify db (-> ranked
                           (assoc :find '[?k ?id ?s])
                           (update :where #(mapv % [0 1 2 3 5])))))
          (verify db (assoc ranked :order-by [[2 :asc 1 :desc]]))
          (verify db (-> ranked
                         (assoc :find '[?id ?k ?s] :offset 6000)
                         (update :where #(vec (reverse %))))))
        (testing "counts preserve fact identity including repeated groups"
          (let [plan (:fused-aggregation (verify db grouped))
                ir   (get-in plan [:columnar :physical-ir])]
            (is (= 4 (:group-count plan)))
            (is (= [:select :hash-probe] (mapv :op (:operators ir))))
            (is (= [[:key 2] [:count]] (get-in ir [:sink :outputs])))
            (is (= ir (get-in (d/explain {} grouped db)
                              [:fused-aggregation :columnar :physical-ir]))))
          (verify db '{:find [?r (count ?f)]
                       :where [[?o :region ?r] [?f :owner ?o]]})
          (binding [counts/*max-entries* 2]
            (is (not= :column-join (access (d/explain {} grouped db))))))
        (testing "probe before computing contributions, skipping missing links"
          (let [report   (verify db weighted)
                path     [:fused-aggregation :columnar]
                physical (get-in report (conj path :physical-ir))]
            (is (= :jvm (get-in report (conj path :pipeline))))
            (is (= :ave (get-in report (conj path :build-source))))
            (is (= [:select :hash-probe :compute]
                   (mapv :op (:operators physical))))
            (is (= [:region :code]
                   (get-in physical [:operators 1 :build :path])))
            (binding [pipeline/*backend* :interpreter]
              (let [other (d/explain {:run? true} weighted db)]
                (is (= :interpreter (get-in other (conj path :pipeline))))
                (is (= (set (:result report)) (set (:result other)))))))
          (verify db (-> weighted
                         (assoc :find '[?l (sum ?x) (count ?f)])
                         (update :where conj '[?f :label ?l])))
          (verify db (update weighted :where conj '[(> ?x 0.0)]))
          (verify db (update weighted :where conj '[(< ?k 1)]))
          (verify db (assoc grouped :find '[?k (sum ?s)] :with '[?f]))
          (verify db (update weighted :where #(vec (reverse %))))
          (let [expected (binding [join/*enabled?* false] (d/q total db))
                _        (dotimes [_ 2] (d/q warm db))
                actual   (d/explain {:run? true} total db)]
            (is (= :column-join (access actual)))
            (is (= expected (:result actual) (d/q total db))))
          (binding [fused/*max-groups* 2]
            (is (not= :column-join (access (d/explain {} weighted db)))))
          (binding [fused/*compile-columns?* false]
            (is (not= :column-join (access (d/explain {} weighted db))))))
        (testing "compose a unique chain from either source at each step"
          (let [mode [:fused-aggregation :columnar :build-source]]
            (dotimes [_ 2]
              (d/q '[:find ?k (sum ?k) (count ?r) :where [?r :code ?k]] db))
            (is (= :mixed (get-in (verify db weighted) mode)))
            (dotimes [_ 2]
              (d/q '[:find ?r (count ?o) :where [?o :region ?r]] db))
            (is (= :columns (get-in (verify db weighted) mode)))
            (is (= :columns (get-in (verify db grouped) mode)))
            (is (= :columns (get-in (verify db ranked)
                                    [:column-top-k :build-source])))))
        (testing "unsupported, narrow or non-unique shapes stay ordinary"
          (is (= :column-join (access (d/explain {} ranked db))))
          (doseq [form [(assoc ranked :order-by '[[?s :desc]])
                        (assoc weighted :find '[?k (sum ?x)])
                        (assoc weighted :find '[?k (sum ?k) (count ?f)])
                        (update weighted :where conj '[(> ?s 10.0)])
                        (update ranked :where conj '[(> ?id 8980)])
                        (update ranked :where conj '[(odd? ?id)])
                        (update ranked :where conj '[?o :code ?other])
                        (update ranked :where conj '[(< ?k 1)])
                        (update grouped :where conj '[?r :region ?o])
                        (assoc grouped :find '[?k (count ?o)])
                        (assoc grouped :find '[?k (count-distinct ?s)])
                        (assoc grouped :with '[?s])]]
            (is (not= :column-join (access (d/explain {} form db))))))
        (is (zero? (:users @pool)))
        (testing "transactions and writes bypass old inputs"
          (d/with-transaction [tx conn]
            (d/transact! tx [[:db/add 304 :code 42]])
            (is (not= :column-join (access (d/explain {} grouped @tx))))
            (is (not= :column-join (access (d/explain {} weighted @tx))))
            (is (= 5 (count (d/q grouped @tx))))
            (d/abort-transact tx))
          (d/transact! conn [[:db/add 304 :code 42]])
          (is (not= :column-join (access (d/explain {} weighted @conn))))
          (is (not= :column-join (access (d/explain {} ranked @conn))))
          (is (= 5 (count (d/q grouped @conn)))))))))

(deftest build-guards
  (let [row   (object-array [1 Long/MIN_VALUE])
        noop  (constantly nil)
        build #(ColumnLookupJoin/build % 0 1 2 noop)]
    (is (nil? (build [row row])))
    (is (nil? (build [(object-array [1 0.5])])))
    (is (nil? (build (mapv #(object-array [% %]) (range 3)))))
    (is (thrown? InterruptedException
                 (ColumnLookupJoin/build [row] 0 1 2
                                         #(throw (InterruptedException.)))))))

(deftest batch-handoff
  (let [cols  (EavColumns. (int-array [ColumnInput/LONG ColumnInput/DOUBLE])
                           (AtomicLong. 1048576))
        put!  (.recorder cols (int-array [1 2]) identity)
        parts (into-array ColumnInput [cols])
        slots (int-array [0 1])
        tests (make-array ColumnFilter 0)
        noop  (constantly nil)
        rows  (mapv object-array [[1 Long/MIN_VALUE] [2 Long/MAX_VALUE]])
        build #(ColumnLookupJoin/build rows 0 1 2 noop)]
    (doseq [row [[1 1 0.0] [2 3 ##NaN] [3 2 1.0] [4 1 ##NaN]]]
      (put! (object-array row)))
    (is (.seal cols))
    (is (empty? (.count (ColumnLookupJoin/build [] 0 1 2 noop)
                        parts slots 0 tests noop)))
    (is (= #{[Long/MIN_VALUE 2] [Long/MAX_VALUE 1]}
           (set (map vec (.count ^ColumnLookupJoin (build)
                                 parts slots 0 tests noop)))))
    (let [heap (ColumnTopKHeap. 2)
          sink (reify Predicate
                 (test [_ batch]
                   (let [b ^ColumnInput$Batch batch]
                     (is (= [0 2 3] (take (.size b) (.rows b))))
                     (is (= Long/MIN_VALUE (.longValue (.block b) 2 0)))
                     (is (= Long/MAX_VALUE (.longValue (.block b) 2 2)))
                     (.scan heap b 1 0 true false false))))]
      (testing "a NaN on a matched row discards the partial heap"
        (is (false? (.batches ^ColumnLookupJoin (build) parts slots 0
                              tests sink noop)))))
    (is (thrown? InterruptedException
                 (.count ^ColumnLookupJoin (build) parts slots 0 tests
                         #(throw (InterruptedException.)))))))

(def offers
  '{:find [?l (sum ?x) (avg ?p) (count ?f)] :with [?b]
    :where [[?f :owner ?o] [?f :label ?l] [?f :score ?p]
            [?b :region ?o] [?b :code ?v] [(>= ?p 1.0)]
            [(* ?p ?v) ?x] [(> ?x 5.0)]]})

(deftest paired-consumers
  (with-open [conn (d/create-conn nil schema {:background-sampling? false})]
    (d/update-schema conn {:cost {:db/valueType :db.type/double}})
    (d/fill-db @conn
               (into [(d/datom 1 :cost 1.5) (d/datom 2 :cost 2.5)
                      (d/datom 1 :region 500) (d/datom 1 :code 2)
                      (d/datom 2 :region 500) (d/datom 2 :code 2)
                      (d/datom 13 :region 500) (d/datom 13 :code 3)
                      (d/datom 4 :region 501)]
                     (mapcat
                       (fn [i]
                         (let [id (+ i 1000)]
                           [(d/datom id :number i)
                            (d/datom id :owner (+ 500 (mod i 3)))
                            (d/datom id :score (double (mod i 10)))
                            (d/datom id :label (if (odd? i) "a" "b"))]))
                       (range 9000))))
    (binding [q/*cache?* false
              cache/*cache?* false
              join/*min-rows* 0
              fused/*min-input* 0
              fused/*columnar-min-input* 0
              fused/*min-scan-fraction* 0
              fused/*compile-min-input* 0]
      (let [db     @conn
            report (verify db offers)
            path   [:fused-aggregation :columnar]
            ops    (get-in report (into path [:physical-ir :operators]))]
        (is (= :jvm (get-in report (conj path :pipeline))))
        (is (= [:select :hash-expand :batch :compute :filter] (mapv :op ops)))
        (is (= [:region :code] (get-in ops [1 :build :path])))
        (let [source #(get-in % (conj path :build-source))
              pool   (.-column-pool ^Store (:store db))
              retain '[:find ?v (count ?b)
                       :where [?b :region ?o] [?b :code ?v]]]
          (is (= :ave (source report)))
          (is (not-any? #(some #{:region} (:attrs %)) (:entries @pool)))
          (dotimes [_ 2] (d/q retain db))
          (testing "sparse build IDs can remain implicit for :with"
            (is (= :columns (source (verify db offers))))
            (is (zero? (:users @pool))))
          (testing "serial and partitioned builds read the same entities"
            (doseq [workers [1 4]
                    [sources mode] [[#{} :tuples] [#{:ave} :ave]]]
              (binding [workers/*max-workers* workers
                        workers/*scan-rows-per-worker* 1
                        join/*build-sources* sources]
                (let [out (d/explain {:run? true} offers db)]
                  (is (= mode (source out)))
                  (is (= (set (:result report)) (set (:result out))))))))
          (testing "reading a missing ID column requires the index"
            (let [form (update offers :where conj '[(> ?b 1)])]
              (is (= :ave (source (verify db form))))))
          (testing "a wide payload stays on entity lookups"
            (let [form (update offers :where conj '[?b :score ?s])]
              (is (= :tuples (source (verify db form))))))
          (is (zero? (:users @pool))))
        (verify db (update offers :where #(vec (reverse %))))
        (testing "a long key with out-of-order long and double build fields"
          (let [form '{:find [?l (sum ?x) (count ?f)] :with [?b]
                       :where [[?b :cost ?d] [?b :region ?r] [?b :code ?v]
                               [?f :number ?v] [?f :label ?l] [?f :score ?p]
                               [(* ?p ?d) ?base] [(+ ?base ?r) ?x]]}]
            (binding [workers/*scan-rows-per-worker* 1]
              (is (= :ave (get-in (verify db form)
                                  (conj path :build-source)))))))
        (binding [pipeline/*backend* :interpreter]
          (verify db offers))
        (let [form   (assoc offers :find '[?l (count ?f)])
              simple (update form :where subvec 0 6)]
          (is (nil? (get-in (verify db form)
                            (into path [:physical-ir :sink :weight]))))
          (doseq [backend [:jvm :interpreter]]
            (binding [pipeline/*backend* backend]
              (let [ir (get-in (verify db simple) (conj path :physical-ir))]
                (is (= :frequency-hash-build
                       (get-in ir [:operators 1 :build :op])))
                (is (= (get-in ir [:operators 1 :slot])
                       (get-in ir [:sink :weight])))))))
        (doseq [backend [:jvm :interpreter]
                key     '[?v ?o]]
          (binding [pipeline/*backend* backend]
            (verify db (assoc-in offers [:find 0] key))))
        (let [form (assoc offers :find '[(sum ?x) .] :with '[?f ?b])
              want (binding [join/*enabled?* false] (d/q form db))]
          (is (= :column-join (access (d/explain {} form db))))
          (is (= want (d/q form db))))
        (doseq [form [(dissoc offers :with)
                      (assoc offers :find '[?l (sum ?x)])
                      (update offers :where conj '[?b :score ?p])]]
          (is (not= :column-join (access (d/explain {} form db)))))
        (d/transact! conn [[:db/add 4 :code 8]])
        (is (not= :column-join (access (d/explain {} offers @conn))))
        (verify @conn offers)))))

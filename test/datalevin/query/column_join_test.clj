(ns datalevin.query.column-join-test
  (:require
   [clojure.test :refer [deftest is testing]]
   [datalevin.core :as d]
   [datalevin.query :as q]
   [datalevin.query.cache :as cache]
   [datalevin.query.execute.column-join :as join]
   [datalevin.query.execute.counts :as counts]
   [datalevin.query.execute.fused-aggregate :as fused])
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
        (doseq [form [ranked grouped]]
          (is (not= :column-join (access (d/explain {} form db)))))
        (testing "correct order and projection across block boundaries"
          (is (= 41 (get-in (verify db ranked) [:column-top-k :decoded])))
          (verify db (assoc ranked :order-by [[2 :asc 1 :desc]]))
          (verify db (-> ranked
                         (assoc :find '[?id ?k ?s] :offset 6000)
                         (update :where #(vec (reverse %))))))
        (testing "counts preserve fact identity including repeated groups"
          (is (= 4 (get-in (verify db grouped)
                           [:fused-aggregation :group-count])))
          (verify db '{:find [?r (count ?f)]
                       :where [[?o :region ?r] [?f :owner ?o]]})
          (binding [counts/*max-entries* 2]
            (is (not= :column-join (access (d/explain {} grouped db))))))
        (testing "unsupported, narrow or non-unique shapes stay ordinary"
          (is (= :column-join (access (d/explain {} ranked db))))
          (doseq [form [(assoc ranked :order-by '[[?s :desc]])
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
            (is (= 5 (count (d/q grouped @tx))))
            (d/abort-transact tx))
          (d/transact! conn [[:db/add 304 :code 42]])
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

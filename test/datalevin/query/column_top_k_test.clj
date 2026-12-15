(ns datalevin.query.column-top-k-test
  (:require
   [clojure.test :refer [deftest is testing]]
   [datalevin.core :as d]
   [datalevin.query.columns-test :refer [wide with-scans]]
   [datalevin.query.execute.column-top-k :as top-k]
   [datalevin.query.optimizer.parallel :as parallel])
  (:import
   [datalevin.cpp ColumnFilter ColumnInput ColumnTopKHeap EavColumns]
   [java.util.concurrent.atomic AtomicLong]))

(def ^:private query
  '{:find [?e ?p ?v ?g]
    :where [[?e :v ?v] [?e :group ?g] [?e :price ?p]]
    :order-by [[?p :desc ?e :asc]]
    :offset 4 :limit 7})

(defn- warm! [db]
  (dotimes [_ 2] (d/q wide db)))

(defn- reference [db form]
  (binding [top-k/*enabled?* false] (d/q form db)))

(defn- data [n]
  (mapv (fn [i]
          {:db/id i :group (if (even? i) "a" "b")
           :price (double (mod i 7)) :v i})
        (range 1 (inc n))))

(deftest ordered-page
  (with-scans [conn {}]
    (d/transact! conn (data 9000))
    (let [db       @conn
          prepared (d/prepare-q db query)]
      (is (nil? (:column-top-k (d/explain {} query db))))
      (warm! db)
      (is (= :column-top-k
             (get-in (d/explain {} query db)
                     [:selected-plan-alternative :kind])))
      (is (= {:op :top-k :order [[3 :desc] [0 :asc]]
              :outputs [0 3 1 2] :offset 4 :limit 7}
             (get-in (d/explain {} query db)
                     [:column-top-k :physical-ir :sink])))
      (binding [parallel/*scan-rows-per-worker* 1000]
        (doseq [form [query
                      (assoc query :order-by [[1 :asc 0 :desc]])
                      (assoc query :order-by '[[?v :desc ?e]])
                      (assoc query :order-by '[[?e :desc]])
                      (update query :where into
                              '[[(< ?g "b")] [(>= ?v 500)]
                                [(<= ?p 4.0)]])
                      (-> query
                          (update :where conj '[(< ?g "b")])
                          (assoc :offset 4500))]]
          (let [plan (d/explain {:run? true} form db)
                rows (reference db form)]
            (is (= :column-top-k
                   (get-in plan [:executed-plan-alternative :kind])))
            (is (= (get-in plan [:column-top-k :physical-ir])
                   (get-in (d/explain {} form db)
                           [:column-top-k :physical-ir])))
            (is (= rows (:result plan) (d/q form db)))
            (is (= (count rows) (get-in plan [:column-top-k :decoded])))
            (is (= (parallel/participants 9000 1000)
                   (get-in plan [:column-top-k :workers]))))))
      (is (= (reference db query) (prepared [])))
      (testing "selective ranges and unsupported shapes retain ordinary plans"
        (doseq [form [(update query :where conj '[(> ?v 8990)])
                      (update query :where into '[[(> ?v 4900)] [(< ?v 5000)]])
                      (update query :where conj '[(odd? ?v)])
                      (assoc query :limit 65537)
                      (assoc query :order-by '[[?p :desc]])
                      (assoc query :order-by '[[?g ?e]])
                      (assoc query :order-by '[[?p ?v]])
                      (assoc query :keys '[e p v g])]]
          (is (nil? (:column-top-k (d/explain {} form db))))))
      (testing "transactions and committed writes invalidate the old page"
        (d/with-transaction [tx conn]
          (d/transact! tx [[:db/add 1 :price 100.0]])
          (let [form (assoc query :offset 0)]
            (is (nil? (:column-top-k (d/explain {} form @tx))))
            (is (= 1 (ffirst (d/q form @tx)))))
          (d/abort-transact tx))
        (d/transact! conn [[:db/add 1 :price 100.0]])
        (is (nil? (:column-top-k (d/explain {} query @conn))))
        (is (= (reference @conn query) (prepared [])))))))

(deftest missing-payloads
  (with-scans [conn {}]
    (d/transact! conn (conj (data 64) {:db/id 65 :price 99.0 :v 65}))
    (let [db   @conn
          form (assoc query :find '[?e ?p ?v] :offset 0
                      :where '[[?e :price ?p] [?e :v ?v]])]
      (warm! db)
      (is (:column-top-k (d/explain {} query db)))
      (testing "dropping a required attribute can add a new winner"
        (is (nil? (:column-top-k (d/explain {} form db))))
        (is (= [65 99.0 65] (first (d/q form db))))))))

(deftest unique-attribute-ties
  (with-scans [conn {}]
    (d/update-schema conn {:v {:db/unique :db.unique/identity}})
    (d/transact! conn (data 256))
    (let [db   @conn
          form (assoc query :find '[?v ?p ?g] :order-by '[[?p ?v :desc]])]
      (warm! db)
      (let [plan (d/explain {:run? true} form db)]
        (is (= 256 (get-in plan [:column-top-k :matched])))
        (is (= (reference db form) (:result plan)))))))

(defn- column-input [values kind]
  (let [input (EavColumns. (int-array [kind ColumnInput/LONG])
                           (AtomicLong. 1048576))
        put!  (.recorder input (int-array [1 2]) identity)]
    (doseq [[i value] (map-indexed vector values)]
      (put! (object-array [(long (inc i)) value (long i)])))
    (is (.seal input))
    input))

(deftest primitive-ordering
  (let [noop  (constantly nil)
        slots (int-array [0 1])
        tests (make-array ColumnFilter 0)
        run   (fn [part n desc? check]
                (let [heap (ColumnTopKHeap. n)]
                  (when (.scan heap part 0 1 slots 0 1 desc? false tests check)
                    heap)))]
    (doseq [[kind values]
            [[ColumnInput/DOUBLE [##Inf 0.0 -0.0 0.5 ##-Inf -1.5 42.5]]
             [ColumnInput/LONG [Long/MIN_VALUE -42 0 1 4 18 Long/MAX_VALUE]]]
            desc? [true false]
            :let [part (column-input values kind)
                  heap (run part 6 desc? noop)
                  cmp  (if desc? #(compare %2 %1) compare)
                  rows (mapv vector values (range))]]
      (is (= (take 4 (drop 2 (sort-by first cmp rows)))
             (mapv vec (ColumnTopKHeap/finish [heap] slots 2 noop)))))
    (let [part (column-input [##NaN] ColumnInput/DOUBLE)]
      (is (nil? (run part 1 false noop)))
      (is (thrown? InterruptedException
                   (run part 1 false #(throw (InterruptedException.))))))))

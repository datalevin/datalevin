(ns datalevin.query.counts-test
  (:require
   [clojure.test :refer [deftest is testing]]
   [datalevin.core :as d]
   [datalevin.query :as q]
   [datalevin.query.cache :as cache]
   [datalevin.query.execute.counts :as counts]
   [datalevin.query.optimizer.parallel :as parallel]
   [datalevin.query.plan.physical-ir :as ir])
  (:import
   [datalevin.cpp ColumnCounts ColumnFilter ColumnInput EavColumns]
   [datalevin.storage Store]
   [java.util.concurrent.atomic AtomicLong]))

(defn- part [rows]
  (let [layout (int-array [4 512 ColumnInput/LONG])
        input  (EavColumns. layout (AtomicLong. 1048576))
        record (.recorder input (int-array [1 2 3]) identity)]
    (doseq [[i row] (map-indexed vector rows)]
      (record (object-array (cons (long (inc i)) row))))
    (is (.seal input))
    (is (= (count rows) (.size input)))
    input))

(deftest merge-partition-codes
  (let [rows  (mapv (fn [i]
                      [(if (even? i) "a" "b") (str (mod i 311))
                       (nth [0 1 -1 Long/MAX_VALUE Long/MIN_VALUE] (mod i 5))])
                    (range 4110))
        input (mapv part [rows [] (reverse rows)])
        all   (concat rows (reverse rows))
        slots (int-array [0 1 2])
        check (constantly nil)]
    (doseq [[filters items] [[[] all]
                             [[(ColumnFilter. 0 "<" "b")]
                              (filter #(= "a" (first %)) all)]
                             [[(ColumnFilter. 0 ">" "z")] []]]
            [[a b v] group value]
            [[[0 -1 -1] #(vector (first %)) nil]
             [[2 -1 -1] #(vector (last %)) nil]
             [[0 1 -1] #(subvec % 0 2) nil]
             [[0 -1 1] #(vector (first %)) second]
             [[0 -1 2] #(vector (first %)) last]
             [[-1 -1 2] (constantly []) last]
             [[-1 -1 1] (constantly []) second]]]
      (let [tests  (into-array ColumnFilter filters)
            local  (mapv #(ColumnCounts/scan % slots a b v 65536 tests check)
                         input)
            result (mapv vec (ColumnCounts/finish local check))
            truth  (for [[k vs] (group-by group items)]
                     (conj k (if value (count (set (map value vs)))
                                 (count vs))))]
        (is (= (sort truth) (sort result)))))))

(def schema
  {:flag {:db/valueType :db.type/string}
   :day  {:db/valueType :db.type/string}
   :n    {:db/valueType :db.type/long}
   :ref  {:db/valueType :db.type/ref}})

(def build
  '[:find ?f (count ?e)
    :where [?e :flag ?f] [?e :day ?d] [?e :n ?n] [?e :ref ?r]])

(defn- verify [db form]
  (let [expected (binding [counts/*enabled?* false] (d/q form db))
        explain  (d/explain {:run? true} form db)
        ordered? (some #{:order-by} form)
        ;; Explain captures the aggregate before ordering and limiting.
        actual   (if ordered? (d/q form db) (:result explain))
        norm     #(if (or ordered? (not (coll? %))) % (sort %))]
    (is (= (norm expected) (norm actual)) (str form))
    (:fused-aggregation explain)))

(defn- records [n]
  (into []
        (mapcat
          (fn [j]
            (let [e (+ 5000000000 (* j 7))]
              [(d/datom e :flag (str (mod j 3)))
               (d/datom e :day (str (mod j 37)))
               (d/datom e :n (- (mod j 777) 350))
               (d/datom e :ref (inc (mod j 1001)))])))
        (range n)))

(deftest count-access-paths
  (with-open [conn (d/create-conn nil schema {:background-sampling? false})]
    (d/fill-db @conn (records 66000))
    (binding [q/*cache?* false
              cache/*cache?* false
              parallel/*scan-rows-per-worker* 8192]
      (let [db    @conn
            pool  (.-column-pool ^Store (:store db))
            flags '[:find ?f (count ?e) :where [?e :flag ?f]]
            refs  '[:find ?f (count-distinct ?r)
                    :where [?e :flag ?f] [?e :ref ?r]]
            run   #(verify db %)]
        (doseq [form [flags
                      '[:find (count-distinct ?r) . :where [?e :ref ?r]]
                      '[:find (count-distinct ?n) :where [?e :n ?n]]
                      '[:find (count-distinct ?f) . :where [?e :flag ?f]]]]
          (let [plan     (run form)
                physical (:physical-ir plan)]
            (is (= :ave (:access plan)))
            (is (= :ave-scan (get-in physical [:input :op])))
            (is (= physical (get-in (d/explain {} form db)
                                    [:fused-aggregation :physical-ir])))
            (is (= (if (= form flags) :posting-counts :distinct-keys)
                   (:kernel (ir/analyze physical))))
            (is (nil? (get-in plan [:columnar :physical-ir])))))
        (is (empty? (:entries @pool)))
        (is (not= :columns (:access (run refs))))
        (dotimes [_ 2] (d/q build db))
        (let [path [:fused-aggregation :columnar :physical-ir]
              ir   (get-in (d/explain {} refs db) path)]
          (is (= {:op :group-aggregate
                  :outputs [[:key 0] [:count-distinct 1]]}
                 (:sink ir)))
          (is (= ir (get-in (run refs) [:columnar :physical-ir]))))
        (doseq [form [refs
                      '[:find ?n (count ?e) :where [?e :n ?n]]
                      '[:find ?f (count-distinct ?d)
                        :where [?e :day ?d] [?e :flag ?f]]
                      '[:find ?f ?d (count ?e) :order-by [2 :desc 0 :asc 1 :asc]
                        :limit 5
                        :where [?e :flag ?f] [?e :day ?d]
                        [?e :n ?n] [(>= ?n 0)]]
                      '[:find (count-distinct ?r) .
                        :where [?e :ref ?r] [?e :day ?d] [(< ?d "3")]]]]
          (let [plan (run form)]
            (is (= :columns (:access plan)) (str form))
            (is (= :group-aggregate
                   (get-in plan [:columnar :physical-ir :sink :op]))))
          (is (zero? (:users @pool))))
        (testing "abandoning the reduction discards all worker state"
          (binding [counts/*max-entries* 24]
            (is (not= :columns (:access (run refs))))
            (is (zero? (:users @pool)))))
        (testing "unsupported identities and filters retain ordinary plans"
          (doseq [form ['[:find ?f (count ?r)
                          :where [?e :flag ?f] [?e :ref ?r]]
                        '[:find ?f (count ?r) :with ?e
                          :where [?e :flag ?f] [?e :ref ?r]]
                        '[:find ?f (count-distinct ?f) :where [?e :flag ?f]]
                        '[:find ?f (count-distinct ?r)
                          :where [?e :flag ?f] [?e :ref ?r] [(odd? ?r)]]]]
            (is (not= :counts (:operator (run form))))))
        (testing "writers and new snapshots cannot reuse old counts"
          (d/with-transaction [tx conn]
            (d/transact! tx [{:db/id 5000000000 :flag "new"}])
            (is (not= :counts (:operator (verify @tx flags)))))
          (is (not= :columns (:access (verify @conn refs)))))
        (testing "extra projected fields cannot exclude required entities"
          ;; The only member of the new group no longer has a day.
          (d/transact! conn [[:db/retract 5000000000 :day "0"]])
          (dotimes [_ 2] (d/q build @conn))
          (is (= 65999 (:rows (first (:entries @pool)))))
          (is (not= :columns (:access (verify @conn refs))))
          (is (zero? (:users @pool))))))))

(deftest giant-keys
  (with-open [conn (d/create-conn nil schema {:background-sampling? false})]
    (let [text (apply str (repeat 1024 "x"))]
      (d/fill-db @conn (mapv #(d/datom (inc %) :flag (if (< % 2) text "x"))
                            (range 5000))))
    (binding [q/*cache?* false
              cache/*cache?* false]
      (doseq [form ['[:find ?f (count ?e) :where [?e :flag ?f]]
                    '[:find (count-distinct ?f) . :where [?e :flag ?f]]]]
        (is (not= :ave (:access (verify @conn form))))))))

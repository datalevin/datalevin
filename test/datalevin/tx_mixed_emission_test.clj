(ns datalevin.tx-mixed-emission-test
  (:require
   [clojure.test :refer [deftest is use-fixtures]]
   [datalevin.core :as d]
   [datalevin.datom :as datom]
   [datalevin.db :as db]
   [datalevin.db.tx.add :as add]
   [datalevin.db.tx.common :as common]
   [datalevin.db.tx.compile :as compile]
   [datalevin.db.tx.template :as t]
   [datalevin.prepare :as prepare]
   [datalevin.test.core :refer [db-fixture]]
   [datalevin.test.mixed-reference :as reference])
  (:import
   [org.eclipse.collections.impl.map.mutable.primitive LongObjectHashMap]))

(use-fixtures :each db-fixture)

(def schema
  {:amount {:db/valueType :db.type/long}
   :note   {:db/valueType :db.type/string}
   :hidden {:db/valueType :db.type/long :db/noindex true}
   :code   {:db/valueType :db.type/string :db/unique :db.unique/value}
   :parent {:db/valueType :db.type/ref}
   :first  {:db/valueType :db.type/string}
   :last   {:db/valueType :db.type/string}
   :name   {:db/tupleAttrs [:first :last]}})

(def opts {:wal? true :wal-durability-profile :strict
           :background-sampling? false :snapshot-scheduler? false})

(defn- logical [report]
  [(mapv (juxt :e :a :v datom/datom-tx datom/datom-added meta)
         (:tx-data report))
   (:tempids report) (:tx-meta report)
   (select-keys (:db-after report) [:max-tx :max-eid])])

(deftest repeated-additions-preserve-order-and-writer-bounds
  (with-open [cn (d/create-conn nil schema opts)]
    (let [giant (.repeat "x" 900)
          ops   [[:db/add (d/tx-param :e) :note (d/tx-param :note)]
                 (array-map :db/id (d/tx-param :id)
                            :hidden (d/tx-param :n) :note "new")
                 [:db/add (d/tx-param :e) :amount (d/tx-param :n)]]
          rows  (mapv (fn [e]
                        {:e e :id (- e) :note (if (odd? e) "new" "old")
                         :n (int (inc e))})
                      (range 1 17))]
      (d/transact! cn (mapv #(hash-map :db/id % :amount %
                                       :note (if (= % 1) giant "old"))
                            (range 1 17)))
      (d/with-transaction [tx cn]
        (let [database @tx
              ctx      (prepare/make-prepare-ctx database)
              template (t/prepare-template ctx ops {:batch? true})
              plan     (t/bind-template template rows)
              report   (db/->TxReport database database [] {} {:test true})
              expected (reference/execute-additions report plan 100)
              actual   (add/execute-additions report plan 100)]
          (is (= :mixed (:strategy plan)))
          (is (compile/direct-mixed? (:entries plan)))
          (is (= (logical expected) (logical actual)))
          (is (= 101 (get (:tempids actual) -1)))
          (is (= 116 (:max-eid (:db-after actual))))
          (is (some? (datom/storage-reference (first (:tx-data actual)))))
          (is (nil? (add/execute-additions
                      report (assoc-in plan [:ctx :schema] {}) 100)))
          (is (nil? (add/execute-additions
                      report (t/bind-template template
                                              [(assoc (first rows) :e 101)])
                      100)))))
      (let [write (d/prepare-tx cn ops {:batch? true})
            first-report (write rows)
            second-report (write rows)]
        (is (= 80 (count (:tx-data first-report))))
        (is (= 32 (count (:tx-data second-report))))
        (is (= 17 (:hidden (d/entity @cn 48))))
        (is (= "new" (:note (d/entity @cn 1))))))))

(deftest complex-additions-keep-resolution-before-reads
  (with-open [cn (d/create-conn nil schema opts)]
    (let [ctx (prepare/make-prepare-ctx @cn)]
      (doseq [insert [{:code "unique"} {:db/id -1 :parent -1}
                      {:first "Ada" :last "Lovelace"}]]
        (let [plan (compile/compile-mixed-region
                     ctx [insert [:db/add 1 :amount 7]])]
          (is (= :mixed (:strategy plan)))
          (is (not (compile/direct-mixed? (:entries plan)))))))))

(deftest pending-values-precede-native-reads
  (with-open [cn (d/create-conn nil schema opts)]
    (d/transact! cn [{:db/id 1 :amount 1 :note "stored"}])
    (d/with-transaction [tx cn]
      (doseq [scalar? [true false]]
        (let [view    (db/transfer @tx (:store @tx))
              pending (LongObjectHashMap.)
              context
              (if scalar?
                (reify common/ScalarPendingIndex
                  (pending-scalar-index [_] pending)
                  (pending-unique-index [_] nil)
                  (retain-pending-index? [_] false)
                  (prepare-pending-index! [_ _])
                  (materialize-scalar-pending! [_ _])
                  (discard-scalar-pending! [_]))
                {:test true})
              plan
              (compile/compile-mixed-region
                (prepare/make-prepare-ctx view)
                [[:db/add 1 :amount 9] {:note "new"} [:db/add 1 :note "next"]])
              initial (db/->TxReport view view [] {} nil)]
          (is (compile/direct-mixed? (:entries plan)))
          (binding [common/*batch-prepare* context]
            (doseq [row [(datom/datom 1 :amount 1 100 false)
                         (datom/datom 1 :amount 8 100 true)
                         (datom/datom 1 :note "stored" 100 false)]]
              (common/stage-batch-datom! view row))
            (let [out (add/execute-additions initial plan 1)]
              (is (= [[1 8 false] [1 9 true] [2 "new" true] [1 "next" true]]
                     (mapv (juxt :e :v datom/datom-added) (:tx-data out))))))))
      (d/abort-transact tx))))

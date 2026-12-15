(ns datalevin.tx-inline-insert-test
  (:require
   [clojure.test :refer [deftest is use-fixtures]]
   [datalevin.conn :as conn]
   [datalevin.core :as d]
   [datalevin.datom :as datom]
   [datalevin.db :as db]
   [datalevin.db.tx.execute :as execute]
   [datalevin.db.tx.template :as template]
   [datalevin.prepare :as prepare]
   [datalevin.prepared :as prepared]
   [datalevin.storage :as s])
  (:import
   [datalevin.db.tx.plan BlindRows]
   [datalevin.lmdb DatomKVTxData]
   [java.util Arrays UUID]
   [org.eclipse.collections.impl.list.mutable FastList]))

(def schema
  {:key   {:db/valueType :db.type/string :db/unique :db.unique/identity}
   :text  {:db/valueType :db.type/string}
   :value {:db/valueType :db.type/long}
   :flag  {:db/valueType :db.type/boolean}
   :uuid  {:db/valueType :db.type/uuid}
   :score {:db/valueType :db.type/double}
   :ratio {:db/valueType :db.type/float}
   :other {:db/valueType :db.type/long :db/noindex true}})

(def ^:dynamic *conn* nil)

(use-fixtures :each
  (fn [f]
    (with-open [cn (d/create-conn nil schema
                                  {:wal? true :validate-data? true
                                   :background-sampling? false
                                   :snapshot-scheduler? false})]
      (binding [*conn* cn] (f)))))

(defn- batch [start]
  (mapv (fn [i]
          (array-map :key (str "id-" i) :text (str "東京 " i)
                     :value (int i) :flag (odd? i) :uuid (UUID. 3 i)
                     :score (double i) :ratio (float i)))
        (range start (+ start 12))))

(defn- bind-rows [rows]
  (template/automatic-plan (prepared/handle-cache)
                           (prepare/make-prepare-ctx @*conn*)
                           rows (template/automatic-key rows)))

(defn- logical [report]
  [(mapv (juxt :e :a :v datom/datom-tx datom/datom-added) (:tx-data report))
   (:tempids report) (:tx-meta report)
   (select-keys (:db-after report) [:max-eid :max-tx])])

(deftest inline-inserts-match-storage-and-reject-ineligible-rows
  (let [rows     (batch 0)
        plan     (bind-rows rows)
        db       @*conn*
        report   (db/stamp-direct-blind-insert db plan nil true)
        inserts  (::execute/encoded-inserts report)
        datoms   (:tx-data report)
        prepare! #(#'s/prepare-datoms-kv-plan (:store db) %)]
    (is (instance? BlindRows (:entries plan)))
    (is (= (logical report)
           (logical (db/stamp-direct-blind-insert db plan nil false))))
    (is (some? inserts))
    (is (identical? datoms (s/prepared-insert-data datoms inserts)))
    (is (nil? (db/stamp-direct-blind-insert
                db (assoc-in plan [:ctx :schema] {}) nil true)))
    (binding [s/*enforce-blind-unique-inserts?* true]
      (let [other   (subvec datoms 1)
            encoded (:txs (prepare! (s/prepared-insert-data datoms inserts)))
            plain   (:txs (prepare! datoms))]
        (is (identical? other (s/prepared-insert-data other inserts)))
        (let [rows  (FastList. ^java.util.Collection datoms)
              wrong (s/->EncodedInserts {} datoms rows)]
          (is (instance? DatomKVTxData (first (:txs (prepare! wrong))))))
        (is (= (count encoded) (count plain) (+ 2 (count datoms))))
        (doseq [[^DatomKVTxData a ^DatomKVTxData b]
                (take (count datoms) (map vector encoded plain))]
          (is (= (.-e a) (.-e b)))
          (is (= (.-no-overwrite? a) (.-no-overwrite? b)))
          (is (Arrays/equals ^bytes (.-avg a) ^bytes (.-avg b))))
        (is (= (count plain) (count (:txs (prepare! inserts)))))))
    (is (nil? (bind-rows (assoc rows 10 (first rows)))))
    (doseq [forms [(subvec rows 0 1)
                   (mapv #(assoc % :other 1) rows)
                   (mapv #(assoc % :db/id (- -1 (:value %))) rows)]]
      (is (not (instance? BlindRows (:entries (bind-rows forms))))))))

(deftest insert-and-recover-late-collision-and-giant
  (let [rows     (batch 0)
        conflict (assoc (batch 12) 9 (assoc (nth rows 3) :value 99))
        giant    (assoc-in (batch 24) [11 :text] (apply str (repeat 800 "x")))
        op       (reduce-kv (fn [m k _] (assoc m k (d/tx-param k)))
                            (array-map) (first rows))
        insert   (d/prepare-tx *conn* [op] {:batch? true})
        metadata {:source :test}]
    (doseq [forms [rows conflict giant]]
      (let [expected (conn/with @*conn* forms metadata true)
            actual   (if (identical? forms conflict)
                       (insert forms metadata)
                       (d/transact! *conn* forms metadata))]
        (is (= (logical expected) (logical actual)))
        (is (not (contains? actual ::execute/encoded-inserts)))))
    (is (= 35 (count (d/datoms @*conn* :ave :key))))
    (is (= 99 (:value (d/entity @*conn* [:key "id-3"]))))
    (is (= (:text (peek giant)) (:text (d/entity @*conn* [:key "id-35"]))))
    (is (nil? (::execute/encoded-inserts
                (db/stamp-direct-blind-insert
                  @*conn* (bind-rows giant) nil true))))))

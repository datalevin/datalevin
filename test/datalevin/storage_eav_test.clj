(ns datalevin.storage-eav-test
  (:require
   [clojure.test :refer [deftest is use-fixtures]]
   [datalevin.bits :as bits]
   [datalevin.constants :as c]
   [datalevin.core :as d]
   [datalevin.datom :as datom]
   [datalevin.interface :as i]
   [datalevin.kv :as kv]
   [datalevin.storage :as storage]
   [datalevin.test.core :refer [db-fixture]]
   [datalevin.tx-group.batch.public :as public]
   [datalevin.txlog.codec :as codec]
   [datalevin.util :as u])
  (:import
   [datalevin.kv.encoding FrozenEAV]
   [java.nio ByteBuffer]
   [java.util Arrays]))

(use-fixtures :each db-fixture)

(deftest eav-prefix-compression-is-chosen-at-creation
  (doseq [legacy? [false true]]
    (let [dir    (u/tmp-dir (str "eav-prefix-" (random-uuid)))
          schema {:name {:db/valueType :db.type/string}}
          opts   {:wal? false :background-sampling? false}
          flags  (cond-> #{:create :counted :dupsort}
                   legacy? (conj :prefix-compression))]
      (try
        (when legacy?
          ;; Create the EAV tree with the previous storage defaults.
          (let [db (d/open-kv dir {:wal? false})]
            (try
              (i/open-list-dbi db c/eav {:key-size c/+id-bytes+
                                         :val-size c/+max-key-size+
                                         :flags c/default-dbi-flags})
              (finally (d/close-kv db)))))
        (doseq [[before after] [[nil "first"] ["first" "second"]]]
          (with-open [conn (d/get-conn dir schema opts)]
            (let [db (d/datalog-kv conn)]
              (is (= flags (:flags (i/dbi-opts db c/eav))))
              (is (= (conj c/default-dbi-flags :dupsort :dupfixed)
                     (:flags (i/dbi-opts db c/ave)))))
            (is (= before (:name (d/entity @conn 1))))
            (d/transact! conn [{:db/id 1 :name after}])
            (is (= after (:name (d/entity @conn 1))))))
        (finally (u/delete-files dir))))))

(deftest compact-eav-rows-preserve-wal-bytes
  (let [schema  {:tag {:db/aid 7 :db/valueType :db.type/string
                       :db/noindex true}}
        datoms  (for [e (range 1000 2024)
                      added? [false true]]
                  (datom/datom e :tag (if added? "new" "old") 1 added?))
        rows    (storage/encode-group-storage-datoms schema datoms nil true)
        generic (storage/encode-group-storage-datoms schema (vec datoms))
        frozen  (mapv #(public/freeze-owned-eav-row % nil) generic)
        encode  #(codec/encode-commit-row-payload 1 2 %)]
    (is (= 2048 (count rows)))
    (is (every? #(instance? FrozenEAV %) rows))
    (is (Arrays/equals ^bytes (encode frozen) ^bytes (encode rows)))))

(defn- in-ave? [conn e a v]
  (let [aid (get-in (d/schema conn) [a :db/aid])
        avg (bits/indexable-bytes
              (bits/indexable nil aid v :db.type/string c/g0))]
    (i/in-list? (d/datalog-kv conn) c/ave avg e :raw :id)))

(deftest mixed-index-writes-and-replay
  (let [schema  {:name {:db/valueType :db.type/string}
                 :tag  {:db/valueType :db.type/string
                        :db/cardinality :db.cardinality/many
                        :db/noindex true}}
        opts    {:wal? true :wal-durability-profile :strict
                 :snapshot-scheduler? false :background-sampling? false}
        initial (mapv #(hash-map :db/id % :name "old" :tag ["keep" "drop"])
                      (range 1 258))]
    (with-open [source   (d/create-conn nil schema opts)
                follower (d/create-conn nil schema opts)]
      (doseq [conn [source follower]] (d/transact! conn initial))
      (let [db    (d/datalog-kv source)
            floor (:last-committed-lsn (d/txlog-watermarks db))]
        (d/transact! source
                     (vec (mapcat (fn [e]
                                    [[:db/retract e :tag "drop"]
                                     [:db/add e :name "new"]
                                     [:db/add e :tag "added"]])
                                  (range 1 257))))
        (d/transact! source [[:db/retract 1 :tag "added"]])
        (let [records (vec (kv/open-tx-log-rows db (inc floor)))
              tag-aid (get-in (d/schema source) [:tag :db/aid])
              deletes (for [[op dbi _ vs kt vt] (mapcat :rows records)
                            :when (and (= op :del-list)
                                       (= dbi c/eav))
                            avg vs
                            :when (= tag-aid
                                     (bits/avg->aid (ByteBuffer/wrap avg)))]
                        [kt vt])]
          (is (= {[:raw :raw] 257} (frequencies deletes)))
          (dotimes [_ 2]
            (doseq [{:keys [rows lsn]} records]
              (kv/replay-txlog-rows! (d/datalog-kv follower) rows lsn)))))
      (doseq [conn [source follower]]
        (is (= #{"keep"} (:tag (d/entity @conn 1))))
        (is (= #{"keep" "added"} (:tag (d/entity @conn 256))))
        (is (= #{"keep" "drop"} (:tag (d/entity @conn 257))))
        (is (in-ave? conn 256 :name "new"))
        (is (not (in-ave? conn 256 :name "old")))
        (is (not (in-ave? conn 256 :tag "added")))))))

(ns datalevin.binding.cpp.write-test
  (:require
   [clojure.test :refer [deftest is]]
   [datalevin.binding.cpp.write :as write]
   [datalevin.constants :as c]
   [datalevin.core :as d]
   [datalevin.lmdb :as l])
  (:import
   [datalevin.kv.encoding FrozenEAV]
   [datalevin.lmdb DatomKVTxData]))

(deftest replacement-hints-respect-physical-write-boundaries
  (let [old   (byte-array [1 2])
        value (byte-array [1 2 3])
        del   (DatomKVTxData. 1 old false false)
        put   (DatomKVTxData. 1 value true false)
        raw   (l/kv-tx :put c/eav 1 value :id :raw)]
    (is (identical? value (#'write/datom-replacement del put)))
    (doseq [other [nil del raw
                   (DatomKVTxData. 2 value true false)
                   (DatomKVTxData. 1 value true true)]]
      (is (nil? (#'write/datom-replacement del other))))
    (doseq [other [raw (FrozenEAV. 1 value true)]]
      (is (identical? value (#'write/eav-replacement 1 other))))
    (doseq [other [nil put (FrozenEAV. 2 value true)
                   (FrozenEAV. 1 value false)
                   (l/kv-tx :put c/ave 1 value :id :raw)
                   (l/kv-tx :put c/eav 1 value :id :raw [:nooverwrite])]]
      (is (nil? (#'write/eav-replacement 1 other))))))

(deftest replacements-preserve-unique-and-unindexed-facts
  (let [schema {:name {:db/valueType :db.type/string}
                :code {:db/valueType :db.type/string
                       :db/unique :db.unique/value}
                :note {:db/valueType :db.type/string :db/noindex true}}]
    (doseq [ordered? [false true]]
      (binding [c/*ordered-datom-writes?* ordered?]
        (with-open [conn (d/create-conn nil schema {:wal? false})]
          (d/transact! conn [{:db/id 1 :name "abc" :note "old" :code "A"}
                             {:db/id 2 :code "B"}])
          (doseq [s ["def" "a much longer value" "x"]]
            (d/transact! conn [{:db/id 1 :name s :note s}])
            (let [e (d/entity @conn 1)]
              (is (= [s s "A"] [(:name e) (:note e) (:code e)]))))
          (is (thrown? Exception
                       (d/transact! conn [{:db/id 1 :name "lost" :code "B"}])))
          (d/transact! conn [[:db/retract 1 :note "x"]])
          (let [e (d/entity @conn 1)]
            (is (= ["x" nil "A"] [(:name e) (:note e) (:code e)]))))))))

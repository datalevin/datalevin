(ns datalevin.conn-async-test
  (:require
   [clojure.test :refer [deftest is]]
   [datalevin.async :as async]
   [datalevin.conn :as conn]
   [datalevin.core :as d]
   [datalevin.db.tx.admission :as tx]
   [datalevin.db.tx.compile :as compile]
   [datalevin.db.tx.compile.shared :as shared])
  (:import
   [datalevin.conn AsyncDLTx]
   [org.eclipse.collections.impl.list.mutable FastList]))

(deftest combined-async-forms-retain-the-compiler-decision
  (with-open [cn (d/create-conn nil {:n {:db/valueType :db.type/long}}
                              {:wal? false :background-sampling? false})]
    (d/transact! cn [{:db/id 1 :n 0}])
    (let [tx-meta  {:source :first}
          first-op (conn/->AsyncDLTx cn [{:db/id "new" :n 7}] tx-meta nil)
          second   (FastList. ^java.util.Collection [[:db/add 1 :n 1]])
          combine  (async/combine first-op)
          ^AsyncDLTx combined
          (combine [first-op (conn/->AsyncDLTx cn second nil nil)
                    (conn/->AsyncDLTx cn (list [:db/add 1 :n 2]) nil nil)])
          forms    (.-tx-data combined)
          shape    (compile/stable-request-shape forms)
          decision (tx/prepare-local-compiled-request @cn forms shape true)]
      (.clear second)
      (is (identical? first-op (combine [first-op])))
      (is (= [{:db/id "new" :n 7} [:db/add 1 :n 1] [:db/add 1 :n 2]] forms))
      (is (identical? forms (shared/snapshot-request forms)))
      (is (= :mixed shape))
      (is (compile/family-decline? decision))
      (is (identical? forms (:input decision)))
      (let [report (async/do-work combined)]
        (is (= tx-meta (:tx-meta report)))
        (is (= 2 (:n (d/entity @cn 1))))
        (is (= 7 (:n (d/entity @cn (get (:tempids report) "new")))))))))

(ns datalevin.db.tx.overlay-test
  (:require
   [clojure.test :refer [deftest is use-fixtures]]
   [datalevin.core :as d]
   [datalevin.db :as db]
   [datalevin.db.tx.admission :as tx]
   [datalevin.db.tx.common :as common]
   [datalevin.test.core :refer [db-fixture]])
  (:import
   [java.io Closeable]
   [java.util Comparator SortedSet TreeSet]))

(use-fixtures :each db-fixture)

(deftest resolver-forks-share-unchanged-entries
  (let [called? (volatile! false)
        cmp     (reify Comparator
                  (compare [_ a b]
                    (vreset! called? true)
                    (compare b a)))
        index   (doto (TreeSet. cmp) (.addAll [1 2 3 4 5]))
        view    (common/copy-resolver-indexes {:eavt index :avet index})
        ^SortedSet parent (:eavt view)
        window  (.subSet parent 4 1)]
    (.clear index)
    (is (= [4 3 2] (vec window)))
    (vreset! called? false)
    (let [child (common/copy-resolver-indexes view)]
      (is (false? @called?))
      (.remove parent (.first window))
      (is (= 3 (.first window)))
      (is (= 2 (.last window)))
      (.clear window)
      (is (= [5 1] (vec parent)))
      (.clear ^SortedSet (:avet child))
      (is (= [5 4 3 2 1] (vec (:eavt child)) (vec (:avet view)))))))

(deftest simulated-and-prepared-branches-own-their-writes
  (with-open [^Closeable conn
              (d/create-conn nil {:n {:db/valueType :db.type/long}})]
    (let [step   (fn [view tx]
                   (:db-after (d/tx-data->simulated-report view tx)))
          parent (reduce #(step %1 [[:db/add %2 :n %2]]) @conn (range 1 65))
          left   (step parent [[:db/add 1 :n 99] [:db/retract 2 :n 2]])
          right  (:db-after
                   (tx/prepare-local-tx-data
                     (db/->TxReport parent parent [] {} nil)
                     [[:db/cas 1 :n 1 101]] 0))
          values (fn [view e] (mapv :v (d/datoms view :eav e :n)))
          owners (fn [view v] (mapv :e (d/datoms view :ave :n v)))]
      (is (= [99] (values left 1)))
      (is (empty? (values left 2)))
      (is (empty? (owners left 1)))
      (is (= [1] (owners left 99)))
      (db/-clear-tx-cache left)
      (is (= [101] (values right 1)))
      (is (= [1] (owners right 101)))
      (is (= [2] (values right 2)))
      (is (= [1] (values parent 1) (owners parent 1)))
      (is (= [2] (owners parent 2)))
      (is (empty? (owners parent 99)))
      (is (empty? (values @conn 1))))))

(ns datalevin.query.metamorphic-test
  (:require
   [clojure.test :refer [deftest is testing use-fixtures]]
   [datalevin.core :as d]
   [datalevin.query :as q]
   [datalevin.query.metamorphic :as m]
   [datalevin.query.plan-cache :as pc]
   [datalevin.test.core :refer [db-fixture]])
  (:import
   [datalevin.utl LRUCache]
   [java.io Closeable]))

(use-fixtures :each db-fixture)

(def ^:private opts {:wal? false :cache-limit 0})

(deftest equivalent-queries-agree
  (with-open [^Closeable conn (d/create-conn nil m/schema opts)]
    (d/transact! conn (m/entities 403 257))
    (binding [q/*cache?*      false
              pc/*plan-cache* (LRUCache. 128)]
      (testing "the fixed fixture exercises each rewrite and overlapping arms"
        (doseq [query [m/correlated m/joined m/alternatives
                       (update m/base :where conj '[?e :group ?v]
                               '[?e :tag ?v])]]
          (is (seq (m/rows @conn query)) (pr-str query))))
      (m/check-rewrites! @conn 403))))

(deftest empty-partitions-are-valid
  (with-open [^Closeable conn (d/create-conn nil m/schema opts)]
    (binding [q/*cache?* false]
      (testing "both halves are empty"
        (m/check-rewrites! @conn 1))
      (testing "all scores fall on one side of each threshold"
        (d/transact! conn [{:db/id 1 :score 0 :group -1 :next 1 :tag [0]}])
        (m/check-rewrites! @conn 1)))))

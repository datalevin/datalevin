(ns datalevin.storage.indexing-test
  (:require
   [clojure.test :refer [deftest is use-fixtures]]
   [datalevin.core :as d]
   [datalevin.interface :as i]
   [datalevin.storage.indexing :as indexing]
   [datalevin.test.core :refer [db-fixture]])
  (:import
   [java.util Collection]
   [org.eclipse.collections.impl.list.mutable FastList]))

(use-fixtures :each db-fixture)

(deftest fulltext-coalesces-raw-occurrences-by-engine
  (let [kv (d/open-kv nil)]
    (try
      (let [primary  (d/new-search-engine kv {:domain "primary"})
            other    (d/new-search-engine kv {:domain "other"})
            engines  {"primary" primary "alias" primary "other" other}
            kept     [1 0 "retained text"]
            dropped  [2 0 "cancelled text"]
            addition [["primary"] [:a kept]]
            ^Collection operations
            [addition
             [["alias"] [:d kept]]
             [["primary" "other"] [:a dropped]]
             [["alias"] [:d dropped]]
             addition]]
        (indexing/fulltext-index engines (FastList/newList operations) true
                                 false)
        (is (= 1 (i/doc-count primary)))
        (is (= 1 (i/doc-count other)))
        (is (i/doc-indexed? primary kept))
        (is (nil? (i/doc-indexed? primary dropped)))
        (is (i/doc-indexed? other dropped)))
      (finally
        (d/close-kv kv)))))

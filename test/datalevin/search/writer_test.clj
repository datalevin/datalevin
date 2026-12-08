(ns datalevin.search.writer-test
  (:require
   [clojure.test :refer [deftest is use-fixtures]]
   [datalevin.core :as d]
   [datalevin.search :as search]
   [datalevin.test.core :refer [db-fixture]])
  (:import
   [datalevin.search SearchEngine]))

(use-fixtures :each db-fixture)

(deftest bulk-writer-publishes-each-shared-state-once-per-batch
  (let [kv (d/open-kv nil)]
    (try
      (let [^SearchEngine engine      (d/new-search-engine kv)
            _                         (d/add-doc engine :seed "common original")
            ^SearchEngine independent (d/new-search-engine kv)
            views
            (into [engine independent]
                  (repeatedly 8 #(search/transfer engine kv)))
            batches                   (atom [])
            writer                    (d/search-index-writer kv)]
        (doseq [view views]
          (is (= #{:seed} (set (d/search view "common")))))
        (binding [search/*document-write-observer*
                  (fn [phase _ docs]
                    (when (= :documents-locked phase)
                      (swap! batches conj docs)))]
          (d/write writer :fresh "common addition")
          (d/commit writer))
        ;; The writer publishes documents and terms in separate batches.
        (is (= 4 (count @batches)))
        (is (= 2 (count (filter #(identical? (.-docs engine) %) @batches))))
        (is (= 2 (count (filter #(identical? (.-docs independent) %)
                                @batches))))
        (doseq [view views]
          (is (= 2 (d/doc-count view)))
          (is (= #{:seed :fresh} (set (d/search view "common"))))))
      (finally
        (d/close-kv kv)))))

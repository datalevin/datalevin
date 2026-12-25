(ns datalevin.secondary-index-test
  (:require
   [clojure.test :refer [deftest is use-fixtures]]
   [datalevin.core :as d]
   [datalevin.idoc :as idoc]
   [datalevin.interface :as i]
   [datalevin.secondary-index :as si]
   [datalevin.test.core :refer [db-fixture]]))

(use-fixtures :each db-fixture)

(deftest single-and-batched-docs-share-index-keys
  (d/with-kv [kv nil {:wal? false}]
    (let [index   (idoc/new-idoc-index kv {:domain "docs"})
          doc     {:x 1}
          batch   [[:b doc] [:c doc]]
          matches #(idoc/ids-count (idoc/candidate-ids index {:x %}))]
      (is (= :doc-added (idoc/add-doc index :a doc)))
      ;; Both the stored :a and the pending :b must keep their first value.
      (is (= :docs-added
             (idoc/add-docs index (conj batch [:a {:x 2}] [:b {:x 2}]))))
      (is (= 3 (idoc/doc-count index) (matches 1)))
      (is (zero? (matches 2)))
      (is (= :doc-exists (idoc/add-doc index :c doc)))
      (is (= :docs-removed (idoc/remove-docs index batch)))
      (is (= 1 (idoc/doc-count index) (matches 1)))
      (is (= :doc-removed (idoc/remove-doc index :a doc)))
      (is (zero? (matches 1))))))

(deftest legacy-giant-ref-requires-an-extended-tagged-vector
  (doseq [ref [nil [:g] [:g 7] [7 1 2 3] '(:g 7 1 2)]]
    (is (nil? (si/legacy-giant-ref ref 3))))
  (is (= [:g 7] (si/legacy-giant-ref [:g 7 1 2 :extra] 4))))

(deftest legacy-giant-lookups-respect-index-specific-lengths
  (let [kv      (d/open-kv nil {:wal? false})
        legacy  [:g 7]
        short   [:g 7 1]
        current [:g 7 1 2]]
    (try
      (let [index (idoc/new-idoc-index kv {:domain "docs"})
            doc   {:x 1}]
        (idoc/add-doc index legacy doc)
        (is (= :doc-removed (idoc/remove-doc index short doc)))
        (is (zero? (idoc/doc-count index))))
      (let [engine (d/new-search-engine kv)]
        (d/add-doc engine legacy "large value")
        (is (nil? (i/doc-indexed? engine short)))
        (is (= (i/doc-indexed? engine legacy) (i/doc-indexed? engine current)))
        (d/remove-doc engine current)
        (is (zero? (d/doc-count engine))))
      (let [index (d/new-vector-index kv {:dimensions 2})]
        (try
          (d/add-vec index legacy [1.0 0.0])
          (d/remove-vec index short)
          (is (i/vec-indexed? index legacy))
          (d/remove-vec index current)
          (is (not (i/vec-indexed? index legacy)))
          (finally (d/close-vector-index index))))
      (finally (d/close-kv kv)))))

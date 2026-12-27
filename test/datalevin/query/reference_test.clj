(ns datalevin.query.reference-test
  (:require
   [clojure.test :refer [deftest is testing use-fixtures]]
   [datalevin.query.corpus :as corpus]
   [datalevin.query.reference-cases :as cases]
   [datalevin.test.core :refer [db-fixture]]))

(use-fixtures :each db-fixture)

(deftest issue-seeds
  (let [ids (map :id corpus/seeds)]
    (is (apply distinct? ids))
    (is (= (set (range 1 13))
           (into #{} (keep #(some-> (re-find #"^402\.(\d+)/" %)
                                    second parse-long)) ids))))
  (doseq [{:keys [id] :as example} corpus/seeds]
    (testing id (is (cases/check! example)))))

(deftest generated-query-smoke
  (doseq [seed cases/smoke-seeds
          [family generator] cases/families]
    (testing (str family " seed " seed)
      (is (nil? (cases/failure generator cases/smoke-trials seed))))))

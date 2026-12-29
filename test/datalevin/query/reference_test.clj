(ns datalevin.query.reference-test
  (:require
   [clojure.test :refer [deftest is testing use-fixtures]]
   [datalevin.query.corpus :as corpus]
   [datalevin.query.plan-cases :as plans]
   [datalevin.query.reference-cases :as cases]
   [datalevin.query.replay :as replay]
   [datalevin.test.core :refer [db-fixture]])
  (:import
   [java.io Closeable]))

(use-fixtures :each db-fixture)

(deftest replay-records-only-the-selected-decision
  (let [schema {:a {:db/valueType :db.type/long}
                :b {:db/valueType :db.type/long}}
        facts  [[1 :a 1] [1 :b 2] [2 :a 3] [2 :b 4]]
        query  '[:find ?x ?y :where
                 [?p :a ?x] [?p :b ?u]
                 [?q :a ?y] [?q :b ?v]]
        winner (volatile! nil)
        driver (fn [report i]
                 (get-in report [:plan '$ i 0 :physical-ir :input :attribute]))]
    (with-open [^Closeable conn (replay/facts-conn schema facts)]
      (plans/visit-plans! {:max-plans 1} query @conn [] #(vreset! winner %))
      (is (= '{[:prefix ?p] 2 [:prefix ?q] 2}
             (into {} (map (juxt :key :choices)) (:decisions @winner))))
      (let [target  '[:prefix ?q]
            reports (plans/replay target query @conn)]
        (is (= [[{:key target :choices 2 :index 0}]
                [{:key target :choices 2 :index 1}]]
               (mapv :decisions reports)))
        (is (= (driver @winner 1) (driver (first reports) 1)))
        (is (= #{:a :b} (set (map #(driver % 1) reports))))
        (doseq [report reports]
          (is (= (driver @winner 0) (driver report 0)))
          (is (= #{[1 1] [1 3] [3 1] [3 3]} (:result report))))))))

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

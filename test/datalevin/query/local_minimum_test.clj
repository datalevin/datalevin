(ns datalevin.query.local-minimum-test
  (:require
   [clojure.test :refer [deftest is testing use-fixtures]]
   [datalevin.constants :as c]
   [datalevin.core :as d]
   [datalevin.query :as q]
   [datalevin.query.execute.ordered-minimum :as ordered]
   [datalevin.query.optimizer.aggregate :as aggregate]
   [datalevin.test.core :refer [db-fixture]]
   [datalevin.util :as u]))

(use-fixtures :each db-fixture)

(def ^:private minima
  '{:find [(min ?name) (min ?rank)]
    :where [[?edge :live true] [?edge :owner ?p] [?p :name ?name]
            [?edge :item ?i] [?i :rank ?rank]]})

(defn- local-reduction [explain]
  (some :local-minimum (:partitioned-execution explain)))

(deftest terminal-range-minima
  (with-open [^java.io.Closeable conn
              (d/create-conn nil {:live {:db/valueType :db.type/boolean}
                                  :owner {:db/valueType :db.type/ref}
                                  :item {:db/valueType :db.type/ref}
                                  :name {:db/valueType :db.type/string}
                                  :rank {:db/valueType :db.type/long}
                                  :payload {:db/valueType :db.type/double}}
                             {:background-sampling? false})]
    ;; Both minima have ties. The winning name and rank never occur together.
    (d/transact! conn (concat [{:db/id 1 :name "Ada"} {:db/id 2 :name "Zoe"}
                               {:db/id 3 :rank -19 :payload -19.0}
                               {:db/id 4 :rank 42 :payload 42.0}]
                              (for [i (range 1024)]
                                {:db/id (+ 100 (long i)) :live true
                                 :owner (if (even? i) 1 2)
                                 :item (if (even? i) 4 3)})))
    (binding [q/*cache?*                         false
              ordered/*enabled?*                 false
              u/*reservoir-sampling-seed*        396
              aggregate/*local-minimum-min-rows* 1
              c/init-exec-size-threshold         5
              c/query-partition-min-input-size   8
              c/query-partition-target-size      256
              c/query-partition-min-step-count   1]
      (let [db      @conn
            explain (d/explain {:run? true} minima db)
            counts  (local-reduction explain)]
        (is (= [["Ada" -19]] (:result explain) ((d/prepare-q db minima) [])))
        (when (< 1 (.availableProcessors (Runtime/getRuntime)))
          (is (= 1024 (:input-rows counts))
              (pr-str (:partitioned-execution explain)))
          (is (< 0 (or (:retained-rows counts) 0) 1024)))
        (testing "repeated minima keep each requested result column"
          (is (= [["Ada" -19 "Ada"]]
                 (d/q (update minima :find conj '(min ?name)) db))))
        (testing "both streamed rows and batches feed the same accumulator"
          (doseq [batch-size [0 7]]
            (binding [c/query-pipe-batch-size batch-size]
              (is (= (:result explain) (d/q minima db))))))
        (testing "rows rejected by a late clause cannot supply a minimum"
          (let [query (update minima :where into
                              '[[(str ?rank) ?text] [(= ?text "42")]])]
            (is (= [["Ada" 42]] (d/q query db)))))
        (testing (clojure.core/str
                   "ordinary aggregation handles small estimates and other f"
                   "ind contracts")
          (let [small (binding [aggregate/*local-minimum-min-rows*
                                Long/MAX_VALUE]
                        (d/explain {:run? true} minima db))]
            (is (nil? (local-reduction small)))
            (is (= (:result explain) (:result small))))
          (doseq [query [(assoc-in minima [:where 4 1] :payload)
                         (assoc minima :find '[(min ?name) (count ?rank)])
                         (assoc minima :find '[?name (min ?rank)])
                         (assoc minima :with '[?edge])
                         (assoc minima :find '[(min 2 ?rank)])]]
            (let [plan (d/explain {:run? true} query db)]
              (is (nil? (local-reduction plan)))
              (is (= (binding [aggregate/*local-minimum-min-rows* nil]
                       (d/q query db))
                     (:result plan))))))
        (testing "empty input contributes no minimum"
          (let [query (update minima :where conj '[?edge :live false])]
            (is (= (binding [aggregate/*local-minimum-min-rows* nil]
                     (d/q query db))
                   (d/q query db)))))))))

(ns datalevin.query.optimizer.sample-ranks-test
  (:require
   [clojure.test :refer [deftest is testing use-fixtures]]
   [datalevin.constants :as c]
   [datalevin.core :as d]
   [datalevin.interface :as i]
   [datalevin.interpret :as inter]
   [datalevin.query.optimizer.evidence :as ev]
   [datalevin.test.core :refer [db-fixture]])
  (:import
   [java.io Closeable]
   [java.util ArrayList]))

(use-fixtures :each db-fixture)

(defn- sample [db value ranks]
  (let [query [:find '?o '?e :where ['?o :payload value] '[?e :owner ?o]]
        view  (ev/with-provider
                db :ranks
                #(when (= :star-sample (:quantity %)) ranks))
        plan  (d/explain {:evidence? true} query view)]
    (some #(when (and (= :star-rows (:quantity %))
                      (= '?o (:entity %)))
             (first (:observations %)))
          (get-in plan [:evidence :observations]))))

(defn- point-sample [db value ranks get-v?]
  (let [out   (ArrayList.)
        bound [:closed value]]
    (i/ave-tuples (:store db) out :payload [[bound bound]] nil get-v?
                  (long-array ranks))
    (mapv vec out)))

(deftest giant-point-ranks-count-only-matching-values
  (let [schema {:payload {:db/valueType :db.type/string}
                :owner   {:db/valueType :db.type/ref}}
        n      (+ 7 (long c/init-exec-size-threshold))
        prefix (.repeat "shared" 150)
        value  (str prefix "target")]
    (with-open [^Closeable conn
                (d/create-conn nil schema {:wal? false :cache-limit 0})]
      ;; The first physical key shares the prefix but fails full equality.
      (d/transact! conn [{:db/id 1 :payload (str prefix "other")}])
      (d/transact! conn (mapv #(hash-map :db/id % :payload value)
                              (range 2 (+ n 2))))
      (d/transact! conn [{:db/id (+ n 2) :owner 2}])
      (testing "provider ranks cover the logical population"
        (doseq [ranks [[0] [0 1 2] [0 (dec n)]]]
          (let [fact (sample @conn value ranks)]
            (is (= :ranks (:source fact)))
            (is (= n (:population fact)))
            (is (= (count ranks) (:root-rows fact) (:output-rows fact))))))
      (testing "the selected rows retain order, gaps and projected values"
        (is (= [[2 value] [4 value] [(inc n) value]]
               (point-sample @conn value [0 2 (dec n)] true)))))))

(deftest custom-point-ranks-skip-other-values-with-the-same-order-key
  (with-open [^Closeable conn (d/create-conn nil nil {:wal? false})]
    (d/register-type conn :app/item
                     {:index {:type :long
                              :order-fn (inter/inter-fn [v] (:order v))}})
    (d/update-schema conn {:payload {:db/valueType :app/item}})
    (let [value {:order 1 :name "target"}]
      (d/transact! conn [{:db/id 1 :payload {:order 1 :name "other"}}
                         {:db/id 2 :payload value}
                         {:db/id 3 :payload value}
                         {:db/id 4 :payload value}])
      (is (= [[2] [4]] (point-sample @conn value [0 2] false)))
      (is (empty? (point-sample @conn value [] false))))))

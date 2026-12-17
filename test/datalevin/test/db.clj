(ns ^:no-doc datalevin.test.db
  (:require
   [clojure.test :refer [deftest is]]
   [datalevin.constants :as c]
   [datalevin.core :as d]
   [datalevin.db :as db]
   [datalevin.util :as u :refer [defrecord-updatable]]))

;;
;; verify that defrecord-updatable works with compiler/core macro configuration
;; define dummy class which redefines hash, could produce either
;; compiler or runtime error
;;
(defrecord-updatable HashBeef [x]
  clojure.lang.IHashEq (hasheq [hb] 0xBEEF))

(deftest test-defrecord-updatable
  (is (= 0xBEEF (-> (map->HashBeef {:x :ignored}) hash))))

(deftest deterministic-sample-cache-key-includes-seed
  (let [cache-key
        (fn [seed]
          (binding [u/*reservoir-sampling-seed* seed]
            (#'db/sample-init-cache-key
             :movie/title 1000 [[[:closed "A"] [:closed "Z"]]] nil true)))]
    (is (= (cache-key 42) (cache-key 42)))
    (is (not= (cache-key 42) (cache-key 43)))
    (is (not= (cache-key nil) (cache-key 42)))))

(defn- sampled-ids [db]
  (mapv #(aget ^objects % 0) (db/-e-sample db :score)))

(deftest deterministic-entity-sample-respects-seed-and-budget
  (with-open [conn (d/create-conn nil {:score {:db/valueType :db.type/long}})]
    (d/transact! conn (mapv #(vector :db/add % :score %) (range 1 101)))
    (let [sample (fn [seed budget]
                   (binding [u/*reservoir-sampling-seed* seed
                             c/init-exec-size-threshold  budget]
                     (sampled-ids @conn)))]
      (is (= (sample 42 10) (sample 42 10)))
      (is (not= (sample 42 10) (sample 43 10)))
      (is (= 20 (count (sample 42 20)))))))

(deftest planner-statistics-follow-transaction-visibility
  (with-open [conn (d/create-conn nil {:score {:db/valueType :db.type/long}}
                                 {:background-sampling? true})]
    (let [stats (fn [db] [(sampled-ids db) (db/-default-ratio db :score)])
          swap  [[:db/retract 1 :score 10] [:db/add 3 :score 20]]]
      (d/transact! conn [[:db/add 1 :score 10] [:db/add 2 :score 10]])
      (is (= :done (d/analyze @conn)))
      (is (= [[1 2] 2.0] (stats @conn)))
      (d/with-transaction [tx conn]
        (d/transact! tx swap)
        (is (= [[2 3] 1.0] (stats @tx)))
        (d/abort-transact tx))
      (is (= [[1 2] 2.0] (stats @conn)))
      ;; The total stays constant while both IDs and fan-out change.
      (d/transact! conn swap)
      (is (= [[2 3] 1.0] (stats @conn)))
      (d/transact! conn [[:db/retract 2 :score 10] [:db/retract 3 :score 20]])
      (is (= [[] 1.0] (stats @conn))))))

(defn- now [] (System/currentTimeMillis))

(deftest test-uuid
  (let [now-ms (loop []
                 (let [ts (now)]
                   (if (> ^long (mod ts 1000)
                          900) ;; sleeping over end of a second
                     (recur)
                     ts)))
        now    (int (/ ^long now-ms 1000))]
    (is (= (* 1000 now) (d/squuid-time-millis (d/squuid))))
    (is (not= (d/squuid) (d/squuid)))
    (is (= (subs (str (d/squuid)) 0 8)
           (subs (str (d/squuid)) 0 8)))))

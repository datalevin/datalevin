(ns ^:no-doc datalevin.test.db
  (:require
   [clojure.test :refer [deftest is]]
   [datalevin.binding.cpp.cardinality :as card]
   [datalevin.bits :as bits]
   [datalevin.constants :as c]
   [datalevin.core :as d]
   [datalevin.db :as db]
   [datalevin.interface :as i]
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

(defn- counter-key [conn a]
  (card/count-key (get-in (i/schema (:store @conn)) [a :db/aid])))

(defn- stored-count [conn a]
  (i/get-value (d/datalog-kv conn) c/meta (counter-key conn a) :int-int :id))

(deftest distinct-counts-follow-index-membership
  (doseq [wal? [false true]]
    (let [schema {:score {:db/valueType :db.type/long}
                  :note  {:db/valueType :db.type/long :db/noindex true}
                  :code  {:db/valueType :db.type/long
                          :db/unique    :db.unique/identity}}]
      (with-open [conn (d/create-conn nil schema {:wal? wal?})]
        (d/transact! conn (mapv (fn [n]
                                  {:db/id n :score (mod n 5)
                                   :note (mod n 3) :code n})
                                (range 1 501)))
        (is (= 5 (stored-count conn :score)))
        (is (= 100.0 (db/-default-ratio @conn :score)))
        (is (= 500 (stored-count conn :code)))
        (is (= 1.0 (db/-default-ratio @conn :code)))
        (is (nil? (stored-count conn :note)))
        (d/index-attr conn :note)
        (is (= 3 (stored-count conn :note)))
        (d/transact! conn [[:db/add 1 :note 10]])
        (is (= 4 (stored-count conn :note)))
        (d/transact! conn [[:db/retract 1 :note 10]])
        (is (= 3 (stored-count conn :note)))
        (d/with-transaction [tx conn]
          (d/transact! tx [[:db/add 1 :score 99]])
          (is (= 6 (d/cardinality @tx :score)))
          (d/abort-transact tx))
        (is (= 5 (stored-count conn :score)))
        (is (= 5 (d/cardinality @conn :score)))))))

(deftest last-attribute-count-uses-an-unsigned-upper-prefix
  (with-open [conn (d/create-conn nil nil {:wal? false})]
    (let [kv      (d/datalog-kv conn)
          key     (card/count-key c/amax)
          read-n  #(i/get-value kv c/meta key :int-int :id)
          avg     #(bits/indexable 1 %1 %2 :db.type/long c/g0)
          value   (avg c/amax 10)
          another (avg c/amax 20)]
      (d/transact-kv kv [[:put-list c/ave (avg (dec c/amax) 10) [1] :avg :id]
                         [:put-list c/ave value [1 2] :avg :id]
                         [:put-list c/ave another [3] :avg :id]])
      (is (= 2 (read-n)))
      (d/transact-kv kv [[:del-list c/ave value [1] :avg :id]])
      (is (= 2 (read-n)))
      (d/transact-kv kv [[:del-list c/ave value [2] :avg :id]])
      (is (= 1 (read-n))))))

(deftest clearing-ave-discards-only-its-counters
  (with-open [conn (d/create-conn nil nil {:wal? false})]
    (let [lmdb (d/datalog-kv conn)]
      (doseq [clear! [#(i/clear-dbi lmdb c/ave)
                      #(i/drop-dbi lmdb c/ave)]]
        (d/transact! conn [{:a 10 :b 20}])
        (is (= 1 (stored-count conn :a) (stored-count conn :b)))
        (let [tx (i/get-value lmdb c/meta :max-tx :attr :long)]
          (clear!)
          (is (nil? (stored-count conn :a)))
          (is (nil? (stored-count conn :b)))
          (is (= tx (i/get-value lmdb c/meta :max-tx :attr :long))))))))

(deftest missing-count-is-initialized-on-write
  (with-open [conn (d/create-conn nil {:a {:db/valueType :db.type/long}}
                                 {:wal? false})]
    (d/transact! conn [[:db/add 1 :a 10] [:db/add 2 :a 20]])
    ;; Simulate an older store. A read must not start a metadata write.
    (i/transact-kv (d/datalog-kv conn)
                   [[:del c/meta (counter-key conn :a) :int-int]])
    (is (= 2 (i/cardinality (:store @conn) :a)))
    (is (nil? (stored-count conn :a)))
    (d/transact! conn [[:db/add 3 :a 20]])
    (is (= 2 (stored-count conn :a)))
    (is (= 1.5 (db/-default-ratio @conn :a)))
    (d/transact! conn [[:db/retract 1 :a 10] [:db/retract 2 :a 20]])
    (is (= 1 (stored-count conn :a)))
    (d/transact! conn [[:db/retract 3 :a 20]])
    (is (zero? (stored-count conn :a)))))

(deftest bulk-load-and-missing-fanout-counters
  (let [schema {:movie {:db/valueType :db.type/ref}
                :actor {:db/valueType :db.type/ref}
                :role  {:db/valueType :db.type/long}}
        datoms (mapcat (fn [e]
                         [(d/datom e :movie (inc (mod e 1000)))
                          (d/datom e :actor (min e 5001))
                          (d/datom e :role (mod e 5))])
                       (range 1 10001))
        db     (d/fill-db (d/empty-db nil schema {:closed-schema? true})
                          datoms)
        store  (:store db)
        kv     (db/standalone-local-kv db)
        key    #(card/count-key (get-in (i/schema store) [% :db/aid]))
        stored #(i/get-value kv c/meta (key %) :int-int :id)]
    (try
      (is (= 1000 (stored :movie)))
      (is (= 5 (stored :role)))
      (i/transact-kv kv [[:del c/meta (key :movie) :int-int]
                         [:del c/meta (key :actor) :int-int]
                         [:del c/meta (key :role) :int-int]])
      (is (< (Math/abs (- 10.0 (double (i/default-ratio store :movie))))
             1.0e-9))
      (is (= 2000.0 (i/default-ratio store :role)))
      ;; Half the rows share a key. Averaging sampled degrees would give
      ;; roughly 2500 instead of the true fanout of about two.
      (is (< 1.5 (double (i/default-ratio store :actor)) 2.5))
      (is (= 5001 (d/cardinality db :actor)))
      (is (= 1000 (d/cardinality db :movie)))
      (is (nil? (stored :movie)))
      (is (nil? (stored :role)))
      (finally (d/close-db db)))))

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

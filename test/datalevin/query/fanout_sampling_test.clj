(ns datalevin.query.fanout-sampling-test
  (:require [clojure.test :refer [deftest is testing]]
            [datalevin.core :as d]
            [datalevin.db :as db]
            [datalevin.query.optimizer.estimates :as estimates]
            [datalevin.query.optimizer.plan-build.join :as join]
            [datalevin.query.optimizer.plan-cost :as cost]
            [datalevin.query.plan :as plan]
            [datalevin.util :as u])
  (:import [java.util ArrayList IdentityHashMap]))

(deftest bounded-one-hop-sampling
  (with-open [conn (d/create-conn nil {:x/key {:db/valueType :db.type/long}
                                      :x/id  {:db/unique :db.unique/value}}
                                 {:background-sampling? false})]
    ;; Target degrees for values 10, 20, and 30 are 1, 3, and 4.
    (d/transact! conn (mapv (fn [id v] {:db/id id :x/id id :x/key v})
                            (range 1 9) [10 20 20 20 30 30 30 30]))
    (let [database @conn
          opts     {:sample-fanout-bounds {:max-tx (:max-tx database) :attributes {:x/key 4}}}
          bounded  (db/with-runtime-opts database opts)
          rows     (fn [vs] (ArrayList. (mapv #(object-array [%]) vs)))
          sample   (fn [view attr vs floor]
                     (estimates/count-init-follows-summary-cached
                       view (IdentityHashMap.) (rows vs) attr 0 floor))]
      (binding [u/*reservoir-sampling-seed* 398]
        (testing "known maxima, guard floor, and both interim checkpoints"
          (is (= {:n 0 :sum 0.0} (sample database :x/id (repeat 1000 1) 1.0)))
          (is (= {:n 32 :sum 0.0} (sample bounded :x/key (repeat 1000 99) 1.0)))
          (is (= {:n 128 :sum 128.0} (sample bounded :x/key (repeat 1000 10) 1.5)))
          (is (= {:n 32 :sum 32.0 :hits 32} (sample bounded :x/key (repeat 32 10) 1.5))))
        (testing "exhaustion counts every row once, preserving repeated values"
          (doseq [n [33 128 129 1000]]
            (let [vs (take n (cycle [10 99 99]))]
              (is (= (select-keys (sample database :x/key vs 0.0) [:n :sum])
                     (sample bounded :x/key vs 0.0)))))
          (let [cache (IdentityHashMap.) ts (rows (repeat 1000 10))]
            (.add ts :datalevin/end-scan)
            (is (= 128 (:n (estimates/count-init-follows-summary-cached bounded cache ts :x/key 0 1.5))))
            (is (= {:n 1000 :sum 1000.0 :hits 1000}
                   (estimates/count-init-follows-summary-cached bounded cache ts :x/key 0)))))
        (testing "an observed degree above a supplied maximum forces completion"
          (let [bad (db/with-runtime-opts database (assoc-in opts [:sample-fanout-bounds :attributes :x/key] 2))]
            (is (= {:n 100 :sum 400.0} (sample bad :x/key (repeat 100 30) 1.0)))))
        (testing "an absent or high maximum preserves ordinary sampling"
          (doseq [bounds [{} {:x/key 5}]]
            (let [view (db/with-runtime-opts database (assoc-in opts [:sample-fanout-bounds :attributes] bounds))]
              (is (= 1000 (:n (sample view :x/key (repeat 1000 99) 1.0)))))))
        (testing "pending transaction views use full sampling"
          (let [pending (:db-after (d/with database [[:db/add 10 :x/key 10]] nil true))
                opts (assoc-in opts [:sample-fanout-bounds :max-tx] (:max-tx pending))]
            (is (= 1000 (:n (sample (db/with-runtime-opts pending opts) :x/key (repeat 1000 99) 1.0))))))
        (testing "transaction-scoped bounds expire, including on a previously retained view"
          (d/transact! conn [{:db/id 9 :x/key 30}])
          (doseq [view [bounded (db/with-runtime-opts @conn opts)]]
            (is (= 1000 (:n (sample view :x/key (repeat 1000 99) 1.0))))))))))

(deftest partial-root-smoothing
  (let [rows #(java.util.Collections/nCopies % :row)
        base {:pred identity :sample-input-size 1000}
        size #(cost/estimate-base-size 200000 [%])]
    (is (= 100 (size (assoc base :sample (rows 0)))))
    (is (= 300 (size (assoc base :sample (rows 1)))))
    (is (= 199901 (size (assoc base :sample (rows 1000)))))
    (is (= 1 (size (assoc base :mcount 200000 :result (rows 1)))))
    (is (= 1 (size (assoc base :sample-input-size 200000 :sample (rows 1)))))
    (is (= 200000 (size (assoc base :know-e? true :sample (rows 0)))))
    (is (= 200000 (size (assoc base :sample-input-size 0 :sample (rows 0)))))))

(deftest discounted-fanout-follows-the-key-producer
  (with-open [conn (d/create-conn nil {:item/key {:db/valueType :db.type/long}}
                                 {:background-sampling? false})]
    (d/transact! conn (mapv #(hash-map :item/key 10 :db/id %) (range 1 11)))
    (let [base (fn [owner attr]
                 (plan/map->Plan
                   {:steps [(plan/map->InitStep
                              {:attr attr :vars [owner '?k] :cols [owner #{attr '?k}]})]}))
          sampled-base (base '?a :a/key)
          sample (ArrayList. (mapv #(object-array [1 %]) (concat [10] (repeat 99 20))))
          sampled (assoc-in sampled-base [:steps 0 :sample] sample)
          extension (fn [p]
                      (join/inherit-key-sources
                        p (plan/map->Plan
                            {:steps [(plan/map->LinkStep
                                       {:attr :edge :var '?b
                                        :cols ['?a #{:a/key :alias '?k} '?b]})]})))
          ratios (java.util.concurrent.ConcurrentHashMap.)
          cache (IdentityHashMap.)
          estimate (fn [p] (#'join/estimate-link-size @conn '?a {:type :_ref :attr :item/key}
                                                     ratios cache 1000 p 1))
          direct (estimate sampled)]
      ;; One key hits ten values. A matching key averages ten values globally.
      (is (< 100 direct 1000))
      (is (= direct (estimate (extension sampled-base))))
      (is (= 10000 (estimate (extension (base '?other :a/key)))))
      (is (= 10000 (estimate (extension (base '?a :other/key)))))
      (is (= 10000 (estimate (plan/map->Plan
                               {:steps [(plan/map->IdentityStep {:cols ['?a '?k]})]}))))
      (testing "another alias cannot displace the first alias's observation"
        (let [other (base '?other :a/key)
              full (ArrayList. [(object-array [2 10])])
              present (estimate (assoc-in other [:steps 0 :sample] full))]
          (is (> present direct))
          (is (= direct (estimate (extension sampled-base))))
          (is (= present (estimate (extension other))))
          ;; An exact zero fanout is also specific to the alias that produced it.
          (let [missing (ArrayList. [(object-array [3 20])])]
            (is (zero? (estimate (assoc-in other [:steps 0 :result] missing))))
            (is (zero? (estimate (extension other))))
            (is (= direct (estimate (extension sampled-base))))))))))

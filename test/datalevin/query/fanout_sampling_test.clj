(ns datalevin.query.fanout-sampling-test
  (:require
   [clojure.test :refer [deftest is testing]]
   [datalevin.constants :as c]
   [datalevin.core :as d]
   [datalevin.db :as db]
   [datalevin.query.optimizer.estimates :as estimates]
   [datalevin.query.optimizer.plan-build :as build]
   [datalevin.query.optimizer.plan-build.join :as join]
   [datalevin.query.optimizer.plan-build.scan :as scan]
   [datalevin.query.optimizer.plan-cost :as cost]
   [datalevin.query.plan :as plan]
   [datalevin.storage :as storage]
   [datalevin.util :as u])
  (:import
   [datalevin.storage Store]
   [java.util ArrayList IdentityHashMap]))

(deftest posting-counts-preserve-the-input-sample
  (with-open [conn (d/create-conn nil {:x/key {:db/valueType :db.type/long}
                                      :x/ref {:db/valueType :db.type/ref}}
                                 {:background-sampling? false})]
    (d/transact! conn [{:db/id 1 :x/key Long/MIN_VALUE}
                       {:db/id 2 :x/key Long/MAX_VALUE :x/ref 1}
                       {:db/id 3 :x/key -7 :x/ref 1}
                       {:db/id 4 :x/key -7 :x/ref 2}])
    (let [^Store store (:store @conn)
          rows         (fn [vs] (mapv #(object-array [nil %]) vs))
          sample       (fn [attr vs]
                         (estimates/count-init-follows-summary-cached
                           @conn (IdentityHashMap.) (rows vs) attr 1 nil))
          ids          (vec (take 1000 (cycle [2 1 999 1 3])))
          keys         (vec (take 1000 (cycle [Long/MAX_VALUE -7 0
                                               Long/MIN_VALUE -7])))]
      (is (= (take 1000 (cycle [2 1 0 1 2]))
             (seq (storage/entity-widths (.-lmdb store) ids))))
      (is (= {:n 1000 :hits 600 :sum 1000.0} (sample :x/ref ids)))
      (is (= {:n 1000 :hits 800 :sum 1200.0} (sample :x/key keys)))
      (is (= (sample :x/key keys) (sample :x/key (sort keys))))
      (is (= (take 1000 (cycle [1 2 0 1 2]))
             (seq (storage/long-key-batch-counts store :x/key (rows keys) 1))))
      (is (nil? (storage/long-key-batch-counts
                  store :x/key (rows (assoc keys 999 nil)) 1)))
      (is (= (sample :x/key keys) (sample :x/key (assoc keys 999 (int -7)))))
      (let [input (ArrayList. (rows keys))]
        (.add input :datalevin/end-scan)
        (is (= 1200 (estimates/count-init-follows @conn input :x/key 1))))
      (testing "write transactions see uncommitted rows"
        (d/with-transaction [tx conn]
          (d/transact! tx [{:db/id 5 :x/key -7 :x/ref 1}])
          (let [^Store pending (:store @tx)]
            (is (= 1600 (estimates/count-init-follows @tx (rows keys)
                                                       :x/key 1)))
            (is (= (repeat 256 2)
                   (seq (storage/entity-widths (.-lmdb pending)
                                               (vec (repeat 256 5)))))))
          (d/abort-transact tx))))))

(deftest bounded-one-hop-sampling
  (with-open [conn (d/create-conn nil {:x/key {:db/valueType :db.type/long}
                                      :x/id  {:db/unique :db.unique/value}}
                                 {:background-sampling? false})]
    ;; Target degrees for values 10, 20, and 30 are 1, 3, and 4.
    (d/transact! conn (mapv (fn [id v] {:db/id id :x/id id :x/key v})
                            (range 1 9) [10 20 20 20 30 30 30 30]))
    (let [database @conn
          opts     {:sample-fanout-bounds {:max-tx (:max-tx database)
                                           :attributes {:x/key 4}}}
          bounded  (db/with-runtime-opts database opts)
          rows     (fn [vs] (ArrayList. (mapv #(object-array [%]) vs)))
          sample   (fn [view attr vs floor]
                     (estimates/count-init-follows-summary-cached
                       view (IdentityHashMap.) (rows vs) attr 0 floor))]
      (binding [u/*reservoir-sampling-seed* 398]
        (testing "known maxima, guard floor, and both interim checkpoints"
          (is (= {:n 0 :sum 0.0} (sample database :x/id (repeat 1000 1) 1.0)))
          (is (= {:n 32 :sum 0.0} (sample bounded :x/key (repeat 1000 99) 1.0)))
          (is (= {:n 128 :sum 128.0} (sample bounded :x/key (repeat 1000 10)
                                             1.5)))
          (is (= {:n 32 :sum 32.0 :hits 32}
                 (sample bounded :x/key (repeat 32 10) 1.5))))
        (testing "exhaustion counts every row once, preserving repeated values"
          (doseq [n [33 128 129 1000]]
            (let [vs (take n (cycle [10 99 99]))]
              (is (= (select-keys (sample database :x/key vs 0.0) [:n :sum])
                     (sample bounded :x/key vs 0.0)))))
          (let [cache (IdentityHashMap.)
                ts    (rows (repeat 1000 10))]
            (.add ts :datalevin/end-scan)
            (is (= 128 (:n (estimates/count-init-follows-summary-cached
                             bounded cache ts :x/key 0 1.5))))
            (is (= {:n 1000 :sum 1000.0 :hits 1000}
                   (estimates/count-init-follows-summary-cached
                     bounded cache ts :x/key 0)))))
        (testing "an observed degree above a supplied maximum forces completion"
          (let [bad (db/with-runtime-opts database
                                          (assoc-in opts
                                                    [:sample-fanout-bounds
                                                     :attributes :x/key] 2))]
            (is (= {:n 100 :sum 400.0} (sample bad :x/key (repeat 100 30)
                                               1.0)))))
        (testing "an absent or high maximum preserves ordinary sampling"
          (doseq [bounds [{} {:x/key 5}]]
            (let [view (db/with-runtime-opts database
                                             (assoc-in
                                               opts [:sample-fanout-bounds
                                                     :attributes] bounds))]
              (is (= 1000 (:n (sample view :x/key (repeat 1000 99) 1.0)))))))
        (testing "pending transaction views use full sampling"
          (let [pending (:db-after (d/with database [[:db/add 10 :x/key 10]] nil
                                           true))
                opts    (assoc-in opts [:sample-fanout-bounds :max-tx]
                                  (:max-tx pending))]
            (is (= 1000 (:n (sample (db/with-runtime-opts pending opts) :x/key
                                    (repeat 1000 99) 1.0))))))
        (testing (clojure.core/str
                   "transaction-scoped bounds expire, including on a "
                   "previously retained view")
          (d/transact! conn [{:db/id 9 :x/key 30}])
          (doseq [view [bounded (db/with-runtime-opts @conn opts)]]
            (is (= 1000 (:n (sample view :x/key (repeat 1000 99) 1.0))))))))))

(deftest private-leaf-requires-a-strictly-cheaper-complete-order
  (let [forward {:type :ref :attr :child/owner :tgt '?p}
        back    {:type :_ref :attr :child/owner :tgt '?c}
        nodes   {'?c {:links [forward]} '?p {:links [back]}}
        child   {:size 1 :cost 100
                 :steps [{:vars '[?c ?p] :cols '[?c #{:child/owner ?p}]}]}
        parent  {:size 1 :cost 0
                 :steps [{:vars '[?p ?label] :cols '[?p #{:parent/label ?label}]
                          :sample [(object-array [1 "label"])]}]}
        ceiling (long (join/indexed-join-cost child forward parent nil))
        tie     (assoc parent :cost
                       (- ceiling (long (estimates/estimate-link-cost 1 0))))
        roots   (fn [graph pair p]
                  (#'build/reference-pair-roots graph pair
                                                {'[?c] child '[?p] p}))]
    (doseq [pair ['[?c ?p] '[?p ?c] '#{?c ?p}]]
      (is (= #{'[?c] '[?p]} (set (keys (roots nodes pair tie)))))
      (is (= #{'[?c]} (set (keys (roots nodes pair (update tie :cost inc)))))))
    (testing "a viable hash alternative still needs its output estimate"
      (binding [c/hash-join-min-input-size 1
                c/magic-cost-link-probe    1000.0
                c/magic-cost-hash-join     0.0]
        (is (= 2 (count (roots nodes '[?c ?p] parent))))))
    (is (= 2 (count (roots (update-in nodes ['?p :links] conj back)
                           '[?c ?p] (assoc parent :cost 1000)))))
    (is (= 2 (count (roots nodes '[?c ?p]
                           (-> parent (assoc :cost 1000)
                               (update-in [:steps 0] dissoc :sample))))))))

(deftest full-fanout-weights-repeated-present-and-absent-keys
  (with-open [conn (d/create-conn nil {:x/key {:db/valueType :db.type/long}
                                      :x/ref {:db/valueType :db.type/ref}
                                      :x/tag {:db/valueType :db.type/string}}
                                 {:background-sampling? false})]
    (d/transact! conn [{:db/id 1 :x/key -5 :x/ref 1 :x/tag "a"}
                       {:db/id 2 :x/key 20 :x/ref 2 :x/tag "b"}
                       {:db/id 3 :x/key 20 :x/ref 2 :x/tag "b"}])
    (doseq [[attr keys] [[:x/key [20 -5 99 20]]
                         [:x/ref [2 1 99 2]]
                         [:x/tag ["b" "a" "missing" "b"]]
                         [:x/key [20 -5 99 (int 20)]]]]
      (let [values (vec (take 64 (cycle keys)))
            rows   (ArrayList. (mapv #(object-array [:left %]) values))]
        (.add rows :datalevin/end-scan)
        (is (= {:n 64 :hits 48 :sum 80.0}
               (estimates/count-init-follows-summary-cached
                 @conn (IdentityHashMap.) rows attr 1 nil)))
        (is (= values (mapv #(aget ^objects % 1) (take 64 rows))))))))

(deftest initial-scan-breaks-only-real-ties
  (let [schema {:owner {:db/valueType :db.type/long}
                :date  {:db/valueType :db.type/long}}]
    (with-open [conn (d/create-conn nil schema
                                    {:kv-opts {:inmemory? true}})]
      (d/transact! conn [{:db/id 1 :owner 10 :date 1}
                         {:db/id 2 :owner 20 :date 2}
                         {:db/id 3 :date 3}])
      (let [start
            (fn [ranges]
              (let [node {:free [{:attr :owner :var '?u}
                                 {:attr :date :var '?d :range ranges}]}
                    plan (get (scan/update-nodes @conn {'?e node}) '?e)]
                [(get-in plan (conj (:mpath plan) :attr)) (:mcount plan)]))]
        (testing "a larger filtered range cannot displace a smaller scan"
          (is (= [:owner 2] (start [[[:closed 1] [:closed 3]]]))))
        (testing "a second range can break an apparent tie"
          (is (= [:owner 2] (start [[[:closed 1] [:closed 2]]
                                    [[:closed 3] [:closed 3]]]))))
        (testing "a real tie still favors filtering during the scan"
          (is (= [:date 2] (start [[[:closed 1] [:closed 2]]]))))
        (testing "a smaller range wins"
          (is (= [:date 1] (start [[[:closed 1] [:closed 1]]]))))))))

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

(deftest filtered-scalar-base-charges-for-rejected-lookups
  (let [rows  #(java.util.Collections/nCopies % :row)
        size  20000
        step  {:vars '[?label] :attrs-v [[:label {:pred identity}]]}
        price (fn [marked? n hits]
                (cost/estimate-base-cost
                  {:mcount size}
                  [{:val :group :sample (rows n)}
                   (assoc step :filtered-scalar-projection? marked? :sample
                          (rows hits))]))
        full  (price false 100 0)
        checks-only
        (+ (cost/estimate-base-cost {:mcount size} [{:val :group}])
           (cost/estimate-scan-v-cost size 0 1 0))]
    (is (< checks-only (price true 100 0) (price true 100 10) full))
    (is (= full (price true 100 100)))
    (is (= full (price true 15 0)))
    (binding [c/hash-join-min-input-size 2000]
      (is (= full (price true 100 10))))))

(deftest discounted-fanout-follows-the-key-producer
  (with-open [conn (d/create-conn nil {:item/key {:db/valueType :db.type/long}}
                                 {:background-sampling? false})]
    (d/transact! conn (mapv #(hash-map :item/key 10 :db/id %) (range 1 11)))
    (let [base         (fn [owner attr]
                         (plan/map->Plan
                           {:steps [(plan/map->InitStep
                                      {:attr attr :vars [owner '?k]
                                       :cols [owner #{attr '?k}]})]}))
          sampled-base (base '?a :a/key)
          sample       (ArrayList. (mapv #(object-array [1 %])
                                         (concat [10] (repeat 99 20))))
          sampled      (assoc-in sampled-base [:steps 0 :sample] sample)
          extension    (fn [p]
                         (join/inherit-key-sources
                           p (plan/map->Plan
                               {:steps [(plan/map->LinkStep
                                          {:attr :edge :var '?b
                                           :cols ['?a #{:a/key :alias '?k}
                                                  '?b]})]})))
          ratios       (java.util.concurrent.ConcurrentHashMap.)
          cache        (IdentityHashMap.)
          estimate     (fn [p] (#'join/estimate-link-size
                                 @conn '?a {:type :_ref :attr :item/key}
                                                         ratios cache 1000 p 1))
          direct       (estimate sampled)]
      ;; One key hits ten values. A matching key averages ten values globally.
      (is (< 100 direct 1000))
      (is (= direct (estimate (extension sampled-base))))
      (is (= 10000 (estimate (extension (base '?other :a/key)))))
      (is (= 10000 (estimate (extension (base '?a :other/key)))))
      (is (= 10000 (estimate (plan/map->Plan
                               {:steps [(plan/map->IdentityStep
                                          {:cols ['?a '?k]})]}))))
      (testing "another alias cannot displace the first alias's observation"
        (let [other   (base '?other :a/key)
              full    (ArrayList. [(object-array [2 10])])
              present (estimate (assoc-in other [:steps 0 :sample] full))]
          (is (> present direct))
          (is (= direct (estimate (extension sampled-base))))
          (is (= present (estimate (extension other))))
          ;; An exact zero fanout is also specific to the alias that produced
          ;; it.
          (let [missing (ArrayList. [(object-array [3 20])])]
            (is (zero? (estimate (assoc-in other [:steps 0 :result] missing))))
            (is (zero? (estimate (extension other))))
            (is (= direct (estimate (extension sampled-base))))))))))

(ns datalevin.query.grouped-reference-test
  (:require
   [clojure.test :refer [deftest is testing]]
   [datalevin.core :as d]
   [datalevin.interface :as i]
   [datalevin.query :as q]
   [datalevin.query.cache :as cache]
   [datalevin.query.execute :as execute]
   [datalevin.query.optimizer.grouped-reference :as grouped]
   [datalevin.query.optimizer.parallel :as parallel]
   [datalevin.query.parallel :as read]
   [datalevin.query.plan.grouped-reference :as plan]))

(def ^:private schema
  {:record/day     {:db/valueType :db.type/long}
   :record/root    {:db/valueType :db.type/ref}
   :record/owner   {:db/valueType :db.type/ref}
   :record/editors {:db/valueType :db.type/ref
                    :db/cardinality :db.cardinality/many}})

(def ^:private query
  '[:find ?owner (count-distinct ?root) (count ?fact)
    :in $ ?start ?end
    :where
    [?fact :record/root ?root]
    [?fact :record/day ?fact-day]
    [(<= ?start ?fact-day)] [(<= ?fact-day ?end)]
    [?root :record/day ?root-day]
    [(<= ?start ?root-day)] [(<= ?root-day ?end)]
    [?root :record/owner ?owner]])

(defn- entries []
  (concat
    (for [i (range 3000)]
      (cond-> {:db/id (+ 10 i) :record/day (if (< i 60) 20 50)}
        (pos? i) (assoc :record/owner (if (even? i) 1 2))
        (= i 1)  (assoc :record/root 11 :record/editors [1 2])))
    (for [i (range 900)]
      {:db/id (+ 10000 i) :record/day 20 :record/root (+ 10 (mod i 60))})
    (for [i (range 6000)]
      {:db/id (+ 20000 i) :record/day 50 :record/root (+ 10 (mod i 3000))})
    [{:db/id 3800 :record/day 65 :record/owner 1}
     {:db/id 3900 :record/day 20 :record/root 3800}
     {:db/id 3901 :record/day 65 :record/root 11}]))

(deftest grouped-reference-access-preserves-the-join-and-aggregates
  (with-open [^java.lang.AutoCloseable conn
              (d/create-conn nil schema {:background-sampling? false})]
    (d/transact! conn (entries))
    (binding [q/*cache?* false
              parallel/*max-workers* 2
              parallel/*witness-keys-per-worker* 64]
      (let [wide     #{[1 1499 3433] [2 1500 3451]}
            narrow   #{[1 29 435] [2 30 451]}
            explain  (d/explain {:run? true} query @conn 19 50)
            context  (execute/plan-context* (cache/parsed-q query)
                                            [@conn 19 50])
            candidate (::plan/plan context)]
        (is (= wide (set (:result explain))))
        (is (= wide (set (binding [grouped/*enabled?* false]
                             (d/q query @conn 19 50)))))
        (is (= :grouped-reference
               (get-in explain [:executed-plan-alternative :kind])))
        (is (= :scan (get-in explain [:fused-aggregation :access])))
        (is (= narrow (set (d/q query @conn 19 21))))
        (is (true? (get-in explain [:fused-aggregation
                                   :ordered-owner-lookup?])))
        (is (= wide (set (binding [grouped/*ordered-owner-lookup?* false]
                             (d/q query @conn 19 50)))))
        (when (is (some? candidate))
          (testing "the materialized date domain can favor batched lookups"
            (let [window [[:closed 19] [:closed 21]]
                  result (plan/execute context
                                       (assoc candidate :window window))]
              (is (= narrow (set (get-in result [:fused-aggregation :rows]))))
              (is (= :lookup
                     (get-in result [:fused-aggregation-plan :access])))))
          (testing "a stale schema proof is declined"
            (let [stale (update candidate :schema-revision inc)]
              (is (nil? (plan/execute context stale)))))))
      (testing "a many-valued owner and WITH use ordinary aggregation"
        (doseq [form [(update query (dec (count query)) assoc 1 :record/editors)
                      (into query '[:with ?fact-day])]]
          (let [explain (d/explain {:run? true} form @conn 19 50)]
            (is (nil? (:fused-aggregation explain)))
            (is (= (:result explain)
                   (binding [grouped/*enabled?* false]
                     (d/q form @conn 19 50))))))))))

(deftest grouped-reference-batches-across-root-ranges
  (with-open [^java.lang.AutoCloseable conn
              (d/create-conn nil schema {:background-sampling? false})]
    ;; More than two full batches of roots, shared by two owners. Half
    ;; the postings belong to the first root, collapsing many rank cuts.
    (d/fill-db
      @conn
      (into []
            (mapcat (fn [root]
                      [(d/datom root :record/day 20)
                       (d/datom root :record/root root)
                       (d/datom root :record/owner (if (even? root) 1 2))
                       (d/datom (+ 40000 root) :record/day 20)
                       (d/datom (+ 40000 root) :record/root 10)]))
            (range 10 33010)))
    (binding [q/*cache?* false
              parallel/*max-workers* 2
              parallel/*scan-rows-per-worker* 128]
      (let [context   (execute/plan-context* (cache/parsed-q query)
                                              [@conn 19 21])
            candidate (::plan/plan context)
            lmdb      (:lmdb candidate)
            rtx       (i/get-rtx lmdb)
            expected  #{[1 16500 49500] [2 16500 16500]}]
        (try
          (let [snapshot (read/snapshot-id rtx)
                readers  (parallel/participants 66000 128)]
            ;; A mismatched snapshot must discard all partials and retry
            ;; the full range on the pinned reader.
            (doseq [[id n] [[snapshot readers] [(inc snapshot) 1]]]
              (let [{:keys [grouped summary]}
                    (#'plan/execute-grouping candidate id)]
                (is (= :scan (:access summary)))
                (is (= n (:readers summary)))
                (is (= 33000 (:root-count grouped)))
                (is (= 66000 (:input-tuples grouped)))
                (is (= expected (set (:rows grouped)))))))
          (finally (i/return-rtx lmdb rtx)))))))

(deftest grouped-reference-prunes-the-ordered-scan-to-the-date-domain
  (with-open [^java.lang.AutoCloseable conn
              (d/create-conn nil schema {:background-sampling? false})]
    (d/transact!
      conn
      (concat [{:db/id 9999 :record/day 50 :record/owner 1}
               {:db/id 10000 :record/day 20 :record/owner 1}
               {:db/id 16500 :record/day 50 :record/owner 1}
               {:db/id 17000 :record/day 21 :record/owner 2}
               {:db/id 17001 :record/day 50 :record/root 10000}
               {:db/id 17002 :record/day 50 :record/owner 2}]
              (for [i (range 6000)]
                {:db/id (+ 10001 i) :record/day 20
                 :record/root (nth [10000 17000 16500 9999 17002] (mod i 5))})
              ;; Leave enough unrelated roots to make pruning profitable
              ;; while keeping the grouped scan viable with one reader.
              (for [id (range 18000 18300)]
                {:db/id id :record/day 50 :record/root id})))
    (binding [q/*cache?* false
              parallel/*max-workers* 2
              parallel/*scan-rows-per-worker* 128
              parallel/*witness-keys-per-worker* 64]
      (let [explain (d/explain {:run? true} query @conn 20 21)
            summary (:fused-aggregation explain)
            expected #{[1 1 1200] [2 1 1200]}]
        (is (= expected (set (:result explain))))
        (is (= expected (set (binding [grouped/*range-pruning?* false]
                              (d/q query @conn 20 21)))))
        (is (= :scan (:access summary)))
        (is (= [[:closed 10000] [:closed 17000]]
               (get-in summary [:scan-range :window])))
        (is (= 3 (get-in summary [:scan-range :root-keys])))
        (is (= 3601 (get-in summary [:scan-range :reference-rows])))))))

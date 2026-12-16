(ns datalevin.query.grouped-reference-test
  (:require
   [clojure.edn :as edn]
   [clojure.test :refer [deftest is testing]]
   [datalevin.core :as d]
   [datalevin.interface :as i]
   [datalevin.query :as q]
   [datalevin.query.cache :as cache]
   [datalevin.query.execute :as execute]
   [datalevin.query.optimizer.grouped-reference :as grouped]
   [datalevin.query.optimizer.parallel :as parallel]
   [datalevin.query.parallel :as read]
   [datalevin.query.plan.grouped-reference :as plan]
   [datalevin.query.plan.physical-ir :as ir])
  (:import
   [datalevin.storage Store]
   [java.util Date]))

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
            candidate (::plan/plan context)
            physical  (get-in explain [:fused-aggregation :physical-ir])]
        (is (= wide (set (:result explain))))
        (is (= wide (set (binding [grouped/*enabled?* false]
                             (d/q query @conn 19 50)))))
        (is (= :grouped-reference
               (get-in explain [:executed-plan-alternative :kind])))
        (is (= :scan (get-in explain [:fused-aggregation :access])))
        (is (= physical (edn/read-string (pr-str physical))))
        (is (= :reference-scan (:kernel (ir/analyze physical))))
        (is (= [19 50] (get-in physical [:input :source :input :bounds])))
        (is (= :ave-scan (get-in physical [:operators 0 :access :op])))
        (is (= :record/owner (get-in physical [:operators 1 :attribute])))
        (is (nil? (ir/analyze (assoc-in physical [:operators 1 :entity] 1))))
        (is (= narrow (set (d/q query @conn 19 21))))
        (is (true? (get-in explain [:fused-aggregation
                                   :ordered-owner-lookup?])))
        (is (= wide (set (binding [grouped/*ordered-owner-lookup?* false]
                             (d/q query @conn 19 50)))))
        (when (is (some? candidate))
          (testing "the materialized date domain can favor batched lookups"
            (let [window [[:closed 19] [:closed 21]]
                  result (plan/execute context (assoc candidate :window window))
                  ir     (get-in result [:fused-aggregation-plan :physical-ir])]
              (is (= narrow (set (get-in result [:fused-aggregation :rows]))))
              (is (= :reference-lookup (:kernel (ir/analyze ir))))
              (is (= :eav-lookup (get-in ir [:operators 0 :access :op])))
              (is (= [19 21] (get-in ir [:input :source :input :bounds])))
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

(deftest exact-range-cuts
  (testing "the full signed date span has a midpoint just below zero"
    (let [start (Date. Long/MIN_VALUE)
          end   (Date. Long/MAX_VALUE)
          mid   (Date. -1)]
      (is (= [[[:closed start] [:open mid]]
              [[:closed mid] [:closed end]]]
             (#'plan/date-ranges [[:closed start] [:closed end]] 2)))))
  (testing "the rank fits even when the intermediate product overflows"
    (is (= 6148914691236517204 (#'plan/range-cut 0 Long/MAX_VALUE 2 3)))))

(deftest grouped-reference-scheduling-threshold
  (let [ranges (#'plan/half-open-ranges [[:closed 1] [:closed 5]] [2 2 3 4])
        choose (fn [size]
                 (grouped/dynamic-ranges?
                   2 ranges {:roots [1 2 2 3 4 4]
                             :sizes {1 1 2 size 3 1 4 size}}))]
    ;; The two singleton roots belong to reader zero. Repeated samples
    ;; of long lists contribute only their inverse length per observation.
    (is (false? (choose 2)))
    (is (false? (choose 8)) "Exactly 1.6 times the mean stays static")
    (is (true? (choose 16)))
    (is (false? (grouped/dynamic-ranges? 2 ranges nil)))
    (is (false? (grouped/dynamic-ranges? 2 ranges {:roots []})))
    (let [samples {:roots [1 3] :sizes {1 1 3 1}}]
      (is (false? (grouped/dynamic-ranges? 1 ranges samples)))
      (is (false? (grouped/dynamic-ranges? 4 ranges samples))))))

(deftest grouped-reference-schedules-skewed-ranges
  (with-open [^java.lang.AutoCloseable conn
              (d/create-conn nil schema {:background-sampling? false})]
    ;; Alternate posting lengths across 32 equal bands. Round-robin
    ;; would give each reader half the facts but one 16 times the roots.
    (d/fill-db
      @conn
      (mapcat
        (fn [i]
          (let [id    (+ 10 i)
                size  (if (even? (quot i 1024)) 2 32)
                root  (- id (mod i size))]
            (cond-> [(d/datom id :record/day 20)
                     (d/datom id :record/root root)]
              (= root id) (conj (d/datom id :record/owner 1)))))
        (range 32768)))
    (binding [q/*cache?* false
              parallel/*max-workers* 2
              parallel/*scan-rows-per-worker* 128]
      (let [context   (execute/plan-context* (cache/parsed-q query)
                                             [@conn 19 21])
            candidate (::plan/plan context)
            lmdb      (:lmdb candidate)
            rtx       (i/get-rtx lmdb)]
        (try
          (let [snapshot (read/snapshot-id rtx)
                workers  (parallel/participants 32768 128)]
            (doseq [[id n] [[snapshot workers] [(inc snapshot) 1]]]
              (let [{:keys [grouped summary]}
                    (#'plan/execute-grouping candidate id)]
                (is (= :scan (:access summary)))
                (is (= n (:readers summary)))
                (is (= (< 1 n) (:dynamic-ranges? summary)))
                (is (= [[1 8704 32768]] (:rows grouped))))))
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
        (is (= [10000 17000]
               (get-in summary [:physical-ir :operators 0 :access :bounds])))
        (is (= 3 (get-in summary [:scan-range :root-keys])))
        (is (= 3601 (get-in summary [:scan-range :reference-rows])))))))

(defn- dated-records [day]
  (let [id #(+ 5000000000 (* 11 %))]
    (into []
          (mapcat
            (fn [j]
              (let [e    (id j)
                    root (if (zero? (mod j 17)) 100000 (mod j 2000))
                    t    (mod (+ j (quot j 2000)) 100)]
                [(d/datom e :record/day (day t))
                 (d/datom e :record/root (id root))
                 (d/datom e :record/owner (inc (mod j 31)))])))
          (range 66000))))

(deftest grouped-reference-columns
  (doseq [[type day] [[:db.type/instant #(Date. (long %))]
                      [:db.type/long long]]]
    (let [spec (assoc-in schema [:record/day :db/valueType] type)]
      (with-open [conn (d/create-conn nil spec {:background-sampling? false})]
        (d/fill-db @conn (dated-records day))
        (binding [q/*cache?* false
                  cache/*cache?* false]
          (let [store ^Store (:store @conn)
                pool  (.-column-pool store)
                run   (fn [lo hi]
                        (d/explain {:run? true} query @conn (day lo) (day hi)))
                check (fn [lo hi]
                        (let [expected (binding [grouped/*enabled?* false]
                                         (:result (run lo hi)))
                              actual   (run lo hi)
                              summary  (:fused-aggregation actual)
                              physical (:physical-ir (:columnar summary))]
                          (is (= (set expected) (set (:result actual))))
                          (is (zero? (:users @pool)))
                          (is (= (= :columns (:access summary))
                                 (some? physical)))
                          (when (= :columns (:access summary))
                            (is (nil? (:physical-ir summary))))
                          summary))]
            (i/assoc-opt store :columnar-memory-mib 1)
            (is (nil? (:columnar (check 0 99))))
            (i/assoc-opt store :columnar-memory-mib 4)
            (dotimes [_ 2]
              (is (= :observe (get-in (check 0 99) [:columnar :mode]))))
            (let [built (check 0 99)]
              (is (= :build (get-in built [:columnar :mode])))
              (is (= :columns (:access built)))
              (is (= 66000 (:window-size built)))
              (is (= 1 (:readers built))))
            (let [col      (:columnar (check 25 62))
                  physical (:physical-ir col)
                  freq     (first (:operators physical))]
              (is (= :reuse (:mode col)))
              (is (= physical (edn/read-string (pr-str physical))))
              (is (= :reference-counts (:kernel (ir/analyze physical))))
              (is (= :reference-frequency (:op freq)))
              (is (= {:slot 1 :lower 25 :upper 62} (:window freq)))
              (is (= [[:key 3] [:count] [:sum 4]]
                     (get-in physical [:sink :outputs]))))
            (is (not= :columns (:access (check 26 26))))
            (testing "a changed snapshot invalidates the projected values"
              (d/transact! conn [{:db/id 5000000011 :record/day (day 88)}])
              (is (not= :columns (:access (check 0 50)))))
            (testing "equal attribute counts do not prove complete coverage"
              (d/transact! conn [[:db/retract 5000000011 :record/owner 2]
                                 {:db/id 44000 :record/owner 2}])
              (dotimes [_ 3]
                (is (not= :columns (:access (check 0 99))))))))))))

(ns datalevin.query.optimizer.join-acquisition-test
  (:require
   [clojure.test :refer [deftest is testing use-fixtures]]
   [datalevin.constants :as c]
   [datalevin.core :as d]
   [datalevin.query :as q]
   [datalevin.query.optimizer.acquisition :as acq]
   [datalevin.query.optimizer.degree :as degree]
   [datalevin.query.optimizer.evidence :as evidence]
   [datalevin.query.optimizer.join-acquisition :as acquisition]
   [datalevin.query.optimizer.join-enumeration :as enumeration]
   [datalevin.query.optimizer.pricing :as pricing]
   [datalevin.query.plan :as plan]
   [datalevin.test.core :refer [db-fixture]]
   [datalevin.util :as u])
  (:import
   [java.io Closeable]))

(use-fixtures :each db-fixture)

(deftest price-before-acquiring
  (let [price (fn [v] {:indexed (+ 2 (* 20 (double v))) :hash 8})
        offer {:method :degrees :outcomes (fn [] [[0.5 0] [0.5 1]])}
        pick  #(acquisition/decision price 0.5 [0 1] %)]
    (doseq [[cost action] [[1 :degrees] [3 :execute] [4 :execute]]]
      (let [choice (pick [(assoc offer :cost cost)])]
        (is (= action (:action choice)))
        (is (= 3.0 (get-in choice [:offers 0 :expected-saving])))))
    (let [a (assoc offer :cost 2)
          b (assoc offer :method :ranks :cost 1)]
      (is (= :ranks (:action (pick [a b])) (:action (pick [b a])))))
    (testing "a missing counter leaves the incumbent unchanged"
      (let [counter {:method :counter :cost 1
                     :outcomes (fn [] [[1.0 0.5]])}]
        (is (= :execute (:action (pick [counter]))))))
    (testing "bounds screen even the outcome calculation"
      (let [prices (fn [v] {:indexed (+ 100 (* 5 (long v))) :hash 1100})
            quote  {:method :degrees :cost 50
                    :outcomes #(throw (AssertionError.))}
            stop   (fn [v bounds]
                     (:reason (acquisition/decision prices v bounds [quote])))]
        (is (= :settled (stop 50 [0 50])))
        (is (= :settled (stop 500 [500 1000])))
        (is (= :too-expensive (stop 200 [190 210])))))))

(deftest missing-rival-at-lower-bound
  (let [price (fn [v]
                (cond-> {:indexed (* 10 (long v))}
                  (pos? (long v)) (assoc :hash 12)))
        offer {:method :degrees :cost 1 :outcomes (fn [] [[0.5 0] [0.5 2]])}
        pick  (acquisition/decision price 1 [0 2] [offer])]
    (is (= :indexed (:incumbent pick)))
    (is (= :degrees (:action pick)))
    (is (= 4.0 (get-in pick [:offers 0 :expected-saving])))))

(deftest shared-prefix-quote-belongs-to-the-first-of-two-orders
  (let [base   {:fixed 100.0 :remaining 0.0}
        quoted (assoc base :quote {:positions 32 :cost 1.0})
        shared (assoc-in quoted [:quote :shared?] true)]
    (doseq [orders [[base shared] [shared] [shared quoted]]]
      (is (thrown? AssertionError
                   (acquisition/search-prefixes orders (constantly nil)))))))

(deftest sample-only-a-prefix-that-can-repay-its-cost
  (let [base  {:fixed 100.0 :remaining 0.0}
        rival {:fixed 50.0 :remaining 100.0}
        run   (fn [cost pass]
                (acquisition/search-prefixes
                  [base (assoc rival :quote {:positions 32 :cost cost})]
                  (fn [i] (is (= 1 i)) {:pass pass})))]
    (testing "the same quote can favor either complete continuation"
      (is (= 1 (:winner (run 1.0 0.1))))
      (is (= 0 (:winner (run 1.0 0.9))))
      (is (= 1 (count (:trials (run 1.0 0.1))))))
    (testing "an expensive offer and a tie both leave the original order"
      (let [result (run 20.0 0.1)]
        (is (= 0 (:winner result)))
        (is (empty? (:trials result)))
        (is (= :not-profitable (get-in result [:choices 1 :reason])))))
    (testing "a failed probe cannot force selection of the speculative order"
      (let [order (assoc rival :fixed 45.0 :quote {:positions 32 :cost 1.0})
            stop  (acquisition/search-prefixes
                    [base order] (constantly {:reason :sample-budget}))]
        (is (= :sample-budget (:reason stop)))
        (is (= 0 (:winner stop)))))))

(deftest exact-predictive-reaches-a-tail-crossover
  ;; Plans cost 1000p and 900 under a uniform prior. Two points matching
  ;; the first two moments sit at 0.220 and 0.780, both below the
  ;; crossover at 0.9, and would value this trial at zero. The exact
  ;; predictive is uniform over 33 pass counts and values it at 3.743.
  (let [run (fn [cost]
              (acquisition/search-prefixes
                [{:fixed 0.0 :remaining 1000.0
                  :quote {:positions 32 :cost cost}}
                 {:fixed 900.0 :remaining 0.0}]
                (fn [i] (is (= 0 i)) {:pass 0.95})))]
    (testing "a trial worth more than its cost is bought"
      (let [result (run 2.0)
            offer  (get-in result [:trials 0 :choices 0 :offers 0])]
        (is (< (Math/abs (- 3.7433155 (double (:expected-saving offer))))
               1e-6))
        (is (= 1 (count (:trials result))))
        (is (= 1 (:winner result)))))
    (testing "the same trial is declined above its value"
      (let [result (run 4.0)]
        (is (empty? (:trials result)))
        (is (= 0 (:winner result)))))))

(deftest coarse-pass-cells-keep-the-tails
  (let [cells  #'acquisition/pass-cells
        sum    #(reduce + (map (comp double first) %))
        mean   #(reduce + (map (fn [[w m]] (* (double w) (double m))) %))
        exact  (cells 32 1089)
        coarse (cells 32 10)]
    (is (= 33 (count exact)))
    (is (= 10 (count coarse)))
    (doseq [c [exact coarse]]
      (is (< (Math/abs (- 1.0 (double (sum c)))) 1e-12))
      (is (< (Math/abs (- 0.5 (double (mean c)))) 1e-12)))
    (testing "the extreme cells still cross a boundary at 0.9"
      (is (< 0.9 (double (second (peek coarse)))))
      (is (> 0.1 (double (second (first coarse))))))))

(deftest reprice-the-other-prefix-after-a-trial
  (let [order (fn [cost] {:fixed 10.0 :remaining 100.0
                          :quote {:positions 32 :cost cost}})
        run   (fn [pass]
                (acquisition/search-prefixes
                  [(order 2.0) (order 1.0)]
                  (fn [i] {:pass (if (= i 1) pass 0.1)})))]
    (is (= [1] (mapv :index (:trials (run 0.05)))))
    (is (= [1 0] (mapv :index (:trials (run 0.5)))))
    (is (= 0 (:winner (run 0.5))))))

(deftest joint-filter-pricing-uses-the-observed-intersection
  (let [order {:fixed 100.0 :remaining 100.0 :late 3
               :quote {:positions 32 :cost 1.0 :check? true}
               :early [{:site 0 :fixed 70.0 :scalar-tail 0.0
                        :check-tail 100.0 :joint-tail 100.0}]}
        run   (fn [joint]
                (acquisition/search-prefixes
                  [order] (constantly {:pass 0.5 :check-pass 0.5
                                       :joint-pass joint})))]
    (is (= 0 (:site (run 0.05))))
    (is (= 125.0 (:cost (run 0.05))))
    (is (= 3 (:site (run 0.45))))
    (is (= 150.0 (:cost (run 0.45))))))

(deftest survivor-trials-do-not-identify-the-reverse-marginal
  ;; Same P(A)=.5 and P(B|A)=.8. None or all of the rejected half
  ;; pass B, so the check-first schedule costs 80 or 130.
  (let [order {:fixed 100.0 :remaining 0.0 :late 3
               :quote {:positions 32 :cost 0.1 :check? true}
               :early [{:site 0 :fixed 0.0 :scalar-tail 0.0
                        :check-tail 100.0 :joint-tail 100.0}
                       {:site 1 :fixed 0.0 :scalar-tail 100.0
                        :check-tail 0.0 :joint-tail 100.0}]}
        run   (fn [marginal]
                (acquisition/search-prefixes
                  [order] (constantly {:pass 0.5 :check-pass marginal
                                       :conditional-pass 0.8
                                       :joint-pass 0.4})))]
    (is (= 0 (:site (run 0.4))))
    (is (= 80.0 (get-in (run 0.4) [:prices 0])))
    (is (= 1 (:site (run 0.9))))
    (is (= 130.0 (get-in (run 0.9) [:prices 0])))
    (is (= 1 (:site (run nil))))
    (is (nil? (get-in (run nil) [:prices 0])))))

(deftest joint-prediction-matches-enumeration
  ;; The late plan costs 50. Each early plan costs 200 times the joint
  ;; pass fraction. A shared trial draws the scalar only once.
  (let [n     32
        order {:fixed 50.0 :remaining 0.0 :late 3
               :early [{:site 1 :fixed 0.0 :scalar-tail 0.0
                        :check-tail 0.0 :joint-tail 200.0}]}
        rates (fn [^long n]
                (map #(/ (double (inc (long %))) (+ n 2)) (range (inc n))))
        mean  (fn [xs] (/ (double (reduce + 0.0 xs)) (count xs)))]
    (doseq [[links trials shared?]
            [[nil identity false] [[] identity false]
             [[2.0] #(min n (* 2 (long %))) false] [[] identity true]]]
      (let [offer  {:positions n :check? true :shared? shared? :cost 1.0}
            branch (cond-> (assoc order :quote offer)
                     links (assoc :check-expansions links))
            orders (cond-> [branch] shared? (conj order))
            result (acquisition/search-prefixes
                     orders (constantly {:reason :sample-budget}))
            quote  (get-in result [:trials 0 :choices 0 :offers 0])
            oracle
            (mean
              (for [[k p] (map-indexed vector (rates n))]
                (mean
                  (for [q (rates (trials k))
                        r (if shared? (rates k) [1.0])]
                    (let [pass (min (double q) (double r))]
                      (max 0.0 (- 50.0 (* 200.0 (double p) pass))))))))]
        (is (= 66 (:evaluations quote)))
        (is (< (Math/abs (- (double oracle) (double (:expected-saving quote))))
               1e-9))))))

(deftest large-cohort-preserves-the-uniform-hit-count
  ;; For each total hit count, sum over all ways to split the hits
  ;; between scalar survivors and rejects.
  (let [n      1100
        k      400
        width  (inc (- n k))
        ^doubles mass (#'acquisition/cohort-mass n k)
        totals (double-array (inc n))]
    (dotimes [j (inc k)]
      (dotimes [r width]
        (let [hits (+ j r)]
          (aset totals hits (+ (aget totals hits)
                               (aget mass (+ (* j width) r)))))))
    (is (every? (fn [^double p] (< (Math/abs (- (* (inc n) p) 1.0)) 1e-12))
                totals))))

(deftest whole-cohort-prices-overlap-among-survivors
  (let [order {:fixed 30.0 :remaining 110.0 :late 3
               :quote {:positions 32 :cost 2.85 :check? true}
               :early [{:site 0 :fixed 55.0 :scalar-tail 0.0
                        :check-tail 15.0 :joint-tail 100.0}
                       {:site 1 :fixed 30.0 :scalar-tail 40.0
                        :check-tail 0.0 :joint-tail 100.0}]}
        result (acquisition/search-prefixes [order]
                 (fn [_] (throw (AssertionError. "unprofitable trial"))))
        choice (first (:choices result))
        offer  (first (:offers choice))
        ;; Exact enumeration over both counts and their overlap. Using
        ;; the marginal in the joint term gives 2.92061 and buys.
        exact  (double (/ 334971905432053 120015397293792))]
    (is (= :execute (:action choice)))
    (is (= 1 (:site result)))
    (is (= 66 (:evaluations offer)))
    (is (< (Math/abs (- exact (double (:expected-saving offer)))) 1e-9))))

(deftest only-new-positions-are-bought
  (let [price (fn [v] {:indexed v :hash 100000})
        run   (fn [degree opts]
                (let [reads (atom [])
                      read! (fn [{:keys [positions]} offset]
                              (swap! reads conj [offset positions])
                              (* (long positions) (long degree)))]
                  (acquisition/search
                    price read!
                    (merge {:size 100000 :prior 1 :limit 200} opts) nil)
                  @reads))
        all   [[0 32] [32 32] [64 64] [128 72]]]
    (is (empty? (run 1 {:ceiling {:visits 100000}})))
    (is (empty? (run 1 {:mode :skip})))
    (is (= [[0 32]] (run 0 {})))
    (is (= all (run 1 {})))
    (is (= all (run 0 {:mode :full})))))

(deftest one-span-can-replace-several-batches
  (doseq [method [:posting :ranks]]
    (let [span    {:method method :positions 1000}
          reads   (atom [])
          read!   (fn [offer offset] (swap! reads conj [offer offset]) 0)
          options {:size 100000 :prior 1 :limit 1000 :span span}]
      (acquisition/search #(hash-map :indexed % :hash 100000)
                          read! options nil)
      (is (= [[span 0]] @reads)))))

(defn- tuples [xs] (mapv #(object-array [%]) xs))

(deftest only-distinct-producers-can-use-the-target-span
  (let [root   (plan/map->InitStep {:attr :k})
        target (plan/map->InitStep {:attr :owner :mcount 200})
        bound  (fn [schema producer target]
                 (#'enumeration/visit-ceiling
                   schema {:steps producer :size 50} {:type :_ref}
                   {:steps [target]} :owner))
        single {:k {:db/cardinality :db.cardinality/one}}
        many   {:k {:db/cardinality :db.cardinality/many}}]
    (is (= 200 (:visits (bound single [root] target))))
    (is (= 200 (:visits (bound many [(assoc root :val 1)] target))))
    (is (nil? (bound many [root] target)))
    (is (nil? (bound single [root root] target)))
    (doseq [change [{:attr :other} {:val 5} {:range [[0 10]]}
                    {:pred odd?} {:know-e? true}]]
      (is (nil? (bound single [root] (merge target change)))))))

(deftest declined-orders-report-only-the-first-failed-guard
  (let [producer {:size 100 :steps [{:sample [[1]]}]}
        attempt  (fn [prev link]
                   (enumeration/acquired-choice nil '?x prev link 0 {} #{}))
        link     '{:type :_ref :attr :a :tgt ?y}]
    (binding [evidence/*trace* (atom {:observations [] :work {}})
              c/hash-join-min-input-size 1]
      (is (nil? (attempt (assoc producer :size 0) link)))
      (is (nil? (attempt producer {})))
      (is (nil? (attempt (assoc producer :steps []) link)))
      (is (nil? (attempt producer link)))
      (is (= {:small-input 1 :link 1 :no-sample 1 :target-not-live 1}
             (:join-exclusions @evidence/*trace*)))
      (is (empty? (:observations @evidence/*trace*)))
      (is (empty? (:work @evidence/*trace*))))))

(deftest multivalued-samples-retain-one-row-per-drawn-datom
  (let [schema {:a {:db/valueType :db.type/long
                    :db/cardinality :db.cardinality/many}}
        step   (plan/map->InitStep {:attr :a :mcount 64 :vars '[?e ?v]})]
    (with-open [^Closeable conn (d/create-conn nil schema)]
      (d/transact! conn [{:db/id 1 :a (vec (range 64))}])
      (doseq [limit [32 8]]
        (binding [c/init-exec-size-threshold limit
                  u/*reservoir-sampling-seed* 396]
          (let [draw (fn [init] (mapv vec (plan/step-sample init @conn nil)))
                rows (draw step)]
            (is (= limit (count rows) (count (distinct rows))))
            (is (= (filterv (comp odd? second) rows)
                   (draw (assoc step :pred odd?))))))))))

(deftest repeated-keys-use-the-stored-mean-as-a-prior
  (let [ref    {:db/valueType :db.type/ref
                :db/cardinality :db.cardinality/many}
        ids    (vec (range 1 65))
        query  '[:find ?x ?y :where [?x :a ?z] [?z :b ?y]]]
    (with-open [^Closeable conn (d/create-conn nil {:a ref :b ref})]
      (d/transact! conn (mapv #(hash-map :db/id % :a ids :b ids) ids))
      (binding [u/*reservoir-sampling-seed* 396]
        (let [info (d/explain {:evidence? true} query @conn)
              join (some #(when (:decisions %) %)
                         (get-in info [:evidence :observations]))
              pick (first (:decisions join))]
          (is (= 2000 (get-in info [:evidence :work :root-rows])))
          (is (= (reduce + (keep :evaluations
                                 (mapcat :offers (:decisions join))))
                 (get-in info [:evidence :work :join-evaluations])))
          (is (nil? (:bounds pick)))
          (is (= 64.0 (:prior join)))
          (is (= (* 64 64 64) (:visits pick))))))))

(deftest span-counts-preserve-position-weights
  (let [span #(degree/sample-span (tuples %) 0)]
    (doseq [xs [[1 1 2] [1 3 3] [1 3] [1 2 1] [2 1] [1] []
                [Long/MAX_VALUE Long/MIN_VALUE]]]
      (is (nil? (span xs))))
    (with-open [^Closeable conn
                (d/create-conn nil {:k {:db/valueType :db.type/long}}
                               {:wal? false})]
      (d/transact! conn [{:k -1} {:k 1} {:k 1} {:k 2}])
      (doseq [[xs method total] [[[-1 0 1] :ranks 3.0]
                                [[1 1 1] :posting 6.0]
                                [[0 0] :posting 0.0]]]
        (let [ledger  (acq/join-context {})
              measure (acq/degree-reader ledger @conn :k 0)
              offer   (assoc (span xs) :access method)]
          (is (= method (:method offer)))
          (is (= total (measure offer 0)))
          (is (= (count xs) (get-in @ledger [:work :degree-draws])))
          (is (= :sample (get-in @ledger [:observations 0 :kind])))))
      (testing "splitting a draw preserves its order and misses"
        (let [xs   (vec (range -21 54))
              rows (tuples xs)
              run  (fn [ends]
                     (binding [u/*reservoir-sampling-seed* 42]
                       (let [prepare! (acq/degree-preparer nil @conn rows 0)
                             read!    (acq/degree-reader nil @conn :k 0)]
                         (mapv (fn [start end]
                                 (let [n (- (long end) (long start))]
                                   (read! (prepare! start n) start)))
                               (cons 0 ends) ends))))
              [a b c] (run [32 64 75])
              partial-sum (+ (double a) (double b))]
          (is (= 4.0 (+ partial-sum (double c))))
          (is (= a (first (run [32]))))
          (is (= (first (run [64])) partial-sum))
          (is (= xs (mapv #(aget ^objects % 0) rows))))))))

(deftest prepared-degree-methods-preserve-weight-and-work
  (with-open [^Closeable conn
              (d/create-conn nil {:k {:db/valueType :db.type/long}})]
    (d/transact! conn [{:k -1} {:k 1} {:k 1} {:k 2}])
    (let [db      @conn
          prepare #(degree/prepare-batch (:store db) % 0)
          repeats (vec (take 256 (cycle [1 9 -1 1])))
          runs    (vec (mapcat #(repeat 8 %) [1 9 2 1]))]
      (doseq [[xs method expected]
              [[[9 9 9] :posting {:degree-lookups 1}]
               [[1 1 1] :posting {:degree-lookups 1}]
               [[2 -1 0 1] :ranks {:boundary-ranks 2}]
               [[1 -1 1] :scalar {:degree-lookups 3}]
               [runs :cursor {:cursor-setups 1 :degree-lookups 4}]
               [repeats :batch {:degree-batches 1 :batch-keys 256
                                :batch-native-calls 7}]]]
        (let [rows   (tuples xs)
              offer  (prepare rows)
              ledger (acq/join-context {})
              read!  (acq/degree-reader ledger db :k 0)
              actual (read! (assoc offer :rows rows) 0)
              fact   (first (:observations @ledger))
              oracle (reduce + (map #(get {-1 1 1 2 2 1} % 0) xs))]
          (let [sample (read! (assoc offer :rows rows :retain-degrees? true) 0)]
            (if (= method :ranks)
              (is (= actual sample))
              (do (is (= actual (:sum sample)))
                  (is (= (mapv #(get {-1 1 1 2 2 1} % 0) xs)
                         (vec (:degrees sample))))))
            (is (not (contains? (last (:observations @ledger)) :degrees))))
          (is (= method (:access offer) (:method fact)))
          (is (== (double oracle) (double actual)))
          (is (= (assoc expected :degree-draws (count xs)) (:work fact)))
          (when (= method :batch)
            (is (= 9 (:batch-native-calls
                       (acq/degree-work method 256 (:runs offer)
                                        (:keys offer))))))))
      (testing "the same sample agrees on every applicable reader"
        (let [rows (tuples repeats)]
          (doseq [access [:batch :cursor :scalar]]
            (let [offer (assoc (prepare rows) :access access :rows rows)]
              (is (= 320.0 (:sum (degree/read-prepared
                                   db :k 0 offer false))))))))
      (testing "mixed keys decline and signed overflow cannot prove a range"
        (is (nil? (prepare (tuples [1 true 2]))))
        (is (= :scalar (:access (prepare (tuples [Long/MAX_VALUE
                                                   Long/MIN_VALUE])))))))))

(deftest prepared-batches-use-the-same-permutation
  (let [entries (tuples (range 128))
        draw    (fn [sizes]
                  (binding [u/*reservoir-sampling-seed* 396]
                    (let [pick (degree/batch-draw entries)]
                      (into [] (mapcat #(pick %1 %2)
                                       (reductions + 0 sizes) sizes)))))
        sample  (draw [32 32 64])]
    (is (= (set entries) (set sample)))
    (is (= 128 (count sample)))
    (is (= (draw [128]) sample))
    (is (= (draw [32]) (subvec sample 0 32)))))

(deftest unavailable-batch-preserves-prior
  (let [seen    (atom [])
        reports (atom [])
        price   (fn [v] {:indexed v :hash 10})
        opts    {:size 100 :prior 2 :limit 64 :mode :full
                 :prepare! (fn [start n]
                             (swap! seen conj [start n])
                             {:method :degrees :access :cursor
                              :positions n :runs 2 :rows :private})}
        read!   (fn [offer start]
                  (is (= :private (:rows offer)))
                  (is (zero? (long start)))
                  nil)
        result  (acquisition/search price read! opts #(swap! reports conj %))]
    (is (= 200 result))
    (is (= [[0 32]] @seen))
    (is (= :unavailable (:reason (first @reports))))
    (is (not (contains? (get-in @reports [0 :offers 0]) :rows)))
    (is (= [0 0] (mapv :draws @reports)))))

(deftest replay-without-storage-and-retry-lowering
  (binding [c/hash-join-min-input-size 0]
    (let [prev   (plan/->Plan
                   [(plan/map->InitStep
                      {:out '[?p] :cols '[?p] :strata '[#{?p}]})]
                   1 100 0)
          base   (plan/->Plan
                   [(plan/map->InitStep
                      {:attr :owner :vars '[?t ?p] :cols '[?t #{:owner ?p}]})]
                   1 100 0)
          link   '{:type :_ref :attr :owner :tgt ?t}
          price  (#'enumeration/pair-pricer prev link 0 base '#{?t})
          pair   (price 100)
          output '[?p ?t]
          bind   #(enumeration/materialize nil prev '?p output %)
          stale  (assoc (:indexed pair) :index 1)]
      (is (= #{:indexed :hash} (set (keys pair))))
      (is (= pair (price 100)))
      (let [replay (fn [order]
                     (let [costs (fn [v]
                                   (let [plans (price v)]
                                     (into (array-map)
                                           (map #(vector % (:cost (plans %))))
                                           order)))]
                       (acquisition/decision costs 100 nil [])))]
        (is (= (replay [:hash :indexed]) (replay [:indexed :hash]))))
      (is (nil? (bind stale)))
      (let [expected (bind (:hash pair))
            retry    #(bind (assoc stale ::enumeration/fallback %))]
        (binding [evidence/*trace* (atom {:work {} :observations []})]
          (is (= expected (retry (:hash pair))))
          (is (= {:join-bindings 2 :join-retries 1 :failed-join-bindings 1}
                 (:work @evidence/*trace*)))
          (is (nil? (bind stale)))
          (is (nil? (retry stale)))
          (is (= expected (bind (:hash pair))))
          (is (= {:join-bindings 6 :join-retries 2 :failed-join-bindings 4}
                 (:work @evidence/*trace*))))))))

(deftest two-table-query-buys-only-useful-degrees
  (let [schema {:owner {:db/valueType :db.type/ref}
                :score {:db/valueType :db.type/long}}
        form   '[:find ?o ?t :where [?o :score ?s] [?t :owner ?o]]
        n      1300
        rows   (mapv (fn [i] {:db/id i :score i :owner (inc (long (mod i 5)))})
                     (range 1 (inc n)))
        oracle (into #{} (map (juxt :owner :db/id)) rows)]
    (with-open [^Closeable conn
                (d/create-conn nil schema {:wal? false :cache-limit 0})]
      (d/transact! conn rows)
      (binding [c/hash-join-min-input-size          0
                c/magic-cost-hash-join-output-tuple 0.0
                c/magic-cost-hash-join-output-cell  0.0
                u/*reservoir-sampling-seed*         396
                q/*cache?*                         false]
        (testing "the opt-in reference buys real evidence on this join"
          (doseq [mode [nil :fixed :adaptive]
                  :let [profile {:fanout-model :reference :refinement mode
                                 :seed 42 :plan 1 :unit 1
                                 :cursor [0 2.5] :scalar [0 1] :batch [0 1 1]
                                 :posting 1 :ranks 2 :flat 1}]]
            (binding [c/magic-cost-hash-join 0.6]
              (pricing/call-with-prices profile :free
                (fn []
                  (let [plan   (d/explain {:evidence? true} form @conn)
                        facts  (get-in plan [:evidence :observations])
                        steps  (mapcat :decisions facts)
                        offers (mapcat :offers steps)]
                    (is (= :beta-negative-binomial (:model (first offers))))
                    (is (= :degrees (:action (first steps))) (pr-str steps))
                    (is (= :empirical (:model (second offers))))
                    (is (= 32 (:retained (second offers))))
                    (is (= oracle (set (d/q form @conn))))))))))
        (doseq [[cost mode draws] [[0.0 nil 0]
                                   [1.0 nil 0]
                                   [0.6 nil 32]
                                   [0.6 :by-method 32]
                                   [0.6 :skip 0]
                                   [0.6 :full c/init-exec-size-threshold]]]
          (binding [c/magic-cost-hash-join cost]
            (let [view (if mode
                         (evidence/with-acquisition-policy
                           @conn mode #(when (= :degrees (:quantity %)) mode))
                         @conn)
                  plan (d/explain {:evidence? true} form view)
                  fact (some #(when (:decisions %) %)
                             (get-in plan [:evidence :observations]))
                  end  (peek (:decisions fact))
                  work (:work fact)
                  paid (count (:observations fact))]
              (is (= :execute (:action end)))
              (is (= :distinct-producer-keys (:bound-source end)))
              (is (= 1 (get-in plan [:evidence :work :join-decisions])))
              ;; The fixed forward scan competes with both reverse kernels.
              (let [start (:incumbent (first (:decisions fact)))]
                (is (= {:decisions 1 :purchases paid
                        :switches (if (= start (:incumbent end)) 0 1)}
                       (get-in plan [:evidence :searches :join-order]))))
              (is (= paid (:join-probes work) (:join-repricings work)))
              (when (= 32 draws)
                (let [offer (get-in fact [:decisions 0 :offers 0])]
                  (is (= :cursor (:access offer)))
                  (is (= (= :by-method mode)
                         (= (:method-cost offer) (:cost offer))))))
              (is (= 2 (:join-final-prices work)))
              (is (= (* 2 paid) (:join-plan-repricings work)))
              (is (<= (* 2 (inc paid)) (:join-plan-prices work)))
              (is (= (:join-offers work) (:join-prepared-offers work)))
              (is (pos? (:join-prepared-offers work)))
              (when (= 32 draws)
                (is (= [:hash :indexed] (mapv :incumbent (:decisions fact)))))
              (is (= draws (:draws end)))
              (is (= (:degree-preparations work) (min 6 (inc paid))))
              (doseq [[step observation] (map vector (:decisions fact)
                                              (:observations fact))]
                (let [offer (some #(when (= (:method %) (:action step)) %)
                                  (:offers step))]
                  (is (= (:method observation) (:access offer)))
                  (is (= (:work observation) (:work offer)))
                  (is (not (contains? offer :rows)))))
              (is (= draws (get-in fact [:work :degree-draws] 0)))
              (is (= draws (reduce + (map :n (:observations fact)))))
              (is (= oracle (set (d/q form view)))))))))))

(deftest value-of-switching-orders
  (let [price (fn [v] {:indexed (+ 100 (* 5 (long v))) :hash 9000})
        probe {:method :degrees :cost 10
               :outcomes (fn [] [[0.5 0] [0.5 200]])}
        best  (fn [fixed]
                (acquisition/decision #(assoc (price %) :rival fixed)
                                      100 [0 200] [probe]))]
    (is (= :settled (:reason (acquisition/decision
                               price 100 [0 200] [probe]))))
    (is (= :degrees (:action (best 650))))
    (is (= 225.0 (get-in (best 650) [:offers 0 :expected-saving])))
    (is (= :rival (:incumbent (best 550))))
    (is (= :degrees (:action (best 550))))
    (is (= :settled (:reason (best 95))))))

(deftest both-sides-compete-before-either-reader-runs
  (doseq [order [[:a :b] [:b :a]]]
    (let [draws (atom [])
          side  (fn [id]
                  {:size 10000 :limit 256 :prior 1
                   :price (fn [^long v]
                            {:indexed (if (= id :a) (+ 9000 v) (* 2 v))
                             :hash 100000})
                   :read! (fn [offer start]
                            (swap! draws conj [id start (:positions offer)])
                            0)})
          sizes (acquisition/search-orders (mapv side order))]
      ;; Both observations have value initially. A near-zero result on
      ;; B makes its rival too expensive even at zero visits.
      (is (= [[:b 0 32]] @draws))
      (is (= {:a 10000 :b 304} (zipmap order sizes))))))

(deftest ledger-matches-reader-and-pricer-calls
  (with-open [^Closeable conn
              (d/create-conn nil {:owner {:db/valueType :db.type/ref}})]
    (let [ids (range 1 33)]
      (d/transact! conn (mapv #(hash-map :db/id % :owner %) ids))
      (doseq [mode [:skip :full]]
        (binding [evidence/*trace* (atom {:observations [] :work {}})]
          (let [prices (atom [])
                reads  (atom [])
                price  (fn [v]
                         (swap! prices conj v)
                         {:indexed {:cost v :result-size v}
                          :hash {:cost 32 :result-size v}})
                target (plan/map->InitStep {:attr :owner :mcount 32})
                input  (#'enumeration/order-input
                         @conn {:source '?x :previous {:size 32}
                                :link '{:type :_ref :attr :owner :tgt ?y}
                                :base {:size 32 :steps [target]}
                                :attr :owner :index 0
                                :sample (tuples ids) :reprice price})
                read!  (fn [offer start]
                         (swap! reads conj [start (:positions offer)])
                         ((:read! input) offer start))
                order  (assoc input :mode mode :read! read!)
                [v]    (acquisition/search-orders [order])
                calls  (count @prices)
                _      (#'enumeration/finish-order order v)
                work   (:work @evidence/*trace*)]
            (is (= (if (= :skip mode) [] [[0 32]]) @reads))
            (is (= (count @reads) (:join-probes work)))
            (is (= 1 (:degree-preparations work)))
            (is (= 32 (:degree-prepared-positions work)))
            (is (= (if (= :skip mode) 0 2) (:boundary-ranks work 0)))
            (is (= (* 2 calls) (:join-plan-prices work)))
            (is (= (inc calls) (count @prices)))
            (is (= 2 (:join-final-prices work)))))))))

(deftest deferred-offers-are-prepared-once
  (let [run (fn [n]
              (let [trace  (atom {:work {} :observations (vec (repeat n {}))
                                  :omitted 0})
                    seen   (atom [])
                    ledger (acq/join-context {})
                    steps  (atom [])
                    side   {:size 100000 :limit 32 :prior 1 :mode :full
                            :price (fn [v] {:indexed v :hash 100000})
                            :read! (fn [offer _]
                                     (swap! seen conj (:positions offer))
                                     (:positions offer))}
                    read!  (fn [offer start]
                             (let [n ((:read! side) offer start)]
                               (acq/observe! ledger {:n n} {:degree-draws n})
                               n))
                    a      (assoc side :report! #(swap! steps conj %)
                                  :read! read!)]
                (binding [evidence/*trace* trace]
                  (acquisition/search-orders [side a])
                  (evidence/trace-native-join!
                    (assoc @ledger :decisions @steps)
                    [100000 100000] nil))
                (is (= [32 32] @seen))
                (is (= [:defer :degrees :execute] (mapv :action @steps)))
                @trace))
        full (run 0)
        cut  (run 256)]
    (is (= 1 (:omitted cut)))
    (is (= (:work full) (:work cut)))
    (is (= {:degree-lookups 0 :degree-draws 32
            :join-prepared-offers 1 :join-offers 2
            :join-evaluations 4 :join-probes 1}
           (:work full)))))

(deftest reverse-degree-can-change-the-driving-table
  (let [schema {:owner {:db/valueType :db.type/ref}
                :score {:db/valueType :db.type/long}}
        people (mapv (fn [i] {:db/id i :score i}) (range 1 1801))
        orders (mapv (fn [i] {:db/id i :owner (if (= i 2001) 1 1900)})
                     (range 2001 3201))
        query  '[:find ?o ?t :where [?o :score ?s] [?t :owner ?o]]]
    (with-open [^Closeable conn
                (d/create-conn nil schema {:wal? false :cache-limit 0})]
      (d/transact! conn (into people orders))
      (binding [c/hash-join-min-input-size  Long/MAX_VALUE
                u/*reservoir-sampling-seed* 396
                q/*cache?*                  false]
        (doseq [[mode winner n] [[:skip :rival 0] [:native :indexed 32]
                                 [:full :indexed 1000]]]
          (let [view (if (= mode :native)
                       @conn
                       (evidence/with-acquisition-policy
                         @conn mode #(when (= :degrees (:quantity %)) mode)))
                info (d/explain {:run? true :evidence? true} query view)
                join (some #(when (:decisions %) %)
                           (get-in info [:evidence :observations]))
                end  (peek (:decisions join))]
            (is (= #{[1 2001]} (set (:result info))))
            (is (= '?t (:rival-source join)))
            (is (= #{:indexed :rival} (set (keys (:costs end)))))
            (is (= :rival (:incumbent (first (:decisions join)))))
            (is (= winner (:incumbent end)))
            (is (= (if (= mode :skip) 0 1)
                   (get-in info [:evidence :searches :join-order :switches])))
            (is (= {2 1} (get-in info [:evidence :component-sizes])))
            (is (= n (:draws end)))
            (is (= (get-in end [:costs winner])
                   (:cost (peek (get-in info [:plan '$ 0])))))))))))

(deftest equality-shares-only-unrestricted-pair-counts
  (let [schema {:a {:db/valueType :db.type/long}
                :b {:db/valueType :db.type/long}
                :keep {:db/valueType :db.type/boolean}}
        n      2400
        rows   (mapv (fn [^long i] {:db/id i :a i :b (quot i 2) :keep (odd? i)})
                     (range 1 (inc n)))
        query  '[:find ?a ?b :where [?a :a ?k] [?b :b ?k]]
        full   (fn [r] (when (= :degrees (:quantity r)) :full))]
    (with-open [^Closeable conn
                (d/create-conn nil schema {:wal? false :cache-limit 0})]
      (d/transact! conn rows)
      (binding [c/hash-join-min-input-size  0
                u/*reservoir-sampling-seed* 396
                q/*cache?*                  false]
        (testing "both driving orders keep every requested witness"
          (let [form   '[:find ?k :with ?a ?b :where]
                a      '[?a :a ?k]
                b      '[?b :b ?k]
                view   (evidence/with-acquisition-policy @conn :all full)
                counts (frequencies (map (comp vector :b) (rest rows)))]
            (doseq [clauses [[a b] [b a]]]
              (let [info (d/explain {:run? true :evidence? true}
                                    (into form clauses) view)
                    join (some :shared-visits-from
                               (get-in info [:evidence :observations]))]
                (is (= '?a join))
                (is (= counts (frequencies (:result info))))))))
        (doseq [filtered? [false true]]
          (let [form   (cond-> query filtered? (conj '[?a :keep true]))
                view   (evidence/with-acquisition-policy @conn :all full)
                report (d/explain {:run? true :evidence? true} form view)
                facts  (filter #(= :join-rows (:quantity %))
                               (get-in report [:evidence :observations]))
                shared (filter :shared-visits-from facts)
                work   (get-in report [:evidence :work])
                oracle (into #{}
                             (keep (fn [{:keys [b] :db/keys [id]}]
                                     (when (and (pos? (long b))
                                                (or (not filtered?) (odd? b)))
                                       [b id])))
                             rows)]
            (is (= oracle (set (:result report))))
            (is (= 2 (count facts)))
            (is (= 1 (get-in report [:evidence :searches :join-order
                                     :decisions])))
            (is (= (:join-probes work)
                   (get-in report [:evidence :searches :join-order
                                   :purchases])))
            (is (= (:join-probes work)
                   (reduce + (map (comp count :observations) facts))))
            (is (= (* (if filtered? 1 2) (long (:join-probes work)))
                   (:join-repricings work)))
            (is (= (* 2 (long (:join-repricings work)))
                   (:join-plan-repricings work)))
            (is (= (if filtered? 0 1) (count shared)))
            (if filtered?
              (is (every? :decisions facts))
              (do (is (apply = (map :visits facts)))
                  (is (= 1000 (get-in report [:evidence :work
                                               :degree-draws])))))))))))

(deftest replay-binds-only-offered-continuations
  (let [schema {:a {:db/valueType :db.type/long}
                :b {:db/valueType :db.type/long}}
        rows   (mapv (fn [^long i] {:db/id i :a i :b (quot i 2)})
                     (range 1 2401))
        query  '[:find ?k :with ?a ?b :where [?a :a ?k] [?b :b ?k]]
        paths  '[[?a :hash] [?a :indexed] [?b :hash] [?b :indexed]]
        counts (frequencies (map (comp vector :b) (rest rows)))]
    (with-open [^Closeable conn
                (d/create-conn nil schema {:wal? false :cache-limit 0})]
      (d/transact! conn rows)
      (binding [c/hash-join-min-input-size  0
                u/*reservoir-sampling-seed* 396
                q/*cache?*                  false]
        (let [run (fn [id events]
                    (let [pick (fn [event value]
                                 (swap! events conj [event value])
                                 (when (= :offered event) id))]
                      (pricing/call-with-prices
                        {:unit 1 :cursor [3 2] :scalar [5 4] :batch [7 3 1]
                         :posting 9 :ranks 10 :flat 3 :plan 1
                         :replay-join pick}
                        :shared
                        #(d/explain {:run? true} query @conn))))]
          (doseq [id paths]
            (let [events (atom [])
                  info   (run id events)]
              (is (= [[:offered paths] [:bound id]] @events))
              (is (= counts (frequencies (:result info))))))
          (is (thrown-with-msg? clojure.lang.ExceptionInfo
                                #"Unavailable join continuation"
                                (run '[?a :semi] (atom [])))))))))

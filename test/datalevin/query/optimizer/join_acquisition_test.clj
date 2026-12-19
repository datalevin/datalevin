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
        (let [rows    (tuples xs)
              ledger  (acq/join-context {})
              measure (acq/degree-reader ledger @conn rows :k 0)
              offer   (span xs)]
          (is (= method (:method offer)))
          (is (= total (measure offer 0)))
          (is (= (count xs) (get-in @ledger [:work :degree-draws])))
          (is (= :sample (get-in @ledger [:observations 0 :kind])))))
      (testing "splitting a draw preserves its order and misses"
        (let [xs   (vec (range -21 54))
              rows (tuples xs)
              run  (fn [ends]
                     (binding [u/*reservoir-sampling-seed* 42]
                       (let [read! (degree/batch-reader @conn rows :k 0 nil)]
                         (mapv read! (cons 0 ends) ends))))
              [a b c] (run [32 64 75])
              partial-sum (+ (double (:sum a)) (double (:sum b)))]
          (is (= 4.0 (+ partial-sum (double (:sum c)))))
          (is (= a (first (run [32]))))
          (is (= (:sum (first (run [64]))) partial-sum))
          (is (= xs (mapv #(aget ^objects % 0) rows))))))))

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
      (binding [evidence/*trace* (atom {:work {} :observations []})]
        (is (= (bind (:hash pair))
               (bind (assoc stale ::enumeration/fallback (:hash pair)))))
        (is (= 1 (get-in @evidence/*trace* [:work :failed-join-bindings])))))))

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
        (doseq [[cost mode draws] [[0.0 nil 0]
                                   [1.0 nil 0]
                                   [0.6 nil 32]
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
                  end  (peek (:decisions fact))]
              (is (= :execute (:action end)))
              (is (= :distinct-producer-keys (:bound-source end)))
              (is (= 1 (get-in plan [:evidence :work :join-decisions])))
              (when (= 32 draws)
                (is (= [:hash :indexed] (mapv :incumbent (:decisions fact)))))
              (is (= draws (:draws end)))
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
                oracle (into #{}
                             (keep (fn [{:keys [b] :db/keys [id]}]
                                     (when (and (pos? (long b))
                                                (or (not filtered?) (odd? b)))
                                       [b id])))
                             rows)]
            (is (= oracle (set (:result report))))
            (is (= 2 (count facts)))
            (is (= (if filtered? 0 1) (count shared)))
            (if filtered?
              (is (every? :decisions facts))
              (do (is (apply = (map :visits facts)))
                  (is (= 1000 (get-in report [:evidence :work
                                               :degree-draws])))))))))))

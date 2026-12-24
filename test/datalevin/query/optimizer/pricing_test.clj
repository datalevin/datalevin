(ns datalevin.query.optimizer.pricing-test
  (:require
   [clojure.test :refer [deftest is testing use-fixtures]]
   [datalevin.core :as d]
   [datalevin.query.optimizer.estimates :as est]
   [datalevin.query.optimizer.evidence :as evidence]
   [datalevin.query.optimizer.existence-placement :as placement]
   [datalevin.query.optimizer.join-acquisition :as acquisition]
   [datalevin.query.optimizer.pricing :as pricing]
   [datalevin.test.core :refer [db-fixture]])
  (:import
   [java.io Closeable]))

(use-fixtures :each db-fixture)

(def ^:private rates
  {:unit 1 :cursor [3 2] :scalar [5 4] :batch [7 3 1]
   :posting 9 :ranks 10 :flat 3 :plan 1})

(deftest pricing-runs-bypass-ordinary-query-results
  (let [schema {:x {:db/valueType :db.type/long}
                :y {:db/valueType :db.type/ref}}
        form   '[:find ?e ?v ?b :where [?e :x ?v] [?b :y ?e]]
        calls  (atom 0)]
    (with-open [^Closeable conn (d/create-conn nil schema {:cache-limit 512})]
      (d/transact! conn [{:db/id 1 :x 3} {:db/id 2 :y 1}])
      (let [db   (evidence/with-estimator
                   @conn :observe (fn [_] (swap! calls inc) nil))
            read (d/prepare-q db form)
            run  #(d/q form db)
            plan (fn [execute]
                   (reset! calls 0)
                   (is (= #{[1 3 2]} (execute)))
                   @calls)]
        (testing "a pricing run leaves the ordinary result cache cold"
          (is (pos? (plan #(pricing/call-with-prices rates :shared run))))
          (is (pos? (plan run))))
        (testing "a prepared replay bypasses a warm result and preserves it"
          (is (pos? (plan #(pricing/call-with-prices rates :shared
                                                     (fn [] (read []))))))
          (is (zero? (plan run))))))))

(deftest matched-rates
  (let [work  {:degree-lookups 4}
        offer {:method :degrees :access :cursor :positions 4 :work work
               :population :left :offset 0 :draw [1 3 5 7]}
        key   (pricing/measurement-key :fixture offer)
        run   #(pricing/call-with-prices
                 (assoc rates :replay-id :fixture :measured {key 14}) %
                 (fn []
                   (let [q (pricing/degree-cost :cursor work nil)]
                     (is (== q (est/estimate-link-cost 4 0) 11))
                     (is (== 21 (pricing/degree-cost :scalar work nil)))
                     (is (== 22 (pricing/degree-cost
                                  :batch {:batch-keys 4} 3)))
                     (pricing/quote offer q 2 2))))
        rows  (mapv run [:shared :flat :free :measured])]
    (is (= [11.0 12.0 0.0 14.0] (mapv :q rows)))
    (is (every? #(= 2.0 (:r %)) rows))
    (is (every? #(= 4.0 (:e %)) rows))
    (is (thrown? clojure.lang.ExceptionInfo
                 (pricing/call-with-prices
                   (assoc rates :measured {}) :measured
                   #(pricing/quote offer 11 2 2))))
    (is (thrown? clojure.lang.ExceptionInfo
                 (pricing/call-with-prices
                   (assoc rates :plan Double/NaN) :free identity)))))

(deftest evaluation-is-sunk-only-after-the-screen
  (let [price (fn [v] {:indexed (* (double v) 10) :hash 5})
        run   (fn [cost e]
                (acquisition/decision
                  price 0 [0 1]
                  [{:method :degrees :cost cost :e e
                    :outcomes (fn [] [[0.5 0] [0.5 1]])}]))]
    (testing "the maximum possible saving ties q + r + e"
      (let [quote (get-in (run 2 3) [:offers 0])]
        (is (= :too-expensive (:reason quote)))
        (is (nil? (:evaluations quote)))))
    (testing "only q and r are subtracted from the expected saving"
      (is (= 0.5 (get-in (run 2 2) [:offers 0 :net])))
      (is (= :degrees (:action (run 2 2))))
      (is (= :execute (:action (run 2.5 2)))))))

(deftest counted-interval-is-about-prefix-witnesses
  (let [a    {:fixed 100.0 :remaining 0.0}
        b    {:fixed 50.0 :remaining 100.0 :quote {:positions 32 :cost 1}}
        run  (fn [cut]
               (pricing/call-with-prices
                 rates :shared
                 #(acquisition/search-prefixes
                    [a (assoc b :counted-cut cut)] (constantly {:pass 0.0}))))
        full (run nil)
        high (run {:rows 6000 :left 6000 :right 1})]
    (is (= 1 (count (:trials full))))
    (is (= 1 (get-in full [:trials 0 :choices 1 :offers 0 :affected-plans])))
    (is (= 32.0 (get-in full [:trials 0 :choices 1 :offers 0 :e])))
    (is (empty? (:trials high)))
    (is (= 0 (:winner high)))
    (is (= :settled (get-in high [:choices 1 :reason])))
    (is (= full (run {:rows 20 :left 21 :right 1})))
    (is (= 1 (:winner (run {:rows 20 :left 0 :right 20}))))))

(deftest measured-prices-are-scoped-to-the-acquisition
  (let [offer   {:method :degrees :access :cursor :positions 2
                 :work {:degree-lookups 2} :population {:attr :a}
                 :offset 0 :draw [11 21]}
        other   (assoc offer :population {:attr :b})
        times   {(pricing/measurement-key :warm offer) 5
                 (pricing/measurement-key :warm other) 17}
        measure (fn [id input]
                  (pricing/call-with-prices
                    (assoc rates :replay-id id :measured times) :measured
                    #(:q (pricing/quote input 10 2 1))))]
    (is (= 5.0 (measure :warm offer)))
    (is (= 17.0 (measure :warm other)))
    (doseq [[id input] [[:first offer]
                        [:warm (assoc offer :offset 2)]
                        [:warm (assoc offer :draw [21 11])]
                        [:warm (dissoc offer :population)]]]
      (is (thrown-with-msg? clojure.lang.ExceptionInfo #"Missing measured"
                            (measure id input))))))

(deftest capped-outcome-reuses-the-current-price
  (let [reports (atom [])
        calls   (atom [])
        order   {:size 100 :limit 32 :prior 0.1 :ceiling {:visits 10}
                 :price (fn [v]
                          (swap! calls conj v)
                          {:indexed v :hash 6})
                 :read! (constantly 0)
                 :report! #(swap! reports conj %)}]
    (pricing/call-with-prices
      (assoc rates :plan 1.25) :free #(acquisition/search-orders [order]))
    (let [choice (first @reports)
          offer  (first (:offers choice))]
      (is (= :degrees (:action choice)))
      (is (= 1 (:evaluations offer)))
      (is (= 2.5 (:e offer) (:r offer)))
      (is (= [10 0 1 1] @calls))
      (is (< 4.59 (double (:expected-saving offer)) 4.60)))))

(deftest shared-prefix-subtracts-counters-missing-from-both-branches
  (pricing/call-with-prices
    rates :shared
    (fn []
      (let [plan   [{:size 2 :steps [{:sample [1 2]}]}]
            quote  (#'placement/prefix-quote plan 0 nil)
            branch {:site 0 :plan plan
                    :quote (update quote :work dissoc :predicate-tests)}
            shared (#'placement/share-prefix [branch branch])
            work   (get-in shared [0 :quote :work])]
        (is (= -2 (:predicate-tests work)))
        (is (= 2 (:consumed-rows work)))))))

(deftest asymmetric-shared-check
  (pricing/call-with-prices
    (assoc rates :plan 0.01) :shared
    (fn []
      (let [plan   [{:size 32 :steps [{:sample (vec (range 32))}]}]
            quote  (#'placement/prefix-quote plan 0 nil)
            plain  {:fixed 100 :remaining 100 :late 2 :early []
                    :site 0 :plan plan :quote quote}
            keyed  (assoc plain
                          :remaining 200 :check-expansions [1.0]
                          :early [{:site 1 :fixed 100 :scalar-tail 20
                                   :check-tail 0 :joint-tail 180}]
                          :quote (assoc quote :check? true :cost 5))
            oracle (reduce + 0.0
                           (for [k (range 33)
                                 l (range (inc k))
                                 :let [p (/ (inc k) 34.0)
                                       q (/ (inc l) (+ 2.0 k))]]
                             (/ (* p (max 0.0 (- 80.0 (* 180.0 q))))
                                (* 33.0 (inc k)))))]
        (doseq [[orders i] [[[plain keyed] 1] [[keyed plain] 0]]]
          (let [shared (#'placement/share-prefix orders)
                scalar {:pass 0.25}
                both   (assoc scalar :check-pass 0.25 :joint-pass 0.0625)
                trial  (if (zero? (long i))
                         (assoc both :other scalar)
                         (assoc scalar :other both))
                result (acquisition/search-prefixes
                         shared (constantly trial))
                choice (get-in result [:trials 0 :choices 0])
                offer  (first (:offers choice))
                final  (first (:choices result))]
            (is (= [i 1] (:incumbent final)))
            (is (= {[(bit-xor 1 (long i)) :prefix] 125.0
                    [i :prefix] 150.0 [i 1] 116.25}
                   (:costs final)))
            (is (= :sample-prefix (:action choice)))
            (is (= 3 (:affected-plans offer)))
            (is (= 66 (:evaluations offer)))
            (is (< (Math/abs (- (double oracle)
                                (double (:expected-saving offer))))
                   1e-9))))))))

(deftest clipped-prefix-points-keep-their-probability
  (let [branch {:fixed 0.0 :remaining 1000.0
                :counted-cut {:rows 4 :left 0 :right 1}
                :quote {:positions 32 :cost 0.1}}
        expected (reduce + 0.0
                         (for [k (range 33)
                               :let [p (min 0.75 (/ (inc k) 34.0))]]
                           (/ (max 0.0 (- (* 1000.0 p) 700.0)) 33)))
        choice   (pricing/call-with-prices
                   rates :shared
                   #(acquisition/search-prefixes
                      [branch {:fixed 700.0 :remaining 0.0}]
                      (constantly {:pass 0.8})))
        offer    (get-in choice [:trials 0 :choices 0 :offers 0])]
    ;; 25 interior points, less the cached midpoint, plus one upper cap.
    (is (= 25 (:evaluations offer)))
    (is (= 25.0 (:e offer)))
    (is (< (Math/abs (- (double expected) (double (:expected-saving offer))))
           1e-9))))

(deftest online-controls
  (let [run (fn [policy]
              (let [seen (atom [])
                    read (fn [offer offset]
                           (swap! seen conj [offset (:positions offer)])
                           (:positions offer))
                    opts {:size 100 :limit 256 :prior 3.0}
                    cost (fn [v] {:indexed v :hash 320})]
                (pricing/call-with-prices
                  (merge rates policy) :shared
                  (fn []
                    (let [visits (acquisition/search cost read opts nil)]
                      [visits @seen])))))]
    (is (= [300 []] (run {:control :none})))
    (is (= [300 [[0 256]]] (run {:control :pre-deo})))
    (is (= [107 [[0 32]]] (run {:control :fixed-batch :sample-size 32})))
    (is (= [101 [[0 256]]] (run {:control :fixed-batch :sample-size 1000})))
    (let [gate {:control :risk-batch :sample-size 32}]
      (is (= [300 []] (run (assoc gate :threshold 0.05))))
      (is (= [107 [[0 32]]] (run (assoc gate :threshold 0.1)))))
    (doseq [policy [{:control :unknown}
                    {:control :risk-batch :sample-size 32}
                    {:control :fixed-batch :sample-size 0}
                    {:control :none :refinement :adaptive}]]
      (is (thrown? clojure.lang.ExceptionInfo (run policy))))))

(deftest fixed-prefix-and-bounds
  (let [run (fn [control]
              (pricing/call-with-prices
                (assoc rates :control control :sample-size 32) :shared
                #(acquisition/search-prefixes
                   [{:fixed 1.0 :remaining 0.0}
                    {:fixed 2.0 :remaining 10.0
                     :quote {:positions 32 :cost 1.0}}]
                   (constantly {:pass 0.1}))))]
    (is (empty? (:trials (run :bounds-batch))))
    (is (empty? (:trials (run :pre-deo))))
    (is (= 1 (count (:trials (run :fixed-batch)))))))

(deftest uncounted-degree-quote
  (doseq [[plain? method] [[true :scalar] [false :ranks]]]
    (let [seen (atom [])
          opts {:size 100 :limit 32 :prior 1.0
                :prepare! (fn [_ n]
                            {:method :degrees :positions n :access :ranks
                             :keys n :runs n :rows [:draw]})}]
      (pricing/call-with-prices
        (assoc rates :uncounted? plain? :control :fixed-batch :sample-size 32)
        :shared
        #(acquisition/search
           (fn [v] {:indexed v :hash 100})
           (fn [offer _]
             (swap! seen conj [(:access offer) (:rows offer)])
             nil)
           opts nil))
      (is (= [[method [:draw]]] @seen)))))

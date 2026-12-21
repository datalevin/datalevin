(ns datalevin.query.optimizer.refinement-test
  (:require
   [clojure.test :refer [deftest is]]
   [datalevin.query.optimizer.join-acquisition :as join]
   [datalevin.query.optimizer.pricing :as pricing]
   [datalevin.query.optimizer.refinement :as ref]))

(deftest competing-offers
  (doseq [[intervals expected bound]
          [[[] nil 0]
           [[[-1 1]] nil 1]
           [[[-1 2]] 0 1]
           [[[1 11] [5 6]] 0 5]
           [[[5 6] [1 11]] 1 5]
           [[[2 3] [3 3]] 1 0]
           [[[4 5] [4 5]] 0 1]
           [[[-3 -2] [-1 0]] nil 0]]]
    (let [{:keys [winner regret]} (ref/select intervals)]
      (is (= expected winner))
      (is (== (double bound) (double regret)))))
  (let [pairs (for [a (range -2 3) b (range a 3)] [a b])]
    (doseq [x pairs y pairs z pairs]
      (let [offers [x y z]
            all    (conj offers [0 0])
            losses (mapv (fn [i]
                           (let [lo (long (first (all i)))
                                 hs (map second (assoc all i [lo lo]))]
                             (- (long (apply max hs)) lo)))
                         (range 4))
            {:keys [winner regret]} (ref/select offers)]
        (is (== (double regret) (long (apply min losses))
                (long (losses (or winner 3)))))))))

(defn- finite-offer [mode price incumbent points affine? cost rate calls]
  (ref/start {:cost cost :r rate}
             (fn [x] (swap! calls conj x) (price x))
             incumbent {} 1e10 mode {:affine? affine? :points points}))

(defn- truth ^double [price points ^double cost]
  (reduce (fn [^double s [x p]]
            (let [{:keys [a b]} (price x)]
              (+ s (* (double p) (max 0.0 (- (double a) (double b)))))))
          (- cost) points))

(defn- includes? [[lo hi] x]
  (<= (- (double lo) 1e-8) (double x) (+ (double hi) 1e-8)))

(deftest finite-loss-never-exceeds-regret
  ;; Each prefix is affine. The second family rounds prices and caps
  ;; output, so interpolating these plans would be unsound.
  (doseq [mode [:fixed :adaptive]
          n [2 7 33 105 256]
          rate [0.0 0.01 2.0]
          cost [0.0 1.0 4.0 20.0]]
    (let [points (mapv (fn [i]
                         [(/ (double i) (long n))
                          (/ (* 2.0 (inc (long i)))
                             (* (long n) (inc (long n))))])
                       (range n))
          a      (fn [x] {:a (* 100.0 (double x)) :b 75.0})
          b      (fn [x] {:a (min 80 (long (* 120.0 (double x))))
                          :b (+ 15 (long (* 75.0 (double x))))})
          actual [(truth a points cost) (truth b points cost) 0.0]
          calls  [(atom []) (atom [])]
          result (ref/resolve-offers
                   [(finite-offer mode a :a points true cost rate (calls 0))
                    (finite-offer mode b :a points false cost rate (calls 1))]
                   mode)
          loss   (- (double (apply max actual))
                    (double (actual (or (:winner result) 2))))]
      (is (<= loss (+ (double (:regret result)) 1e-8)))
      (doseq [i [0 1]]
        (let [offer ((:offers result) i)
              seen  @(calls i)]
          (is (includes? (:net-interval offer) (actual i)))
          (is (<= (count seen) ref/point-limit))
          (is (= (count seen) (count (set seen)) (:evaluations offer)))
          (is (== (* (double rate) (count seen)) (double (:e offer))))
          (is (not (contains? offer ::ref/state))))))))

(deftest stop-when-evaluation-cannot-pay
  (let [run (fn [rate cost]
              (let [price #(hash-map :a (* 100.0 (double %)) :b 90)
                    cells (mapv #(vector (/ (double %) 100) (/ 1.0 101))
                                (range 101))]
                (ref/resolve-offers
                  [(finite-offer :adaptive price :a cells true cost rate
                                 (atom []))]
                  :adaptive)))
        cheap (run 0.0 2.0)
        dear  (run 3.0 2.0)]
    (is (pos? (long (:splits cheap))))
    (is (nil? (:winner cheap)))
    (is (zero? (double (:regret cheap))))
    (is (zero? (long (:splits dear))))
    (is (pos? (double (:regret dear))))
    (is (= 0 (:winner dear)))
    (is (zero? (long (:splits (run 0.0 10.0)))))))

(deftest evaluation-budget
  (let [points (mapv #(vector % (/ 1.0 1024)) (range 1024))
        price  #(hash-map :a % :b %)
        calls  (atom [])
        result (ref/resolve-offers
                 [(finite-offer :adaptive price :a points false 0.1 0.0 calls)]
                 :adaptive)]
    (is (= ref/point-limit (count @calls)))
    (is (pos? (double (:regret result))))))

(def profile
  {:unit 1 :cursor [0 1] :scalar [0 1] :batch [0 1 1]
   :posting 1 :ranks 2 :flat 1 :plan 0.01 :fanout-model :reference})

(defn- compare-search [run]
  (let [full (run nil)
        net  (mapv #(double (get-in % [:offers 0 :net] 0.0)) full)]
    (doseq [mode [:fixed :adaptive]]
      (let [out    (run mode)
            pick   (first (keep-indexed
                            #(when (#{:sample-prefix :degrees} (:action %2))
                               %1)
                            out))
            loss   (- (double (apply max 0.0 net))
                      (double (if pick (net pick) 0.0)))
            regret (get-in out [0 :refinement :regret])]
        (is (<= loss (+ 1e-8 (double regret))))
        (doseq [[choice expected] (map vector out net)]
          (let [offer (first (:offers choice))]
            (is (<= (long (:evaluations offer 0)) ref/point-limit))
            (is (not-any? fn? (vals offer)))
            (when-let [interval (:net-interval offer)]
              (is (includes? interval expected)))))))))

(deftest competing-prefixes
  (doseq [n [32 128 300]
          cost [0.1 8.0 50.0 110.0]]
    (let [quote  {:positions n :cost cost}
          orders [{:fixed 0.0 :remaining 1000.0 :quote quote}
                  {:fixed 45.0 :remaining 950.0 :quote quote}]]
      (compare-search
        (fn [mode]
          (let [result (pricing/call-with-prices
                         (assoc profile :refinement mode :prefix-cells? true)
                         :shared
                         #(join/search-prefixes
                            orders (constantly {:reason :sample-budget})))]
            (or (get-in result [:trials 0 :choices]) (:choices result))))))))

(deftest competing-capped-orders
  (doseq [cap [3000 20000]
          cost [0.01 3.0 7.0]]
    (compare-search
      (fn [mode]
        (let [choices (atom [])
              order   (fn [base]
                        {:size 1000 :prior 1.0 :limit 32
                         :ceiling {:visits cap :source :test}
                         :price (fn [v] {:indexed (+ (long base) (long v))
                                         :hash 1850})
                         :read! (constantly nil)
                         :report! #(swap! choices conj %)})
              orders  (mapv order [0 100])]
          (pricing/call-with-prices
            (assoc profile :refinement mode :scalar [0 cost]) :shared
            #(join/search-orders orders))
          ;; Each attempt reports the chosen side followed by its rival.
          (vec (sort-by #(get-in % [:costs :indexed]) (take 2 @choices))))))))

(deftest reject-unbounded-rounded-offer
  (let [reports (atom [])
        order   {:size 1000 :prior 1.0 :limit 32
                 :price (fn [v] {:indexed v :hash 1800})
                 :read! (fn [& _] (throw (AssertionError. "unbounded")))
                 :report! #(swap! reports conj %)}]
    (pricing/call-with-prices
      (assoc profile :refinement :adaptive) :free
      #(join/search-orders [order]))
    (is (= :execute (:action (first @reports))))
    (is (= :no-bound (get-in @reports [0 :offers 0 :reason])))))

(deftest shared-prefix-with-a-second-cap
  ;; With a tighter cut on the other schedule, its price has a kink.
  ;; The two endpoint prices alone cannot justify an affine bound.
  (compare-search
    (fn [mode]
      (let [orders [{:fixed 0.0 :remaining 1000.0
                     :quote {:positions 256 :cost 3.0 :shared? true}}
                    {:fixed 60.0 :remaining 930.0
                     :counted-cut {:rows 10 :left 0 :right 3}}]
            out    (pricing/call-with-prices
                     (assoc profile :refinement mode) :shared
                     #(join/search-prefixes
                        orders (constantly {:reason :sample-budget})))]
        (or (get-in out [:trials 0 :choices]) (:choices out))))))

(deftest nonzero-tail-is-included-in-the-bound
  (doseq [mode [:fixed :adaptive]]
    (let [reports (atom [])
          order   {:size 3300 :prior 1.0 :limit 32
                   :price (fn [v] {:indexed v :hash 99700})
                   :ceiling {:visits 200000}
                   :read! (constantly nil)
                   :report! #(swap! reports conj %)}
          ;; E[(K-996)+ - (K-1999)+] times 100, under Beta(2,1).
          exact   (* 105600.0 (- (/ 1.0 1029) (/ 1.0 2032)))]
      (pricing/call-with-prices (assoc profile :refinement mode) :free
        #(join/search-orders [order]))
      (let [offer (get-in @reports [0 :offers 0])]
        (is (pos? (double (:omitted-saving-bound offer))))
        (is (includes? (:saving-interval offer) exact))
        (is (<= (long (:evaluations offer)) ref/point-limit))))))

(deftest resampled-rounded-visits
  ;; Compare the identical 4096 bootstrap totals after a paid first batch.
  (let [run (fn [mode]
              (let [reports (atom [])
                    order   {:size 10000 :prior 1.0 :limit 64
                             :ceiling {:visits 400000}
                             :price (fn [v] {:indexed v :hash 110000})
                             :read! (fn [_ offset]
                                      (when (zero? (long offset))
                                        {:sum 496.0
                                         :degrees (long-array (range 32))}))
                             :report! #(swap! reports conj %)}]
                (pricing/call-with-prices
                  (assoc profile :refinement mode :plan 0.0 :seed 2027) :free
                  #(join/search-orders [order]))
                (get-in @reports [1 :offers 0])))
        full (run nil)]
    (is (> (long (:evaluations full)) ref/point-limit))
    (doseq [mode [:fixed :adaptive]]
      (let [offer (run mode)]
        (is (= :empirical (:model offer)))
        (is (= 2027 (:seed offer)))
        (is (<= (long (:evaluations offer)) ref/point-limit))
        (is (includes? (:net-interval offer) (:net full)))))))

(deftest shared-scalar-clips-each-order-independently
  ;; The cut fixes the first price at 250. The same raw observation
  ;; still moves the other price below 250 on eight of 33 outcomes.
  (doseq [mode [nil :fixed :adaptive]
          n [32 256]]
    (let [orders [{:fixed 250.0 :remaining 1000.0
                   :counted-cut {:rows 10 :left 0 :right 10}
                   :quote {:positions n :cost 1.0 :shared? true}}
                  {:fixed 0.0 :remaining 1000.0}]
          out    (pricing/call-with-prices
                   (assoc profile :plan 0.0 :refinement mode) :shared
                   #(join/search-prefixes
                      orders (constantly {:pass 0.1 :other {:pass 0.1}})))
          choice (get-in out [:trials 0 :choices 0])
          offer  (first (:offers choice))
          exact  (/ (reduce + (for [k (range (inc n))]
                                (max 0 (- 250 (* 1000 (/ (inc k) (+ n 2)))))))
                    (inc n))]
      (is (= :sample-prefix (:action choice)))
      (is (= 1 (:winner out)))
      (when offer
        (is (includes? (or (:saving-interval offer)
                           (repeat 2 (:expected-saving offer))) exact))))))

(deftest exact-fanout-reuses-screening-prices
  (doseq [mode [:fixed :adaptive]]
    (let [calls   (atom [])
          reports (atom [])
          order   {:size 33 :prior 1.0 :limit 32 :ceiling {:visits 40}
                   :price (fn [v]
                            (swap! calls conj v)
                            {:indexed v :hash 35})
                   :read! (constantly nil)
                   :report! #(swap! reports conj %)}]
      (pricing/call-with-prices (assoc profile :refinement mode) :free
        #(join/search-orders [order]))
      (let [offer (get-in @reports [0 :offers 0])]
        ;; 1..40 excluding the current 33 and the screened high 40.
        (is (= 38 (:evaluations offer)))
        (is (= (* 38 (:r offer)) (:e offer)))
        (is (= 41 (count @calls) (count (set @calls))))))))

(deftest exact-prefix-reuses-screened-cut
  (doseq [mode [:fixed :adaptive]]
    (let [work   (volatile! {})
          orders [{:fixed 0.0 :remaining 1000.0 :price-work work
                   :counted-cut {:rows 4 :left 0 :right 1}
                   :quote {:positions 32 :cost 0.1}}
                  {:fixed 700.0 :remaining 0.0}]
          out    (pricing/call-with-prices (assoc profile :refinement mode)
                   :shared
                   #(join/search-prefixes
                      orders (constantly {:reason :sample-budget})))
          offer  (get-in out [:trials 0 :choices 0 :offers 0])
          exact  (/ (reduce + (for [k (range 33)]
                                (max 0 (- (min 750 (* 1000 (/ (inc k) 34)))
                                          700))))
                    33)]
      ;; The upper endpoint is a single screened price for eight outcomes.
      (is (= 24 (:evaluations offer)))
      (is (= 27 (:prefix-plan-prices @work)))
      (is (= (* 24 (:r offer)) (:e offer)))
      (is (includes? (repeat 2 (:expected-saving offer)) exact)))))

(ns datalevin.query.optimizer.prediction-test
  (:require
   [clojure.test :refer [deftest is testing]]
   [datalevin.query.optimizer.join-acquisition :as join]
   [datalevin.query.optimizer.prediction :as pred]
   [datalevin.query.optimizer.pricing :as pricing]))

(defn- near? [a b]
  (< (Math/abs (- (double a) (double b))) 1e-9))

(deftest rare-tail
  (let [plans {:index [(/ 1000.0 33) (/ 1000.0 33)]
               :hash [(/ 997000.0 33) 0.0]}
        run   #(pred/affine-reference plans :index 32 1.0 %)
        exact (/ 32000.0 1029)
        early (run 32)
        tie   (run 996)]
    (is (< (double (:tail-mass tie)) 0.001))
    (is (near? (:tail-mass tie) (/ (* 32 33) (* 1028 1029))))
    (is (near? exact (:expected-saving tie)))
    (is (near? exact (:moment-bound tie)))
    (is (near? exact (:expected-saving (run 4096))))
    (is (zero? (double (:expected-saving early))))
    (is (<= exact (double (:omitted-saving-bound early))))
    (is (nil? (pred/affine-reference (assoc plans :hash [2 -1])
                                    :index 32 1.0 10)))
    (is (nil? (pred/tail 32 Double/POSITIVE_INFINITY 10)))
    (is (nil? (pred/tail 32 Double/MAX_VALUE 10)))))

(deftest predictive-moments
  (doseq [mu [0.0 0.25 1.0 20.0]
          b  [1 8 32]
          t  [1 32 100]]
    (let [p     (fn [k] {:index (inc (long k)) :zero 0})
          first (pred/first-batch p :index b mu t 1e8 nil)]
      (is (near? (inc (* (long b) (double mu)))
                 (+ (double (:expected-saving first))
                    (double (:tail-mass first))
                    (double (:tail-moment first))))))))

(deftest covariance-and-shrinkage
  (let [cost (fn [[a b]] {:index (* (double a) (double b)) :hash 0.5})
        run  #(pred/finite cost :index 0.25 %)]
    (is (= {:ideal-saving 0.125 :expected-saving 0.125 :incumbent-gap 0.0}
           (run (for [i [0 1] j [0 1]] [0.25 [i j]]))))
    (is (= {:ideal-saving 0.0 :expected-saving 0.25 :incumbent-gap -0.25}
           (run [[0.5 [0 0]] [0.5 [1 1]]]))))
  (let [history [0 0 2 6]
        cost    (fn [k] {:index (/ (+ 9.0 (double k)) 9) :hash 2.0})
        support (for [a history b history c history d history]
                  [(/ 1.0 256) (+ (long a) (long b) (long c) (long d))])
        exact   (pred/finite cost :index 1.8 support)
        sample  #(pred/empirical cost :index 1.8 history 4 % pred/resamples)]
    (is (near? (/ -4.0 45) (:incumbent-gap exact)))
    (is (= (sample 42) (sample 42)))
    (doseq [seed [42 2027]]
      (let [result (sample seed)]
        (is (= seed (:seed result)))
        (is (= (* 4 pred/resamples) (:draws result)))
        (is (< (Math/abs (- (double (:expected-saving exact))
                            (double (:expected-saving result))))
               (* 5.0 (double (:standard-error result)))))
        (is (near? (:ideal-saving result)
                   (+ (double (:incumbent-gap result))
                      (double (:expected-saving result)))))))))

(def rates
  {:unit 1 :cursor [3 2] :scalar [5 4] :batch [7 3 1]
   :posting 9 :ranks 10 :flat 3 :plan 1 :seed 2027})

(deftest reference-policy
  (let [history (long-array (take 32 (cycle [0 0 0 8])))
        run
        (fn [profile keep?]
          (let [report (atom [])
                order  {:size 1000 :prior 1.0 :limit 64
                        :price (fn [v] {:indexed v :hash 2000})
                        :read! (fn [offer _]
                                 (if (and keep? (:retain-degrees? offer))
                                   {:sum 64.0 :degrees history}
                                   64.0))
                        :report! #(swap! report conj %)}]
            (pricing/call-with-prices profile :free
              #(join/search-orders [order]))
            (mapv (comp first :offers) @report)))
        profile (assoc rates :fanout-model :reference)
        [a b]   (run profile true)]
    (is (= :beta-negative-binomial (:model a)))
    (is (= :empirical (:model b)))
    (is (= 32 (:retained b)))
    (is (= 2027 (:seed b)))
    (is (< 0 (long (:evaluations b)) pred/resamples))
    (is (== (double (:e b)) (* (long (:evaluations b)) (double (:r b)))))
    (is (= :no-model (:reason (second (run profile false)))))
    (is (nil? (:model (first (run rates true)))))
    (testing "bounded shuffled prefix retains zeros"
      (is (= pred/history-limit
             (count (pred/retain (vec (repeat 1020 1)) history)))))))

(deftest count-distinct-prices-before-repricing
  (let [run (fn [plan]
              (let [calls   (atom [])
                    reports (atom [])
                    order   {:size 33 :limit 32 :prior 1.0
                             :ceiling {:visits 10}
                             :price (fn [v]
                                      (swap! calls conj v)
                                      {:indexed v :hash 6})
                             :read! (constantly nil)
                             :report! #(swap! reports conj %)}
                    profile (assoc rates :fanout-model :reference :plan plan)]
                (pricing/call-with-prices profile :free
                  #(join/search-orders [order]))
                [(get-in @reports [0 :offers 0]) @calls]))
        [screen calls] (run 1)
        [pass priced]  (run 0.01)]
    ;; The high endpoint reuses the incumbent before screening.
    (is (= [10 0] calls))
    (is (= :too-expensive (:reason screen)))
    (is (= 9 (:points screen)))
    (is (nil? (:evaluations screen)))
    (is (= 9 (:evaluations pass)))
    (is (= (into [10 0] (range 1 10)) priced))
    (is (zero? (double (:omitted-saving-bound pass))))
    (is (apply = (:saving-interval pass)))
    (is (near? (:net pass) (first (:net-interval pass))))))

(deftest repeated-posting-is-one-random-degree
  (let [predict (pred/predictor identity 1.0 0 1 32 (long-array [32]) nil 42)
        price   (fn [v] {:indexed v :hash 1.0})
        offer   (predict price :indexed (price 1.0) nil
                         Double/POSITIVE_INFINITY)
        result  ((:evaluate offer))
        oracle  (pred/first-batch
                  (fn [k] (price (/ (+ 1.0 (* 32 (long k))) 33)))
                  :indexed 1 1.0 pred/cutoff Double/POSITIVE_INFINITY nil)]
    (is (= (dec pred/cutoff) (:points offer)))
    (is (near? (:expected-saving result) (:expected-saving oracle)))
    (is (near? (:tail-mass result) (:tail-mass oracle)))
    (is (= Double/POSITIVE_INFINITY (:omitted-saving-bound result)))))

(deftest zero-prior-has-no-hypothetical-prices
  (let [predict (pred/predictor identity 0.0 0 1 32 nil nil 42)
        price   (fn [_] (throw (AssertionError. "unreachable degree")))
        offer   (predict price :indexed {:indexed 0 :hash 2000} nil
                         Double/POSITIVE_INFINITY)
        result  ((:evaluate offer))]
    (is (zero? (:points offer)))
    (is (= 1 (:outcomes result)))
    (is (= [0.0 0.0] (:saving-interval result)))))

(deftest round-after-adding-observed-totals
  ;; At zero new hits, reconstructing (56 + 1.1) from the mean makes
  ;; ceil(1300 * 57.1 / 65) jump from 1142 to 1143 and erases the gain.
  (let [reports (atom [])
        profile (assoc rates :fanout-model :reference :seed 42 :plan 0.01)
        order   {:size 1300 :limit 64 :prior 1.1
                 :price (fn [v] {:indexed v :hash 1143})
                 :read! (fn [_ offset]
                          (if (zero? offset)
                            {:sum 56.0
                             :degrees (long-array (cons 56 (repeat 31 0)))}
                            {:sum 0.0 :degrees (long-array 32)}))
                 :report! #(swap! reports conj %)}
        final   (pricing/call-with-prices profile :free
                  #(join/search-orders [order]))]
    (is (= [1142] final))
    (is (= :degrees (get-in @reports [1 :action])))
    (is (near? (/ 1526.0 4096)
               (get-in @reports [1 :offers 0 :expected-saving])))))

(deftest repeated-keys-in-a-drawn-batch
  (let [reports (atom [])
        rows    (mapv #(object-array [nil %]) (concat (repeat 16 1)
                                                       (repeat 16 2)))
        batch   {:method :degrees :access :cursor :keys 2 :runs 2
                 :positions 32 :rows rows}
        order   {:size 1000 :prior 1.0 :limit 32 :index 1
                 :price (fn [v] {:indexed v :hash (max 2000 (- v 1000))})
                 :prepare! (fn [_ _] batch)
                 :read! (constantly nil)
                 :report! #(swap! reports conj %)}
        profile (assoc rates :fanout-model :reference :cursor [85 1]
                       :plan 0.01)]
    (pricing/call-with-prices profile :shared #(join/search-orders [order]))
    (let [offer (get-in @reports [0 :offers 0])]
      ;; Two degrees scaled by 16. Beyond 7 the saving stays at 1000.
      (is (= :degrees (get-in @reports [0 :action])))
      (is (near? 87.02 (:cost offer)))
      (is (near? (/ 559.0 6) (+ (:expected-saving offer)
                                (* 1000 (:tail-mass offer)))))
      (is (not (contains? offer :multiplicities))))))

(deftest unequal-multiplicities
  (testing "enumerate degrees a and b under Beta(2,1) with a + 2b < 16"
    (let [mass (#'pred/weighted-mass (long-array [1 2]) 1.0 16)
          pmf  (fn [d] (/ 12.0 (reduce * (range (inc d) (+ 5 d)))))
          exact (for [s (range 16)]
                  (reduce + (for [b (range (inc (quot s 2)))]
                              (pmf (- s b)))))]
      (is (every? true? (map near? exact mass)))
      (is (near? (- 1.0 (reduce + exact)) (aget mass 16)))
      (is (near? (- 3.0 (reduce + (map * (range) exact))) (aget mass 17)))))
  (testing "the visit cap prices the remaining tail exactly once"
    (let [calls   (atom [])
          visits  #(min 17 (Math/round (* 4.0 (double %))))
          predict (pred/predictor visits 1.0 0 1 3 (long-array [1 2]) nil 42)
          price   (fn [v] (swap! calls conj v) {:indexed v :hash 4})
          offer   (predict price :indexed {:indexed 4 :hash 4} [0 17] 13)
          result  ((:evaluate offer))]
      (is (= 16 (:points offer) (count @calls)))
      (is (= (remove #{4} (range 1 18)) @calls))
      (is (zero? (:omitted-saving-bound result)))
      ;; E[(K-3)+] = E[(3-K)+] as E[K] = 3. Remove E[(K-16)+].
      (is (near? (- (+ (* 3 0.5) (* 2 0.1) (/ 2.0 15))
                    (- (:tail-moment result) (* 16 (:tail-mass result))))
                 (:expected-saving result)))))
  (testing "bootstrap draws once per key and preserves support gaps"
    (let [calls   (atom [])
          predict (pred/predictor identity 1.0 1 3 4 (long-array [1 3])
                                  [0 1] 42)
          price   (fn [v] (swap! calls conj v) {:indexed v :hash 0.5})
          offer   (predict price :hash {:indexed (/ 2.0 3) :hash 0.5}
                           nil Double/POSITIVE_INFINITY)]
      (is (empty? @calls))
      ((:evaluate offer))
      (is (= 4 (:points offer)))
      (is (= (mapv #(/ % 7.0) [2 3 5 6]) @calls))
      (is (= (* 2 pred/resamples) (:draws offer))))))

;;
;; Copyright (c) Huahai Yang. All rights reserved.
;; The use and distribution terms for this software are covered by the
;; Eclipse Public License 2.0 (https://opensource.org/license/epl-2-0)
;; which can be found in the file LICENSE at the root of this distribution.
;; By using this software in any fashion, you are agreeing to be bound by
;; the terms of this license.
;; You must not remove this notice, or any other, from this software.
;;
(ns ^:no-doc datalevin.query.optimizer.prediction
  "Reference fanout predictions for acquisition experiments. Each outcome
  reprices the incumbent and its alternatives under the same observation."
  (:require
   [datalevin.timeout :as timeout])
  (:import
   [java.util SplittableRandom]))

(set! *warn-on-reflection* true)
(set! *unchecked-math* :warn-on-boxed)

(def ^:const cutoff 1024)
(def ^:const history-limit 1024)
(def ^:const resamples 4096)
(def ^:private ^:const batch-mask 31)
(def ^:private ^:const sample-mask 63)

(defn updated-mean
  "Add observed totals before the prior, exactly as for a paid batch.
  Reconstructing the numerator from a rounded mean can change a ceil."
  ^double [^double prior ^double sum ^long weight]
  (/ (+ prior sum) weight))

(defn- survival
  "Probability of at least t failures before b successes, mixing the
  success probability over Beta(a, beta). Sum the first b beta-binomial
  counts in b+t-1 trials. Positive terms avoid subtracting nearly equal
  numbers in the far tail. The two shapes needed here are a=2 and a=1."
  ^double [^long b ^long a ^double beta ^long t]
  (if (<= t 0)
    1.0
    (let [n  (dec (+ b t))
          p0 (loop [i 0
                    p 1.0]
               (if (< i a)
                 (recur (inc i) (* p (/ (+ beta i) (+ beta n i))))
                 p))]
      (loop [j     0
             p     (double p0)
             total 0.0]
        (if (= j (dec b))
          (+ total p)
          (recur (inc j)
                 (* p (/ (- n j) (+ beta (- n j 1)))
                    (/ (double (+ a j)) (inc j)))
                 (+ total p)))))))

(defn tail
  "Tail probability and unnormalized first moment for Beta(2, mu).
  Size bias shifts (b,2,mu) to (b+1,1,mu+1) and adds one failure."
  [^long b ^double mu ^long t]
  (when (and (pos? b)
             (<= 0.0 mu)
             (Double/isFinite (* b mu)))
    {:mass (survival b 2 mu t)
     :moment (* b mu (survival (inc b) 1 (inc mu) (dec t)))}))

(defn- first-mass ^double [^long b ^double mu]
  (loop [i 0
         p 1.0]
    (if (< i b)
      (recur (inc i) (* p (/ (+ 2.0 i) (+ 2.0 mu i))))
      p)))

(defn- cheapest ^double [prices]
  (reduce-kv (fn [^double best _ v] (min best (double v)))
             Double/POSITIVE_INFINITY prices))

(defn- values-at [price incumbent k]
  (let [prices (price k)
        keep   (double (get prices incumbent))]
    [keep (- keep (cheapest prices))]))

(defn first-batch
  "Integrate K < t. A certified uniform saving ceiling bounds the rest.
  A tail evaluator may settle the remainder analytically. Omitted saving
  concerns quadrature under this model, never predictive accuracy."
  [price incumbent b mu t ceiling settle]
  (let [b  (long b)
        mu (double mu)
        t  (if (zero? mu) (min 1 (long t)) (long t))]
    (when-let [{:keys [mass moment] :as rest} (tail b mu t)]
      (let [p0 (first-mass b mu)]
        ;; A subnormal start loses relative precision on every later term.
        (when (>= p0 Double/MIN_NORMAL)
          (loop [k     0
                 p     p0
                 total 0.0]
            (timeout/check-every! k sample-mask (timeout/assert-time-left))
            (if (< k t)
              (let [[_ gain] (values-at price incumbent k)]
                (recur (inc k)
                       (* p (/ (double (+ b k)) (inc k))
                          (/ (+ mu k) (+ 2.0 mu b k)))
                       (+ total (* p (double gain)))))
              (let [exact   (when (and settle (pos? (double mass)))
                              (settle rest))
                    lower   (+ total (double (or exact 0.0)))
                    omitted (if (or exact (zero? (double mass)))
                              0.0
                              (* (double mass) (max 0.0 (double ceiling))))]
                {:model :beta-negative-binomial :outcomes t
                 :tail-mass mass :tail-moment moment
                 :expected-saving lower :omitted-saving-bound omitted
                 :saving-interval [lower (+ lower omitted)]}))))))))

(defn affine-reference
  "Plans are [intercept slope] in K. Use a first-moment bound only for
  nondecreasing prices. If the winner at t has minimum slope it wins
  the entire tail, so integration there is exact."
  [plans incumbent b mu t]
  (when (every? (fn [[a c]]
                  (and (Double/isFinite (double a))
                       (Double/isFinite (double c))
                       (<= 0.0 (double c))))
                (vals plans))
    (let [price (fn [^long k]
                  (update-vals plans
                               (fn [[a c]] (+ (double a) (* k (double c))))))
          at    (price t)
          best  (cheapest at)
          slope (fn [i] (double (second (get plans i))))
          flat  (reduce min (map slope (keys plans)))
          [a c] (get plans incumbent)
          win   (some (fn [[i v]]
                        (when (and (== best (double v))
                                   (== (double flat) (double (slope i))))
                          (get plans i)))
                      at)
          settle
          (when win
            (fn [{:keys [mass moment]}]
              (max 0.0 (+ (* (- (double a) (double (first win))) (double mass))
                          (* (- (double c) (double flat)) (double moment))))))]
      (when-let [result (first-batch price incumbent b mu t
                                     Double/POSITIVE_INFINITY settle)]
        (let [bound (max 0.0
                         (+ (* (- (double a) best) (double (:tail-mass result)))
                            (* (double c) (double (:tail-moment result)))))]
          (cond-> (assoc result :moment-bound bound)
            (nil? win)
            (assoc :omitted-saving-bound bound
                   :saving-interval
                   [(:expected-saving result)
                    (+ (double (:expected-saving result)) bound)])))))))

(defn retain
  "Keep a bounded prefix of the shuffled positions, including misses."
  [history ^longs degrees]
  (let [n (min (alength degrees) (- history-limit (count history)))]
    (loop [i   0
           out (or history [])]
      (if (< i n)
        (recur (inc i) (conj out (aget degrees i)))
        out))))

(defn- bootstrap
  "Sort totals so that equal visit counts share one price."
  ^doubles [history b seed size ^longs weights]
  (let [rng     (SplittableRandom. (long seed))
        n       (count history)
        degrees (double-array history)
        b       (long b)
        size    (long size)
        sums    (double-array size)]
    (dotimes [i size]
      (timeout/check-every! i batch-mask (timeout/assert-time-left))
      (aset sums i
            (double
              (loop [j 0
                     s 0.0]
                (if (< j b)
                  (let [x (aget degrees (.nextInt rng n))]
                    (recur (inc j) (+ s (if weights (* x (aget weights j)) x))))
                  s)))))
    (java.util.Arrays/sort sums)
    sums))

(defn- integrate-sample [price incumbent now ^doubles sums]
  (let [size (alength sums)]
    (loop [i    0
           mean 0.0
           m2   0.0
           keep 0.0]
      (timeout/check-every! i sample-mask (timeout/assert-time-left))
      (if (< i size)
        (let [[cost gain] (values-at price incumbent (aget sums i))
              delta       (- (double gain) mean)
              next-mean   (+ mean (/ delta (inc i)))]
          (recur (inc i) next-mean (+ m2 (* delta (- (double gain) next-mean)))
                 (+ keep (double cost))))
        (let [gap (- (double now) (/ keep size))]
          {:expected-saving mean :incumbent-gap gap
           :ideal-saving (+ mean gap)
           :standard-error (Math/sqrt (/ m2 (* size (dec size))))})))))

(defn- sample-info [history b seed size]
  {:model :empirical :seed seed :resamples size :retained (count history)
   :draws (* (long b) (long size))})

(defn empirical
  "Bootstrap a sum over b positions. The standard error measures
  Monte Carlo variation only."
  [price incumbent now history b seed size]
  (let [sums (bootstrap history b seed size nil)]
    (merge (sample-info history b seed size)
           (integrate-sample price incumbent now sums))))

(defn- extend-compositions!
  "Conditioned on d failures, all compositions across i keys are equally
  likely. The last key has positive degree with probability d/(d+i-1).
  Remove one failure there, or remove the key. Update in descending
  order, pooling the tail mass and its first moment in the last slots."
  [^doubles prev ^doubles row d i w lo hi]
  (let [w    (long w)
        t    (- (alength row) 2)
        p    (/ (double d) (+ (long d) (dec (long i))))
        q    (- 1.0 p)
        mass (aget row t)]
    (aset row (inc t) (+ (* q (aget prev (inc t)))
                         (* p (+ (aget row (inc t)) (* w mass)))))
    (aset row t (+ (* q (aget prev t)) (* p mass)))
    (loop [s (long hi)]
      (when (>= s (long lo))
        (let [k (+ s w)
              a (* p (aget row s))]
          (if (< k t)
            (aset row k (+ a (* q (aget prev k))))
            (do (aset row t (+ a (aget row t)))
                (aset row (inc t) (+ (* k a) (aget row (inc t))))))
          (recur (dec s)))))
    ;; The first w slots have no contribution from a positive last key.
    (loop [k (long lo)]
      (when (< k (min t (+ (long lo) w)))
        (aset row k (* q (aget prev k)))
        (recur (inc k))))))

(defn- weighted-mass
  "Distribution of the weighted sum below t, followed by its tail mass
  and tail moment. Mix the conditional compositions with the ordinary
  beta-negative-binomial law of the distinct-key total."
  ^doubles [^longs weights ^double mu ^long t]
  (let [b     (alength weights)
        step  (aget weights 0)
        end   (inc (quot (dec t) step))
        ^objects rows (into-array (repeatedly (inc b) #(double-array (+ t 2))))
        out   (double-array (+ t 2))
        p0    (first-mass b mu)
        tail  (tail b mu end)]
    (when (and tail
               (>= p0 Double/MIN_NORMAL))
      (dotimes [i b] (aset ^doubles (aget rows (inc i)) 0 1.0))
      (aset out 0 p0)
      (aset out t (double (:mass tail)))
      (aset out (inc t) (* (/ (double (areduce weights j s 0
                                        (+ s (aget weights j)))) b)
                           (double (:moment tail))))
      (loop [d 1
             p p0]
        (when (< d end)
          (timeout/check-every! d batch-mask (timeout/assert-time-left))
          (let [lo (* step (dec d))
                p  (* p (/ (double (+ b (dec d))) d)
                      (/ (+ mu (dec d)) (+ 1.0 mu b d)))]
            (dotimes [i b]
              (let [w (aget weights i)]
                (extend-compositions!
                  (aget rows i) (aget rows (inc i)) d (inc i) w lo
                  (min (dec t) (* w (dec d))))))
            (let [^doubles row (aget rows b)]
              (loop [s (* step d)]
                (when (< s (alength out))
                  (aset out s (+ (aget out s) (* p (aget row s))))
                  (recur (inc s)))))
            (recur (inc d) p))))
      out)))

(defn- price-count
  "Count distinct uncached visits. Once exact evaluation is over
  budget the partition determines its own work, so return nil."
  [updated current n ^doubles sums screened limit]
  (let [limit (long (or limit Long/MAX_VALUE))
        n     (long n)]
    (loop [i    0
           prev current
           work 0]
      (cond
        (> work limit) nil
        (= i n) work
        :else
        (let [v (updated (if sums (aget sums i) (double i)))]
          (recur (inc i) v
                 (if (or (= prev v)
                         (= v current)
                         (and screened
                              (contains? screened v)))
                   work
                   (inc work))))))))

(defn- weighted-support
  "Reachable totals below the cutoff. Count prices before computing
  probabilities. Only the available multiplicities matter here."
  ^doubles [weights ^long t settle?]
  (let [seen (boolean-array (inc t))]
    (aset seen 0 true)
    (aset seen t (boolean settle?))
    (doseq [w (distinct (seq weights))]
      (let [w (long w)]
        (loop [i w]
          (when (< i t)
            (when (aget seen (- i w)) (aset seen i true))
            (recur (inc i))))))
    (double-array (filter #(aget seen (int %)) (range (inc t))))))

(defn- weighted-first
  [price incumbent mu weights ^doubles support ceiling settle t]
  (when-let [^doubles mass (weighted-mass weights (double mu) (long t))]
    (let [tail    (aget mass (int t))
          moment  (aget mass (inc (long t)))
          omitted (if (or settle (zero? tail)) 0.0 (* tail (double ceiling)))
          lower   (areduce support i total 0.0
                    (let [k (long (aget support i))
                          [_ gain] (values-at price incumbent k)]
                      (+ total (* (aget mass k) (double gain)))))]
      {:model :beta-negative-binomial
       :outcomes (- (alength support) (if settle 1 0))
       :tail-mass tail :tail-moment moment
       :expected-saving lower :omitted-saving-bound omitted
       :saving-interval [lower (+ (double lower) omitted)]})))

(defn- cap-start
  "A capped weighted sum has a single price beyond this point."
  ^long [updated cap]
  (loop [lo 1
         hi cutoff]
    (if (< lo hi)
      (let [mid (quot (+ lo hi) 2)]
        (if (= cap (updated (double mid)))
          (recur lo mid)
          (recur (inc mid) hi)))
      hi)))

(defn- add-mass [points v ^double p]
  (cond
    (zero? p) points
    (= v (first (peek points)))
    (conj (pop points) [v (+ (double (second (peek points))) p)])
    :else (conj points [v p])))

(defn- degree-cell
  "The probability of a contiguous interval needs only its two survival
  probabilities. A zero right survival includes the entire capped tail."
  [updated b mu start end left right]
  (let [lo    (long start)
        hi    (long end)
        mid   (+ lo (quot (- hi lo) 2))
        split (when (< lo mid)
                (fn []
                  (let [p (survival (long b) 2 (double mu) mid)
                        p (max (double right) (min p (double left)))]
                    [(degree-cell updated b mu lo mid left p)
                     (degree-cell updated b mu mid hi p right)])))]
    {:lo (updated (double lo)) :hi (updated (double (dec hi)))
     :mass (- (double left) (double right)) :children split}))

(defn- batch-support
  "Group only after rounding visits. A saturated tail has one exact
  price. Otherwise retain the entire uncertainty of the omitted mass."
  [updated b mu weights t settle ceiling mode]
  (let [mu (double mu)
        b  (long b)
        t  (long t)
        p0 (first-mass b mu)]
    (when (and (Double/isFinite (* b mu))
               (>= p0 Double/MIN_NORMAL)
               (or settle (Double/isFinite (double ceiling))))
      (let [^doubles mass (when weights (weighted-mass weights mu t))
            rest (if mass (aget mass t) (double (:mass (tail b mu t))))
            info {:tail-mass rest
                  :residual (if settle 0.0 (* rest (double ceiling)))}]
        (if (and (= mode :adaptive)
                 (nil? weights))
          (assoc info :root (degree-cell updated b mu 0 (if settle (inc t) t)
                                         1.0 (if settle 0.0 rest)))
          (let [out (loop [i   0
                           p   p0
                           out []]
                      (if (< i t)
                        (recur (inc i)
                               (* p (/ (double (+ b i)) (inc i))
                                  (/ (+ mu i) (+ 2.0 mu b i)))
                               (add-mass out (updated (double i))
                                         (if mass (aget mass i) p)))
                        out))]
            (assoc info :points
                   (if settle
                     (add-mass out (updated (double t)) rest)
                     out))))))))

(defn- sample-support [updated ^doubles sums]
  (let [p (/ 1.0 (alength sums))]
    {:points (areduce sums i out []
               (add-mass out (updated (aget sums i)) p))}))

(defn predictor
  "Each distinct key supplies one degree. Sorted multiplicities scale
  those degrees before updating the mean over producer positions. Nil
  weights mean all positions are distinct."
  [visits prior sum weight positions ^longs weights history seed]
  (let [n       (long positions)
        weight  (long weight)
        first?  (= weight 1)
        prior   (double prior)
        sum     (double sum)
        b       (long (if weights (alength weights) n))
        mixed?  (and weights
                     (pos? b)
                     (not= (aget weights 0) (aget weights (dec b))))
        mult    (if (and weights
                         (pos? b)
                         (not mixed?)) (aget weights 0) 1)
        updated (fn [^double k]
                  (visits (updated-mean prior (+ sum (* mult k)) (+ weight n))))
        current (visits (updated-mean prior sum weight))]
    (when (and (or first? (seq history))
               (<= 1 b history-limit))
      (fn [price incumbent now bounds ceiling & [screened limit]]
        (let [last-v (volatile! current)
              last-p (volatile! now)
              reprice
              (fn [k]
                (let [v (updated (double k))]
                  (cond
                    (= v current) now
                    (= v @last-v) @last-p
                    :else
                    (let [costs (or (when screened (get screened v))
                                    (price v))]
                      (vreset! last-v v)
                      (vreset! last-p costs)))))]
          (if first?
            (let [zero-prior? (zero? prior)
                  settle
                  (when (and (not zero-prior?)
                             bounds
                             (= (updated (double cutoff)) (second bounds)))
                    (fn [{:keys [mass]}]
                      (let [[_ gain] (values-at reprice incumbent cutoff)]
                        (* (double mass) (double gain)))))
                  t (if settle
                      (cap-start updated (second bounds))
                      cutoff)
                  count?  (or (nil? limit) settle zero-prior?)
                  ^doubles support
                  (when (and count?
                             mixed?
                             (not zero-prior?))
                    (weighted-support weights t settle))
                  size (cond zero-prior? 1
                             support (alength support)
                             settle (inc t)
                             :else cutoff)]
              {:model :beta-negative-binomial
               :distribution #(batch-support updated b prior
                                             (when mixed? weights)
                                             t settle ceiling %)
               :points (when count?
                         (price-count updated current size support
                                      screened limit))
               :evaluate (if support
                           #(weighted-first reprice incumbent prior weights
                                            support ceiling settle t)
                           #(first-batch reprice incumbent b prior t
                                         ceiling settle))})
            (let [sums (bootstrap history b seed resamples
                                  (when mixed? weights))]
              (assoc (sample-info history b seed resamples)
                     :distribution (fn [_] (sample-support updated sums))
                     :points (price-count updated current resamples sums
                                          screened limit)
                     :evaluate #(integrate-sample
                                  reprice incumbent (get now incumbent)
                                  sums)))))))))

(defn finite
  "Exact reference for finite [probability outcome] pairs. Compute ideal
  and operational savings separately to expose incumbent price drift."
  [price incumbent now outcomes]
  (let [[keep best]
        (reduce (fn [[keep best] [p outcome]]
                  (let [costs (price outcome)
                        p     (double p)]
                    [(+ (double keep) (* p (double (get costs incumbent))))
                     (+ (double best) (* p (cheapest costs)))]))
                [0.0 0.0] outcomes)]
    {:ideal-saving (- (double now) (double best))
     :expected-saving (- (double keep) (double best))
     :incumbent-gap (- (double now) (double keep))}))

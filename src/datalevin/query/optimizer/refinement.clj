;;
;; Copyright (c) Huahai Yang. All rights reserved.
;; The use and distribution terms for this software are covered by the
;; Eclipse Public License 2.0 (https://opensource.org/license/epl-2-0)
;; which can be found in the file LICENSE at the root of this distribution.
;; By using this software in any fashion, you are agreeing to be bound by
;; the terms of this license.
;; You must not remove this notice, or any other, from this software.
;;
(ns ^:no-doc datalevin.query.optimizer.refinement
  "Bound the modeled cost of choosing among optional observations."
  (:require
   [datalevin.timeout :as timeout]))

(set! *warn-on-reflection* true)
(set! *unchecked-math* :warn-on-boxed)

(def ^:const point-limit 100)

(defn select
  "Minimize worst-case regret over net intervals. A nil winner means
  execute. Keep the best two upper endpoints from distinct actions,
  including execution, so an offer never competes with itself."
  [intervals]
  (let [[first-id top runner floor]
        (reduce-kv
          (fn [[id top runner floor] i [lo hi]]
            (let [top   (double top)
                  hi    (double hi)
                  floor (max (double floor) (double lo))]
              (if (> hi top)
                [i hi top floor]
                [id top (max hi (double runner)) floor])))
          [nil 0.0 0.0 0.0] intervals)]
    (reduce-kv
      (fn [best i [lo _]]
        (let [other (double (if (= i first-id) runner top))
              loss  (max 0.0 (- other (double lo)))]
          (if (< loss (double (:regret best)))
            {:winner i :regret loss :floor floor}
            best)))
      {:winner nil :regret top :floor floor} intervals)))

(defn- prices
  "Keep the incumbent and the cheapest alternative separately. Both
  are nondecreasing in visits, even when switching savings are not."
  [incumbent costs]
  [(double (get costs incumbent))
   (reduce-kv (fn [^double best k v]
                (if (= k incumbent) best (min best (double v))))
              Double/POSITIVE_INFINITY costs)])

(defn- saving ^double [[keep alt]]
  (max 0.0 (- (double keep) (double alt))))

(defn- segment
  "Outcomes are sorted [coordinate probability] pairs. Only an affine
  family may use the conditional mean of the coordinate."
  [points affine?]
  (let [lo     (ffirst points)
        hi     (first (peek points))
        mass   (reduce (fn [^double s [_ p]] (+ s (double p))) 0.0 points)
        center (when (and affine?
                          (not= lo hi))
                 (let [sum (reduce (fn [^double s [v p]]
                                     (+ s (* (double v) (double p))))
                                   0.0 points)]
                   (min (double hi)
                        (max (double lo) (/ (double sum) (double mass))))))]
    {:points points :mass mass :lo lo :hi hi :center center}))

(defn- required [cache cells]
  (into #{} (comp (mapcat (juxt :lo :hi :center))
                  (remove nil?)
                  (remove #(contains? cache %))) cells))

(defn- bound-cell
  "For convex saving on a line use Jensen and the secant. For discrete
  monotone plan prices use opposing endpoints, never interpolation."
  [cache {:keys [lo hi mass center] :as cell}]
  (let [a     (cache lo)
        b     (cache hi)
        mass  (double mass)
        lower (cond
                (= lo hi) (saving a)
                center (saving (cache center))
                :else (saving [(first a) (second b)]))
        upper (cond
                (= lo hi) lower
                center
                (let [w (/ (- (double center) (double lo))
                           (- (double hi) (double lo)))]
                  (+ (* (- 1.0 w) (saving a)) (* w (saving b))))
                :else (saving [(first b) (second a)]))
        low   (* mass (double lower))
        high  (* mass (max (double lower) (double upper)))]
    (assoc cell :lower low :upper high :gap (- high low))))

(defn- evaluate
  [{:keys [cache price incumbent cells] :as state} points parts]
  (let [cache (reduce (fn [out v]
                        (assoc out v (prices incumbent (price v))))
                      cache points)]
    (-> state
        (assoc :cache cache :cells (into cells (map #(bound-cell cache %))
                                         parts))
        (update :used + (count points)))))

(defn- bounded-quote
  [{:keys [cost r] :as offer} {:keys [cells used residual] :as state}]
  (let [low  (reduce (fn [^double s c] (+ s (double (:lower c)))) 0.0 cells)
        high (reduce (fn [^double s c] (+ s (double (:upper c))))
                     (double residual) cells)
        net  (- (double low) (double cost))]
    (cond-> (assoc offer ::state state
                   :saving-interval [low high]
                   :net-interval [net (- (double high) (double cost))]
                   :evaluations used :e (* (long used) (double r)))
      (== (double low) (double high))
      (assoc :net net :expected-saving low))))

(defn start
  "Price the initial cell after screening. A fixed partition supplies
  the nonadaptive control. Never substitute a guessed tail ceiling."
  [offer price incumbent known ceiling mode
   {:keys [points affine? residual root] :or {residual 0.0}}]
  (if (and (or root (seq points))
           (Double/isFinite (double residual)))
    (let [cache (update-vals known #(prices incumbent %))
          n     (count points)
          fixed (= mode :fixed)
          width (if fixed
                  (if (<= n point-limit)
                    1
                    (let [m (quot point-limit (if affine? 3 2))]
                      (quot (+ n (dec m)) m)))
                  n)
          parts (if root
                  [root]
                  (mapv #(let [end (min n (+ (long %) (long width)))]
                           (segment (subvec points % end) affine?))
                        (range 0 n width)))
          fresh (required cache parts)
          fee   (* (count fresh) (double (:r offer)))
          state {:cache cache :price price :incumbent incumbent
                 :affine? affine? :cells [] :used 0 :residual residual}]
      (if (<= (double ceiling) (+ (double (:cost offer)) fee))
        (assoc offer :reason :too-expensive :e fee)
        (bounded-quote offer (evaluate state fresh parts))))
    (assoc offer :reason :no-bound)))

(defn- split
  [{:keys [cache affine? used cells]} i]
  (let [{:keys [points children]} (cells i)
        mid   (quot (count points) 2)
        parts (if children
                (children)
                [(segment (subvec points 0 mid) affine?)
                 (segment (subvec points mid) affine?)])
        fresh (required cache parts)]
    (when (<= (+ (long used) (count fresh)) point-limit)
      {:fresh fresh :parts parts :index i})))

(defn- candidate
  [best i {:keys [::state net-interval r]} floor regret]
  (if (and state
           (>= (double (second net-interval)) (double floor)))
    (reduce-kv
      (fn [best j {:keys [gap points children]}]
        (if (and (> (double gap) (double (:gap best 0.0)))
                 (or children (> (count points) 1)))
          (if-let [step (split state j)]
            (if (< (* (count (:fresh step)) (double r)) (double regret))
              (assoc step :offer i :gap gap)
              best)
            best)
          best))
      best (:cells state))
    best))

(defn- refine [offer {:keys [fresh parts index]}]
  (let [state (::state offer)
        cells (:cells state)
        rest  (pop (assoc cells index (peek cells)))]
    (bounded-quote offer (evaluate (assoc state :cells rest) fresh parts))))

(defn resolve-offers
  "Compare all eligible offers jointly. Only the selected split invokes
  the pricer. Strip private functions and cached prices from the result."
  [offers mode]
  (loop [offers offers
         steps  0]
    (timeout/assert-time-left)
    (let [intervals (mapv #(or (:net-interval %) [(:net %) (:net %)]) offers)
          {:keys [floor regret] :as result} (select intervals)
          step (when (and (= mode :adaptive)
                          (pos? (double regret)))
                 (reduce-kv #(candidate %1 %2 %3 floor regret) nil offers))]
      (if step
        (recur (update offers (:offer step) refine step) (inc steps))
        (assoc result :splits steps
               :offers (mapv #(dissoc % ::state) offers))))))

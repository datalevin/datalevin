;;
;; Copyright (c) Huahai Yang. All rights reserved.
;; The use and distribution terms for this software are covered by the
;; Eclipse Public License 2.0 (https://opensource.org/license/epl-2-0)
;; which can be found in the file LICENSE at the root of this distribution.
;; By using this software in any fashion, you are agreeing to be bound by
;; the terms of this license.
;; You must not remove this notice, or any other, from this software.
;;
(ns ^:no-doc datalevin.query.optimizer.join-acquisition
  "One-step value of information for competing join orders and kernels.
  Only the selected action can touch the index."
  (:require
   [datalevin.constants :as c]
   [datalevin.query.optimizer.prediction :as prediction]
   [datalevin.query.optimizer.pricing :as pricing]
   [datalevin.query.optimizer.refinement :as ref]
   [datalevin.query.optimizer.acquisition :as acq]
   [datalevin.query.optimizer.estimates :as est]))

(set! *warn-on-reflection* true)
(set! *unchecked-math* :warn-on-boxed)

(def ^:const initial-batch 32)

(defn- cheaper [costs]
  ;; Prefer the local index or the original late schedule on a tie.
  (if (:indexed costs)
    (reduce (fn [best kind]
              (if (and (contains? costs kind)
                       (neg? (compare (kind costs) (best costs))))
                kind best))
            :indexed [:hash :rival])
    (reduce-kv (fn [best k cost]
                 (if (< (double cost) (double (get costs best))) k best))
               (ffirst costs) costs)))

(defn- saving-limit
  "Use opposing endpoints, since the difference need not be monotone.
  A fixed rival remains a ceiling even without a fanout bound."
  ^double [price bounds incumbent now]
  (cond
    (= 1 (count now)) 0.0
    (or bounds (= incumbent :rival))
    (let [low    (price (or (first bounds) 0))
          rivals (vals (dissoc low incumbent))]
      ;; A rival missing at the lower endpoint may still win elsewhere.
      (if (seq rivals)
        (let [high (if (= incumbent :rival)
                     (:rival now)
                     (get (price (second bounds)) incumbent))]
          (- (double high) (double (reduce min rivals))))
        Double/POSITIVE_INFINITY))
    :else Double/POSITIVE_INFINITY))

(defn- saving
  ^double [costs incumbent]
  (- (double (get costs incumbent)) (double (get costs (cheaper costs)))))

(defn- integrate-outcomes [price incumbent outcomes]
  (let [points (outcomes)]
    {:evaluations (count points)
     :expected-saving
     (reduce (fn [^double total [p v]]
               (+ total (* (double p) (saving (price v) incumbent))))
             0.0 points)}))

(defn- reference-quote
  "Screen distinct hypothetical prices before calling the plan pricer."
  [offer ceiling {:keys [points evaluate] :as model}]
  (let [cost  (double (:cost offer))
        e     (* (long points) (double (:r offer)))
        quote (merge offer (dissoc model :evaluate :distribution)
                     {:e e})
        net   #(- (double %) cost)]
    (if (<= (double ceiling) (+ cost e))
      (assoc quote :reason :too-expensive)
      (if-let [result (evaluate)]
        (cond-> (merge quote result {:evaluations points
                                     :net (net (:expected-saving result))})
          (:saving-interval result)
          (assoc :net-interval (mapv net (:saving-interval result))))
        (assoc quote :reason :no-model)))))

(defn- refinement-mode []
  (when-let [profile pricing/*profile*]
    (#{:adaptive :fixed} (:refinement profile))))

(defn- predict-quote
  [offer model price incumbent known ceiling mode]
  (if (some? (:points model))
    (reference-quote offer ceiling model)
    (let [dist ((:distribution model) mode)
          info (dissoc model :evaluate :distribution :points)]
      (ref/start (assoc (merge offer info)
                        :tail-mass (:tail-mass dist)
                        :omitted-saving-bound (:residual dist))
                 price incumbent known ceiling mode dist))))

(defn- price-offers
  "Price observations, including inconclusive outcomes, against keeping
  the incumbent under the same outcomes. Costs are monotone in visits,
  but their difference need not be. Only a proven interval can screen
  offers before considering the predictive model."
  [price visits bounds offers mode]
  (let [now       (price visits)
        incumbent (cheaper now)
        known     (when mode (volatile! {visits now}))
        endpoint  (if mode
                    (fn [v]
                      (or (get @known v)
                          (let [costs (price v)]
                            (vswap! known assoc v costs)
                            costs)))
                    price)
        control   (:control pricing/*profile*)
        ceiling   (if (and (seq offers)
                           (or (nil? control)
                               (= control :bounds-batch)))
                    (saving-limit endpoint bounds incumbent now)
                    0.0)
        evaluate
        (fn [{:keys [outcomes integrate predict cells cost] :as offer}]
          (let [screened (when mode @known)
                offer    (dissoc offer :outcomes :integrate :predict :cells)]
            (cond
              (<= ceiling 0.0) (assoc offer :reason :settled)
              (<= ceiling (+ (double cost) (double (:e offer 0.0))))
              (assoc offer :reason :too-expensive)
              cells
              (ref/start offer price incumbent screened ceiling mode (cells))
              predict
              (let [model (predict price incumbent now bounds ceiling
                                   screened (when mode ref/point-limit))]
                (predict-quote offer model price incumbent screened
                               ceiling mode))
              (and mode
                   integrate
                   (> (* 2 (inc (long (:positions offer)))) ref/point-limit))
              (assoc offer :reason :point-limit)
              (not (or outcomes integrate)) (assoc offer :reason :no-model)
              :else
              (let [result (cond
                             integrate (integrate price incumbent)
                             (and screened
                                  (:points offer))
                             (assoc (integrate-outcomes
                                      #(or (get screened %) (price %))
                                      incumbent outcomes)
                                    :evaluations (:points offer))
                             :else
                             (integrate-outcomes price incumbent outcomes))]
                (assoc (merge offer result)
                       :net (- (double (:expected-saving result))
                               (double cost)))))))
        quotes    (when-not control (mapv evaluate offers))
        best      (reduce
                    (fn [best quote]
                      (if (> (double (or (:net quote) 0.0))
                             (double (or (:net best) 0.0)))
                        quote best))
                    nil quotes)]
    (if control
      (pricing/control-decision now incumbent offers ceiling bounds)
      (cond-> {:incumbent incumbent :cost (get now incumbent) :costs now
               :offers quotes :action (or (:method best) :execute)}
        bounds (assoc :bounds bounds)
        (and bounds
             (seq offers)) (assoc :saving-limit (max 0.0 ceiling))
        (nil? best)
        (assoc :reason (if (seq offers)
                         (or (:reason (first quotes)) :not-profitable)
                         :exhausted))))))

(defn decision
  "Price a standalone decision without cross-order refinement."
  [price visits bounds offers]
  (price-offers price visits bounds offers nil))

(defn- mixture
  "Expected price conditional on an observable signal."
  [short long-cost ^double p]
  (merge-with (fn [a b] (+ (* p (double a)) (* (- 1.0 p) (double b))))
              short long-cost))

(defn signal-prices
  "Equal priors and a symmetric binary signal. The progress function
  prices only work the indexed continuation can skip in that state."
  [short long-cost accuracy signal progress]
  (let [p      (case signal
                 :short (double accuracy)
                 :long (- 1.0 (double accuracy))
                 0.5)
        prices (mixture short long-cost p)]
    (if progress
      (update prices :indexed progress)
      prices)))

(defn signal-decision
  "Minimize posterior costs for each observable outcome. Always price
  immediate execution without progress. A capped trial may yield only
  information, or abort with zero gain. Keep its original probability."
  [short long-cost accuracy progress offer]
  (let [costs   #(signal-prices short long-cost accuracy % nil)
        signals (:signals offer {:short :resume :long :resume})
        now     (costs nil)
        high    (merge-with max short long-cost)
        low     (merge-with min short long-cost)
        ;; A trial can improve the incumbent itself. Include this option
        ;; in the ceiling even when there is no change of join method.
        low     (cond-> low
                  progress (assoc :resume (progress (:indexed low))))
        price   (fn [state] (case state :now now :low low :high high))
        predict
        (fn [_ incumbent]
          (let [gain (fn [[signal outcome]]
                       (let [prices (costs signal)
                             after  (if (and progress
                                             (= :resume outcome))
                                      (update prices :indexed progress)
                                      prices)]
                         (- (double (incumbent prices))
                            (double ((cheaper after) after)))))
                total (reduce + 0.0 (map gain signals))]
            {:evaluations (count signals)
             :expected-saving (* 0.5 (double total))}))]
    (if offer
      (decision price :now [:low :high] [(assoc offer :integrate predict)])
      (assoc (decision price :now nil []) :reason :budget))))

(defn- outcomes
  "Two-point approximation to the next updated mean. Use one prior
  position and geometric degree variance m(1+m), including misses.
  Match the mean and variance of the update, keeping the observed sum
  even if the next batch misses every key. This is a pricing model only."
  [visits ^double mean ^long weight ^long batch]
  (let [share (/ (double batch) (+ weight batch))
        var   (* mean (inc mean) (/ share weight))
        down  (min (* mean share) (Math/sqrt var))]
    (if (pos? down)
      (let [up (/ var down)
            p  (/ down (+ down up))]
        [[(- 1.0 p) (visits (- mean down))]
         [p (visits (+ mean up))]])
      [[1.0 (visits mean)]])))

(defn- uncached-points
  "The current price has zero switching gain. Preserve the original
  mass of all other points, combining adjacent equal estimates."
  [current points]
  (reduce (fn [out [w v :as point]]
            (cond
              (= current v) out
              (= v (second (peek out)))
              (conj (pop out) [(+ (double w) (double (first (peek out)))) v])
              :else (conj out point)))
          [] points))

(defn- quote-probe
  [visits mean weight order costs current offer]
  (let [mode   (:mode order)
        n      (long (:positions offer))
        access (or (:access offer) (:method offer))
        ;; Pure model callers may supply a batch without a storage provider.
        access (if (= access :degrees) :scalar access)
        work   (acq/degree-work access n (:runs offer) (:keys offer))]
    (if pricing/*profile*
      (let [shared (pricing/degree-cost access work (:keys offer))
            plans  (or (:plan-count (meta costs))
                       (count (dissoc costs :rival)))
            offer  (assoc offer :work work)
            weights (:multiplicities offer)
            offer  (dissoc offer :multiplicities)]
        (cond
          (:control pricing/*profile*) (pricing/quote offer shared plans 0)
          (and (or (= :reference (:fanout-model pricing/*profile*))
                   (refinement-mode))
               (not (#{:skip :full} mode)))
          ;; Defer drawing outcomes until q + r clears the first screen.
          (let [seed    (long (:seed pricing/*profile* 42))
                predict (prediction/predictor
                          visits (:prior order) (:sum order) weight n
                          weights (:history order) seed)]
            (pricing/quote (assoc offer :predict predict) shared plans 0))
          :else
          (let [points (uncached-points current
                                        (outcomes visits mean weight n))]
            (pricing/quote (assoc offer :outcomes (constantly points))
                           shared plans (count points)))))
      (let [calls  (+ (long (:degree-lookups work 0))
                      (long (:boundary-ranks work 0))
                      (long (:cursor-setups work 0))
                      (long (:batch-native-calls work 0)))
            io     (+ (* calls (double c/magic-cost-link-probe))
                      (* (long (:batch-keys work 0))
                         (double c/magic-cost-link-retrieval)))
            cpu    (est/estimate-row-evaluation-cost 2)
            seeks  (case (:method offer) :posting 1 :ranks 2 n)
            flat   (* (long seeks) (double c/magic-cost-link-probe))
            cost   (+ (if (= mode :by-method) io flat) cpu)]
        (cond-> (assoc offer :cost cost
                       :outcomes #(outcomes visits mean weight n))
          (:access offer) (assoc :work work :method-cost (+ io cpu)))))))

(defn- profile-offer
  [{:keys [population index]} offset offer]
  (let [profile pricing/*profile*
        replay? (:replay-id profile)
        ref?    (or (= :reference (:fanout-model profile)) (refinement-mode))
        n       (:positions offer)
        mixed?  (and ref?
                     (:keys offer)
                     (< 1 (long (:keys offer)) (long n)))
        draw    (when (or replay? mixed?)
                  (cond
                    (:rows offer)
                    (mapv #(aget ^objects % (int index)) (:rows offer))
                    (some? (:lo offer)) [(:lo offer) (:hi offer)]
                    :else (:draw offer)))]
    (cond-> (dissoc offer :rows)
      replay? (assoc :population population :offset offset :draw draw)
      (and ref?
           (or (= 1 (:keys offer))
               (= :posting (or (:access offer) (:method offer)))))
      (assoc :multiplicities (long-array [n]))
      mixed? (assoc :multiplicities
                    (long-array (sort (vals (frequencies draw))))))))

(defn- prepare-offer [order n offer]
  (if pricing/*profile*
    (profile-offer order n offer)
    (dissoc offer :rows)))

(defn- prepare
  [{:keys [size prior limit ceiling span price] :as order} ^long n ^double sum]
  (let [size    (long size)
        bound   (:visits ceiling)
        visits  (fn [^double mean]
                  (let [v (est/estimate-round (* size mean))]
                    (if bound (min (long bound) v) v)))
        weight  (inc n)
        control (:control pricing/*profile*)
        mean    (if (and (= :pre-deo control)
                         (pos? n))
                  (if-let [ratio (:sample-ratio order)]
                    (double (ratio n (:hits order) (/ sum n)))
                    (max (double prior) (/ sum n)))
                  (prediction/updated-mean (double prior) sum weight))
        current (visits mean)
        costs   (price current)
        limit   (if control (pricing/batch-limit limit) (long limit))
        batch   (if control
                  (- limit n)
                  (min (- limit n) (max initial-batch n)))
        span    (when (and (not control)
                           (zero? n))
                  (if-let [span! (:span! order)] (span!) span))
        drawn   (when (pos? batch)
                  (if-let [prepare! (:prepare! order)]
                    (prepare! n batch)
                    {:method :degrees :positions batch}))
        ;; Two ranks give the total but lose the number of matching
        ;; positions. Use the same drawn keys for individual lookups.
        plain?  (:uncounted? pricing/*profile*)
        hits?   (:sample-ratio order)
        drawn   (cond-> drawn
                  (and drawn hits?) (assoc :retain-hits? true)
                  (and (or plain? hits?)
                       (= :ranks (:access drawn))) (assoc :access :scalar))
        offers  (cond-> []
                  (and span
                       (not (and plain?
                                 (= :ranks (:method span)))))
                  (conj (prepare-offer order n span))
                  drawn (conj (prepare-offer order n drawn)))
        order   (assoc order :draws n :sum sum :visits current)]
    (assoc order
           :batch (:rows drawn)
           :costs costs :best ((cheaper costs) costs)
           :quotes (mapv #(quote-probe visits mean weight order
                                       costs current %)
                         offers))))

(defn- consider
  "A probe can change the best kernel, the best order, or both. Hold the
  other order's evidence fixed when the two populations differ."
  [{:keys [price visits ceiling mode quotes draws costs]} rival]
  (let [reprice  (fn [v]
                   (cond-> (if (= visits v) costs (price v))
                     rival (assoc :rival rival)))
        bounds   (when ceiling [0 (:visits ceiling)])
        choice   (price-offers reprice visits bounds quotes (refinement-mode))
        choice   (cond-> (assoc choice :visits visits :draws draws)
                   ceiling (assoc :bound-source (:source ceiling)))
        control? (and (seq quotes)
                      (#{:skip :full} mode))]
    (if control?
      (assoc choice :action (if (= mode :full) :degrees :execute)
             :reason :policy)
      choice)))

(defn- selected-offer [{:keys [offers action]}]
  (some #(when (= (:method %) action) %) offers))

(defn- next-order [decisions]
  (first
    (reduce-kv
      (fn [[_ best :as winner] i decision]
        (if-let [offer (selected-offer decision)]
          (let [net (if (= :policy (:reason decision))
                      Double/POSITIVE_INFINITY
                      (double (:net offer)))]
            (if (> net (double best)) [i net] winner))
          winner))
      [nil 0.0] decisions)))

(defn- choose-orders
  "Keep [order offer] identity through selection. A deferred order
  retains its prepared draw but never exports evaluation state."
  [decisions]
  (if-let [mode (refinement-mode)]
    (let [forced (first (keep-indexed
                          (fn [i d]
                            (when (and (= :policy (:reason d))
                                       (not= :execute (:action d))) i))
                          decisions))
          paths  (vec (for [[i d] (map-indexed vector decisions)
                            [j o] (map-indexed vector (:offers d))
                            :when (and (not= :policy (:reason d))
                                       (or (:net-interval o) (:net o)))]
                        [i :offers j]))
          result (ref/resolve-offers (mapv #(get-in decisions %) paths) mode)
          [side _ index] (when-some [winner (:winner result)] (paths winner))
          final  (reduce-kv #(assoc-in %1 (paths %2) %3)
                            decisions (:offers result))
          info   (select-keys result [:regret :splits])]
      [(or forced side)
       (mapv
         (fn [i d]
           (cond
             (= :policy (:reason d)) d
             (and (nil? forced)
                  (= i side))
             (-> d (dissoc :reason)
                 (assoc :action (get-in d [:offers index :method])
                        :refinement info))
             :else
             (assoc d :action :execute :refinement info
                    :reason (or (:reason d) :not-profitable))))
         (range) final)])
    [(next-order decisions) decisions]))

(defn- report! [order choice]
  (when-let [emit (:report! order)] (emit choice)))

(defn- prefix-prices
  "A schedule pays for the work before either filter, after just one
  filter and after both. Only the prior assumes independent filters."
  [{:keys [fixed remaining early price-work]} rates]
  (let [p (double (if (map? rates) (:pass rates) rates))]
    (when price-work
      (vswap! price-work update :prefix-plan-prices
              (fnil + 0) (inc (count early))))
    (reduce
      (fn [prices {:keys [site fixed scalar-tail check-tail joint-tail]}]
        ;; A survivor trial identifies joint survival but cannot price
        ;; work done by the check alone in the reverse order.
        (if (and (:joint-pass rates)
                 (nil? (:check-pass rates))
                 (not (zero? (double check-tail))))
          prices
          (let [q    (double (or (:check-pass rates) p))
                both (double (or (:joint-pass rates) (* p q)))]
            (assoc prices site
                   (+ (double fixed)
                      (* p (double scalar-tail))
                      (* q (double check-tail))
                      (* both (double joint-tail)))))))
      {:prefix (+ (double fixed) (* p (double remaining)))} early)))

(defn- scores
  "Apply the stability margin once relative to the original late plan."
  [order rates]
  (let [prices (prefix-prices order rates)]
    (if-let [margin (:margin order)]
      (cond-> (update-vals prices #(* (double margin) (double %)))
        (:original? order) (assoc :prefix (:prefix prices)))
      prices)))

(defn initial-price
  "Cheapest schedule under the same prior used to quote a trial."
  ^double [order]
  (let [prices (prefix-prices order 0.5)]
    (double (get prices (cheaper prices)))))

(defn- pass-cells
  "Predictive outcomes of a pass fraction after n Bernoulli trials under
  a uniform prior. The pass count is uniform on 0..n with posterior mean
  (k+1)/(n+2). Matching only the mean and variance can place every
  outcome on one side of a crossover the exact predictive reaches, and
  value a profitable trial at zero. Return [probability mean] pairs,
  exact when m exceeds n. Otherwise group consecutive counts into m
  cells of nearly equal probability, each at its mean, so the extreme
  cells still reach the tails."
  [^long n ^long m]
  (let [k     (inc n)
        cells (min k (max 1 m))]
    (mapv (fn [^long c]
            (let [lo (quot (* c k) cells)
                  hi (quot (* (inc c) k) cells)]
              [(/ (double (- hi lo)) k)
               (/ (double (+ lo hi 1)) (* 2.0 (+ n 2.0)))]))
          (range cells))))

(defn- check-trials
  "Without a marginal cost only the survivors matter. Follow them
  through each bounded expansion to the check."
  ^long [order ^long n ^long passed]
  (if-some [links (:check-expansions order)]
    (long (reduce (fn [^long rows ratio]
                    (min n (Math/round (* rows (double ratio)))))
                  passed links))
    (if (seq (:early order)) passed 0)))

(defn- check-costs
  "For a fixed scalar pass count each schedule is affine in the check
  rate. Interpolate each schedule before taking the minimum. At zero
  survivors the only outcome is the unchanged check prior."
  ^doubles [low high branch ^long trials]
  (let [costs (double-array (inc trials) Double/POSITIVE_INFINITY)]
    (reduce-kv
      (fn [_ key base]
        (when (or (nil? branch) (= branch (first key)))
          (let [base (double base)
                step (/ (- (double (high key)) base) (+ trials 2.0))]
            (dotimes [i (alength costs)]
              (aset costs i (min (aget costs i) (+ base (* (inc i) step))))))))
      nil low)
    costs))

(defn- cohort-mass
  "Each total hit count has probability 1/(n+1). Split that mass by
  drawing without replacement from k survivors and n-k rejects. Cell
  [j,r] receives mass from the cell above for a survivor and from the
  left for a reject, avoiding large binomial coefficients."
  ^doubles [^long n ^long k]
  (let [width (inc (- n k))
        mass  (double-array (* (inc k) width))]
    (aset mass 0 (/ 1.0 (inc n)))
    (dotimes [j (inc k)]
      (dotimes [r width]
        (let [i (+ (* j width) r)]
          (when (pos? i)
            (let [survivor (if (pos? j)
                             (* (aget mass (- i width)) (- (inc k) j))
                             0.0)
                  reject   (if (pos? r)
                             (* (aget mass (dec i)) (- width r))
                             0.0)]
              (aset mass i (/ (+ survivor reject) (- (inc n) (+ j r)))))))))
    mass))

(defn- marginal-slopes [order i]
  (when-not (:check-expansions order)
    (let [margin (double (or (:margin order) 1.0))]
      (into {} (keep (fn [{:keys [site check-tail]}]
                       (when-not (zero? (double check-tail))
                         [[i site] (* margin (double check-tail))])))
            (:early order)))))

(defn- cohort-costs
  "The check hits j scalar survivors and r rejects. Given j+r hits,
  their overlap with the k survivors is hypergeometric. The marginal
  uses all hits, while joint survival uses only the j hits among k."
  [low high branch slopes n k]
  (let [n       (long n)
        k       (long k)
        width   (inc (- n k))
        mass    (cohort-mass n k)
        costs   (double-array (alength mass) Double/POSITIVE_INFINITY)]
    (reduce-kv
      (fn [_ key base]
        (when (or (nil? branch) (= branch (first key)))
          (let [base     (double base)
                marginal (double (get slopes key 0.0))
                joint    (- (double (high key)) base marginal)]
            (dotimes [j (inc k)]
              (let [fixed (+ base (* joint (/ (inc j) (+ k 2.0))))]
                (dotimes [r width]
                  (let [i (+ (* j width) r)
                        q (/ (+ j r 1.0) (+ n 2.0))]
                    (aset costs i (min (aget costs i)
                                       (+ fixed (* marginal q)))))))))))
      nil low)
    [costs mass]))

(defn- check-distribution [low high branch order slopes n k]
  (if (seq slopes)
    (cohort-costs low high branch slopes n k)
    (let [trials (check-trials order n k)]
      [(check-costs low high branch trials)
       (double-array (inc trials) (/ 1.0 (inc trials)))])))

(defn- mean-minimum
  "The branches share the scalar count and have independent checks
  conditional on it. Only compare already priced winners here."
  ^double [[^doubles a ^doubles wa] [^doubles b ^doubles wb]]
  (loop [i 0
         total 0.0]
    (if (< i (alength a))
      (let [x    (aget a i)
            mean (loop [j 0
                        sum 0.0]
                   (if (< j (alength b))
                     (recur (inc j) (+ sum (* (aget wb j)
                                              (min x (aget b j)))))
                     sum))]
        (recur (inc i) (+ total (* (aget wa i) (double mean)))))
      total)))

(defn- joint-prediction
  "Each scalar count k has mass 1/(n+1). Two prices per k give the
  endpoints for each schedule. Subtract its known marginal slope to
  recover the conditional slope, even for a shared scalar sample."
  [price incumbent order other i]
  (let [n      (long (get-in order [:quote :positions]))
        left   (marginal-slopes order i)
        right  (when other (marginal-slopes other 1))
        fixed  [(double-array [Double/POSITIVE_INFINITY]) (double-array [1.0])]
        gain
        (loop [k 0
               total 0.0]
          (if (<= k n)
            (let [p    (/ (double (inc k)) (+ n 2.0))
                  low  (price {:pass p :check-pass 0.0})
                  high (price {:pass p :check-pass 1.0})
                  keep (* 0.5 (+ (double (low incumbent))
                                 (double (high incumbent))))
                  a    (check-distribution low high (when other 0)
                                           order left n k)
                  b    (if other
                         (check-distribution low high 1 other right n k)
                         fixed)]
              (recur (inc k) (+ total (- keep (mean-minimum a b)))))
            (/ total (inc n))))]
    {:expected-saving (max 0.0 (double gain)) :evaluations (* 2 (inc n))}))

(defn- schedule-count ^long [order]
  (inc (count (:early order))))

(defn- restrict-scalar [bounds ^double p]
  (if-let [[lo hi] bounds]
    (max (double lo) (min (double hi) p))
    p))

(defn- scalar-points [rates pass-bounds n]
  (let [n (long n)]
    (uncached-points
      rates
      (map (fn [[w p]] [w (restrict-scalar pass-bounds p)])
           (pass-cells n (inc n))))))

(defn- prefix-offer
  [{:keys [quote] :as order} other i current bounds]
  (let [{:keys [positions cost check? shared?]} quote
        n     (long positions)
        offer (cond-> {:method :sample-prefix :positions positions :cost cost}
                (:work quote) (assoc :work (:work quote))
                check? (assoc :integrate
                              #(joint-prediction %1 %2 order
                                                 (when shared? other) i)))]
    (if pricing/*profile*
      (let [points (when-not (or check? (:control pricing/*profile*))
                     (scalar-points current bounds n))
            plans  (+ (schedule-count order)
                      (if shared? (schedule-count other) 0))
            ;; One scalar coordinate is affine only after clipping it
            ;; to a common interval. A shared rival may clip it again.
            affine? (and (empty? (:early order))
                         (or (not shared?)
                             (and (empty? (:early other))
                                  (= (:pass-bounds order)
                                     (:pass-bounds other)))))
            mode    (refinement-mode)
            ;; The scalar screen prices both cut endpoints. Keep their
            ;; mass in the integral, but charge only the fresh prices.
            fresh   (when (and mode
                               points
                               bounds)
                      (count (remove (comp (set bounds) second) points)))
            cells? (and mode
                        (seq points)
                        (or (and affine?
                                 (:prefix-cells? pricing/*profile*))
                            (> (long (or fresh (count points)))
                               ref/point-limit)))
            scoped (cond-> offer
                     (and fresh
                          (not cells?)) (assoc :points fresh)
                     cells?
                     (assoc :cells
                            (fn []
                              (when (and (empty? (:early order))
                                         (or (not shared?)
                                             (empty? (:early other))))
                                {:affine? affine?
                                 :points (mapv (fn [[p v]] [v p]) points)})))
                     points (assoc :outcomes (constantly points))
                     (:population order)
                     (assoc :population [(:population order)
                                         (when shared? (:population other))]))]
        (pricing/quote scoped cost plans
                       (cond (:control pricing/*profile*) 0
                             check? (* 2 (inc n))
                             cells? 0
                             fresh fresh
                             :else (count points))))
      (cond-> offer
        (not check?) (assoc :outcomes #(pass-cells n (inc n)))))))

(defn comparison-bounds
  "For x < y, count x <= k and y <= k over the SAME prefix witnesses.
  At least left - right pass and at least right - left fail. Marginals
  over distinct keys, estimates and samples do not establish this."
  [{:keys [rows left right]}]
  (when (and (int? rows)
             (int? left)
             (int? right)
             (pos? (long rows))
             (<= 0 (long left) (long rows))
             (<= 0 (long right) (long rows)))
    (let [n     (long rows)
          delta (- (long left) (long right))]
      [(/ (double (max 0 delta)) n)
       (/ (double (+ n (min 0 delta))) n)])))

(defn- restrict-pass [bounds rates]
  (if bounds
    (let [p    (double (if (map? rates) (:pass rates) rates))
          pass (restrict-scalar bounds p)]
      (if (map? rates) (assoc rates :pass pass) pass))
    rates))

(defn- prefix-state [order rates]
  (let [rates (restrict-pass (:pass-bounds order) rates)]
    (assoc order :rates rates :scores (scores order rates))))

(defn- prefix-decision [states i]
  ;; Each independent trial updates one order. Reuse the actual prices
  ;; of all other orders, including when evaluating hypothetical outcomes.
  (let [order   (states i)
        quote   (:quote order)
        ;; A clipped rate can be unchanged here but move the other
        ;; order. Keep the raw sample until each branch applies its cut.
        raw?    (and (:shared? quote)
                     (not= (:pass-bounds order)
                           (:pass-bounds (second states))))
        bounds  (when-not raw? (:pass-bounds order))
        current (if raw? 0.5 (:rates order))
        price
        (fn [result]
          (reduce-kv
            (fn [out j state]
              (let [prices (if (or (= result current)
                                   (not (or (= i j) (:shared? quote))))
                             (:scores state)
                             (scores state
                                     (restrict-pass (:pass-bounds state)
                                                    result)))]
                (reduce-kv #(assoc %1 [j %2] %3) out prices)))
            (array-map) states))
        offers (if quote
                 [(prefix-offer order (second states) i current bounds)]
                 [])]
    (price-offers price current (or bounds [0.0 1.0]) offers
                  (refinement-mode))))

(defn- finish-prefixes [states trials choices]
  (let [[i site] (:incumbent (first choices))
        order    (states i)
        prices   (prefix-prices order (:rates order))]
    (cond-> {:winner i :trials trials :choices choices}
      (:late order)
      (assoc :site (if (= site :prefix) (:late order) site)
             :cost (prices site) :prices prices))))

(defn search-prefixes
  "Compare complete continuations. Each prefix has its own population.
  Sample at most once per side and reconsider the other offer after each
  observation. A failed trial leaves the original plan in place.
  For a shared prefix, only order 0 carries the quote. Its sample supplies
  order 1's rates in :other."
  [orders read!]
  {:pre [(<= 1 (count orders) 2)
         (not (:shared? (:quote (second orders))))
         (or (not (:shared? (:quote (first orders))))
             (and (= 2 (count orders))
                  (nil? (:quote (second orders)))))]}
  (loop [states
         (mapv (fn [{:keys [early counted-cut] :as order}]
                 ;; A scalar bound alone cannot settle a keyed test.
                 (let [bounds (when (and counted-cut
                                         (empty? early))
                                (comparison-bounds counted-cut))]
                   (prefix-state (assoc order :pass-bounds bounds) 0.5)))
               orders)
         trials []]
    (let [quotes (mapv #(prefix-decision states %) (range (count states)))
          [i choices] (choose-orders quotes)]
      (if (some? i)
        (let [result (read! i)
              trial  (assoc result :index i :choices choices)
              done   (conj trials trial)]
          (if (:pass result)
            (recur (cond-> (update states i
                                   #(prefix-state (dissoc % :quote) result))
                     (:other result) (update 1 prefix-state (:other result)))
                   done)
            {:winner 0 :trials done :reason (:reason result)}))
        (finish-prefixes states trials choices)))))

(defn search-orders
  "Compare one or two complete orders. Each reader owns independent
  positions and a separate work ledger. Buy only the best next offer,
  then reconsider both orders against the revised incumbent. Ties use
  the caller's stable order. Return visits in the same order."
  [orders]
  {:pre [(<= 1 (count orders) 2)]}
  (loop [states (mapv #(prepare % 0 0.0) orders)]
    (let [[a b]     states
          quotes (cond-> [(consider a (:best b))]
                   b (conj (consider b (:best a))))
          [i decisions] (choose-orders quotes)]
      (if (some? i)
        (let [{:keys [read! draws sum batch] :as order} (nth states i)
              decision (nth decisions i)
              offer    (dissoc (selected-offer decision) :cost :expected-saving
                               :net :reason :evaluations)
              request  (cond-> offer
                         (and (:model offer)
                              (< (count (:history order))
                                 prediction/history-limit))
                         (assoc :retain-degrees? true)
                         (and batch
                              (= :degrees (:method offer))) (assoc :rows batch))
              result   (read! request draws)]
          (report! order (if (some? result)
                           decision
                           (assoc decision :reason :unavailable)))
          (when b
            (let [j (- 1 (long i))]
              (report! (states j) (assoc (decisions j) :action :defer
                                         :reason :other-order))))
          (if (nil? result)
            (recur (assoc states i (assoc order :quotes [] :batch nil)))
            (let [n     (+ (long draws) (long (:positions offer)))
                  total (+ (double sum) (double (if (map? result)
                                                  (:sum result)
                                                  result)))
                  order (cond-> order
                          (:retain-hits? request) (assoc :hits (:hits result))
                          (:degrees result)
                          (update :history prediction/retain
                                  (:degrees result)))]
              (recur (assoc states i (prepare order n total))))))
        (do (run! (fn [[o d]] (report! o d)) (map vector states decisions))
            (mapv :visits states))))))

(defn search
  "Price one producer, optionally against a fixed competing order."
  [price read! options report!]
  (first (search-orders [(assoc options :price price :read! read!
                                :report! report!)])))

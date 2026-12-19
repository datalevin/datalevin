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
    (let [low   (price (or (first bounds) 0))
          high  (if (= incumbent :rival)
                  (:rival now)
                  (get (price (second bounds)) incumbent))
          other (reduce min (vals (dissoc low incumbent)))]
      (- (double high) (double other)))
    :else Double/POSITIVE_INFINITY))

(defn- saving
  ^double [costs incumbent]
  (- (double (get costs incumbent)) (double (get costs (cheaper costs)))))

(defn decision
  "Price observations, including inconclusive outcomes, against keeping
  the incumbent under the same outcomes. Costs are monotone in visits,
  but their difference need not be. Only a proven interval can screen
  offers before considering the predictive model."
  [price visits bounds offers]
  (let [now       (price visits)
        incumbent (cheaper now)
        ceiling   (saving-limit price bounds incumbent now)
        evaluate
        (fn [{:keys [outcomes cost] :as offer}]
          (let [offer (dissoc offer :outcomes)]
            (cond
              (<= ceiling 0.0) (assoc offer :reason :settled)
              (<= ceiling (double cost)) (assoc offer :reason :too-expensive)
              (nil? outcomes) (assoc offer :reason :no-model)
              :else
              (let [gain (reduce
                           (fn [^double total [p v]]
                             (+ total (* (double p)
                                         (saving (price v) incumbent))))
                           0.0 (outcomes))]
                (assoc offer :expected-saving gain
                       :net (- (double gain) (double cost)))))))
        quotes    (mapv evaluate offers)
        best      (reduce
                    (fn [best quote]
                      (if (> (double (or (:net quote) 0.0))
                             (double (or (:net best) 0.0)))
                        quote best))
                    nil quotes)]
    (cond-> {:incumbent incumbent :cost (get now incumbent) :costs now
             :offers quotes :action (or (:method best) :execute)}
      bounds (assoc :bounds bounds)
      (nil? best)
      (assoc :reason (if (seq offers)
                       (or (:reason (first quotes)) :not-profitable)
                       :exhausted)))))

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

(defn- quote-probe
  [visits mean weight offer]
  (let [n     (long (:positions offer))
        seeks (case (:method offer) :posting 1 :ranks 2 n)
        io    (* (long seeks) (double c/magic-cost-link-probe))
        cpu   (est/estimate-row-evaluation-cost 2)]
    (assoc offer :cost (+ io cpu)
           :outcomes #(outcomes visits mean weight n))))

(defn- prepare
  [{:keys [size prior limit ceiling span price] :as order} ^long n ^double sum]
  (let [size    (long size)
        bound   (:visits ceiling)
        visits  (fn [^double mean]
                  (let [v (est/estimate-round (* size mean))]
                    (if bound (min (long bound) v) v)))
        weight  (inc n)
        mean    (/ (+ (double prior) sum) weight)
        current (visits mean)
        costs   (price current)
        batch   (min (- (long limit) n) (max initial-batch n))
        offers  (cond-> []
                  (and (zero? n)
                       span) (conj span)
                  (pos? batch) (conj {:method :degrees :positions batch}))]
    (assoc order :draws n :sum sum :visits current
           :costs costs :best ((cheaper costs) costs)
           :quotes (mapv #(quote-probe visits mean weight %) offers))))

(defn- consider
  "A probe can change the best kernel, the best order, or both. Hold the
  other order's evidence fixed when the two populations differ."
  [{:keys [price visits ceiling mode quotes draws costs]} rival]
  (let [reprice  (fn [v]
                   (cond-> (if (= visits v) costs (price v))
                     rival (assoc :rival rival)))
        bounds   (when ceiling [0 (:visits ceiling)])
        choice   (decision reprice visits bounds quotes)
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

(defn- report! [order choice]
  (when-let [emit (:report! order)] (emit choice)))

(defn- prefix-prices
  "A schedule pays for the work before either filter, after just one
  filter and after both. Only the prior assumes independent filters."
  [{:keys [fixed remaining early]} rates]
  (let [p (double (if (map? rates) (:pass rates) rates))]
    (reduce
      (fn [prices {:keys [site fixed scalar-tail check-tail joint-tail]}]
        (let [q    (double (or (:check-pass rates) p))
              both (double (or (:joint-pass rates) (* p q)))]
          (assoc prices site
                 (+ (double fixed)
                    (* p (double scalar-tail))
                    (* q (double check-tail))
                    (* both (double joint-tail))))))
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

(defn- prefix-offer
  "Two outcomes matching the mean and variance of the posterior mean
  after n Bernoulli trials with a uniform prior on the pass fraction."
  [{:keys [positions cost check? shared?]}]
  (let [n     (double positions)
        delta (Math/sqrt (/ n (* 12.0 (+ n 2.0))))
        lo    (- 0.5 delta)
        hi    (+ 0.5 delta)]
    {:method :sample-prefix :positions positions :cost cost
     :outcomes
     (fn []
       (cond
         shared?
         (for [p [lo hi] q [lo hi] r [lo hi]]
           [0.125 {:pass p :check-pass q :other {:pass p :check-pass r}}])
         check?
         (for [p [lo hi] q [lo hi]] [0.25 {:pass p :check-pass q}])
         :else [[0.5 lo] [0.5 hi]]))}))

(defn- prefix-decision [states i]
  ;; Keep the identity of every schedule across outcomes. A shared trial
  ;; moves both prices, including that of the current winner.
  (let [order  (states i)
        quote  (:quote order)
        price  (fn [result]
                 (reduce-kv
                   (fn [out j state]
                     (let [rates (cond
                                   (= i j) result
                                   (:shared? quote) (or (:other result) result)
                                   :else (:rates state))]
                       (reduce-kv #(assoc %1 [j %2] %3)
                                  out (scores state rates))))
                   (array-map) states))
        offers (if quote [(prefix-offer quote)] [])]
    (decision price (:rates order) [0.0 1.0] offers)))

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
  observation. A failed trial leaves the original plan in place."
  [orders read!]
  {:pre [(<= 1 (count orders) 2)]}
  (loop [states (mapv #(assoc % :rates 0.5) orders)
         trials []]
    (let [choices (mapv #(prefix-decision states %) (range (count states)))]
      (if-some [i (next-order choices)]
        (let [result (read! i)
              trial  (assoc result :index i :choices choices)
              done   (conj trials trial)]
          (if (:pass result)
            (recur (cond-> (update states i #(-> % (dissoc :quote)
                                                  (assoc :rates result)))
                     (:other result) (assoc-in [1 :rates] (:other result)))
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
          decisions (cond-> [(consider a (:best b))]
                      b (conj (consider b (:best a))))]
      (if-some [i (next-order decisions)]
        (let [{:keys [read! draws sum] :as order} (nth states i)
              decision (nth decisions i)
              offer    (dissoc (selected-offer decision)
                               :cost :expected-saving :net :reason)]
          (report! order decision)
          (let [n     (+ (long draws) (long (:positions offer)))
                total (+ (double sum) (double (read! offer draws)))]
            (recur (assoc states i (prepare order n total)))))
        (do (run! (fn [[o d]] (report! o d)) (map vector states decisions))
            (mapv :visits states))))))

(defn search
  "Price one producer, optionally against a fixed competing order."
  [price read! options report!]
  (first (search-orders [(assoc options :price price :read! read!
                                :report! report!)])))

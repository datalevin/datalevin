;;
;; Copyright (c) Huahai Yang. All rights reserved.
;; The use and distribution terms for this software are covered by the
;; Eclipse Public License 2.0 (https://opensource.org/license/epl-2-0)
;; which can be found in the file LICENSE at the root of this distribution.
;; By using this software in any fashion, you are agreeing to be bound by
;; the terms of this license.
;; You must not remove this notice, or any other, from this software.
;;
(ns ^:no-doc datalevin.query.optimizer.pricing
  "Experimental matched pricing for execution and optional observations.
  Rates are nanoseconds. The reference seek fixes the conversion to the
  existing optimizer units, including across different read conditions."
  (:require
   [datalevin.constants :as c]))

(set! *warn-on-reflection* true)
(set! *unchecked-math* :warn-on-boxed)

(def ^:dynamic *profile* nil)

(defn- valid-rate? [x]
  (and (number? x)
       (Double/isFinite (double x))
       (<= 0.0 (double x))))

(defn call-with-prices
  "Use a caller-selected read condition. For offline replay, supply a
  :replay-id identifying the workload, binding, snapshot, seed and read
  condition. Only these diagnostic profiles retain ordered draw keys.
  No reads or timing callbacks are allowed during pricing."
  [{:keys [unit cursor scalar batch posting ranks flat plan measured] :as rates}
   arm f]
  (when-let [control (:control rates)]
    (when-not (and (#{:none :pre-deo :fixed-batch :risk-batch :bounds-batch}
                     control)
                   (or (not (#{:fixed-batch :risk-batch} control))
                       (and (int? (:sample-size rates))
                            (<= 1 (long (:sample-size rates)) 1000)))
                   (or (not= control :risk-batch)
                       (valid-rate? (:threshold rates)))
                   (nil? (:refinement rates)))
      (throw (ex-info "Invalid acquisition control" {:control control}))))
  (when-not (and (#{:shared :flat :free :measured} arm)
                 (valid-rate? unit)
                 (pos? (double unit))
                 (= 2 (count cursor) (count scalar))
                 (= 3 (count batch))
                 (every? valid-rate? (concat cursor scalar batch
                                             [posting ranks flat plan]))
                 (or (not= arm :measured)
                     (and (map? measured)
                          (every? valid-rate? (vals measured)))))
    (throw (ex-info "Invalid acquisition rates" {:arm arm})))
  (binding [*profile* (assoc rates :arm arm)
            c/magic-cost-link-probe (/ (double (second cursor)) (double unit))]
    (f)))

(defn setup ^double []
  (if-let [p *profile*]
    (/ (double (first (:cursor p))) (double (:unit p)))
    0.0))

(defn- linear ^double [[base step] n]
  (+ (double base) (* (double step) (double n))))

(defn degree-cost
  "Cursor setup and random seeks use the indexed extension's rates.
  A packed submission encodes every position but visits distinct hits."
  ^double [access work groups]
  (let [p *profile*
        n (:degree-lookups work)]
    (if (= access :cursor)
      (+ (setup) (* (long n) (double c/magic-cost-link-probe)))
      (/ (double
           (case access
             :scalar (linear (:scalar p) n)
             :ranks (:ranks p)
             :posting (:posting p)
             :batch
             (+ (linear (:batch p) (:batch-keys work))
                (* (long groups) (double (last (:batch p)))))))
         (double (:unit p))))))

(defn measurement-key
  "Match a prepared acquisition within an explicit replay. Work counts
  alone cannot distinguish two populations or successive draws."
  [replay-id {:keys [population offset draw access method work]}]
  (when (and replay-id
             population
             (or (= method :sample-prefix)
                 (and (some? offset)
                      (some? draw))))
    [replay-id population offset draw (or access method) work]))

(defn quote
  "Only q varies between replay arms. A price call updates each affected
  plan once. Fixed rivals require no repricing."
  [offer shared-cost plans outcomes]
  (let [{:keys [unit arm flat plan measured replay-id]} *profile*
        key    (measurement-key replay-id offer)
        q      (case arm
                 :shared (double shared-cost)
                 :free 0.0
                 :flat (/ (* (double flat) (long (:positions offer)))
                          (double unit))
                 :measured
                 (if-some [ns (when key (get measured key))]
                   (/ (double ns) (double unit))
                   (throw (ex-info "Missing measured acquisition" {:key key}))))
        r      (/ (* (long plans) (double plan)) (double unit))
        e      (* r (long outcomes))]
    (cond-> (assoc offer :pricing arm :q q :r r :e e :cost (+ (double q) r)
                   :affected-plans plans
                   :method-cost (+ (double shared-cost) r))
      key (assoc :measurement-key key))))

(defn batch-limit
  "Single purchase per population for the stage 7 controls. The old
  fanout rule consumes the full producer sample."
  ^long [^long available]
  (case (:control *profile*)
    :none 0
    :bounds-batch (min available 32)
    (:fixed-batch :risk-batch) (min available (long (:sample-size *profile*)))
    available))

(defn control-decision
  "Online controls choose before predictive evaluation. Only bounds plus
  fixed sampling screens the purchase by its deterministic saving ceiling."
  [costs incumbent offers ceiling bounds]
  (let [control (:control *profile*)
        best    (double (get costs incumbent))
        rival   (reduce-kv (fn [^double acc k cost]
                             (if (= k incumbent) acc (min acc (double cost))))
                           Double/POSITIVE_INFINITY costs)
        margin  (double (get *profile* :threshold 0.0))
        quotes  (mapv #(-> %
                           (dissoc :outcomes :integrate :cells :predict)
                           (assoc :e 0.0 :evaluations 0)) offers)
        offer   (first quotes)
        buy?    (and offer
                     (case control
                       :none false
                       :pre-deo (= :degrees (:method offer))
                       :fixed-batch true
                       :bounds-batch (> (double ceiling) (double (:cost offer)))
                       :risk-batch
                       (<= (double rival) (* best (inc margin)))))]
    (cond-> {:control control :cost best :costs costs :incumbent incumbent
             :offers quotes :action (if buy? (:method offer) :execute)
             :reason (if offer :policy :exhausted)}
      bounds (assoc :bounds bounds)
      (and offer
           (= control :bounds-batch)) (assoc :saving-limit ceiling))))

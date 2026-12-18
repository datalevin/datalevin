;;
;; Copyright (c) Huahai Yang. All rights reserved.
;; The use and distribution terms for this software are covered by the
;; Eclipse Public License 2.0 (https://opensource.org/license/epl-2-0)
;; which can be found in the file LICENSE at the root of this distribution.
;; By using this software in any fashion, you are agreeing to be bound by
;; the terms of this license.
;; You must not remove this notice, or any other, from this software.
;;
(ns ^:no-doc datalevin.query.optimizer.memo
  "Compare implementations of one logical population. Candidate families
  supply generation, pricing and lowering. This namespace owns legality,
  dominance, selection and retry."
  (:require
   [clojure.set :as set]
   [datalevin.query-util :as qu]
   [datalevin.query.access :as qaccess]
   [datalevin.query.optimizer.requirements :as req]
   [datalevin.query.plan :as qplan]
   [datalevin.query.plan.physical-ir :as ir]))

(defn- quality-satisfies?
  [provided required]
  (or (nil? required)
      (= provided required)
      (and (= required :approximate)
           (= provided :exact))))

(defn- ordering-satisfies?
  [provided required]
  (let [provided (qu/ordering-terms provided)
        required (qu/ordering-terms required)]
    (or (empty? required)
        (and (<= (count required) (count provided))
             (= required (subvec provided 0 (count required)))))))

(defn properties-satisfy?
  "Return true when provided physical properties are a superset of required
   properties for one logical subset."
  [provided required]
  (and (req/covers? provided required)
       (ordering-satisfies? (:ordering provided) (:ordering required))
       (or (not (:resumable? required)) (:resumable? provided))
       (or (not (:complete? required)) (:complete? provided))
       (quality-satisfies? (:quality provided) (:quality required))
       (set/subset? (:capabilities required) (:capabilities provided))))

(defn- alternative-dominates?
  [left right]
  (and (= (:logical-key left) (:logical-key right))
       (if (and (instance? Long (:cost left))
                (instance? Long (:cost right)))
         (<= (long (:cost left)) (long (:cost right)))
         (<= (double (:cost left)) (double (:cost right))))
       (<= (long (:size left)) (long (:size right)))
       (or (identical? (:properties left) (:properties right))
           (properties-satisfy? (:properties left) (:properties right)))))

(defn retain-property-alternative
  "Retain a Pareto frontier for alternatives implementing one logical
   subset. Cheaper alternatives with a property superset dominate."
  [alternatives candidate]
  (if (some #(alternative-dominates? % candidate) alternatives)
    (vec alternatives)
    (conj
      (into []
            (remove #(alternative-dominates? candidate %))
            alternatives)
      candidate)))

(defn alternative-satisfies?
  "An incomplete stream needs a proof for the requested finite window."
  [{:keys [properties]} demand]
  (boolean
    (and (properties-satisfy? properties demand)
         (or (:complete? properties)
             (qaccess/adaptive-top-k-properties?
               (:ordering properties) (:capabilities properties) demand)))))

(defrecord Candidate [kind properties payload])

(defn- priced
  [key {:keys [kind properties]} {:keys [plan cost size cost-breakdown]}]
  ;; A cost model cannot change a candidate's scope or delivered properties.
  (assoc (qplan/->PlanAlternative kind key properties plan cost size nil)
         :cost-breakdown cost-breakdown))

(defn- winner [frontier]
  ;; Keep generation order on ties. Families offer the baseline first.
  (reduce (fn [best candidate]
            (if (or (nil? best)
                    (neg? (compare (:cost candidate) (:cost best))))
              candidate
              best))
          nil frontier))

(defn- implement
  "The conventional plan already has its native execution path. For a
  new implementation, validate its IR before binding invocation data."
  [{:keys [kind plan] :as best} {:keys [lower bind]}]
  (if (= :conventional kind)
    best
    (when-let [program (lower plan)]
      (when-let [analysis (ir/analyze program)]
        (when-let [bound (bind (assoc plan :physical-ir program) analysis)]
          (assoc best :plan bound))))))

(defn optimize
  "Generate candidates from demand and scoped evidence. Price only legal
  candidates, then lower the winner. A nil lowering declines that physical
  implementation before execution. Retry with all remaining alternatives,
  including any it dominated. Nil means this family has no implementation."
  [key demand evidence {:keys [generate price] :as family}]
  (let [candidates (generate demand evidence)
        [priced-plans rejected]
        (reduce
          (fn [[plans rejected] candidate]
            (if (alternative-satisfies? candidate demand)
              [(conj plans (priced key candidate
                                   (price candidate demand evidence)))
               rejected]
              [plans (conj rejected {:kind (:kind candidate)
                                     :reason :unsatisfied-properties})]))
          [[] []] candidates)]
    (loop [plans    priced-plans
           rejected rejected]
      (let [frontier (reduce retain-property-alternative [] plans)]
        (when-let [best (winner frontier)]
          (if-let [selected (implement best family)]
            (assoc (qplan/->PropertyMemo key demand plans selected
                                         {key frontier})
                   :frontier frontier :rejected rejected)
            (recur (filterv #(not (identical? % best)) plans)
                   (conj rejected {:kind (:kind best)
                                   :reason :unsupported-lowering}))))))))

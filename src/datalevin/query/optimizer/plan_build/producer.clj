;;
;; Copyright (c) Huahai Yang. All rights reserved.
;; The use and distribution terms for this software are covered by the
;; Eclipse Public License 2.0 (https://opensource.org/license/epl-2-0)
;; which can be found in the file LICENSE at the root of this distribution.
;; By using this software in any fashion, you are agreeing to be bound by
;; the terms of this license.
;; You must not remove this notice, or any other, from this software.
;;
(ns ^:no-doc datalevin.query.optimizer.plan-build.producer
  "Compare a complete plan with a materialized seed and its remaining work.
  Only the scheduler needs to know the priority of the speculative trial."
  (:require
   [datalevin.query.optimizer.delivery :as delivery]
   [datalevin.query.optimizer.requirements :as req]
   [datalevin.query.optimizer.estimates :refer [estimated-plan-size]]
   [datalevin.query.optimizer.memo :as memo]
   [datalevin.query.optimizer.plan-build :refer [build-plan plan-not-joins]]
   [datalevin.query.optimizer.plan-cost
    :refer [estimated-late-cost estimated-plan-cost]]
   [datalevin.query.optimizer.producer-trace :as trace]
   [datalevin.query.optimizer.rewrite :refer [build-graph]]
   [datalevin.query.explain :as qe]
   [datalevin.query.plan :as qplan]
   [datalevin.query.plan.root-ir :as ir]))

(defn planned-context-for-cost
  [context]
  (let [context (build-graph context)]
    ;; The first graph construction ends the normal building phase. Candidate
    ;; materialization and any residual replanning belong to planning time.
    (when (and qe/*explain*
               (not (contains? @qe/*explain* :building-time)))
      (let [parsing-time (long (or (:parsing-time @qe/*explain*) 0))]
        (vswap! qe/*explain* assoc :building-time
                (- (System/nanoTime)
                   (+ (long qplan/*start-time*) parsing-time)))))
    (-> context build-plan plan-not-joins)))

(defn estimated-context-work
  ^double [planned]
  (if (= #{} (:result-set planned))
    0.0
    (let [plan-size (estimated-plan-size planned)
          late      (estimated-late-cost
                      planned plan-size (:access-plans planned))]
      (+ (double (estimated-plan-cost planned))
         (double (:cost late))))))

(defn relation-covering-vars
  [rels vars]
  (let [required (set vars)]
    (some
      (fn [{:keys [attrs] :as rel}]
        (let [slots (into #{} (map #(get attrs %)) required)]
          (when (and (= (count required) (count slots))
                     (every? nat-int? slots))
            rel)))
      rels)))

(defn seed
  "Pass only completed work and its remaining obligations to plan search.
  An exhausted trial cannot supply a partial seed."
  [kind variables {:keys [eligible? context guardrail materialization-cost]}]
  {:kind kind :variables variables
   :context (when eligible? context)
   :materialization-cost materialization-cost
   :decline (or (:phase guardrail) (:reason guardrail)
                :materialization-budget)})

(defn- delivers? [context variables]
  (or (empty? variables)
      (= #{} (:result-set context))
      (relation-covering-vars (:rels context) variables)))

(defn- candidates
  [demand {:keys [baseline producer]}]
  (let [{:keys [context kind variables]} producer
        props (delivery/rows (:required-vars demand))]
    (cond-> [(memo/->Candidate :conventional props baseline)]
      context
      (conj (memo/->Candidate kind (when (delivers? context variables) props)
                              context)))))

(defn- price
  "Only a seed supplying all its keys together earns a residual plan.
  Keep that plan in the memo for binding, without rerunning the trial."
  [{:keys [kind payload]} demand {:keys [baseline-cost producer]}]
  (let [base?    (= kind :conventional)
        context  (if (or base? (= #{} (:result-set payload)))
                   payload
                   (planned-context-for-cost payload))
        residual (if base? baseline-cost (estimated-context-work context))
        work     (if base? 0.0 (:materialization-cost producer))]
    {:cost (+ (double work) (double residual))
     :cost-breakdown {:materialize work :residual residual}
     :size (estimated-plan-size context)
     :plan {:context context
            :required (:required-vars demand)
            :variables (when-not base? (:variables producer))}}))

(defn- bind-residual
  [{:keys [context variables required] :as plan} {:keys [kernel components]}]
  (when (delivers? context variables)
    (case kernel
      :empty (when (= #{} (:result-set context))
               (assoc plan :delivery (delivery/rows required)))
      :conventional
      (let [bound (assoc context :components components)]
        (assoc plan :context bound :delivery (delivery/ordinary-rows bound)))
      nil)))

(def ^:private family
  {:generate candidates :price price :lower (comp ir/ordinary :context)
   :bind bind-residual :bound-properties :delivery :lower-conventional? true})

(defn choose
  "Keep the baseline available until a complete alternative binds."
  [baseline baseline-cost {:keys [kind context decline] :as producer}]
  ;; Keys must coexist at the seed boundary. The residual and baseline
  ;; both owe the original result basis, including hidden witnesses.
  (let [parsed   (:parsed-q baseline)
        required (if (:qfind parsed) (req/basis parsed) #{})
        demand   {:required-vars required :quality :exact :complete? true}
        facts    {:producer producer :baseline baseline
                  :baseline-cost baseline-cost}
        memo     (memo/optimize :residual demand facts family)
        selected (:selected memo)
        rival    (some #(when (= kind (:kind %)) %) (:alternatives memo))]
    (when trace/*trial*
      (trace/residual! kind memo (when-not context decline)))
    {:selected? (= kind (:kind selected))
     :context (or (get-in selected [:plan :context]) baseline)
     :physical-ir (get-in selected [:plan :physical-ir])
     :candidate-cost (:cost rival)
     :residual-cost (get-in rival [:cost-breakdown :residual])}))

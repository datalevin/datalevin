;;
;; Copyright (c) Huahai Yang. All rights reserved.
;; The use and distribution terms for this software are covered by the
;; Eclipse Public License 2.0 (https://opensource.org/license/epl-2-0)
;; which can be found in the file LICENSE at the root of this distribution.
;; By using this software in any fashion, you are agreeing to be bound by
;; the terms of this license.
;; You must not remove this notice, or any other, from this software.
;;
(ns ^:no-doc datalevin.query.optimizer.schedule
  "Choose the next producer of a binding. Each candidate must preserve
  every solution of the conjunction. Only consumed clauses may disappear."
  (:require
   [datalevin.query.optimizer.memo :as memo]
   [datalevin.query.plan.alternative-ir :as ir]))

(defn- generate [_ {:keys [choices]}]
  (map (fn [{:keys [kind entity] :as choice}]
         (memo/->Candidate kind {:bindings (if entity #{entity} #{})
                                 :quality :exact
                                 :complete? true} choice))
       choices))

(defn- price [{:keys [kind payload]} _ {:keys [pending estimate]}]
  (let [priced (estimate payload)]
    (assoc priced :plan {:kind kind :pending pending :producer payload
                         :idxs (:selected-idxs payload)
                         :value (:plan priced)})))

(defn- bind-prefix
  [{:keys [kind pending producer physical-ir value]} {:keys [kernel idxs]}]
  (when (and (= kind kernel (:kind producer))
             (= idxs (:selected-idxs producer))
             (= (:selected-clauses producer) (mapv pending idxs))
             (if-let [{:keys [idx clause]} (:candidate producer)]
               (and (= [idx] idxs)
                    (= clause (pending idx)))
               true))
    {:kernel kernel :producer producer :idxs idxs
     :physical-ir physical-ir :value value}))

(def ^:private family
  {:generate generate :price price :lower ir/schedule :bind bind-prefix})

(defn choose [entity pending choices estimate]
  (memo/optimize [:prefix entity]
                 {:required-vars (if entity #{entity} #{})
                  :quality :exact :complete? true}
                 {:pending (vec pending) :choices choices :estimate estimate}
                 family))

(defn clause-memo
  "Rank eligible positions without imposing a common output variable.
  The caller supplies the clauses admitted by its scope and binding checks."
  [kind pending candidates estimate]
  (let [choices (map (fn [{:keys [idx clause] :as candidate}]
                       {:kind kind :selected-idxs [idx]
                        :selected-clauses [clause] :candidate candidate})
                     candidates)]
    (choose nil pending choices (comp estimate :candidate))))

(defn selected-clause [memo]
  (when-let [{:keys [idxs producer physical-ir]}
             (get-in memo [:selected :plan])]
    (assoc (:candidate producer) :idx (first idxs)
           :physical-ir physical-ir)))

(defn next-clause [kind pending candidates estimate]
  (selected-clause (clause-memo kind pending candidates estimate)))

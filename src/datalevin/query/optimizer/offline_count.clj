;;
;; Copyright (c) Huahai Yang. All rights reserved.
;; The use and distribution terms for this software are covered by the
;; Eclipse Public License 2.0 (https://opensource.org/license/epl-2.0)
;; which can be found in the file LICENSE at the root of this distribution.
;; By using this software in any fashion, you are agreeing to be bound by
;; the terms of this license.
;; You must not remove this notice, or any other, from this software.
;;
(ns ^:no-doc datalevin.query.optimizer.offline-count
  "Compare exact counts of a connected component before result projection."
  (:require
   [datalevin.db :as db]
   [datalevin.parser :as dp]
   [datalevin.query.optimizer.count :as suffix]
   [datalevin.query.optimizer.count-anchor :as anchor]
   [datalevin.query.optimizer.count-bitmap :as bitmap]
   [datalevin.query.optimizer.count-bridge :as bridge]
   [datalevin.query.optimizer.memo :as memo]
   [datalevin.query.optimizer.plan-build.scan :as scan]
   [datalevin.query.plan :as plan]
   [datalevin.query.plan.terminal :as terminal])
  (:import
   [datalevin.db DB]
   [datalevin.storage Store]))

(defn assignment-query
  "Count the named assignments produced by :where. A narrower projection
  can turn a many-valued witness into an existence test. Respect the
  parser's scope for local variables in negation and disjunction."
  [parsed]
  (assoc parsed
         :qfind (dp/->FindRel (dp/collect-vars-distinct (:qwhere parsed)))
         :qwith nil :qhaving nil :qreturn-map nil
         :qorder nil :qoffset nil :qlimit nil))

(defn- properties [entities]
  ;; A disconnected query multiplies these counts. Every entity scan in
  ;; this component must contribute once, including hidden witnesses.
  {:complete? true :quality :exact
   :reduction [:count-assignments (frequencies entities)]})

(defn- ordinary [database steps estimates local?]
  (let [prefix (when (and local?
                          (< 1 (count steps)))
                 (if (= :hash-join (plan/step-type (peek steps)))
                   (pop steps)
                   (:prefix (terminal/posting-count-plan
                              database steps plan/step-type))))
        size   (when prefix (:size (get estimates (:out (peek prefix)))))]
    {:kind :steps :plan {:steps steps :size size}
     :cost (when size (:cost (get estimates (:out (peek steps)))))}))

(defn- shapes [database schema nodes]
  (let [vars (into {} (map (fn [[e node]]
                             [e (anchor/scalar-node-vars schema e node)]))
                   nodes)]
    (when (every? some? (vals vars))
      (let [shared (into #{} (keep (fn [[v n]] (when (< 1 (long n)) v)))
                         (frequencies (mapcat val vars)))]
        ;; The bitmap chain needs two entity keys and leaves just one
        ;; fact. A bridge needs both endpoints plus the connector. Neither
        ;; can be an anchor with at least two independent scalar leaves.
        (filterv (comp seq last)
                 [[:anchor anchor/plans
                   (anchor/shapes schema nodes vars shared)]
                  [:bridge bridge/plans
                   (bridge/shapes schema nodes vars shared)]
                  [:bitmap bitmap/plans
                   (bitmap/shapes database schema nodes vars)]])))))

(defn- offer [kind {:keys [entities cost] :as choice}]
  ;; Preserve the switching margins on elapsed cost. Bridges need 10%
  ;; savings and the other builds need 20%.
  {:kind kind :properties (properties entities) :plan choice
   :cost (/ (double cost) (if (= kind :bridge) 0.9 0.8))})

(defn- alternatives
  [{:keys [database] :as component} nodes steps estimates original]
  (when (and (<= 3 (count nodes) 8)
             (= (count nodes) (count (:out (peek steps))))
             (every? #(#{:init :merge :link :hash-join} (plan/step-type %))
                     steps))
    (let [schema (db/-schema database)]
      (when-let [families (seq (shapes database schema nodes))]
        (let [nodes     (scan/update-nodes database nodes)
              component (assoc component :nodes nodes :schema schema)]
          (when (scan/within-scan-limit? database nodes anchor/scan-row-limit)
            (into []
                  (mapcat
                    (fn [[kind generate shapes]]
                      (map #(offer kind %)
                           (generate component estimates original shapes))))
                  families)))))))

(defn- compare-plans
  [{:keys [database] :as component} graph steps estimates local?]
  (let [entities (:out (peek steps))
        demand   (properties entities)
        steps    (filterv #(not= :identity (plan/step-type %)) steps)
        suffixes (when local?
                   (suffix/component-alternatives
                     component steps estimates plan/step-type))
        counts   (mapv #(assoc % :properties demand)
                       (if (seq suffixes)
                         suffixes
                         [(ordinary database steps estimates local?)]))
        base     (memo/choose-realized demand (first counts) (rest counts) 0.0)
        rivals   (when (and local?
                            (:cost base))
                   (alternatives component (select-keys graph entities)
                                 steps estimates
                                 (assoc (:plan base) :cost (:cost base))))
        selected (memo/choose-realized demand base rivals 0.0)]
    {:demand demand :alternatives (into counts rivals)
     :selected selected :fallback base}))

(defn plan
  "Retain the original executable count for a declined build. Acquiring
  its suffix evidence again could exhaust the remaining allowance."
  [database graph steps estimates]
  (if (and (instance? DB database)
           (instance? Store (.-store ^DB database))
           (not (scan/writing? database))
           (not (db/pending-tx-cache? database)))
    (db/with-read-view
      database
      #(compare-plans {:database database :rows (volatile! {})
                       :counters (volatile! {})}
                      graph steps estimates true))
    (compare-plans {:database database} graph steps estimates false)))

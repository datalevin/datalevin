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
   [datalevin.query.optimizer.evidence :as evidence]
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
         ::scan/retain? true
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

(defn- fresh-nodes [database graph scans entities]
  (when (and (:revision scans)
             (identical? graph (:graph scans))
             (identical? database (:database scans))
             (= (evidence/revision database) (:revision scans)))
    (select-keys (:nodes scans) entities)))

(defn- component
  "Reuse base measurements from this invocation. A cached plan supplies
  no observations. Reprice its scans only for eligible build shapes."
  [database graph steps scans]
  (let [entities (:out (peek steps))
        raw      (select-keys graph entities)
        fresh    (fresh-nodes database graph scans entities)
        schema   (when (and (<= 3 (count raw) 8)
                            (= (count raw) (count entities))
                            (every? #(#{:init :merge :link :hash-join}
                                       (plan/step-type %))
                                    steps))
                   (db/-schema database))
        families (when schema (seq (shapes database schema raw)))
        nodes    (or fresh (when families (scan/update-nodes database raw)))]
    {:database database :nodes nodes :schema schema :families families
     :rows (volatile! (scan/attribute-rows nodes)) :counters (volatile! {})}))

(defn- alternatives
  [{:keys [database nodes families] :as component} estimates original]
  (when (and families
             (scan/within-scan-limit? database nodes anchor/scan-row-limit))
    (into []
          (mapcat
            (fn [[kind generate shapes]]
              (map #(offer kind %)
                   (generate component estimates original shapes))))
          families)))

(defn- compare-plans
  [database graph steps estimates scans local?]
  (let [entities (:out (peek steps))
        demand   (properties entities)
        steps    (filterv #(not= :identity (plan/step-type %)) steps)
        original (ordinary database steps estimates local?)
        ;; Every alternative needs a priced prefix before the final join.
        ;; Avoid acquiring base scans if no comparison is possible.
        search   (when (get-in original [:plan :size])
                   (component database graph steps scans))
        suffixes (when search
                   (suffix/component-alternatives
                     search steps estimates plan/step-type))
        counts   (mapv #(assoc % :properties demand)
                       (if (seq suffixes) suffixes [original]))
        base     (memo/choose-realized demand (first counts) (rest counts) 0.0)
        rivals   (when (and search
                            (:cost base))
                   (alternatives search estimates
                                 (assoc (:plan base) :cost (:cost base))))
        selected (memo/choose-realized demand base rivals 0.0)]
    {:demand demand :alternatives (into counts rivals)
     :selected selected :fallback base}))

(defn plan
  "Retain the original executable count for a declined build. Acquiring
  its suffix evidence again could exhaust the remaining allowance."
  ([database graph steps estimates]
   (plan database graph steps estimates nil))
  ([database graph steps estimates scans]
   (if (and (instance? DB database)
            (instance? Store (.-store ^DB database))
            (not (scan/writing? database))
            (not (db/pending-tx-cache? database)))
     (db/with-read-view
       database #(compare-plans database graph steps estimates scans true))
     (compare-plans database graph steps estimates nil false))))

;;
;; Copyright (c) Huahai Yang. All rights reserved.
;; The use and distribution terms for this software are covered by the
;; Eclipse Public License 2.0 (https://opensource.org/license/epl-2-0)
;; which can be found in the file LICENSE at the root of this distribution.
;; By using this software in any fashion, you are agreeing to be bound by
;; the terms of this license.
;; You must not remove this notice, or any other, from this software.
;;
(ns ^:no-doc datalevin.query.optimizer.delivery
  "Describe native result producers from their own layouts. No consumer
  request or cardinality estimate participates in this calculation."
  (:require
   [clojure.set :as set]
   [datalevin.query.optimizer.requirements :as req]
   [datalevin.query.plan.alternative-ir :as alternative]
   [datalevin.query.plan.columns :as cols]
   [datalevin.query.plan.root-ir :as ir]))

(defn rows [bindings]
  {:complete? true :quality :exact :bindings bindings})

(defn- collected [symbols]
  (when (seq symbols)
    (assoc (rows (set symbols)) :tuple-columns symbols)))

(defn- reduction [outputs hidden]
  (when-let [result (req/reduced-output outputs hidden)]
    (assoc (rows (:group-by result)) :reduction result)))

(defn- fixed [ops vars]
  (when (= (count ops) (count vars))
    (reduction (mapv vector ops vars) #{})))

(defn- output [op v]
  (case op
    :key [:key v]
    (:avg :count :count-distinct :sum) [(symbol op) v]
    nil))

(defn- counts [{:keys [entity slot-vars physical-ir]}]
  (let [outputs (get-in physical-ir [:sink :outputs])]
    (reduction
      (mapv (fn [[op slot :as term]]
              (if (= term [:count])
                ['count entity]
                (when (#{:key :count-distinct} op)
                  (output op (get slot-vars slot)))))
            outputs)
      #{})))

(defn- fused
  "The compiled count instruction needs no value load. Its original input
  slot still identifies the counted variable. Other operations read the
  slot specified by the program."
  [{:keys [columns witness-slots aggregate-columns physical-ir] :as choice}]
  (let [vars    (set/map-invert columns)
        program (or physical-ir (ir/fused choice))
        outputs (get-in program [:sink :outputs])]
    (when (and (= (count columns) (count vars))
               (set? witness-slots)
               (= (count aggregate-columns) (count outputs)))
      (reduction
        (mapv (fn [[op slot :as term] original]
                (output op (get vars (if (= term [:count]) original slot))))
              outputs aggregate-columns)
        (into #{} (map vars) witness-slots)))))

(defn- branch-quantities [numeric {:keys [attr]}]
  (if (contains? numeric attr)
    #{:multiplicity :sum :min :max}
    #{:multiplicity}))

(defn- product
  "Identify witnesses by variable before sharing a counter for repeated
  uses of an attribute. Each retained occurrence needs its own weight."
  [{:keys [factors columns output-vars weights weight-vars grouped? order
           numeric]}]
  (let [per        (:per (first factors))
        sources    (into {per :db/id} (map (juxt :var :attr)) factors)
        basis      (into #{per} weight-vars)
        quantities #(branch-quantities numeric %)]
    (when (and (= (count sources) (inc (count factors)))
               (every? #(= per (:per %)) factors)
               (= (set order) (into #{} (map :attr) factors))
               (= (count basis) (inc (count weight-vars)))
               (every? sources weight-vars)
               (every? basis output-vars)
               (= weights (mapv sources weight-vars))
               (= (mapv second columns) (mapv sources output-vars))
               (= grouped? (boolean (some #(= :entity (first %)) columns))))
      (let [outputs (mapv (fn [[op] v] [(if (= op :entity) :key op) v])
                          columns output-vars)
            hidden  (reduce disj basis output-vars)]
        (when-let [props (reduction outputs hidden)]
          (assoc props :bindings #{per}
                 :contributions (req/contributions factors quantities)))))))

(defn properties
  "Return nil if the producer cannot identify every result column."
  [{:keys [symbols factors residual summary output-vars slot-vars physical-ir]
    :as choice}]
  (case (:operator summary)
    :column-scan
    (let [outputs (get-in physical-ir [:sink :outputs])]
      (when (= symbols (mapv #(get slot-vars %) outputs))
        (collected symbols)))
    (:triangle-join :generic-join)
    (if (seq residual)
      (rows (into (set symbols)
                  (mapcat #(:provides (req/clause-deps {} %))) residual))
      (collected symbols))
    (:triangle-count :generic-count)
    (reduction [['count (first symbols)]] (set (next symbols)))
    :counts (counts choice)
    :fused-aggregate (fused choice)
    :grouped-reference (fixed '[:key count-distinct count] output-vars)
    :shared-neighbor-count (fixed '[:key :key count] output-vars)
    (when factors (product choice))))

(defn- bound-product
  "Resolve the actual offsets used for weighting and output back to the
  attributes in the winning program. The entity slot is -1."
  [{:keys [physical-ir checks offsets columns] :as choice}]
  ;; Numeric branches occupy five state slots. An offset identifies a
  ;; state block, so it need not be the position of its operator.
  (when-let [{:keys [slots order numeric]} (alternative/analyze physical-ir)]
    (let [attrs (set/map-invert slots)
          field (fn [[op slot]] [op (if (= -1 slot) :db/id (get attrs slot))])]
      (when (= order (mapv attrs checks))
        (product (assoc choice :columns (mapv field columns)
                        :order order :weights (mapv attrs offsets)
                        :numeric numeric))))))

(defn ordinary-rows
  "Read the final column layout of each scheduled component. Late clauses
  can add bindings only after their inputs are available."
  [{:keys [components plan rels late-clauses] :as context}]
  (let [components (or components (:operators (ir/ordinary context)))
        inputs (into #{} (mapcat (comp keys :attrs)) rels)
        bound  (reduce
                 (fn [bound {:keys [source component]}]
                   (let [stages (get-in plan [source component])
                         step   (peek (:steps (last stages)))]
                     (into bound (map cols/column-var) (:cols step))))
                 inputs components)]
    (rows (reduce (fn [available clause]
                    (let [deps (req/clause-deps context clause)]
                      (if (req/clause-ready? available deps)
                        (into available (:provides deps))
                        available)))
                  bound late-clauses))))

(defn bound-properties
  "Check what the selected kernel will deliver after binding its slots."
  [{:keys [kernel choice]}]
  (case kernel
    :empty (rows (req/basis (:parsed-q choice)))
    (:conventional :merged-datoms) (ordinary-rows choice)
    :factored-aggregate (bound-product choice)
    (:counts :joined-counts :distinct-keys :posting-counts) (counts choice)
    (:aggregate :fused-aggregate) (fused choice)
    (:project :graph :grouped-reference :shared-neighbor-count)
    (properties choice)
    nil))

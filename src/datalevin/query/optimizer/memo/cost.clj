;;
;; Copyright (c) Huahai Yang. All rights reserved.
;; The use and distribution terms for this software are covered by the
;; Eclipse Public License 2.0 (https://opensource.org/license/epl-2.0)
;; which can be found in the file LICENSE at the root of this distribution.
;; By using this software in any fashion, you are agreeing to be bound by
;; the terms of this license.
;; You must not remove this notice, or any other, from this software.
;;
(ns ^:no-doc datalevin.query.optimizer.memo.cost
  "Rank alternatives after the consumer has checked their legality.
  Independent of physical plan types so step planning can use it too."
  (:require
   [datalevin.query.optimizer.allowance :as allowance]))

(defn cheaper
  "Prefer the first alternative on a cost tie."
  [left right]
  (if (neg? (compare (:cost right) (:cost left))) right left))

(defn choose
  "Compare two legal implementations on the current input. The incumbent
  wins ties. Report both prices in the invocation's evidence account."
  [operation incumbent rival]
  (let [winner (cheaper incumbent rival)]
    (allowance/record-choice! operation (:kind winner) incumbent rival)
    winner))

(defn pattern-count
  "Count the bound and free patterns in the nodes being planned. Predicates
  attached to a pattern add no separate unit of planning work."
  ^long [nodes]
  (reduce (fn [^long n node]
            (+ n (count (:bound node)) (count (:free node))))
          0 nodes))

(def ^:dynamic *planning-per-pattern*
  "Planning work per pattern. Bind only for replay with a fresh plan cache."
  ;; Provisional threshold from the JOB and RDF cache reuse sweeps.
  ;; Higher prices can skip useful join searches on skewed inputs.
  ;; See reuse-2026-12-27/price-grid in doc/measurements/vldb2027/planning-cost.
  5600.0)

(defn planning-cost ^double [^long patterns]
  (* (double *planning-per-pattern*) patterns))

(def ^:dynamic *planning-per-target*
  "Provisional cost of estimating one unmet target for one prefix.
  JOB measured about 570 ns at 241 ns per work unit."
  2.5)

(defn estimate-price
  ^double [^long targets ^long prefixes]
  (* (double *planning-per-target*) targets prefixes))

(defn estimate?
  "Buy the detailed suffix comparison only if its projected savings
  exceed the cost of pricing all participating prefixes."
  [operation ^double savings ^long targets ^long prefixes]
  (let [price (estimate-price targets prefixes)
        buy?  (and (pos? targets)
                   (> savings price))]
    (when (:decisions allowance/*account*)
      (allowance/record-choice!
        operation (if buy? :estimate :skip)
        {:kind :skip :cost (max 0.0 savings)}
        {:kind :estimate :cost price}))
    buy?))

(defn explore?
  "Even a free replacement can save at most the incumbent's remaining
  work. Compare it with acquiring evidence and planning the next alternative.
  The caller must already have a legal plan. Never use this as a row bound."
  [operation ^double incumbent ^double acquisition ^long patterns]
  (let [price    (+ acquisition (planning-cost patterns))
        explore? (> incumbent price)]
    (when (:decisions allowance/*account*)
      (allowance/record-choice!
        operation (if explore? :explore :execute)
        {:kind :execute :cost incumbent}
        {:kind :explore :cost price}))
    explore?))

(defn winner [frontier]
  (case (count frontier)
    0 nil
    1 (first frontier)
    (reduce cheaper frontier)))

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

(defn winner [frontier]
  (case (count frontier)
    0 nil
    1 (first frontier)
    (reduce cheaper frontier)))

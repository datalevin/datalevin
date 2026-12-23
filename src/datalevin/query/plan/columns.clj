;;
;; Copyright (c) Huahai Yang. All rights reserved.
;; The use and distribution terms for this software are covered by the
;; Eclipse Public License 2.0 (https://opensource.org/license/epl-2-0)
;; which can be found in the file LICENSE at the root of this distribution.
;; By using this software in any fashion, you are agreeing to be bound by
;; the terms of this license.
;; You must not remove this notice, or any other, from this software.
;;
(ns ^:no-doc datalevin.query.plan.columns
  "Plan column layouts and decide when to scan retained columns."
  (:require
   [datalevin.parser])
  (:import
   [datalevin.parser Constant DefaultSrc Variable]))

(defn scan-pattern
  "Return the logical field of a local scalar scan before schema checks."
  [{:keys [source pattern]}]
  (let [[entity attr value] pattern]
    (when (and (= 3 (count pattern))
               (or (instance? DefaultSrc source) (= '$ (:symbol source)))
               (instance? Variable entity)
               (instance? Variable value)
               (instance? Constant attr)
               (keyword? (:value attr)))
      {:entity (:symbol entity) :attr (:value attr)
       :variable (:symbol value)})))

(defn broad-scan?
  "Keep the index when it would visit under 5% of a projected input.
  Use the size of the candidate group, which can be smaller than the
  anchor population when some entities lack required attributes."
  [rows visits]
  (>= (double visits) (* 0.05 (double rows))))

(defn lookup-inputs
  "Tuple slots read by an indexed lookup, including an independent
  posting guard. A guard on the expansion key already uses index."
  [{:keys [index fidx posting-guard-index attrs-v]}]
  (when (some? index)
    (if attrs-v
      (cons index (keep (comp :fidx second) attrs-v))
      (cond-> [index]
        (some? fidx) (conj fidx)
        (some? posting-guard-index) (conj posting-guard-index)))))

(defn column-var
  "Return the relation key used for a plan column."
  [col]
  (if (set? col) (some #(when (symbol? %) %) col) col))

(defn cols->attrs
  [cols]
  (persistent!
    (reduce-kv
      (fn [m i col] (assoc! m (column-var col) i))
      (transient {}) cols)))

(defn find-index
  "Return the first column matching an attribute or variable, including
  aliases."
  [a-or-v cols]
  (when a-or-v
    (let [n (count cols)]
      (loop [i 0]
        (when (< i n)
          (let [col (nth cols i)]
            (if (if (set? col) (contains? col a-or-v) (= col a-or-v))
              i
              (recur (inc i)))))))))

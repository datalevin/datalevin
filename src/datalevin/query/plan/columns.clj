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
  "Resolve variables and attribute aliases in plan tuple layouts.")

(defn cols->attrs
  [cols]
  (persistent!
    (reduce-kv
      (fn [m i col]
        (let [v (if (set? col)
                  (some #(when (symbol? %) %) col)
                  col)]
          (assoc! m v i)))
      (transient {}) cols)))

(defn find-index
  "Return the first column matching an attribute or variable, including aliases."
  [a-or-v cols]
  (when a-or-v
    (let [n (count cols)]
      (loop [i 0]
        (when (< i n)
          (let [col (nth cols i)]
            (if (if (set? col) (contains? col a-or-v) (= col a-or-v))
              i
              (recur (inc i)))))))))

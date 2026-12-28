;;
;; Copyright (c) Huahai Yang. All rights reserved.
;; The use and distribution terms for this software are covered by the
;; Eclipse Public License 2.0 (https://opensource.org/license/epl-2-0)
;; which can be found in the file LICENSE at the root of this distribution.
;; By using this software in any fashion, you are agreeing to be bound by
;; the terms of this license.
;; You must not remove this notice, or any other, from this software.
;;
(ns ^:no-doc datalevin.query.source.common
  "Shared planning and reservation helpers for query sources."
  (:require
   [clojure.set :as set]
   [datalevin.query.source.control :as control]
   [datalevin.query.source.runtime :as rt]
   [datalevin.query.source.value :refer [fail!]]
   [datalevin.timeout :as timeout]))

(defn retain-all!
  "Attach a snapshot of reservations to one idempotent runtime cleanup."
  [runtime tokens]
  (rt/own! runtime #(doseq [token tokens] (control/release! token))))

(defn head-vars
  "Return rule head symbols in argument order, required before free."
  [{{:keys [required free]} :vars}]
  (mapv :symbol (concat required free)))

(defn schedule-operations
  "Bind the columns of the first ready operation until no more can run.
  Return [known pending missing], where missing contains the unbound
  requirements of the pending operations."
  [check! initial operations]
  (loop [known   initial
         pending operations]
    (check!)
    (if-let [ready (some #(when (set/subset? (:requires %) known) %) pending)]
      (recur (into known (:columns ready))
             (filterv #(not (identical? ready %)) pending))
      [known pending (set/difference (into #{} (mapcat :requires) pending)
                                     known)])))

(defn input-seeds
  "Prefer missing variables with no pending producer. If dependencies
  form a cycle, allow any missing variable the caller can supply."
  [available pending missing]
  (let [roots (set/difference missing (into #{} (mapcat :columns) pending))]
    (set/intersection available (if (seq roots) roots missing))))

(defn optional-plan
  "Return nil only when a candidate declines during planning. Propagate
  cancellation, resource limits and contract violations unchanged."
  [plan]
  (try
    (plan)
    (catch clojure.lang.ExceptionInfo e
      (let [{:keys [error phase]} (ex-data e)]
        (when-not (and (= :query-source/unsupported error)
                       (= :planning phase))
          (throw e))))))

(defn- text-compare
  "Compare Unicode code points, including supplementary characters. Java's
  UTF-16 string ordering is different for some valid identifiers."
  [^String a ^String b check!]
  (loop [i 0
         j 0
         n 0]
    (timeout/check-every! n timeout/short-mask (check!))
    (cond
      (= i (.length a)) (if (= j (.length b)) 0 -1)
      (= j (.length b)) 1
      :else             (let [x (.codePointAt a i)
                              y (.codePointAt b j)]
                          (if (= x y)
                            (recur (+ i (Character/charCount x))
                                   (+ j (Character/charCount y)) (inc n))
                            (compare x y))))))

(defn- key-tag
  ^long [x]
  (cond (nil? x)    0 (integer? x) 1 (symbol? x) 2 (keyword? x) 3
        (string? x) 4 (vector? x)  5
        :else       (fail! :query-source/invalid :planning)))

(defn compare-keys
  "Compare admitted structural identifiers in canonical Unicode/numeric order."
  ^long [a b check!]
  (let [tag   (key-tag a)
        other (key-tag b)]
    (if (not= tag other) (compare tag other)
        (case tag
          0 0
          1 (compare a b)
          2 (text-compare (str a) (str b) check!)
          3 (let [n (compare-keys (namespace a) (namespace b) check!)]
              (if (zero? n) (text-compare (name a) (name b) check!) n))
          4 (text-compare a b check!)
          5 (loop [i 0]
              (check!)
              (cond (= i (count a)) (if (= i (count b)) 0 -1)
                    (= i (count b)) 1
                    :else (let [c (compare-keys (nth a i) (nth b i) check!)]
                            (if (zero? c) (recur (inc i)) c))))))))

(defn canonical
  "Order structural keys with the invocation's cancellation check."
  [check! identifiers]
  (vec (sort #(compare-keys %1 %2 check!) identifiers)))

(defn canonical-columns
  "Order a column layout by variable using the same structural ordering."
  [check! columns]
  (vec (sort #(compare-keys (:variable %1) (:variable %2) check!) columns)))

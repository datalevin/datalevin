;;
;; Copyright (c) Huahai Yang. All rights reserved.
;; The use and distribution terms for this software are covered by the
;; Eclipse Public License 2.0 (https://opensource.org/license/epl-2-0)
;; which can be found in the file LICENSE at the root of this distribution.
;; By using this software in any fashion, you are agreeing to be bound by
;; the terms of this license.
;; You must not remove this notice, or any other, from this software.
;;
(ns ^:no-doc datalevin.query-util
  "Some utility functions for Datalog query processing"
  (:require
   [clojure.string :as str]
   [datalevin.query.shape :as shape]
   [datalevin.util :as u :refer [cond+ raise]])
  (:import
   [java.util List]
   [datalevin.utl QueryKey$KeySet QueryKey$KeyAccumulator]))

(def ^{:dynamic true
       :doc     "List of symbols in current pattern that might potentiall be
  resolved to refs"}
  *lookup-attrs* nil)

(def ^{:dynamic true
       :doc     "Default pattern source. Lookup refs, patterns, rules will be
  resolved with it"}
  *implicit-source* nil)

(defn intersect-keys
  [attrs1 attrs2]
  (u/intersection (set (keys attrs1)) (set (keys attrs2))))

;; Raw form helpers also remain available here to existing callers.
(def source? shape/source?)
(def free-var? shape/free-var?)
(def placeholder? shape/placeholder?)
(def binding-var? shape/binding-var?)
(def lookup-ref? shape/lookup-ref?)
(def clause-head shape/clause-head)
(def clause-args shape/clause-args)
(def quoted-form? shape/quoted-form?)
(def collect-vars shape/collect-vars)
(def collect-fn-arg-vars shape/collect-fn-arg-vars)
(def call-vars shape/call-vars)

(defn placeholder-sym
  [sym]
  (let [raw  (str sym)
        base (-> raw
                 (str/replace "/" "_")
                 (#(if (str/starts-with? % "?") (subs % 1) %)))]
    (symbol (str "?placeholder__" base))))

(defn get-v
  [pattern]
  (when (< 2 (count pattern))
    (let [v (nth pattern 2)]
      (if (= v '_)
        (gensym "?placeholder")
        v))))

(defn replace-blanks
  "Replace all _ (blank) placeholders in a pattern with unique gensym'd
  variables.
   This ensures that _ in different patterns (or different positions) are not
   incorrectly unified."
  [pattern]
  (mapv (fn [el] (if (= el '_) (gensym "?blank") el)) pattern))

(def rule-head #{'_ 'or 'or-join 'and 'not 'not-join})

(defn rule?
  [context clause]
  (cond+
    (not (sequential? clause))
    false

    :let [head (shape/clause-head clause)]

    (not (symbol? head))
    false

    (shape/free-var? head)
    false

    (contains? rule-head head)
    false

    (not (contains? (:rules context) head))
    (raise "Unknown rule '" head " in " clause
           {:error :query/where :form clause})

    :else true))

(defn ordering-terms
  "Normalize an ordering specification into a vector of term vectors."
  [ordering]
  (if (every? sequential? ordering)
    (vec ordering)
    (mapv vec (partition-all 2 ordering))))

(defn relation-distinct-values
  "Return the set of distinct values of `sym` in relation `rel`."
  [rel sym]
  (let [idx    (long ((:attrs rel) sym))
        tuples ^List (:tuples rel)
        values (QueryKey$KeySet.)]
    (dotimes [i (.size tuples)]
      (.add values (aget ^objects (.get tuples i) idx)))
    values))

(defn relation-distinct-count
  "Count distinct relation values with the shared key semantics."
  ^long [rel sym]
  (let [idx    (long ((:attrs rel) sym))
        tuples ^List (:tuples rel)
        values (QueryKey$KeyAccumulator.)]
    (dotimes [i (.size tuples)]
      (.add values (aget ^objects (.get tuples i) idx)))
    (long (.size values))))

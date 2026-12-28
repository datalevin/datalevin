;;
;; Copyright (c) Huahai Yang. All rights reserved.
;; The use and distribution terms for this software are covered by the
;; Eclipse Public License 2.0 (https://opensource.org/license/epl-2-0)
;; which can be found in the file LICENSE at the root of this distribution.
;; By using this software in any fashion, you are agreeing to be bound by
;; the terms of this license.
;; You must not remove this notice, or any other, from this software.
;;
(ns ^:no-doc datalevin.query.optimizer.plan-build.best-first
  "Bounded A* over ordered join prefixes retained by the property memo."
  (:require
   [datalevin.query.optimizer.allowance :as allowance]
   [datalevin.query.optimizer.estimates :as estimates]
   [datalevin.query.optimizer.evidence :as evidence]
   [datalevin.query.optimizer.memo :as memo]
   [datalevin.query.optimizer.memo.cost :as cost])
  (:import
   [datalevin.utl DPKey]
   [java.util Comparator HashSet PriorityQueue]))

(set! *warn-on-reflection* true)
(set! *unchecked-math* :warn-on-boxed)

(def ^:dynamic *options*
  "Opt-in search on ordinary native joins. Bind a map with optional
  :max-expansions, :max-queued, :seed-width, :zero-bound? and
  :price-expansion?."
  nil)

(defrecord ^:private Prefix [cost tables serial])

(def ^:private by-bound
  (reify Comparator
    (compare [_ a b]
      (let [c (Long/compare (long (:cost a)) (long (:cost b)))]
        (if (zero? c)
          (Long/compare (long (:serial a)) (long (:serial b)))
          c)))))

(defn- seeds
  "Diversify the initial descent by covered subset. All other orders and
  physical rivals remain in the queue for best-first search."
  [^PriorityQueue queue children ^long width]
  (let [seen (HashSet.)]
    (reduce
      (fn [selected child]
        (let [key (ffirst (peek (:tables child)))
              id  (if (instance? DPKey key) (.members ^DPKey key) key)]
          (if (and (< (count selected) width)
                   (.add seen id))
            (conj selected child)
            (do (.add queue child) selected))))
      [] (sort by-bound children))))

(defn- expand-prefix
  [expand lower-bound tables goal? next-id]
  (for [[key entry] (expand (peek tables))
        prefix      (memo/prefixes entry)]
    (let [plan (dissoc prefix ::memo/rival)
          h    (if (or goal? (nil? lower-bound))
                 0
                 (long (lower-bound key plan)))
          rank (estimates/add-plan-cost (long (:cost plan)) h)
          id   (vswap! next-id #(inc (long %)))]
      (->Prefix rank (conj tables {key plan}) id))))

(defn- price-stop? [winner current]
  ;; The cheapest queued bound caps what any continuation could save.
  ;; Experimentally price one expansion as one pattern.
  (let [gap (- (long (:cost winner)) (long (:cost current)))]
    (not (cost/explore? :prefix-search (double gap) 0.0 1))))

(defn search
  "Expand the roots together to establish ordinary first-hop observations.
  Each later state retains its exact path, including the physical rival
  chosen at each step. The bound covers the remaining work under the
  current prices. Both the initial descent and the queue spend the same
  expansion budget."
  [n roots expand lower-bound options]
  (let [limit   (long (:max-expansions options 256))
        width   (long (:max-queued options 2048))
        beam    (min (long (:seed-width options 8))
                     (max 1 (quot (- limit (count roots))
                                  (max 1 (- (long n) 2)))))
        bound   (when-not (:zero-bound? options) lower-bound)
        queue   (PriorityQueue. 32 ^Comparator by-bound)
        next-id (volatile! 0)
        finish
        (fn [winner expanded peak reason]
          {:tables (:tables winner) :cost (:cost winner) :reason reason
           :expanded expanded :peak-queued peak})]
    (loop [active [(->Prefix 0 [roots] 0)]
           winner nil
           used   0
           peak   0]
      (let [batch   (or (seq active) (when-let [p (.poll queue)] [p]))
            current (first batch)
            work    (if (zero? used) (count roots) (count batch))]
        (cond
          (nil? current) (finish winner used peak :exhausted)
          (and winner
               (<= (long (:cost winner)) (long (:cost current))))
          (finish winner used peak :bound)
          (> (+ used work) limit) (finish winner used peak :expansion-limit)
          (and winner
               (:price-expansion? options)
               (price-stop? winner current))
          (finish winner used peak :planning-cost)
          :else
          (let [goal?    (= (inc (count (:tables current))) n)
                children (mapcat #(expand-prefix expand bound (:tables %)
                                                 goal? next-id)
                                 batch)
                used     (+ used work)]
            (if goal?
              (recur nil (reduce #(if %1 (memo/cheaper %1 %2) %2)
                                 winner children)
                     used peak)
              (let [room   (- width (.size queue))
                    offers (vec (take (inc room) children))]
                (if (> (count offers) room)
                  (finish winner used peak :queue-limit)
                  (let [next (if winner
                               (do (.addAll queue offers) nil)
                               (seeds queue offers beam))]
                    (recur next winner used (max peak (.size queue)))))))))))))

(defn plan-tables [n roots expand lower-bound]
  (let [{:keys [tables reason] :as result}
        (search n roots expand lower-bound *options*)]
    (allowance/record! :best-first reason)
    (when evidence/*trace*
      (swap! evidence/*trace* update :best-first (fnil conj [])
             (assoc (dissoc result :tables) :nodes n)))
    tables))

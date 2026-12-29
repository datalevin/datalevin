;;
;; Copyright (c) Huahai Yang. All rights reserved.
;; The use and distribution terms for this software are covered by the
;; Eclipse Public License 2.0 (https://opensource.org/license/epl-2.0)
;; which can be found in the file LICENSE at the root of this distribution.
;; By using this software in any fashion, you are agreeing to be bound by
;; the terms of this license.
;; You must not remove this notice, or any other, from this software.
;;
(ns ^:no-doc datalevin.query.optimizer.shared-neighbor
  "Offer a self-join reduction to root selection. Confirm its cost on the
  realized adjacency before building any pair counts."
  (:require
   [clojure.set :as set]
   [datalevin.constants :as c]
   [datalevin.query.optimizer.allowance :as allowance]
   [datalevin.query.shape :as shape])
  (:import
   [datalevin.parser FindRel]))

(defn- memory-fit?
  ;; Charge the primitive maps and any temporary bitmaps to the same limit.
  ([entries] (memory-fit? entries 0))
  ([^long entries ^long scratch]
   (<= (+ (* 48.0 entries) scratch) (/ (.maxMemory (Runtime/getRuntime)) 8.0))))

(defn- profitable? [^long edges ^long wedges]
  ;; One counter update per unordered witness replaces two materialized
  ;; join tuples and their projected cells. Index construction is linear.
  (let [cell       (double c/magic-cost-hash-join-output-cell)
        row        (double c/magic-cost-hash-join-output-tuple)
        reduced    (+ (* 4.0 cell edges) (* 2.0 cell wedges))
        material   (* 2.0 wedges (+ row (* 3.0 cell)))]
    (< reduced material)))

(defn- position [terms term]
  (let [index (.indexOf ^java.util.List terms term)]
    (when-not (neg? index) index)))

(defn- edge-shape
  [source [left-id right-id [_ neighbor]] [patterns predicate anti]]
  (let [[a b]       (mapv #(subvec % 1) patterns)
        [left right] (if (some #{left-id} a) [a b] [b a])
        unequal     (set (rest (first predicate)))
        left-node   (some unequal left)
        right-node  (some unequal right)
        node-col    (position left left-node)
        id-col      (position left left-id)
        edge-col    (position left neighbor)
        width       (count left)]
    (when (and (<= 2 width 4)
               (= width (count right))
               (= width (count (set left)) (count (set right)))
               (every? shape/binding-var? (concat left right))
               node-col
               id-col
               edge-col
               (not= node-col edge-col)
               (not= id-col edge-col)
               (= right-node (right node-col))
               (= right-id (right id-col))
               (= neighbor (right edge-col))
               (= 2 (count unequal))
               (not (contains? (set left) right-node))
               (= unequal #{left-node right-node}))
      (let [columns          (set [node-col id-col edge-col])
            extra            (remove columns (range width))
            shared           (into #{neighbor} (map left) extra)
            [_ vars pattern] anti]
        (when (and (<= (count extra) 1)
                   (= shared (set/intersection (set left) (set right)))
                   (every? #(= (left %) (right %)) extra)
                   (vector? vars)
                   (= 2 (count vars))
                   (= unequal (set vars))
                   (= pattern (into [source]
                                    (assoc (vec (repeat width '_))
                                           node-col right-node
                                           edge-col left-node))))
          {:width width :node-col node-col :id-col id-col :edge-col edge-col
           :output-vars [left-id right-id neighbor]
           :partition-col (first extra)})))))

(defn- query-shape
  [{:keys [qfind qorig-find qorig-where qwith qin]} source]
  (let [[left right aggregate] qorig-find]
    (when (and (instance? FindRel qfind)
               (= 1 (count qin))
               (empty? qwith)
               (= 3 (count qorig-find))
               (= 4 (count qorig-where))
               (shape/binding-var? left)
               (shape/binding-var? right)
               (not= left right)
               (sequential? aggregate)
               (= 2 (count aggregate))
               (= 'count (first aggregate))
               (shape/binding-var? (second aggregate)))
      (let [patterns (filterv #(and (vector? %)
                                     (= source (first %)))
                              qorig-where)
            unequal  (some #(when (and (shape/predicate-clause? %)
                                       (= 3 (count (first %)))
                                       (= 'not= (ffirst %))) %)
                           qorig-where)
            anti     (some #(when (and (shape/list-clause? %)
                                       (= 3 (count %))
                                       (= 'not-join (first %))) %)
                           qorig-where)]
        (when (and (= 2 (count patterns))
                   unequal
                   anti)
          (edge-shape source qorig-find [patterns unequal anti]))))))

(defn plan [{:keys [parsed-q sources rels plan rules]}]
  (when (and (= 1 (count sources))
             (empty? plan)
             (empty? rules)
             (empty? rels))
    (let [[source rows] (first sources)]
      (when (and (shape/source? source)
                 (coll? rows)
                 (counted? rows)
                 (<= 256 (count rows))
                 (memory-fit? (count rows)))
        (when-let [layout (query-shape parsed-q source)]
          (assoc layout :rows rows
                 :summary {:operator :shared-neighbor-count
                           :edge-count (count rows)}))))))

(defn admit-build?
  "Only the selected root spends a trial to verify the input and index it."
  []
  (allowance/admit! :trials :shared-neighbor 1))

(defn count-pairs?
  "Before emitting rows, compare against replay of the original self-join."
  [^long edges ^long wedges ^long pair-cap]
  (let [decision (cond
                   (not (memory-fit? (+ edges pair-cap))) :memory
                   (not (profitable? edges wedges)) :replay
                   :else :reduce)]
    (allowance/record! :shared-neighbor decision)
    (= :reduce decision)))

(defn bitmap-width
  "Return the word count when building one bitmap per person amortizes
  across enough shared witnesses. The sparse path only visits actual pairs."
  [^long edges ^long wedges ^long people ^long neighbors]
  (let [words (quot (+ neighbors 63) 64)
        pairs (quot (* people (dec people)) 2)]
    ;; Charge two edge passes for the transpose and four counter updates
    ;; plus one per cache line for every possible pair, including misses.
    (when (and (<= 1 words 4096)
               (< (+ (* 2.0 edges) (* pairs (+ 4.0 (/ words 8.0)))) wedges)
               (memory-fit? (+ edges pairs) (* people (+ 32 (* 8 words)))))
      words)))

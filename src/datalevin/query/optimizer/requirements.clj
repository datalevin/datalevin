;;
;; Copyright (c) Huahai Yang. All rights reserved.
;; The use and distribution terms for this software are covered by the
;; Eclipse Public License 2.0 (https://opensource.org/license/epl-2-0)
;; which can be found in the file LICENSE at the root of this distribution.
;; By using this software in any fashion, you are agreeing to be bound by
;; the terms of this license.
;; You must not remove this notice, or any other, from this software.
;;
(ns ^:no-doc datalevin.query.optimizer.requirements
  "Information a native query consumer can observe. These are semantic
  requirements, independent of the estimates used to price a plan."
  (:require
   [clojure.set :as set]
   [datalevin.parser :as dp]
   [datalevin.query.shape :as shape])
  (:import
   [datalevin.parser PlainSymbol]))

(defn- visible-vars [parsed]
  (set (dp/find-vars (:qfind parsed))))

(defn basis
  "Variables distinguishing input tuples before :with is projected away."
  [parsed]
  (let [visible (visible-vars parsed)]
    (if-let [hidden (:qwith parsed)]
      (into visible (map :symbol) hidden)
      visible)))

(defn- projection [parsed]
  (let [visible (visible-vars parsed)
        hidden  (into #{} (map :symbol) (:qwith parsed))]
    {:find visible :with hidden :basis (set/union visible hidden)}))

(defn for-source
  "Preserve bindings used outside this source until their consumers run.
  A residual predicate may still need a variable absent from the basis."
  [{:keys [parsed-q rels late-clauses optimizable-not-joins graph]} src]
  (let [consumer (projection parsed-q)
        residual
        (set/union
          (into #{} (mapcat (comp keys :attrs)) rels)
          (shape/collect-vars late-clauses)
          (shape/collect-vars optimizable-not-joins)
          (reduce-kv (fn [vars other-src nodes]
                       (if (= src other-src)
                         vars
                         (into vars (shape/collect-vars nodes))))
                     #{} graph))]
    (assoc consumer :residual residual
           :required (set/union (:basis consumer) residual))))

(defn- aggregates [element]
  (cond
    (dp/aggregate? element)
    [(cond-> {:fn  (get-in element [:fn :symbol])
              :var (first (dp/-find-vars element))}
       (or (not (instance? PlainSymbol (:fn element)))
           (not= 1 (count (:args element))))
       (assoc :requires-bindings? true))]
    (dp/find-expr? element) (mapcat aggregates (:args element))))

(defn result
  "Describe the final consumer. Expand aggregate details only for callers
  that need them, reusing the source projection when available."
  ([parsed] (result parsed (projection parsed)))
  ([{:keys [qfind qorder qoffset qlimit]} consumer]
   (let [elements (dp/find-elements qfind)
         aggs     (into [] (mapcat aggregates) elements)]
     (cond-> consumer
       (seq qorder) (assoc :ordering qorder)
       (some? qoffset) (assoc :offset qoffset)
       (and (some? qlimit)
            (not= -1 qlimit)) (assoc :limit qlimit)
       (seq aggs)
       (assoc :aggregates aggs
              :group-by (into #{}
                              (comp (remove dp/aggregate?)
                                    (remove dp/find-expr?)
                                    (mapcat dp/-find-vars))
                              elements))))))

(defn- contribution [per group-by aggregate]
  (case (when-not (:requires-bindings? aggregate) (:fn aggregate))
    count :multiplicity
    count-distinct (if (= #{per} group-by) :multiplicity :distinct-keys)
    (sum avg) :sum
    min :min
    max :max
    :bindings))

(defn branch-needs
  "What must one independent value variable provide per retained key?
  A count of distinct values per key cannot deduplicate across keys."
  [{:keys [basis residual aggregates group-by with]} per variable]
  (cond
    (contains? residual variable) #{:bindings}
    (not (contains? basis variable)) #{:existence}
    (empty? aggregates) (if (seq with) #{:bindings} #{:distinct-keys})
    (contains? group-by variable) #{:distinct-keys}
    :else
    (into #{:multiplicity}
          (keep (fn [aggregate]
                  (when (= variable (:var aggregate))
                    (contribution per group-by aggregate))))
          aggregates)))

(defn independent-branches
  "Given independent patterns, check that the key survives projection,
  each value has one owner and the branches cover the entire basis."
  [{:keys [basis] :as consumer} per branches]
  (let [vars (into #{per} (map :var) branches)]
    (when (and (contains? basis per)
               (= (count vars) (inc (count branches)))
               (set/subset? basis vars))
      (mapv #(assoc % :per per :needs (branch-needs consumer per (:var %)))
            branches))))

(defn supplies?
  "Compare exact quantities for the same branch and key. Multiplicity
  establishes existence, but cannot recover keys or bindings."
  [needs delivers]
  (every? #(or (contains? delivers %)
               (and (= :existence %)
                    (contains? delivers :multiplicity)))
          needs))

(defn contributions
  "Index branch quantities by correlation key, attribute and witness.
  Even two occurrences of one attribute can have different consumers."
  [branches field]
  (into {}
        (map (fn [{:keys [per attr var] :as branch}]
               [[per attr var] (field branch)]))
        branches))

(defn covers?
  "Check semantic coverage within one logical subset. Raw bindings and
  reductions are separate properties. A conversion must be explicit."
  [provided required]
  (let [bindings (or (:required-vars required)
                     (:required required)
                     (:bindings required)
                     (:basis required))
        needs    (:contributions required)]
    (and (or (empty? bindings)
             (set/subset? bindings (or (:bindings provided) #{})))
         (or (empty? needs)
             (every? (fn [[scope quantities]]
                       (supplies? quantities
                                  (get (:contributions provided) scope)))
                     needs)))))

(defn access-boundary
  "Bindings a source must export before joins are enumerated. A removed
  clause can share a variable with a later clause even when the result
  omits it. Inputs remain available to the residual query."
  [{:keys [qwhere qorig-where qin]} expr outer-joins basis]
  (let [covered   (into (set (:covers expr)) (map :clause) outer-joins)
        originals (:covered-originals expr)
        [inside outside]
        (reduce-kv
          (fn [[inside outside] i clause]
            (let [form (nth qorig-where i)
                  vars (shape/collect-vars form)]
              (if (or (contains? covered clause)
                      (contains? originals form))
                [(into inside vars) outside]
                [inside (into outside vars)])))
          [#{} #{}] (vec qwhere))
        inputs    (into #{} (map :symbol) (dp/collect-vars-distinct qin))]
    {:required-vars (set/difference
                      (set/intersection inside (set/union basis outside))
                      inputs)
     :remaining-vars (set/union outside inputs)}))

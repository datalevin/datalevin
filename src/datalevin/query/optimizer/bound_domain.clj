;;
;; Copyright (c) Huahai Yang. All rights reserved.
;; The use and distribution terms for this software are covered by the
;; Eclipse Public License 2.0 (https://opensource.org/license/epl-2-0)
;; which can be found in the file LICENSE at the root of this distribution.
;; By using this software in any fashion, you are agreeing to be bound by
;; the terms of this license.
;; You must not remove this notice, or any other, from this software.
;;
(ns ^:no-doc datalevin.query.optimizer.bound-domain
  "Candidate planning for singleton-domain scans and bound-value presence
  fusion."
  (:refer-clojure :exclude [update assoc])
  (:require
   [datalevin.constants :as c]
   [datalevin.db :as db]
   [datalevin.inline :refer [update assoc]]
   [datalevin.query.optimizer.admission :as admission]
   [datalevin.query.optimizer.allowance :as allowance]
   [datalevin.query.optimizer.lookup :as lookup]
   [datalevin.query.shape :as shape]
   [datalevin.query-util :as qu]
   [datalevin.query.resolve.context :refer [bound-vars rel-with-attr]]
   [datalevin.query.resolve.pattern :refer [resolve-entity-pairs]]
   [datalevin.util :as u])
  (:import
   [java.util List]
   [datalevin.utl QueryKey]))

(def ^:private ^:const ^long singleton-domain-min-consumer-size 64)

(defn- indexed-clause-pattern
  [context clause]
  (cond
    (and (vector? clause)
         (= 3 (count clause)))
    {:source  qu/*implicit-source*
     :pattern clause}

    (and (vector? clause)
         (= 4 (count clause))
         (shape/source? (first clause)))
    {:source  (get (:sources context) (first clause))
     :pattern (subvec clause 1)}))

(defn- join-pattern? [source [entity attr value]]
  (and (keyword? attr)
       (shape/binding-var? entity)
       (shape/binding-var? value)
       (not= entity value)
       (some? source)
       (db/-searchable? source)))

(defn singleton-domain-candidate-values
  "Return value variables that occur in two indexed patterns with distinct
  entity variables and the same source. This structural prepass lets ordinary
  property-enrichment conjunctions bypass runtime-domain planning entirely."
  [context clauses]
  (let [groups
        (reduce
          (fn [groups clause]
            (if-let [{:keys [source pattern]}
                     (indexed-clause-pattern context clause)]
              (let [[entity _ value] pattern]
                (if (join-pattern? source pattern)
                  (update groups [source value] (fnil conj #{}) entity)
                  groups))
              groups))
          {}
          clauses)]
    (into #{}
          (keep (fn [[[ _ value] entities]]
                  (when (< 1 (count entities)) value)))
          groups)))

(defn singleton-domain-planning-input?
  "Whether the current context is large enough for runtime-domain planning to
  repay even its structural prepass. The exact distinct-size guard is applied
  later once a compatible pattern pair has been found."
  [context]
  (some (fn [rel]
          (let [^List tuples (:tuples rel)]
            (and tuples
                 (<= singleton-domain-min-consumer-size (.size tuples)))))
        (:rels context)))

(defn singleton-domain-candidate-clause?
  [context candidate-values clause]
  (when (seq candidate-values)
    (when-let [{[_ _ value] :pattern}
               (indexed-clause-pattern context clause)]
      (contains? candidate-values value))))

(defn- bound-value-scan-pattern
  [context idx clause {:keys [source pattern] :as indexed}]
  (let [[entity attr value] pattern]
    (when (and (join-pattern? source pattern)
               (not (contains? (:delta-bound-values context) value)))
      (when-let [entity-rel (rel-with-attr context entity)]
        (when-not (rel-with-attr context value)
          (assoc indexed :idx idx :clause clause :entity entity
                 :attr attr :value value :entity-rel entity-rel))))))

(defn- relation-domain-shape
  "Classify one relation column as singleton or multiple without building its
  complete distinct-value set. Multiple columns normally stop after two rows."
  [{:keys [entity-rel entity source attr]}]
  (let [rel          entity-rel
        idx          (long ((:attrs rel) entity))
        ^List tuples (:tuples rel)
        n            (.size tuples)]
    (when (and (pos? n)
               (admission/positions? source :singleton-domain
                                     {:attribute attr :rows n} n))
      (let [value (aget ^objects (.get tuples 0) idx)]
        (loop [i (long 1)]
          (cond
            (== i n) {:kind :singleton, :value value}
            (QueryKey/equiv value (aget ^objects (.get tuples (int i)) idx))
            (recur (u/long-inc i))
            :else {:kind :multiple}))))))

(defn- selective-domain?
  [^long cost ^long n]
  (let [ratio (long c/sip-ratio-threshold)]
    (and (<= cost (long c/sip-range-threshold))
         (or (not (pos? ratio))
             (<= cost (quot n ratio))))))

(defn- cost-domain-pair
  [{:keys [source attr] :as domain} value consumer]
  (let [rel  (:entity-rel consumer)
        rows (count (:tuples rel))]
    ;; The row count bounds the distinct consumer size. Test it before
    ;; resolving an owner or constructing the complete key set.
    (when (and (<= singleton-domain-min-consumer-size rows)
               (allowance/admit! :positions :singleton-domain
                                 (if (integer? value) 1 2)))
      (when-let [[_ owner] (first (resolve-entity-pairs source [value]))]
        (allowance/record! :singleton-domain :degree-read)
        (let [cost (long (db/-count source [owner attr nil]))]
          (when (and (selective-domain? cost rows)
                     (allowance/admit! :positions :singleton-domain rows))
            (let [values (qu/relation-distinct-values rel (:entity consumer))
                  n      (count values)]
              (when (and (<= singleton-domain-min-consumer-size n
                             lookup/multi-lookup-safety-limit)
                         (selective-domain? cost n))
                {:domain      domain
                 :consumer    (assoc consumer :entity-values values)
                 :domain-cost cost}))))))))

(defn- singleton-domain-pair [selected selected-shape candidate]
  (when-let [other (relation-domain-shape candidate)]
    (cond
      (and (= :singleton (:kind selected-shape))
           (= :multiple (:kind other)))
      (cost-domain-pair selected (:value selected-shape) candidate)
      (and (= :multiple (:kind selected-shape))
           (= :singleton (:kind other)))
      (cost-domain-pair candidate (:value other) selected))))

(defn singleton-domain-plan
  [context pending ^long selected-idx]
  (let [clause (nth pending selected-idx)]
    (when-let [selected (bound-value-scan-pattern context selected-idx clause
                                                  (indexed-clause-pattern
                                                    context clause))]
      (let [shape (delay (relation-domain-shape selected))]
        (loop [clauses (seq pending)
               idx     0
               best    nil]
          (if-let [[clause & more] clauses]
            (let [{:keys [source pattern] :as indexed}
                  (when (not= idx selected-idx)
                    (indexed-clause-pattern context clause))
                  [entity _ value]
                  pattern
                  candidate (when (and (identical? (:source selected) source)
                                       (= (:value selected) value)
                                       (not= (:entity selected) entity))
                              (bound-value-scan-pattern context idx clause
                                                        indexed))
                  pair      (when (and candidate
                                       @shape)
                              (singleton-domain-pair selected @shape
                                                     candidate))]
              (recur more (inc idx)
                     (if (and pair
                              (or (nil? best)
                                  (< (long (:domain-cost pair))
                                     (long (:domain-cost best)))))
                       pair best)))
            (do
              (allowance/record! :singleton-domain
                                 (if best :selected :ordinary))
              best)))))))

(defn bound-value-expansion
  [context clause]
  (when-let [{:keys [source pattern] :as indexed}
             (indexed-clause-pattern context clause)]
    (when (join-pattern? source pattern)
      (let [[entity _ value] pattern
            bound            (bound-vars context)
            delta-bound      (:delta-bound-values context)]
        (when (and (not (or (contains? bound entity)
                            (contains? delta-bound entity)))
                   (or (contains? bound value) (contains? delta-bound value)))
          (assoc indexed :entity entity))))))

(defn- entity-presence-clause
  [context {:keys [source entity]} clause]
  (when-let [{presence-source :source
              [presence-entity attr value] :pattern
              :as indexed}
             (indexed-clause-pattern context clause)]
    (when (and (identical? source presence-source)
               (= entity presence-entity)
               (keyword? attr)
               (or (= value '_) (shape/placeholder? value)))
      (assoc indexed :clause clause))))

(defn contiguous-entity-presence-clauses
  [context expansion pending ^long producer-idx]
  (loop [idx      (u/long-inc producer-idx)
         presence []]
    (if (< idx (count pending))
      (if-let [clause (entity-presence-clause
                        context expansion (nth pending idx))]
        (recur (u/long-inc idx) (conj presence clause))
        presence)
      presence)))

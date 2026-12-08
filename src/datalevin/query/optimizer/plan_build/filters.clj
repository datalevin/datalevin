;;
;; Copyright (c) Huahai Yang. All rights reserved.
;; The use and distribution terms for this software are covered by the
;; Eclipse Public License 2.0 (https://opensource.org/license/epl-2-0)
;; which can be found in the file LICENSE at the root of this distribution.
;; By using this software in any fashion, you are agreeing to be bound by
;; the terms of this license.
;; You must not remove this notice, or any other, from this software.
;;
(ns ^:no-doc datalevin.query.optimizer.plan-build.filters
  "Place tuple predicates, semi joins, and existence checks in completed plans."
  (:require
   [clojure.set :as set]
   [datalevin.bits :as b]
   [datalevin.constants :as c]
   [datalevin.db :as db]
   [datalevin.interface :as i]
   [datalevin.lmdb :as lmdb]
   [datalevin.parser :as dp]
   [datalevin.query.shape :as shape]
   [datalevin.query.optimizer.early-witness :as early-witness]
   [datalevin.query.plan :as qplan :refer [find-index]])
  (:import
   [datalevin.storage Store]))

(defn required-plan-vars
  [{:keys [parsed-q rels late-clauses optimizable-not-joins graph]} src]
  (set/union
    (set (dp/find-vars (:qfind parsed-q)))
    (set (map :symbol (:qwith parsed-q)))
    (into #{} (mapcat (comp keys :attrs)) rels)
    (shape/collect-vars late-clauses)
    (shape/collect-vars optimizable-not-joins)
    (reduce-kv (fn [vars other-src nodes]
                 (if (= src other-src)
                   vars
                   (into vars (shape/collect-vars nodes))))
               #{} graph)))

(defn- component-binds-vars?
  [plans vars]
  (when-let [step (some-> plans last :steps last)]
    (let [cols (:cols step)]
      (every? #(some? (find-index % cols)) vars))))

(defn- insert-filter-step
  "Insert after the first step that supplies every dependency."
  [plans vars make-step]
  (loop [idx 0]
    (when (< idx (count plans))
      (let [steps (vec (:steps (nth plans idx)))
            pos   (first
                    (keep-indexed
                      (fn [i step]
                        (when (every? #(some? (find-index % (:cols step)))
                                      vars)
                          i))
                      steps))]
        (if (some? pos)
          (let [pos (long pos)
                pos (+ pos
                       (count (take-while
                                #(#{:tuple-predicate :not-join}
                                   (qplan/step-type %))
                                (subvec steps (inc pos)))))]
            (assoc (vec plans) idx
                   (update (nth plans idx) :steps
                           (fn [_] (into (conj (subvec steps 0 (inc pos))
                                              (make-step (nth steps pos)))
                                        (subvec steps (inc pos)))))))
          (recur (inc idx)))))))

(defn- plan-tuple-predicates
  [{:keys [plan late-clauses] :as context}]
  (let [[planned late]
        (reduce
          (fn [[plans late] clause]
            (let [vars (shape/collect-vars clause)
                  sites
                  (when (shape/scalar-comparison-predicate? clause)
                    (for [[src components] plans
                          [i component]    (map-indexed vector components)
                          :when
                          (component-binds-vars? component vars)]
                      [src i]))]
              (if (= 1 (count sites))
                (let [[src i] (first sites)
                      updated (insert-filter-step
                                (get-in plans [src i]) vars
                                (fn [step]
                                  (qplan/->TuplePredicateStep
                                    clause (:out step) (:out step) (:cols step)
                                    (:strata step) (:seen-or-joins step))))]
                  [(assoc-in plans [src i] updated) late])
                [plans (conj late clause)])))
          [plan []] late-clauses)]
    (assoc context :plan planned :late-clauses late)))

(defn- add-not-join-steps
  [place-existence {:keys [sources rules] :as context} src plans clauses]
  (let [plans    (vec plans)
        decision (place-existence context src plans clauses)
        plan-idx (:site decision)
        selected (plans plan-idx)
        previous (peek (:steps selected))
        steps
        (mapv
          (fn [clause]
            (qplan/->NotJoinStep
              clause (shape/not-join-vars clause) sources rules
              (:out previous) (:out previous) (:cols previous)
              (:strata previous) (:seen-or-joins previous)))
          clauses)]
    (when qplan/*explain*
      (vswap! qplan/*explain* update :existence-placement (fnil conj [])
              (assoc decision :clauses clauses)))
    (assoc plans plan-idx (update selected :steps into steps))))

(defn- attach-not-joins
  [{:keys [plan optimizable-not-joins] :as context} place-existence]
  (if (seq optimizable-not-joins)
    (let [plan' (into {}
                      (map (fn [[src comps]]
                             [src (mapv vec comps)]))
                      plan)
          [groups unlinked]
          (reduce
            (fn [[groups u] clause]
              (let [src        (shape/clause-source clause '$)
                    vars       (shape/not-join-vars clause)
                    components (get plan' src)]
                (if (and (seq vars)
                         (seq components))
                  (let [idxs (keep-indexed
                               (fn [i comp]
                                 (when (component-binds-vars? comp vars)
                                   i))
                               components)]
                    (if (= 1 (count idxs))
                      [(update groups
                               [src (first idxs)] (fnil conj []) clause) u]
                      [groups (conj u clause)]))
                  [groups (conj u clause)])))
            [{} []] optimizable-not-joins)
          planned
          (reduce-kv
            (fn [p [src idx] clauses]
              (update-in p [src idx]
                         #(add-not-join-steps
                            place-existence context src % clauses)))
            plan' groups)]
      (-> context
          (assoc :plan planned)
          (update :late-clauses into unlinked)
          (assoc :optimizable-not-joins [])))
    context))

(defn- semi-join-key-indices
  "Input columns read by an indexed join and its filters. Other input values do
  not affect existence and need not be copied into the set of matching keys."
  [cols steps]
  (into (sorted-set)
        (filter #(and (some? %) (< (long %) (count cols))))
        (mapcat
          (fn [step]
            (case (qplan/step-type step)
              :link            [(:index step) (:fidx step)]
              :merge           (cons (:index step) (map (comp :fidx second)
                                                        (:attrs-v step)))
              :tuple-predicate (map #(find-index % cols)
                                    (shape/collect-vars (:clause step)))))
          steps)))

(defn- filtered-link-steps?
  [steps]
  ;; A link, an optional merge, and at least one scalar predicate.
  (when (and (< 1 (count steps))
             (= :link (qplan/step-type (first steps)))
             (= :tuple-predicate (qplan/step-type (peek steps))))
    (let [offset (if (= :merge (qplan/step-type (nth steps 1))) 2 1)]
      (every? #(= :tuple-predicate (qplan/step-type %)) (drop offset steps)))))

(defn- filtered-semi-join
  [required plans]
  (let [tail     (peek plans)
        steps    (:steps tail)
        previous (when (< 1 (count plans))
                   (nth plans (- (count plans) 2)))
        input    (peek (:steps previous))]
    (if (and input
             (filtered-link-steps? steps)
             (> (long (:size tail)) (long (:size previous))))
      (let [cols  (:cols input)
            added (set/difference (shape/collect-vars (:cols (peek steps)))
                                  (shape/collect-vars cols))]
        (if (some required added)
          plans
          (let [step (assoc (qplan/->SemiJoinStep
                              (:out input) (:out (peek steps)) cols cols
                              (:strata input) (:seen-or-joins input) steps)
                            :key-indices (semi-join-key-indices cols steps))]
            (conj (pop plans)
                  (assoc tail :size (:size previous) :steps [step])))))
      plans)))

(defn- plan-filtered-semi-joins
  "Collapse a terminal indexed witness join after its scalar filters have been
  placed. Keep every column needed by projection, :with, inputs or late
  clauses."
  [{:keys [plan sources] :as context}]
  (if plan
    (assoc context :plan
           (into {}
                 (map
                   (fn [[src components]]
                     (let [required (required-plan-vars context src)
                           single?  (= 1 (count components))]
                       [src (mapv
                              #(or (when single?
                                     (early-witness/place
                                       (get sources src) % required
                                       (:parsed-q context)))
                                   (filtered-semi-join required %))
                              components)])))
                 plan))
    context))

(def ^:dynamic *reference-membership?* true)

(defn- reference-membership-step
  [store snapshot stage previous]
  (let [steps      (vec (:steps previous))
        comparison (peek steps)
        projection (when (< 1 (count steps)) (nth steps (- (count steps) 2)))
        test-step  (first (:steps stage))]
    (when (and (number? (:size previous))
               (<= (long c/hash-join-min-input-size) (long (:size previous)))
               projection
               comparison
               test-step
               (= :merge (qplan/step-type projection)
                  (qplan/step-type test-step))
               (= :tuple-predicate (qplan/step-type comparison)))
      (let [fields             (:attrs-v projection)
            [[attr opts]]      (:attrs-v test-step)
            value              (:constant-value opts)
            [[f x y :as call]] (:clause comparison)]
        (when (and (= (:cols comparison) (:cols projection) (:cols test-step))
                   (= (:index test-step) (dec (count (:cols projection))))
                   (not-any? :result [projection test-step])
                   (= 1 (count (:attrs-v test-step)))
                   (:constant-pred? opts)
                   (:skip? opts)
                   (nil? (:fidx opts))
                   (string? value)
                   (= 3 (count call))
                   (#{'< '<= '> '>=} f)
                   (< 1 (count fields))
                   (= (count fields) (count (distinct (map first fields))))
                   (every? (fn [[_ {:keys [skip? pred fidx]}]]
                             (not (or skip? pred fidx)))
                           fields)
                   (let [cols (:cols projection)]
                     (when (<= (count fields) (count cols))
                       (let [payload (subvec cols
                                             (- (count cols) (count fields))
                                             (dec (count cols)))]
                         (every?
                           (fn [v]
                             (some #(and (set? %) (contains? % v)) payload))
                           [x y])))))
          (let [{:keys [schema revision]} @snapshot
                props                     (mapv #(schema (first %)) fields)
                target                    (schema attr)]
            (when (and (= :db.type/string (:db/valueType target))
                       (not (:db/noindex target))
                       (= :db.type/ref (:db/valueType (peek props)))
                       (every? #(not= :db.cardinality/many (:db/cardinality %))
                               props)
                       (every? #(= :db.type/string (:db/valueType %))
                               (pop props)))
              (let [key  (b/indexable
                           nil (:db/aid target) value :db.type/string c/g0)
                    aids (mapv :db/aid props)]
                (when (and (apply < aids)
                           (not (b/giant? key))
                           ;; Price one posting scan against per-candidate
                           ;; lookups.
                           (< (long (i/av-size store attr value))
                              (long (:size previous))))
                  (qplan/->ReferenceMembershipStep
                    [projection comparison test-step]
                    {:key      key
                     :index    (:index projection)
                     :aids     (int-array aids)
                     :revision revision}
                    (:in projection)
                    (:out test-step)
                    (:cols test-step)
                    (:strata test-step)
                    (:seen-or-joins test-step)))))))))))

(defn- plan-reference-membership
  [{:keys [plan sources] :as context}]
  (if (and *reference-membership?*
           (seq plan))
    (assoc context :plan
           (reduce-kv
             (fn [out src components]
               (let [database (sources src)
                     store    (:store database)]
                 (assoc
                   out src
                   (if (and (instance? Store store)
                            (not (lmdb/writing? (.-lmdb ^Store store)))
                            (not (db/pending-tx-cache? database)))
                     (let [snapshot (delay (i/schema-snapshot store))]
                       (mapv
                         (fn [trace]
                           (reduce
                             (fn [stages stage]
                               (if-let [step (when-let [previous (peek stages)]
                                               (reference-membership-step
                                                 store snapshot stage
                                                 previous))]
                                 (let [previous (peek stages)
                                       prefix   (vec (:steps previous))
                                       suffix   (next (:steps stage))]
                                   (cond->
                                       (conj
                                         (pop stages)
                                         (assoc previous :steps
                                                (conj (subvec
                                                        prefix
                                                        0 (- (count prefix) 2))
                                                      step)))
                                     suffix (conj (assoc stage :steps suffix))))
                                 (conj stages stage)))
                             [] trace))
                         components))
                     components))))
             {} plan))
    context))

(defn plan-not-joins
  "Schedule scalar comparisons at their first bound site, then place keyed
  existence checks by estimated total work. Unlinked clauses stay late."
  [context place-existence]
  (-> context
      plan-tuple-predicates
      plan-filtered-semi-joins
      (attach-not-joins place-existence)
      plan-reference-membership))

;;
;; Copyright (c) Huahai Yang. All rights reserved.
;; The use and distribution terms for this software are covered by the
;; Eclipse Public License 2.0 (https://opensource.org/license/epl-2-0)
;; which can be found in the file LICENSE at the root of this distribution.
;; By using this software in any fashion, you are agreeing to be bound by
;; the terms of this license.
;; You must not remove this notice, or any other, from this software.
;;
(ns ^:no-doc datalevin.query.plan.alternative-ir
  "Lower memo winners to data. Keep the cursor, predicates, literal values
  and schema IDs in the invocation that binds the program."
  (:require
   [clojure.set :as set]))

(defn join-kernel [kind]
  (case kind
    :indexed :index-join
    :posting-membership :posting-membership
    :hash :hash-join
    :or-join :or-join
    :attribute-group :attribute-group
    :semi :semi-join))

(defn join
  "Address the key by its slot in the actual prefix. An existence test
  returns that prefix unchanged, even when the lookup itself expands."
  [input]
  (let [choice (:choice input)
        kind   (:kind choice)
        cols   (:cols (peek (:steps (:previous input))))]
    {:input     {:op :join-prefix :width (count cols)}
     :operators [{:op   (join-kernel kind)
                  :link (:type (:link choice))
                  :key  (:index choice)}]
     :sink      (if (= kind :semi)
                  {:op :keep-prefix}
                  {:op :extend-prefix})}))

(defn- join-program
  [{:keys [input operators sink]}]
  (when (and (vector? operators)
             (= 1 (count operators)))
    (let [{:keys [op link key]} (first operators)
          width                 (:width input)]
      (when (and (nat-int? width)
                 (nat-int? key)
                 (< (long key) (long width))
                 (case op
                   :posting-membership (#{:ref :_ref :val-eq} link)
                   :hash-join (#{:_ref :val-eq} link)
                   :or-join (= :or-join link)
                   :attribute-group (= :attribute-group link)
                   (:index-join :semi-join) (#{:ref :_ref :val-eq} link)
                   false)
                 (= (:op sink)
                    (if (= op :semi-join) :keep-prefix :extend-prefix)))
        {:kernel op :key key}))))

(defn access
  "Clause indexes address patterns in the original query."
  [{:keys [source joins operators fragment-cols]}]
  (when (= (count joins) (count operators))
    {:input     {:op :access-rows :columns (vec (:cols source))}
     :operators (mapv (fn [join operator]
                        {:op       (:type operator)
                         :clause   (:clause-idx join)
                         :requires (:requires join)
                         :produces (:produces-cols join)})
                      joins operators)
     :sink      {:op :residual-query :columns fragment-cols}}))

(defn- access-program
  [{:keys [input operators sink]}]
  (let [initial (:columns input)]
    (when (and (vector? initial)
               (= (count initial) (count (set initial)))
               (vector? operators)
               (= :residual-query (:op sink)))
      (loop [cols  initial
             seen  #{}
             steps []
             todo  (seq operators)]
        (if todo
          (let [{:keys [op clause requires produces]} (first todo)
                bound (set cols)]
            (when (and (#{:index-join :hash-join} op)
                       (nat-int? clause)
                       (not (contains? seen clause))
                       (set? requires)
                       (seq requires)
                       (set/subset? requires bound)
                       (vector? produces)
                       (= (count produces) (count (set produces)))
                       (not-any? bound produces))
              (let [output (into cols produces)]
                (recur output
                       (conj seen clause)
                       (conj steps {:op op :clause clause :columns output})
                       (next todo)))))
          (when (= cols (:columns sink))
            {:kernel :access-fragment :columns initial :steps steps}))))))

(defn factored
  "Repeated witnesses can share one counter and use it multiple times."
  [{:keys [order numeric columns weights grouped? selector]}]
  {:input     {:op :entity-branches :selector (:attr selector)}
   :operators (mapv (fn [attr]
                      {:op (if (numeric attr) :long-statistics :count-values)
                       :attribute attr})
                    order)
   :sink      {:op :factored-aggregate :grouped? grouped?
               :weights weights :outputs columns}})

(defn- output? [slots numeric grouped? output]
  (when (and (vector? output)
             (= 2 (count output)))
    (let [[op attr] output
          entity?   (= attr :db/id)]
      (and (or entity? (contains? slots attr))
           (case op
             :entity (and entity? grouped?)
             count true
             count-distinct (or grouped? entity?)
             (sum avg min max) (or entity? (numeric attr))
             false)))))

(defn- aggregate-program
  [{:keys [input operators sink]}]
  ;; Numeric state adds positive and negative sums and both extrema.
  (let [{:keys [weights outputs grouped?]} sink]
    (when (and (= :factored-aggregate (:op sink))
               (or (nil? (:selector input))
                   (keyword? (:selector input)))
               (vector? operators)
               (boolean? grouped?)
               (vector? weights)
               (seq weights)
               (vector? outputs)
               (seq outputs))
      (loop [todo    (seq operators)
             slots   {}
             numeric #{}
             width   0]
        (if todo
          (let [{:keys [attribute op]} (first todo)
                stats? (= op :long-statistics)]
            (when (and (or stats? (= op :count-values))
                       (keyword? attribute)
                       (not= :db/id attribute)
                       (not (contains? slots attribute)))
              (recur (next todo) (assoc slots attribute width)
                     (cond-> numeric stats? (conj attribute))
                     (+ width (if stats? 5 1)))))
          (when (and (not (contains? slots (:selector input)))
                     (every? slots weights)
                     (every? #(output? slots numeric grouped? %) outputs))
            {:kernel   :factored-aggregate
             :width    width
             :grouped? grouped?
             :slots    slots
             :numeric  numeric
             :order    (mapv :attribute operators)
             :offsets  (mapv slots weights)
             :columns  (mapv (fn [[op a]] [op (get slots a -1)]) outputs)}))))))

(defn schedule
  "Consume a prefix by position. The rest retain their original order,
  including equal clauses at different positions."
  [{:keys [kind idxs pending]}]
  {:input     {:op :pending-clauses :width (count pending)}
   :operators [{:op kind :clauses idxs}]
   :sink      {:op :resolve-remaining}})

(defn- schedule-program [{:keys [input operators sink]}]
  (let [width (:width input)
        {:keys [op clauses]} (first operators)]
    (when (and (pos-int? width)
               (vector? operators)
               (= 1 (count operators))
               (= {:op :resolve-remaining} sink)
               (vector? clauses)
               (every? #(and (nat-int? %)
                             (< (long %) (long width))) clauses)
               (case op
                 (:init-scan :value-scan :resolve-clause :branch-pattern
                  :access-input :access-join
                  :value-trial :rule-trial :domain-trial)
                 (= 1 (count clauses))
                 :bound-pattern (= [0] clauses)
                 :indexed-union (and (= 1 (count clauses))
                                     (pos? (long (first clauses))))
                 :indexed-range (and (= 3 (count clauses))
                                     (every? pos-int? clauses)
                                     (apply distinct? clauses))
                 false))
      {:kernel op :idxs clauses})))

(defn analyze [{:keys [input] :as program}]
  (case (:op input)
    :pending-clauses (schedule-program program)
    :join-prefix (join-program program)
    :access-rows (access-program program)
    :entity-branches (aggregate-program program)
    nil))

;;
;; Copyright (c) Huahai Yang. All rights reserved.
;; The use and distribution terms for this software are covered by the
;; Eclipse Public License 2.0 (https://opensource.org/license/epl-2-0)
;; which can be found in the file LICENSE at the root of this distribution.
;; By using this software in any fashion, you are agreeing to be bound by
;; the terms of this license.
;; You must not remove this notice, or any other, from this software.
;;
(ns ^:no-doc datalevin.query.optimizer.existence
  "Keyed existence rewrites for indexed pattern groups with local witnesses."
  (:require [clojure.set :as set]
            [datalevin.db :as db]
            [datalevin.parser :as dp]
            [datalevin.query-util :as qu])
  (:import [datalevin.parser Constant Not Pattern Predicate]))

(defn simple-predicate?
  "Pure scalar comparisons whose operands require no nested evaluation."
  [clause]
  (and (vector? clause) (= 1 (count clause))
       (seq? (first clause))
       (contains? '#{= not= < <= > >=} (ffirst clause))
       (every? #(or (qu/binding-var? %) (not (symbol? %)))
               (rest (first clause)))
       (not-any? coll? (rest (first clause)))))

(defn- replace-where
  [context forms]
  (-> context
      (assoc-in [:parsed-q :qorig-where] forms)
      (assoc-in [:parsed-q :qwhere] (dp/parse-where forms))))

(defn- pattern-source [pattern] (or (get-in pattern [:source :symbol]) '$))

(defn- indexed-pattern?
  [sources clause]
  (when (instance? Pattern clause)
    (let [attr   (second (:pattern clause))
          source (get sources (pattern-source clause))]
      (and source (db/-searchable? source)
           (= 3 (count (:pattern clause)))
           (instance? Constant attr)
           (keyword? (:value attr))
           (not (get-in (db/-schema source) [(:value attr) :db/noindex]))))))

(defn- keyed-not [keys body] (list* 'not-join (vec (sort keys)) body))

(defn- key-negations [{:keys [parsed-q rels] :as context}]
  (let [forms (:qorig-where parsed-q)
        plain-not? #(and (seq? %) (= 'not (first %)))]
    (if (some plain-not? forms)
      (let [outer (into (into #{} (mapcat (comp keys :attrs)) rels)
                        (comp (filter #(instance? Pattern %)) (mapcat qu/collect-vars))
                        (:qwhere parsed-q))
            keyed (mapv (fn [form]
                          (if (plain-not? form)
                            (let [keys (set/intersection outer (qu/collect-vars (rest form)))]
                              (if (seq keys) (keyed-not keys (rest form)) form))
                            form))
                        forms)]
        (if (= forms keyed) context (replace-where context keyed)))
      context)))

(defn- witness-group [forms sources available? locals predicates patterns]
  (let [used (filterv (fn [[_ vars]] (some locals vars)) predicates)]
    (when (and (seq used)
               (every? #(simple-predicate? (forms (first %))) used)
               (every? (fn [[_ pattern]]
                         (and (= '$ (pattern-source pattern)) (indexed-pattern? sources pattern)))
                       patterns))
      (let [indices (into (mapv first patterns) (map first) used)
            body    (mapv forms indices)
            keys    (set/difference (qu/collect-vars body) locals)]
        (when (and (every? available? keys) (some (fn [[_ vars]] (some keys vars)) used))
          {:idxs (set indices) :form (keyed-not keys [(keyed-not keys body)])})))))

(defn- rewrite-witness [{:keys [parsed-q rels sources] :as context}]
  (let [parsed (:qwhere parsed-q)
        forms  (:qorig-where parsed-q)
        groups (->> parsed (map-indexed vector) (filter #(instance? Pattern (second %)))
                    (group-by #(get-in (second %) [:pattern 0 :symbol])))
        candidates (filter (fn [[entity patterns]]
                             (and (qu/binding-var? entity) (< 1 (count patterns)))) groups)]
    (if (seq candidates)
      (let [bound (into #{} (mapcat (comp keys :attrs)) rels)
            ;; One occurrence per entity group. A variable owned by several
            ;; groups must stay visible even when it is absent from :find.
            group-vars (update-vals groups #(qu/collect-vars (map second %)))
            owners (frequencies (mapcat identity (vals group-vars)))
            shared (into #{} (keep (fn [[v n]] (when (< 1 (long n)) v))) owners)
            protected (into (into (into bound (dp/find-vars (:qfind parsed-q)))
                                  (map :symbol) (:qwith parsed-q))
                            (comp (filter #(instance? Not (parsed %)))
                                  (mapcat #(qu/collect-vars (forms %))))
                            (range (count parsed)))
            predicates (into [] (keep-indexed (fn [i clause]
                                                (when (instance? Predicate clause)
                                                  [i (qu/collect-vars clause)]))) parsed)
            candidate (some (fn [[entity patterns]]
                              ;; Only bindings and variables supplied outside this
                              ;; group may be used as correlation keys.
                              (when-not (or (protected entity) (shared entity))
                                (let [own (group-vars entity)
                                      external? #(or (bound %) (shared %)
                                                     (and (contains? owners %) (not (own %))))]
                                  (witness-group forms sources external? (set/difference own protected shared)
                                                 predicates patterns))))
                            (sort-by (comp str key) candidates))]
        (if-let [{:keys [idxs form]} candidate]
          (replace-where context
                         (conj (into [] (keep-indexed #(when-not (idxs %1) %2)) forms) form))
          context))
      context)))

(defn rewrite
  "Remove existential witness fanout and project ordinary negation onto its
  actual outer keys. Projected variables and :with witnesses remain visible."
  [{:keys [parsed-q] :as context}]
  (let [parsed (:qwhere parsed-q)]
    (if (and (some #(or (instance? Predicate %) (instance? Not %)) parsed)
             (every? #(or (instance? Pattern %) (instance? Predicate %) (instance? Not %)) parsed))
      (let [context (key-negations context)]
        (if (some #(instance? Predicate %) parsed) (rewrite-witness context) context))
      context)))

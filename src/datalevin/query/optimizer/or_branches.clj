;;
;; Copyright (c) Huahai Yang. All rights reserved.
;; The use and distribution terms for this software are covered by the
;; Eclipse Public License 2.0 (https://opensource.org/license/epl-2-0)
;; which can be found in the file LICENSE at the root of this distribution.
;; By using this software in any fashion, you are agreeing to be bound by
;; the terms of this license.
;; You must not remove this notice, or any other, from this software.
;;
(ns ^:no-doc datalevin.query.optimizer.or-branches
  "Admit independent native conjunctions to ordinary planning inside a union."
  (:require
   [clojure.set :as set]
   [datalevin.db :as db]
   [datalevin.parser :as dp]
   [datalevin.query.optimizer.range :as ranges]
   [datalevin.query.shape :as shape]
   [datalevin.query.plan :as plan])
  (:import
   [datalevin.db DB]
   [datalevin.parser Function Predicate]
   [java.util Date UUID]))

(def ^:dynamic *enabled?* true)

(defn- branch-label
  [branch pattern outputs]
  (let [[scan & labels] (shape/branch-clauses branch)]
    (when (and (= scan pattern)
               (= outputs (mapv second labels))
               (every? (fn [[call]]
                         (and (= 'ground (first call))
                              (= 2 (count call))
                              (int? (second call))))
                       labels))
      (mapv (comp second first) labels))))

(defn labeled-postings
  "An isolated union already has singleton input keys. Distinct constant
  labels separate its branches even when two keys reach the same entity.
  Each exact AV lookup supplies a distinct set of entities within a branch."
  [database {:keys [clause entity attr producers]} bound keys]
  (let [[op vars & branches] clause
        outputs (when (vector? vars)
                  (filterv #(and (not= entity %)
                                 (not (bound %))) vars))]
    (when (and (= 'or-join op)
               (instance? DB database)
               (db/native-tuples? database)
               (= :db.type/ref (get-in (db/-schema database)
                                       [attr :db/valueType]))
               (every? pos-int? keys)
               (seq outputs)
               (apply distinct? vars)
               (not (bound entity)))
      (let [labels (mapv #(branch-label %1 [entity attr (:value %2)] outputs)
                         branches producers)]
        (when (and (every? some? labels)
                   (apply distinct? labels))
          {:outputs outputs :branches (mapv vector keys labels)})))))

(def ^:private native-types
  {:db.type/ref :number :db.type/long :number :db.type/float :number
   :db.type/double :number :db.type/bigint :number :db.type/bigdec :number
   :db.type/string :string :db.type/instant :instant
   :db.type/boolean :boolean :db.type/keyword :keyword :db.type/symbol :symbol
   :db.type/uuid :uuid})

(defn- scalar-type
  [x]
  (cond
    (number? x)        :number
    (string? x)        :string
    (boolean? x)       :boolean
    (keyword? x)       :keyword
    (instance? Date x) :instant
    (instance? UUID x) :uuid))

(defn- pattern?
  [schema clause]
  (and (shape/entity-var-eav-pattern? clause)
       (let [props (schema (second clause))
             value (nth clause 2)]
         (and (native-types (:db/valueType props))
              (not (:db/noindex props))
              (or (shape/binding-var? value) (= '_ value)
                  (scalar-type value))))))

(defn- variable-types
  [schema patterns]
  (reduce
    (fn [types [entity attr value]]
      (cond-> (update types entity (fnil conj #{}) :number)
        (shape/binding-var? value)
        (update value (fnil conj #{})
                (native-types (:db/valueType (schema attr))))))
    {} patterns))

(defn- scalar-comparison?
  [types expr]
  (when (seq? expr)
    (let [[op & args] expr]
      (cond
        (#{'and 'or} op)
        (and (seq args)
             (every? #(scalar-comparison? types %) args))

        (#{'= 'not= '< '<= '> '>=} op)
        (let [arg-types (map #(if (shape/binding-var? %)
                                (types %)
                                #{(scalar-type %)})
                             args)]
          (and (= 2 (count args))
               (every? #(and (= 1 (count %)) (not (contains? % nil)))
                       arg-types)
               (or (#{'= 'not=} op)
                   (and (apply = arg-types)
                        (contains? #{:number :string :instant}
                                   (ffirst arg-types))))))

        :else false))))

(defn- native-branch?
  [schema exports branch]
  (when (and (seq? branch)
             (= 'and (first branch)))
    (let [clauses  (rest branch)
          patterns (filter #(pattern? schema %) clauses)
          types    (variable-types schema patterns)]
      (and (<= 3 (count patterns))
           (< 1 (count (set (map first patterns))))
           ;; Bound index anchors make this a useful join-planning problem;
           ;; single lookups stay with the resolver.
           (some #(scalar-type (nth % 2)) patterns)
           (set/subset? (set exports) (set (keys types)))
           (every?
             #(or (pattern? schema %)
                  (and (vector? %)
                       (= 1 (count %))
                       (scalar-comparison? types (first %))))
             clauses)))))

(defn- produced-vars
  [clause]
  (cond
    (instance? Predicate clause) #{}
    (instance? Function clause)  (shape/collect-vars (:binding clause))
    :else                        (shape/collect-vars clause)))

(defn- point-union
  "Expose same-attribute alternatives to normal scan competition. The
  private value cannot escape into the result basis."
  [parsed forms ^long i]
  (let [[op & args] (nth forms i)
        arms        (if (= op 'or-join) (next args) args)]
    (when (and (#{'or 'or-join} op)
               (<= 2 (count arms))
               (every? shape/entity-var-eav-pattern? arms))
      (let [[e a]  (first arms)
            others (into (subvec forms 0 i) (subvec forms (inc i)))]
        (when (and (or (= op 'or)
                       (= [e] (first args)))
                   (every? #(and (= e (first %))
                                 (= a (second %))) arms)
                   (every? shape/entity-var-eav-pattern? others)
                   (some #(= e (first %)) others)
                   (not-any? #(and (= e (first %))
                                   (= a (second %))) others))
          (let [taken  (shape/collect-vars parsed)
                v      (first (remove taken (map #(symbol (str "?__point" %))
                                                 (range))))
                values (vec (distinct (map #(nth % 2) arms)))
                where  (conj (assoc forms i [e a v]) [(list 'in v values)])]
            {:attr a :values values :original parsed
             :where where :clauses (delay (dp/parse-where where))}))))))

(defn prepare-query
  [{:keys [qin qorig-where] :as parsed}]
  (if-let [union (when (and (= 1 (count qin))
                            (= '$ (get-in (first qin) [:variable :symbol])))
                   (when-let [i (first (keep-indexed
                                         #(when (seq? %2) %1) qorig-where))]
                     (point-union parsed (vec qorig-where) i)))]
    (vary-meta parsed assoc ::union union)
    parsed))

(defn- eligible-union?
  [schema {:keys [attr values]}]
  (let [{:db/keys [valueType cardinality noindex]} (schema attr)]
    (and (not noindex)
         (not= cardinality :db.cardinality/many)
         (not= valueType :db.type/ref)
         (every? #(ranges/exact-equality-value? valueType %) values))))

(defn- rewrite-independent
  "Use existing nested-query execution and exact union for independent native
  branches. Correlated scopes, functions, rules, alternate sources, and complex
  predicates keep their resolver path. No branch results are cached here."
  [{:keys [parsed-q rels] :as context} schema]
  (let [forms      (:qorig-where parsed-q)
        parsed     (:qwhere parsed-q)
        input-vars (into #{} (mapcat (comp keys :attrs)) rels)
        choices
        (into {}
              (keep-indexed
                (fn [idx clause]
                  (when (and (seq? clause)
                             (= 'or-join (first clause))
                             (vector? (second clause))
                             (seq (second clause))
                             (every? shape/binding-var? (second clause)))
                    (let [[_ exports & branches] clause
                          outside
                          (into input-vars
                                (mapcat
                                  (fn [[i parsed]]
                                    (when (not= i idx)
                                      (produced-vars parsed))))
                                (map-indexed vector parsed))]
                      (when (and (empty? (set/intersection (set exports)
                                                           outside))
                                 (every? #(native-branch? schema exports %)
                                         branches))
                        [idx
                         (list*
                           'or-join exports
                           (map
                             (fn [branch]
                               (let [query {:find  exports
                                            :where (vec (rest branch))}]
                                 (list 'and
                                       [(list 'q query '$) [exports]])))
                             branches))]))))) forms)]
    (if (empty? choices)
      context
      (let [forms (reduce-kv assoc forms choices)]
        (when plan/*explain*
          (vswap! plan/*explain* assoc :planned-or-join-branches
                  (mapv (fn [[idx clause]]
                          {:clause-index idx :variables (second clause)
                           :branch-count (count (nnext clause))
                           :strategy     :independent-subqueries})
                        (sort-by key choices))))
        (assoc context :parsed-q
               (assoc parsed-q :qorig-where forms
                      :qwhere (dp/parse-where forms)))))))

(defn rewrite
  [{:keys [parsed-q sources rels access-plans] :as context}]
  (let [database (sources '$)
        union    (::union (meta parsed-q))]
    (if-not (and *enabled?*
                 (some seq? (:qorig-where parsed-q))
                 (instance? DB database)
                 (not (db/pending-tx-cache? database)))
      context
      (let [schema (db/-schema database)]
        (if (and union
                 (empty? rels)
                 (empty? access-plans)
                 (= parsed-q (:original union))
                 (db/native-tuples? database)
                 (eligible-union? schema union))
          (assoc context :parsed-q
                 (assoc parsed-q :qorig-where (:where union)
                        :qwhere @(:clauses union)))
          (rewrite-independent context schema))))))

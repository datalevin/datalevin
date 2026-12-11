;;
;; Copyright (c) Huahai Yang. All rights reserved.
;; The use and distribution terms for this software are covered by the
;; Eclipse Public License 2.0 (https://opensource.org/license/epl-2-0)
;; which can be found in the file LICENSE at the root of this distribution.
;; By using this software in any fashion, you are agreeing to be bound by
;; the terms of this license.
;; You must not remove this notice, or any other, from this software.
;;
(ns ^:no-doc datalevin.query.optimizer.ordered-minimum
  "Plan independent ordered minima over connected, scalar reference joins."
  (:require
   [datalevin.parser :as dp]
   [datalevin.query.optimizer.aggregate :as aggregate])
  (:import
   [datalevin.parser BindScalar Constant DefaultSrc Pattern
    SrcVar Variable]))

(defn- triple
  [clause]
  (when (and (instance? Pattern clause)
             (instance? DefaultSrc (:source clause)))
    (let [[e a v :as terms] (:pattern clause)]
      (when (and (= 3 (count terms))
                 (instance? Variable e)
                 (instance? Constant a)
                 (keyword? (:value a)))
        (let [value (if (instance? Variable v) (:symbol v)
                        (when (instance? Constant v)
                          (let [x (:value v)]
                            (when (or (string? x) (int? x))
                              x))))]
          (when (and (some? value)
                     (not= (:symbol e) value))
            {:e (:symbol e) :attr (:value a) :v value}))))))

(defn- recognize
  [{:keys [qfind qin qwhere qwith qhaving qorder qlimit qoffset qreturn-map]}]
  (let [elements (dp/find-elements qfind)]
    (when (aggregate/minimum-var (first elements))
      (let [input (first qin)]
        (when (and (= 1 (count qin))
                   (instance? BindScalar input)
                   (instance? SrcVar (:variable input))
                   (= '$ (:symbol (:variable input)))
                   (not-any? some? [qwith qorder qlimit qoffset qreturn-map])
                   (empty? qhaving)
                   (<= 2 (count qwhere) 32))
          (let [targets  (mapv aggregate/minimum-var elements)
                patterns (mapv triple qwhere)]
            (when (and (every? some? targets)
                       (every? some? patterns))
              {:targets targets :patterns patterns})))))))

(defn prepare-query
  [parsed]
  (if-let [shape (recognize parsed)]
    (vary-meta parsed assoc ::shape (assoc shape :query parsed))
    parsed))

(defn shape
  [parsed]
  ;; Rewrites can retain metadata while replacing clauses or projections.
  (when-let [shape (::shape (meta parsed))]
    (when (= parsed (:query shape)) shape)))

(defn- typed-pattern
  [schema {:keys [attr v] :as pattern}]
  (let [{:db/keys [aid valueType cardinality noindex]} (schema attr)]
    (when (and (some? aid)
               (not= cardinality :db.cardinality/many)
               (case valueType
                 :db.type/ref    (symbol? v)
                 :db.type/string (or (symbol? v) (string? v))
                 :db.type/long   (or (symbol? v) (int? v))
                 false))
      (assoc pattern :aid aid
             :type valueType
             :indexed? (not noindex)))))

(defn- consistent-types?
  [patterns]
  (let [bindings (mapcat
                   (fn [{:keys [e v type]}]
                     (cond-> [[e :db.type/ref]]
                       (symbol? v) (conj [v type])))
                   patterns)]
    (reduce (fn [types [var type]]
              (if (= type (get types var type))
                (assoc types var type)
                (reduced nil)))
            {} bindings)))

(def ^:private ^:const unknown-selectivity 0.5)

(defn- content-key
  "Order-independent tie-break: attribute and constant first, variable
  names last. Clause position never decides a step."
  [{:keys [attr v e]}]
  [(str attr) (if (symbol? v) "" (pr-str v)) (str e) (str v)])

(defn- pattern-selectivity
  [selectivity {:keys [v] :as pattern}]
  (if (symbol? v)
    unknown-selectivity
    (double (or (selectivity pattern) 1.0))))

(defn- reachable-selectivity
  "Smallest selectivity of a constant check reachable from `var` through
  patterns not yet placed, without passing through bound variables. A step
  that leads to a selective check lets the witness fail early."
  [selectivity remaining bound var]
  (loop [frontier [var]
         seen     (conj (set bound) var)
         best     1.0]
    (if-let [x (first frontier)]
      (let [[best next]
            (reduce
              (fn [[best next] {:keys [e v] :as p}]
                (cond
                  (and (= e x) (not (symbol? v)))
                  [(min best (pattern-selectivity selectivity p)) next]

                  (and (= e x) (symbol? v) (not (seen v)))
                  [best (conj next v)]

                  (and (= v x) (not (seen e)))
                  [best (conj next e)]

                  :else [best next]))
              [best []] remaining)]
        (recur (into (vec (rest frontier)) next)
               (into seen next)
               best))
      best)))

(defn- next-pattern
  "Choose the next witness step by cost, independent of clause order:
  checks that can fail come first, most selective first; then scalar
  steps that bind a value; then posting lists. Within a class, a step that
  reaches a more selective check goes first."
  [selectivity bound remaining]
  (let [check?   #(and (bound (:e %))
                       (or (not (symbol? (:v %))) (bound (:v %))))
        binder?  #(and (bound (:e %)) (symbol? (:v %)) (not (bound (:v %))))
        reverse? #(and (= :db.type/ref (:type %))
                       (:indexed? %)
                       (bound (:v %))
                       (not (bound (:e %))))
        best     (fn [score ps]
                   (when (seq ps)
                     (first (sort-by (juxt score content-key) ps))))]
    (or (best #(pattern-selectivity selectivity %)
              (filter check? remaining))
        (best #(reachable-selectivity selectivity remaining bound (:v %))
              (filter binder? remaining))
        (best #(reachable-selectivity selectivity remaining bound (:e %))
              (filter reverse? remaining)))))

(defn- witness-plan
  [selectivity patterns target]
  (when-let [{:keys [e v] :as root}
             (first
               (sort-by content-key
                        (filter #(and (= target (:v %))
                                      (:indexed? %)
                                      (#{:db.type/string :db.type/long}
                                       (:type %)))
                                patterns)))]
    (loop [remaining (remove #{root} patterns)
           bound     #{e v}
           steps     []]
      (if (empty? remaining)
        ;; Leave single-entity aggregations to the ordinary aggregate planner.
        (when (some #(= :ave (:op %)) steps) (assoc root :steps steps))
        (when-let [{:keys [e v] :as pattern}
                   (next-pattern selectivity bound remaining)]
          (recur (remove #(identical? pattern %) remaining)
                 (cond-> (conj bound e) (symbol? v) (conj v))
                 (conj steps (assoc pattern :op (if (bound e) :eav :ave)))))))))

(defn plan
  "Witness plans for each target. `selectivity` returns the fraction of an
  attribute's entries that equal a pattern's constant value."
  [{:keys [patterns targets]} schema selectivity]
  (let [patterns (mapv #(typed-pattern schema %) patterns)]
    (when (and (every? some? patterns)
               (consistent-types? patterns))
      (let [roots (mapv #(witness-plan selectivity patterns %) targets)]
        (when (every? some? roots) roots)))))

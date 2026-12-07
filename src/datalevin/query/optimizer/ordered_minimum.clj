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
  (:require [datalevin.parser :as dp])
  (:import
   [datalevin.parser BindScalar Constant DefaultSrc Pattern PlainSymbol
    SrcVar Variable]))

(defn- minimum-var
  [element]
  (when (dp/aggregate? element)
    (let [{f :fn args :args} element]
      (when (and (instance? PlainSymbol f) (= 'min (:symbol f))
                 (= 1 (count args)) (instance? Variable (first args)))
        (:symbol (first args))))))

(defn- triple
  [clause]
  (when (and (instance? Pattern clause)
             (instance? DefaultSrc (:source clause)))
    (let [[e a v :as terms] (:pattern clause)]
      (when (and (= 3 (count terms)) (instance? Variable e)
                 (instance? Constant a) (keyword? (:value a)))
        (let [value (if (instance? Variable v) (:symbol v)
                        (when (instance? Constant v)
                          (let [x (:value v)]
                            (when (or (string? x) (int? x))
                              x))))]
          (when (and (some? value) (not= (:symbol e) value))
            {:e (:symbol e) :attr (:value a) :v value}))))))

(defn- recognize
  [{:keys [qfind qin qwhere qwith qhaving qorder qlimit qoffset qreturn-map]}]
  (let [elements (dp/find-elements qfind)]
    (when (minimum-var (first elements))
      (let [input (first qin)]
        (when (and (= 1 (count qin))
                   (instance? BindScalar input)
                   (instance? SrcVar (:variable input))
                   (= '$ (:symbol (:variable input)))
                   (not-any? some? [qwith qorder qlimit qoffset qreturn-map])
                   (empty? qhaving)
                   (<= 2 (count qwhere) 32))
          (let [targets  (mapv minimum-var elements)
                patterns (mapv triple qwhere)]
            (when (and (every? some? targets) (every? some? patterns))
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

(defn- next-pattern
  [bound remaining]
  ;; Prefer scalar checks to opening another posting list. Preserve clause
  ;; order among equally priced steps.
  (or (some #(when (bound (:e %)) %) remaining)
      (some #(when (and (= :db.type/ref (:type %)) (:indexed? %) (bound (:v %)))
               %)
            remaining)))

(defn- witness-plan
  [patterns target]
  (when-let [{:keys [e v] :as root}
             (some
               #(when (and (= target (:v %))
                           (:indexed? %)
                           (#{:db.type/string :db.type/long} (:type %)))
                  %)
               patterns)]
    (loop [remaining (remove #{root} patterns) bound #{e v} steps []]
      (if (empty? remaining)
        ;; Leave single-entity aggregations to the ordinary aggregate planner.
        (when (some #(= :ave (:op %)) steps) (assoc root :steps steps))
        (when-let [{:keys [e v] :as pattern} (next-pattern bound remaining)]
          (recur (remove #(identical? pattern %) remaining)
                 (cond-> (conj bound e) (symbol? v) (conj v))
                 (conj steps (assoc pattern :op (if (bound e) :eav :ave)))))))))

(defn plan
  [{:keys [patterns targets]} schema]
  (let [patterns (mapv #(typed-pattern schema %) patterns)]
    (when (and (every? some? patterns) (consistent-types? patterns))
      (let [roots (mapv #(witness-plan patterns %) targets)]
        (when (every? some? roots) roots)))))

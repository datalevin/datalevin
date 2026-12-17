;;
;; Copyright (c) Huahai Yang. All rights reserved.
;; The use and distribution terms for this software are covered by the
;; Eclipse Public License 2.0 (https://opensource.org/license/epl-2-0)
;; which can be found in the file LICENSE at the root of this distribution.
;; By using this software in any fashion, you are agreeing to be bound by
;; the terms of this license.
;; You must not remove this notice, or any other, from this software.
;;
(ns ^:no-doc datalevin.query.optimizer.population
  "Data descriptions of the bindings priced by the native optimizer."
  (:require
   [datalevin.parser :as dp]
   [datalevin.query.optimizer.range :as-alias qr]
   [datalevin.query.shape :as shape])
  (:import
   [java.util Date UUID]))

(defn describe
  "Detach query data, including metadata and mutable literal values. A
  provider can decline a restriction it cannot interpret."
  [x]
  (cond
    (or (nil? x) (keyword? x) (string? x) (boolean? x) (char? x)
        (integer? x) (float? x) (decimal? x) (ratio? x)
        (instance? UUID x) (instance? java.time.Instant x)) x
    (symbol? x) (if (meta x) (with-meta x nil) x)
    (instance? Date x) {::instant-ms (.getTime ^Date x)}
    (bytes? x) {::bytes (vec x)}
    (vector? x) (mapv describe x)
    (list? x) (apply list (map describe x))
    (set? x) (into #{} (map describe) x)
    (and (map? x)
         (not (record? x)))
    (into {} (map (fn [[k v]] [(describe k) (describe v)])) x)
    :else ::opaque))

(defn- restrictions [{:keys [val range pred]}]
  (cond-> {}
    (some? val) (assoc :val (describe val))
    range       (assoc :range (describe range))
    pred        (assoc :pred (if-let [forms (::qr/residuals (meta pred))]
                               (describe forms)
                               ::opaque))))

(defn clause [{:keys [attr var] :as c}]
  (cond-> (assoc (restrictions c) :attr attr)
    var (assoc :var (describe var))))

(defn star [{:keys [bound free]} describe-clause]
  {:bound (mapv describe-clause bound)
   :free  (mapv describe-clause free)})

(defn priced-star
  "Keep the individual scan prices needed by a star estimator."
  [node]
  (star node #(assoc (clause %) :count (:count %))))

(defn link [{:keys [type tgt var attrs attr pred range] :as edge}]
  (cond-> {:type type :tgt (describe tgt) :var (describe var)
           :attrs (describe attrs) :attr attr}
    (or pred range) (into (restrictions edge))
    (= type :or-join)
    (into (describe (select-keys edge [:clause :bound-var :free-vars
                                       :tgt-attr])))))

(defn- aggregates [element]
  (cond
    (dp/aggregate? element)
    [{:fn  (get-in element [:fn :symbol])
      :var (first (dp/-find-vars element))}]
    (dp/find-expr? element) (mapcat aggregates (:args element))))

(defn witnesses
  "Separate final witness identity from variables needed by later clauses."
  [{:keys [qfind qwith]} required]
  (let [elements (dp/find-elements qfind)
        aggs     (into [] (mapcat aggregates) elements)]
    (describe
      (cond-> {:find     (set (dp/find-vars qfind))
               :with     (into #{} (map :symbol) qwith)
               :required required}
        (seq aggs)
        (assoc :aggregates aggs
               :group-by (into #{}
                               (comp (remove dp/aggregate?)
                                     (remove dp/find-expr?)
                                     (mapcat dp/-find-vars))
                               elements))))))

(defn context
  "Describe this search's stars once. Deferred clauses first restrict a
  prefix when the corresponding group has actually been joined."
  [nodes component groups witnesses]
  {:stars     (into {} (map (fn [e] [(describe e) (star (nodes e) clause)]))
                    component)
   :groups    (update-vals groups
                           (fn [{:keys [owner clauses]}]
                             [(describe owner) (mapv clause clauses)]))
   :witnesses witnesses})

(defn- prefix-stars [{:keys [stars groups]} members]
  (let [prefix (select-keys stars (map describe members))]
    (if (empty? groups)
      prefix
      (reduce (fn [m id]
                (if-let [[e clauses] (groups id)]
                  (update-in m [e :free] into clauses)
                  m))
              prefix members))))

(defn- positions
  "Index the origins of each emitted binding, including earlier equalities."
  [bindings e {:keys [free]}]
  (reduce (fn [out {:keys [attr var]}]
            (if (contains? out var)
              (update out var conj [:value e attr])
              out))
          (cond-> bindings
            (contains? bindings e) (update e conj [:entity e]))
          free))

(defn side
  "Describe a prefix once for all outgoing links. A star may constrain
  the prefix without emitting bindings, as in a semi join."
  [context members variables seen]
  (let [stars    (prefix-stars context members)
        bindings (reduce (fn [out v]
                           (if (shape/binding-var? v)
                             (assoc out (describe v) #{})
                             out))
                         {} variables)]
    (cond-> {:stars stars :bindings (reduce-kv positions bindings stars)}
      (seq seen) (assoc :or-joins (describe seen)))))

(defn extend-side
  "A regular join retains both sets of bindings. An existence check
  constrains existing bindings without multiplying the input witnesses."
  [producer target semi?]
  (let [bindings (:bindings producer)
        joined   (reduce-kv
                   (fn [m v origins]
                     (cond
                       (contains? m v) (update m v into origins)
                       semi?           m
                       :else           (assoc m v origins)))
                   bindings (:bindings target))]
    (cond-> (-> producer
                (update :stars into (:stars target))
                (assoc :bindings joined))
      semi? (update :existential (fnil into #{}) (keys (:stars target))))))

(defn additional-keys [input target primary]
  (reduce-kv (fn [result v _]
               (if (and (not= primary v)
                        (contains? input v))
                 (conj result v)
                 result))
             #{} target))

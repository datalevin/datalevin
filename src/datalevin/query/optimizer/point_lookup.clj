;;
;; Copyright (c) Huahai Yang. All rights reserved.
;; The use and distribution terms for this software are covered by the
;; Eclipse Public License 2.0 (https://opensource.org/license/epl-2-0)
;; which can be found in the file LICENSE at the root of this distribution.
;; By using this software in any fashion, you are agreeing to be bound by
;; the terms of this license.
;; You must not remove this notice, or any other, from this software.
;;
(ns ^:no-doc datalevin.query.optimizer.point-lookup
  "Prove complete point projections from syntax, schema and current inputs."
  (:require
   [datalevin.parser :as dp]
   [datalevin.query.optimizer.bound-projection :as bound]
   [datalevin.query.optimizer.lookup :as lookup])
  (:import
   [datalevin.parser BindScalar Constant DefaultSrc FindColl FindRel
    FindScalar FindTuple Pattern Predicate SrcVar Variable]))

(set! *warn-on-reflection* true)
(set! *unchecked-math* :warn-on-boxed)

(defn- projection-type [find]
  (cond
    (instance? FindRel find)    :relation
    (instance? FindTuple find)  :tuple
    (instance? FindScalar find) :scalar
    (instance? FindColl find)   :collection))

(defn- projection-variables [{:keys [qfind qwith qreturn-map qhaving
                                     qorder qlimit qoffset]}]
  (when (and (nil? qwith)
             (or (nil? qreturn-map)
                 (instance? FindRel qfind))
             (empty? qhaving)
             (nil? qorder)
             (nil? qlimit)
             (nil? qoffset)
             (projection-type qfind))
    (let [elements (dp/find-elements qfind)]
      (when (and (seq elements)
                 (every? #(instance? Variable %) elements))
        (mapv :symbol elements)))))

(defn- projection-attributes [patterns entity]
  (reduce
    (fn [attrs clause]
      (if-let [[e a v] (dp/variable-attribute-pattern clause)]
        (let [value (:symbol ^Variable v)]
          (if (and (= entity (:symbol ^Variable e))
                   (not= entity value))
            (assoc attrs value (:value ^Constant a))
            (reduced nil)))
        (reduced nil)))
    {} patterns))

(defn- anchored-projection [input patterns variables]
  (let [entity (-> patterns first :pattern first :symbol)
        n      (count patterns)
        width  (count variables)]
    (when (and entity
               (<= width n (inc width))
               (apply distinct? input variables))
      (when-let [attrs (projection-attributes patterns entity)]
        (let [anchor (get attrs input)
              shape  {:entity entity :input input}]
          (cond
            (and anchor
                 (= n 1)
                 (= [entity] variables))
            (assoc shape :lookup :value
                   :projections [{:attr anchor :value entity}])

            ;; Cover every pattern once. An entity input needs no anchor.
            (and (every? attrs variables)
                 (if (= entity input)
                   (= n width)
                   (and anchor
                        (= n (inc width)))))
            (assoc (if anchor
                     (assoc shape :identity anchor)
                     (assoc shape :lookup :entity))
                   :projections
                   (mapv (fn [v] {:attr (attrs v) :value v}) variables))))))))

(defn- literal-projection [patterns variables]
  (let [clause (first patterns)
        [e a v :as terms] (:pattern clause)
        attr   (:value a)]
    (when (and (= 1 (count patterns))
               (instance? Pattern clause)
               (instance? DefaultSrc (:source clause))
               (= 3 (count terms))
               (instance? Constant a)
               (keyword? attr))
      (cond
        (and (instance? Constant e)
             (instance? Variable v)
             (= variables [(:symbol v)]))
        {:lookup :entity :literal (:value e)
         :projections [{:attr attr :value (:symbol v)}]}

        (and (instance? Variable e)
             (instance? Constant v)
             (= variables [(:symbol e)]))
        {:lookup :value :literal (:value v)
         :entity (:symbol e) :projections [{:attr attr :value (:symbol e)}]}))))

(defn- point-patterns [[source arg :as inputs] patterns variables]
  (when (and (instance? BindScalar source)
             (instance? SrcVar (:variable source))
             (= '$ (:symbol (:variable source))))
    (case (count inputs)
      1 (literal-projection patterns variables)
      2 (when (and (instance? BindScalar arg)
                   (instance? Variable (:variable arg)))
          (anchored-projection (:symbol (:variable arg)) patterns variables))
      nil)))

(defn- with-comparison [shape variables predicate]
  (let [[v bound :as args] (:args predicate)
        op                 (:symbol (:fn predicate))]
    (when (and (not= :value (:lookup shape))
               (= 2 (count args))
               (instance? Variable v)
               (= variables [(:symbol v)])
               (instance? Constant bound)
               (instance? Long (:value bound))
               (#{'< '<= '> '>= '= 'not=} op))
      (assoc shape :comparison op :bound (:value bound)))))

(defn- simple-projection [qin qwhere variables format]
  (when (<= 1 (count qin) 2)
    (let [patterns (vec qwhere)
          tail     (peek patterns)
          test?    (instance? Predicate tail)
          where    (if test? (pop patterns) patterns)]
      (when-let [shape (point-patterns qin where variables)]
        (let [shape (assoc shape :find-type format)]
          (if test? (with-comparison shape variables tail) shape))))))

(defn recognize-projection [{:keys [qin qwhere qfind] :as parsed}]
  (when-let [variables (projection-variables parsed)]
    (let [format (projection-type qfind)]
      (or (simple-projection qin qwhere variables format)
          (bound/recognize parsed variables format)))))

(defn key-attr [{:keys [identity projections]}]
  (or identity (:attr (first projections))))

(defn- simple-schema?
  [{:keys [lookup projections find-type comparison] :as shape} schema]
  (let [props (get schema (key-attr shape))]
    (and (case lookup
           :entity true
           :value  (and (not (:db/noindex props))
                        (not= :db.type/ref (:db/valueType props))
                        (or (:db/unique props)
                            (#{:relation :collection} find-type)))
           (and (:db/unique props)
                (not= :db.type/ref (:db/valueType props))))
         (every? (fn [{:keys [attr]}]
                   (let [field (get schema attr)]
                     (and (:db/aid field)
                          (or (not comparison)
                              (= :db.type/long (:db/valueType field)))
                          (or (= :value lookup)
                              (not (#{:scalar :collection} find-type))
                              (not= :db.cardinality/many
                                    (:db/cardinality field))))))
                 projections))))

(defn usable-schema? [shape schema]
  (if (= :bound (:lookup shape))
    (bound/usable-schema? shape schema)
    (simple-schema? shape schema)))

(defn usable-input? [{:keys [lookup find-type projections] :as shape}
                     schema value]
  (case lookup
    :bound (bound/usable-input? shape schema value)
    :entity (bound/entity-key? schema value)
    (let [props (get schema (key-attr shape))
          type  (:db/valueType props)]
      (or (lookup/exact-index-key? type value)
          (and (or (:db/unique props)
                   (= lookup :value))
               (bound/exact-key? props value))
          ;; Keep the existing tuple reader for other unique key codecs.
          (and (:identity shape)
               (not (#{:db.type/long :db.type/boolean :db.type/string} type))
               (or (= :tuple find-type)
                   (< 1 (count projections))))))))

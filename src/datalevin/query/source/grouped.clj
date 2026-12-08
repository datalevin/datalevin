;;
;; Copyright (c) Huahai Yang. All rights reserved.
;; The use and distribution terms for this software are covered by the
;; Eclipse Public License 2.0 (https://opensource.org/license/epl-2-0)
;; which can be found in the file LICENSE at the root of this distribution.
;; By using this software in any fashion, you are agreeing to be bound by
;; the terms of this license.
;; You must not remove this notice, or any other, from this software.
;;
(ns ^:no-doc datalevin.query.source.grouped
  "Admission and column layout for independent grouped source-query relations."
  (:require
   [datalevin.parser :as parser]
   [datalevin.query.source.context :as context]
   [datalevin.query.source.control :as control]
   [datalevin.query.source.expression :as expression]
   [datalevin.query.source.input-program :as input-program]
   [datalevin.query.source.normalize :as normalize]
   [datalevin.query.source.runtime :as rt]
   [datalevin.query.source.value :refer [fail!]])
  (:import
   [java.math MathContext RoundingMode]
   [datalevin.parser Aggregate BindColl BindTuple Constant
    DefaultSrc FindRel Function Pattern Predicate SrcVar Variable]))

(defn call?
  [node]
  (and (instance? Function node)
       (= 'q (get-in node [:fn :symbol]))))

(defn- require-shape!
  [valid?]
  (when-not valid? (fail! :query-source/unsupported :planning)))

(defn- compatible-limits?
  [runtime options]
  ;; The child shares its parent's control and result quotas.
  (let [requested (:limits options)]
    (cond
      (empty? options)                         true
      (not (every? #{:limits} (keys options))) false
      (nil? requested)                         true
      (map? requested)
      (let [limits (control/limits (:control runtime))]
        (every?
          (fn [[k n]]
            (and (contains? limits k)
                 (not (#{:result-rows :result-bytes} k))
                 (integer? n)
                 (<= (limits k) n Long/MAX_VALUE)))
          requested))
      :else                                    false)))

(defn- supported-aggregate?
  [element]
  (and (instance? Aggregate element)
       (#{'sum 'count 'count-distinct 'avg} (get-in element [:fn :symbol]))
       (= 1 (count (:args element)))
       (instance? Variable (first (:args element)))))

(defn- output-layout!
  [bindings elements]
  (let [n (count elements)]
    (require-shape! (= n (count bindings)))
    (loop [i          0
           group-keys 0
           outputs    []
           exports    #{}]
      (if (= i n)
        (do (require-shape! (< 0 group-keys n))
            {:outputs outputs :exports exports})
        (let [element (nth elements i)
              key?    (instance? Variable element)
              output  (:variable (nth bindings i))
              sym     (:symbol output)]
          (require-shape! (and (instance? Variable output)
                               (not (contains? exports sym))
                               (or key? (supported-aggregate? element))))
          (recur (inc i) (if key? (inc group-keys) group-keys)
                 (conj outputs sym) (conj exports sym)))))))

(defn- source-aliases!
  [inputs args sources]
  (require-shape! (= (count args) (inc (count inputs))))
  ;; parse-query has already checked that formal source names are distinct.
  (reduce-kv
    (fn [aliases i binding]
      (let [formal (:variable binding)
            actual (nth args (inc (long i)))]
        (require-shape!
          (and (instance? SrcVar formal)
               (sources (:symbol actual))))
        (assoc aliases (:symbol formal) actual)))
    {} inputs))

(defn capture!
  "Resolve source parameters by position. Inner logic variables are private;
  only the positional relation binding is visible to the caller."
  [runtime node outer-timeout sources]
  (let [args    (:args node)
        literal (first args)
        form    (:value literal)
        binding (:binding node)
        check!  #(control/check-active! (:control runtime))]
    (require-shape!
      (and (instance? Constant literal)
           (or (vector? form) (map? form))
           (every? #(instance? SrcVar %) (next args))
           (instance? BindColl binding)
           (instance? BindTuple (:binding binding))))
    (let [reservation (rt/charge! runtime form 2048 8)
          _           (rt/own! runtime #(control/release! reservation))
          qm          (context/grouped-query-map! runtime form)
          parsed      (input-program/parse!
                        parser/parse-query
                        (normalize/normalize runtime qm check!))
          timeout     (:qtimeout parsed)]
      (require-shape!
        (and (compatible-limits? runtime (:query-source qm))
             (or (nil? timeout)
                 (and outer-timeout
                      (<= (long outer-timeout) (long timeout))))))
      (require-shape!
        (and (instance? FindRel (:qfind parsed))
             (nil? (:qreturn-map parsed))
             (nil? (:qhaving parsed))
             (empty? (:qorder parsed))
             (nil? (:qlimit parsed))
             (nil? (:qoffset parsed))))
      (let [layout  (output-layout!
                      (get-in binding [:binding :bindings])
                      (parser/find-elements (:qfind parsed)))
            aliases (source-aliases! (:qin parsed) args sources)
            clauses
            (mapv
              (fn [clause]
                (check!)
                (cond
                  (instance? Pattern clause)
                  (let [src    (:source clause)
                        actual (aliases (if (instance? DefaultSrc src)
                                          '$
                                          (:symbol src)))]
                    (require-shape! actual)
                    (assoc clause :source actual))
                  (and (or (instance? Predicate clause)
                           (instance? Function clause))
                       (expression/flat-scalar? clause))
                  clause
                  :else
                  (require-shape! false)))
              (:qwhere parsed))]
        (assoc layout :query parsed :clauses clauses)))))

(defn columns
  [site schema]
  (mapv
    (fn [element variable]
      (if (instance? Variable element)
        (assoc (get schema (:symbol element) {:type :data :nullable? true})
               :variable variable)
        {:variable  variable
         :nullable? false
         :type      (if (#{'count 'count-distinct}
                          (get-in element [:fn :symbol]))
                      :long
                      :data)}))
    (parser/find-elements (:qfind (:query site))) (:outputs site)))

(defn- total-aggregate?
  [element schema]
  (let [type (get-in schema [(get-in element [:args 0 :symbol]) :type])]
    (case (get-in element [:fn :symbol])
      (count count-distinct) true
      (sum avg)
      ;; Checked long addition may overflow. Exact decimal division may throw
      ;; even in a group which the outer join would eventually discard.
      (or (#{:bigint :double :float} type)
          (and (= :bigdec type)
               *math-context*
               (pos? (.getPrecision ^MathContext *math-context*))
               (not= RoundingMode/UNNECESSARY
                     (.getRoundingMode ^MathContext *math-context*))))
      false)))

(defn lookup-key
  "A mandatory literal EAV restriction can supply the single grouping key.
  Match the caller's binding by position. Aggregate results and :with witnesses
  never become lookup keys. The cost comparison still needs an actual lookup."
  [site parent child schema]
  (let [elements (parser/find-elements (:qfind (:query site)))
        keys     (keep-indexed
                   #(when (instance? Variable %2) %1)
                   elements)]
    (when (and (= 1 (count keys))
               (seq (:patterns child))
               (empty? (:core-clauses child))
               (every?
                 #(total-aggregate? % schema)
                 (filter parser/aggregate? elements)))
      (let [i      (first keys)
            inner  (:symbol (nth elements i))
            outer  (nth (:outputs site) i)
            column (schema inner)]
        (when (and column
                   (not= :data (:type column))
                   (some
                     (fn [{:keys [clause columns]}]
                       (let [[e _ v] (:terms clause)]
                         (and (= e [:var outer])
                              (= :const (first v))
                              (= (:type column) (:type (first columns))))))
                     (:patterns parent)))
          {:inner column
           :outer (assoc column :variable outer)})))))

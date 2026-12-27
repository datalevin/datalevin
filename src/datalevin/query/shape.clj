;;
;; Copyright (c) Huahai Yang. All rights reserved.
;; The use and distribution terms for this software are covered by the
;; Eclipse Public License 2.0 (https://opensource.org/license/epl-2-0)
;; which can be found in the file LICENSE at the root of this distribution.
;; By using this software in any fashion, you are agreeing to be bound by
;; the terms of this license.
;; You must not remove this notice, or any other, from this software.
;;
;;
(ns ^:no-doc datalevin.query.shape
  "Structural predicates and accessors for raw Datalog query forms."
  (:require
   [clojure.string :as str]
   [datalevin.util :as u]))

(defn source? [sym] (and (symbol? sym)
                         (= \$ (first (name sym)))))

(defn free-var? [sym] (and (symbol? sym)
                           (= \? (first (name sym)))))

(defn placeholder?
  [sym]
  (and (symbol? sym)
       (str/starts-with? (name sym) "?placeholder")))

(defn binding-var? [sym] (and (free-var? sym)
                              (not (placeholder? sym))))

(defn lookup-ref?
  [x]
  (and (vector? x)
       (= 2 (count x))
       (keyword? (first x))))

(defn clause-source
  "Return the explicit source symbol, or the supplied default."
  ([clause]
   (let [source (first clause)]
     (when (source? source) source)))
  ([clause default-source]
   (or (clause-source clause) default-source)))

(defn clause-head
  [clause]
  (if (source? (first clause))
    (second clause)
    (first clause)))

(defn clause-args
  [clause]
  (if (source? (first clause))
    (nnext clause)
    (rest clause)))

(defn inlinable-rule-args?
  "A constant could replace a variable in a binding position in the body.
  Wildcards are safe because each gets a fresh variable during expansion."
  [clause]
  (every? #(or (free-var? %) (= '_ %)) (clause-args clause)))

(defn strip-clause-source
  "Remove a source prefix from a sequential form."
  [clause]
  (if (and (sequential? clause)
           (source? (first clause)))
    (next clause)
    clause))

(defn pattern-form
  "Remove a source prefix from a vector pattern, preserving its vector type."
  [form]
  (if (and (vector? form)
           (source? (first form)))
    (subvec form 1)
    form))

(defn list-clause?
  "Recognize a list clause, including sequences built by query rewrites."
  [form]
  (and (sequential? form)
       (not (vector? form))))

(defn call-clause?
  [clause]
  (and (vector? clause)
       (sequential? (first clause))))

(defn predicate-clause?
  [clause]
  (and (call-clause? clause)
       (= 1 (count clause))))

(defn function-clause?
  [clause]
  (and (call-clause? clause)
       (< 1 (count clause))))

(defn eav-pattern?
  "Whether a source-stripped vector is a three-term pattern with a literal
  attribute."
  [form]
  (and (vector? form)
       (= 3 (count form))
       (keyword? (second form))))

(defn entity-var-eav-pattern?
  [form]
  (and (eav-pattern? form)
       (binding-var? (first form))))

(defn variable-eav-pattern?
  [form]
  (and (entity-var-eav-pattern? form)
       (binding-var? (nth form 2))))

(defn- pattern-parts
  [clause default-source [entity attr value]]
  {:source (clause-source clause default-source)
   :entity entity
   :attr   attr
   :value  value})

(defn eav-pattern-parts
  [clause default-source]
  (let [pattern (pattern-form clause)]
    (when (eav-pattern? pattern)
      (pattern-parts clause default-source pattern))))

(defn variable-eav-pattern-parts
  [clause default-source]
  (let [pattern (pattern-form clause)]
    (when (variable-eav-pattern? pattern)
      (pattern-parts clause default-source pattern))))

(defn numeric-choice?
  "A total boolean lookup with two numeric literals and one comparison."
  [op args]
  (when (and (= op 'get)
             (= 2 (count args)))
    (let [[table condition] args]
      (and (map? table)
           (= #{true false} (set (keys table)))
           (or (every? #(instance? Long %) (vals table))
               (every? #(instance? Double %) (vals table)))
           (list? condition)
           (= 3 (count condition))
           (#{'< '<= '> '>=} (first condition))))))

(defn scalar-comparison-predicate?
  "Pure scalar comparisons whose operands require no nested evaluation."
  [clause]
  (and (predicate-clause? clause)
       (seq? (first clause))
       (contains? '#{= not= < <= > >=} (ffirst clause))
       (every? #(or (binding-var? %) (not (symbol? %)))
               (rest (first clause)))
       (not-any? coll? (rest (first clause)))))

(defn or-join-form?
  "Recognize a raw or-join form, including a source prefix or qualified head."
  [form]
  (when (list-clause? form)
    (u/sym-name-eqs (clause-head form) "or-join")))

(defn or-join-vars
  "Return the declared binding form, preserving any required-variables vector."
  [clause]
  (second (strip-clause-source clause)))

(defn or-join-var?
  "Whether an unsourced or-join list declares the given variable."
  [clause sym]
  (and (list? clause)
       (= 'or-join (first clause))
       (some #(= % sym) (tree-seq sequential? seq (second clause)))))

(defn not-join-vars
  [clause]
  (into [] (filter binding-var?) (second (strip-clause-source clause))))

(defn and-branch?
  [branch]
  (and (sequential? branch)
       (u/sym-name-eqs (first branch) "and")))

(defn branch-clauses
  [branch]
  (if (and-branch? branch) (vec (next branch)) [branch]))

(defn quoted-form?
  [form]
  (and (seq? form)
       (symbol? (first form))
       (#{'quote 'clojure.core/quote} (first form))
       (= 2 (count form))))

(defn collect-vars
  [clause]
  (let [vars (volatile! #{})]
    (letfn [(walk [form]
              (cond
                (quoted-form? form) nil
                (binding-var? form) (vswap! vars conj form)
                (map? form)         (doseq [[k v] form] (walk k) (walk v))
                (coll? form)        (doseq [x form] (walk x))
                :else               nil))]
      (walk clause)
      @vars)))

(defn shared-vars
  "Return variables owned by multiple groups, given their group counts."
  [counts]
  (into #{} (keep (fn [[v n]] (when (< 1 (long n)) v))) counts))

(defn fresh-var
  "Choose the first unused numbered variable, starting at zero."
  ([taken prefix] (fresh-var taken prefix ""))
  ([taken prefix suffix]
   (loop [i 0]
     (let [v (symbol (str prefix i suffix))]
       (if (contains? taken v)
         (recur (inc i))
         v)))))

(defn collect-fn-arg-vars
  "Collect variables read by query function arguments. Collection literals
  are constants, while lists are evaluated as nested function calls."
  [args]
  (let [vars (volatile! #{})]
    (letfn [(walk [arg]
              (cond
                (binding-var? arg)
                (vswap! vars conj arg)

                (list? arg)
                (do
                  (when (binding-var? (first arg))
                    (vswap! vars conj (first arg)))
                  (doseq [nested-arg (next arg)]
                    (walk nested-arg)))

                :else nil))]
      (doseq [arg args]
        (walk arg))
      @vars)))

(defn call-vars
  "Variables a function call needs, including a variable function binding."
  [[f & args]]
  (cond-> (collect-fn-arg-vars args)
    (binding-var? f) (conj f)))

(defn looks-like?
  "Match a resolver form against a structural pattern with wildcards and
  predicates."
  [pattern form]
  (cond
    (= '_ pattern)    true
    (= '[*] pattern)  (sequential? form)
    (symbol? pattern) (= form pattern)

    (sequential? pattern)
    (if (= (last pattern) '*)
      (and (sequential? form)
           (every? (fn [[pattern-el form-el]] (looks-like? pattern-el form-el))
                   (mapv vector (butlast pattern) form)))
      (and (sequential? form)
           (= (count form) (count pattern))
           (every? (fn [[pattern-el form-el]] (looks-like? pattern-el form-el))
                   (mapv vector pattern form))))
    :else
    (pattern form)))

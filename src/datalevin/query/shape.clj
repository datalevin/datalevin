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

(declare clause-deps)

(defn- branch-inputs
  "Variables a disjunct cannot bind before a clause of its own needs them.
  Found by fixpoint over the clause set, so the order the branch lists its
  clauses in does not matter."
  [branch]
  (loop [bound     #{}
         remaining (mapv clause-deps (branch-clauses branch))]
    (let [ready? (fn [{:keys [requires requires-any]}]
                   (and (every? bound requires)
                        (or (empty? requires-any)
                            (some bound requires-any))))
          ready  (filter ready? remaining)]
      (if (seq ready)
        (recur (into bound (mapcat :provides) ready)
               (into [] (remove ready?) remaining))
        (into #{}
              (comp (mapcat #(concat (:requires %) (:requires-any %)))
                    (remove bound))
              remaining)))))

(defn- disjunction-deps
  "An or/or-join needs a joined variable as input when some branch cannot
  bind it; it provides the rest."
  [declared-required visible branches]
  (let [needed   (into (set declared-required)
                       (comp (mapcat branch-inputs)
                             (filter visible))
                       branches)]
    {:requires needed
     :provides (into #{} (remove needed) visible)}))

(defn logical-clause-deps
  "Binding dependencies of a source-stripped not, not-join, or, or or-join
  clause."
  [clause]
  (when (sequential? clause)
    (case (first clause)
      not      {:requires-any (collect-vars (next clause))}
      not-join {:requires (collect-vars (second clause))}
      or       (disjunction-deps nil (collect-vars (next clause))
                                 (next clause))
      or-join  (let [vars-form (second clause)
                     required  (when (and (sequential? vars-form)
                                          (sequential? (first vars-form)))
                                 (first vars-form))]
                 (disjunction-deps (collect-vars required)
                                   (collect-vars vars-form)
                                   (nnext clause)))
      nil)))

(defn clause-deps
  "Inputs and outputs visible to the scheduler for a raw where clause."
  [clause]
  (let [clause (strip-clause-source clause)
        head   (when (sequential? clause) (first clause))]
    (if (sequential? head)
      {:requires (call-vars head)
       :provides (collect-vars (second clause))}
      (or (logical-clause-deps clause)
          {:provides (collect-vars clause)}))))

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

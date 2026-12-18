;;
;; Copyright (c) Huahai Yang. All rights reserved.
;; The use and distribution terms for this software are covered by the
;; Eclipse Public License 2.0 (https://opensource.org/license/epl-2-0)
;; which can be found in the file LICENSE at the root of this distribution.
;; By using this software in any fashion, you are agreeing to be bound by
;; the terms of this license.
;; You must not remove this notice, or any other, from this software.
;;
(ns ^:no-doc datalevin.rules.clause
  "Rule heads, source propagation, variable analysis, and renaming."
  (:require
   [datalevin.parser :as dp]
   [datalevin.query.shape :as shape]
   [datalevin.query-util :as qu])
  (:import
   [datalevin.parser And Function Not Or Predicate]
   [java.util List HashSet]))

(defn ensure-src
  [src clause]
  (if (nil? src)
    clause
    (if (vector? clause)
      (into [src] clause)
      (cons src clause))))

(defn- sourceable-clause?
  "Return true if a clause can be prefixed with a source.
   Predicate and function clauses should not be source-prefixed since
   the parser does not treat them as source-aware."
  [clause]
  (not (or (dp/parse-pred clause)
           (dp/parse-fn clause))))

(defn ensure-src-where
  [src clause]
  (if (and src
           (sourceable-clause? clause))
    (ensure-src src clause)
    clause))

(defn renamer
  "Keep caller bindings. Give each local or wildcard parameter one private
  name so all uses of that variable still join within the branch."
  [bindings fresh]
  (let [names (volatile! (into {} (remove #(= '_ (val %))) bindings))]
    (fn [v]
      (if-let [entry (find @names v)]
        (val entry)
        (let [name (fresh v)]
          (vswap! names assoc v name)
          name)))))

(defn- rebuild
  [form items]
  (with-meta (if (vector? form) (vec items) (apply list items)) (meta form)))

(defn substitute-parsed-vars
  "Apply f to variable positions in a raw clause. Descend into logical
  bodies, bindings and nested calls. Treat literal arguments and pattern
  constants as opaque, even when they contain variable-shaped symbols."
  [f clause parsed]
  (letfn [(term [x] (if (shape/free-var? x) (f x) x))
          (binding-form [x]
            (if (sequential? x) (rebuild x (map binding-form x)) (term x)))
          (call [expr]
            (rebuild expr
                     (map #(if (and (list? %)
                                    (not (shape/quoted-form? %)))
                             (call %)
                             (term %))
                          expr)))
          (rewrite [form node]
            (cond
              (or (instance? Not node)
                  (instance? Or node)
                  (instance? And node))
              (let [body           (:clauses node)
                    [header forms] (split-at (- (count form) (count body))
                                             form)]
                (rebuild form (concat (map binding-form header)
                                      (map rewrite forms body))))

              (or (instance? Predicate node) (instance? Function node))
              (rebuild form (cons (call (first form))
                                  (map binding-form (rest form))))

              ;; Patterns and rule calls bind only top-level terms.
              :else (rebuild form (map term form))))]
    (rewrite clause parsed)))

(defn substitute-vars
  [f clause]
  (substitute-parsed-vars f clause (dp/parse-clause clause)))

;; stratification

(defn rename-rule
  [branches]
  (let [rename (renamer {} #(gensym (name %)))
        subst  (partial substitute-vars rename)]
    (with-meta (mapv #(mapv subst %) branches)
      (meta branches))))

(defn rule-call?
  [context clause]
  (when (sequential? clause)
    (let [head (shape/clause-head clause)]
      (and (symbol? head)
           (not (shape/free-var? head))
           (not (qu/rule-head head))
           ((:rules context) head)))))

(defn required-count
  "Number of leading input arguments on a normalized rule head."
  ^long [branches]
  (long (or (::required-count (meta (ffirst branches))) 0)))

(defn aggregate-plan
  "The contribution and output columns of a normalized aggregate rule."
  [branches]
  (::aggregate (meta branches)))

(defn required-rule-vars
  "Required call arguments that must be supplied by the surrounding context."
  [context clause]
  (into #{} (filter shape/free-var?)
        (take (required-count (get (:rules context) (shape/clause-head clause)))
              (shape/clause-args clause))))

(defn clause-required-vars
  "Vars that must be bound before evaluating a clause."
  [clause context]
  (cond
    (and (::required-heads? (meta (:rules context)))
         (rule-call? context clause))
    (required-rule-vars context clause)

    ;; Entity positions inside a disjunction can produce values. Seeding
    ;; them as inputs would restrict the rows available to recursive calls.
    (and (shape/list-clause? clause)
         (#{'or 'or-join} (shape/clause-head clause)))
    (:requires (shape/logical-clause-deps (shape/strip-clause-source clause)))

    ;; predicate style list, but not a rule call
    (and (shape/list-clause? clause)
         (not (rule-call? context clause)))
    (into #{} (filter shape/free-var?) (flatten clause))

    ;; function binding clause: [(f ?in ...) ?out]
    (shape/call-clause? clause)
    (into #{} (filter shape/free-var?) (rest (first clause)))

    :else #{}))

(defn clause-bound-vars
  "Vars that become bound after a clause is evaluated."
  [clause context]
  (cond
    (and (shape/list-clause? clause)
         (#{'or 'or-join} (shape/clause-head clause)))
    (:provides (shape/logical-clause-deps (shape/strip-clause-source clause)))

    (shape/list-clause? clause)
    (if (rule-call? context clause)
      (into #{} (filter shape/free-var?) (rest clause))
      (into #{} (filter shape/free-var?) clause))

    (vector? clause)
    (into #{} (filter shape/free-var?) (flatten clause))

    :else #{}))

(defn clause-free-vars
  [clause]
  (if (and (shape/list-clause? clause)
           (= 'or-join (first clause)))
    ;; For or-join, only consider binding vector vars for reordering purposes
    (let [[_ binding-vars & _] clause]
      (into #{} (filter shape/free-var?) binding-vars))
    (into #{} (filter shape/free-var?) (flatten clause))))

(defn context-bound-vars
  [context]
  (into #{} (mapcat #(keys (:attrs %))) (:rels context)))

(defn values-for-var
  [context v]
  (let [values (HashSet.)]
    (doseq [rel (:rels context)
            :let [idx ((:attrs rel) v)]
            :when (some? idx)]
      (let [tuples ^List (:tuples rel)]
        (dotimes [i (.size tuples)]
          (.add values (aget ^objects (.get tuples i) ^long idx)))))
    (vec values)))

(defn clause-source
  [clause context]
  (get-in context [:sources (shape/clause-source clause '$)]))

(defn clause->pattern
  [clause]
  (mapv #(if (or (shape/free-var? %) (= % '_)) nil %)
        (shape/pattern-form clause)))

(defn rule-calls
  "Return rule occurrences in clause positions, including logical bodies.
  Skip join declarations, function calls and literal collections."
  [names form]
  (when (sequential? form)
    (let [head (shape/clause-head form)]
      (case head
        (or and not) (mapcat #(rule-calls names %) (shape/clause-args form))
        (or-join not-join)
        (mapcat #(rule-calls names %) (next (shape/clause-args form)))
        (when (contains? names head) [form])))))

(defn branch-dependencies
  [names branches]
  (into #{}
        (comp (mapcat rest)
              (mapcat #(rule-calls names %))
              (map shape/clause-head))
        branches))

(defn external-rule-heads
  [branches rules-context stratum-set]
  (into #{} (remove stratum-set)
        (branch-dependencies (:rules rules-context) branches)))

(defn- vector-binds-var?
  "True if a binding clause produces the given var as an output."
  [v clause]
  (and (vector? clause)
       (some #(and (symbol? %) (= v %))
             (remove sequential? (rest clause)))))

(defn stable-head-idxs
  "Conservative check for head vars that stay unchanged through recursion.
   Only used for single-rule strata to safely push bound arguments
   (magic-ish seeds)."
  [branches stratum-set]
  (if (not= 1 (count stratum-set))
    #{}
    (let [head-vars (rest (ffirst branches))
          body      (mapcat rest branches)
          calls     (mapcat #(rule-calls stratum-set %) body)]
      (into #{}
            (keep-indexed
              (fn [idx hv]
                (when (and (not-any? #(vector-binds-var? hv %) body)
                           (every? #(= hv (nth (shape/clause-args %) idx))
                                   calls))
                  idx)))
            head-vars))))

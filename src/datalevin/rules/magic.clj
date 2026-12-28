;;
;; Copyright (c) Huahai Yang. All rights reserved.
;; The use and distribution terms for this software are covered by the
;; Eclipse Public License 2.0 (https://opensource.org/license/epl-2-0)
;; which can be found in the file LICENSE at the root of this distribution.
;; By using this software in any fashion, you are agreeing to be bound by
;; the terms of this license.
;; You must not remove this notice, or any other, from this software.
;;
(ns ^:no-doc datalevin.rules.magic
  "Magic-set adornment, seed construction, and rule-program rewriting."
  (:require
   [clojure.set :as set]
   [clojure.string :as str]
   [datalevin.join :as j]
   [datalevin.query-util :as qu]
   [datalevin.query.shape :as shape]
   [datalevin.relation :as r]
   [datalevin.rules.clause
    :as clause
    :refer [clause-free-vars rule-call? stable-head-idxs]]
   [datalevin.rules.relation :as rel]
   [datalevin.util :refer [concatv]])
  (:import
   [org.eclipse.collections.impl.list.mutable FastList]
   [java.util List]))

(def ^:private magic-special-heads #{'or 'or-join 'and 'not 'not-join})

(defn magic-head? [sym] (str/starts-with? (name sym) "magic__"))

(defn magic-rules-size
  "Sum the tuple count of all magic-prefixed rules in the given relations map."
  ^long [rule-rels]
  (reduce-kv
    (fn [^long acc rname rel]
      (if (and (symbol? rname)
               (magic-head? rname))
        (let [^List tuples (:tuples rel)]
          (if tuples
            (+ acc (.size tuples))
            acc))
        acc))
    0 rule-rels))

(defn- flatten-head-vars
  [head-clause]
  (let [args (rest head-clause)]
    (if (and (seq args)
             (vector? (first args)))
      (concatv (first args) (rest args))
      (vec args))))

(defn- bound-arg?
  [arg bound-vars]
  (and (not= arg '_)
       (or (not (shape/free-var? arg))
           (contains? bound-vars arg))))

(defn binding-pattern
  [args bound-vars]
  (mapv (fn [arg] (if (bound-arg? arg bound-vars) :b :f)) args))

(defn bound-indices
  [pattern]
  (keep-indexed (fn [idx p] (when (= p :b) idx)) pattern))

(defn seed-pattern
  "Drive magic propagation from one multi-row input. The caller joins
  the rule result back to all outer relations, so other optional domains
  need not multiply the seed. Keep constants and singleton inputs. If
  several independent inputs are required, use the ordinary evaluator."
  [context args pattern required]
  (let [bound (bound-indices pattern)]
    (if-not (next bound)
      pattern
      (let [vars   (into #{} (map #(nth args %)) bound)
            inputs (filter #(and (< 1 (count (:tuples %)))
                                 (some vars (keys (:attrs %))))
                           (:rels context))]
        (if-not (next inputs)
          pattern
          (let [required-vars (into #{} (map #(nth args %)) required)
                required-rels (filter #(some required-vars (keys (:attrs %)))
                                      inputs)
                driver        (or (first required-rels)
                                  (apply min-key #(count (:tuples %)) inputs))
                deferred      (qu/rels-vars
                                (remove #(identical? driver %) inputs))]
            (when-not (next required-rels)
              (mapv #(if (deferred %1) :f %2) args pattern))))))))

(defn- pattern-suffix
  [pattern]
  (apply str (mapv #(if (= % :b) "b" "f") pattern)))

(defn- adorned-name
  [rule-name pattern]
  (symbol (str (name rule-name) "__" (pattern-suffix pattern))))

(defn magic-name
  [adorned-rule]
  (symbol (str "magic__" (name adorned-rule))))

(defn- replace-rule-head
  [clause new-head]
  (if (shape/source? (first clause))
    (list* (first clause) new-head (nnext clause))
    (list* new-head (rest clause))))

(defn- complex-clause?
  [clause]
  (and (sequential? clause)
       (contains? magic-special-heads (shape/clause-head clause))))

(defn- clause-output-vars
  [clause context]
  (cond
    (rule-call? context clause)
    (into #{} (filter shape/free-var?) (shape/clause-args clause))

    (shape/function-clause? clause)
    (into #{} (filter shape/free-var?) (rest clause))

    (shape/predicate-clause? clause)
    #{}

    (vector? clause)
    (into #{} (filter shape/free-var?) clause)

    :else #{}))

(defn magic-seed-rel
  "Project columns from the same outer input together. Restore head order
  after combining the driving input with constants and scalar bindings."
  [context head-vars bound-args]
  (let [inputs (rel/binding-relations context bound-args head-vars)
        attrs  (zipmap head-vars (range))
        seed   (when (seq inputs) (reduce j/hash-join inputs))]
    (cond
      (= attrs (:attrs seed)) seed
      (and seed
           (every? (:attrs seed) head-vars))
      (rel/project-rule-result seed head-vars)
      :else (r/relation! attrs (FastList.)))))

(defn- magic-bind-clauses
  [head-vars bound-args]
  (mapv (fn [hv arg]
          [(list 'identity arg) hv])
        head-vars bound-args))

(defn- simple-branches?
  [branches]
  (every?
    (fn [branch]
      (every? (complement complex-clause?) (rest branch)))
    branches))

(defn positive-recursive?
  [rules stratum]
  (let [stratum-set (set stratum)]
    (and
      (every?
        (fn [rname]
          (every?
            (fn [branch]
              (every?
                (fn [clause]
                  (not (and (sequential? clause)
                            (#{'not 'not-join} (shape/clause-head clause)))))
                (rest branch)))
            (rules rname)))
        stratum-set)
      (every? (comp simple-branches? rules) stratum-set))))

(defn magic-effective?
  "Check if magic set rewrite would be effective for the given rule and bound
   pattern. Stable bindings are already seeded in the ordinary evaluator;
   rewriting only those bindings adds propagation joins without narrowing
   recursion. Bound variables must also occur in non-recursive body clauses
   to filter intermediate results."
  [rules rule-name bound-idxs stratum-set]
  (let [branches  (rules rule-name)
        head-vars (vec (rest (ffirst branches)))]
    (and
      (not (set/subset? (set bound-idxs)
                       (stable-head-idxs branches stratum-set)))
      (every?
        (fn [branch]
          (let [body-clauses   (rest branch)
                ;; Check if this branch has any recursive calls
                has-recursive? (some (fn [clause]
                                      (and (sequential? clause)
                                           (stratum-set
                                             (shape/clause-head clause))))
                                    body-clauses)]
            (if has-recursive?
              ;; Bound vars must filter a non-recursive clause as well.
              (let [non-rec-clauses (remove (fn [clause]
                                              (and (sequential? clause)
                                                   (stratum-set
                                                     (shape/clause-head
                                                       clause))))
                                            body-clauses)
                    non-rec-vars    (into #{} (mapcat clause-free-vars)
                                          non-rec-clauses)
                    bound-vars      (into #{} (map head-vars) bound-idxs)]
                (seq (set/intersection bound-vars non-rec-vars)))
              true)))
        branches))))

(defn- adornable-call?
  [context clause]
  (when (rule-call? context clause)
    (let [branches (get (:rules context) (shape/clause-head clause))]
      (not (or (::clause/rounds (meta branches))
               (clause/aggregate-plan branches))))))

(defn magic-rewrite-program
  [rules goal-name goal-pattern stratum-set]
  (let [rules-context {:rules rules}
        seen          (volatile! #{})
        queue         (volatile! [[goal-name goal-pattern]])
        adorned-rules (volatile! {})
        magic-rules   (volatile! {})
        magic-heads   (volatile! {})
        ;; Precompute stable indices for rules in the stratum to avoid
        ;; over-adornment of recursive calls
        stable-cache  (reduce (fn [m rname]
                                (let [branches (rules rname)]
                                  (assoc m rname
                                         (if branches
                                           (stable-head-idxs
                                             branches stratum-set)
                                           #{}))))
                              {} stratum-set)]
    (letfn [(ensure-magic-heads
              [magic-name n]
              (if-let [vars (@magic-heads magic-name)]
                vars
                (let [vars (mapv (fn [_] (gensym "?magic")) (range n))]
                  (vswap! magic-heads assoc magic-name vars)
                  vars)))

            (add-magic-branch
              [magic-name branch]
              (vswap! magic-rules
                      (fn [m]
                        (update m magic-name (fnil conj []) branch))))]
      (loop []
        (if-let [[rule-name pattern] (first @queue)]
          (do
            (vswap! queue subvec 1)
            (when-not (contains? @seen [rule-name pattern])
              (vswap! seen conj [rule-name pattern])
              (let [adorned-rule (adorned-name rule-name pattern)
                    magic-rule   (magic-name adorned-rule)
                    branches     (get rules rule-name)
                    head-clause  (ffirst branches)
                    head-vars    (flatten-head-vars head-clause)
                    b-idxs       (vec (bound-indices pattern))
                    bound-vars   (into #{} (map head-vars) b-idxs)
                    magic-call   (when (seq b-idxs)
                                   (list* magic-rule (map head-vars b-idxs)))]
                (when (seq b-idxs)
                  (ensure-magic-heads magic-rule (count b-idxs)))
                (doseq [branch branches]
                  (let [head     (first branch)
                        body     (rest branch)
                        new-head (replace-rule-head head adorned-rule)]
                    (loop [clauses      body
                           prefix       (cond-> [] magic-call (conj magic-call))
                           magic-prefix (cond-> [] magic-call (conj magic-call))
                           bound        bound-vars
                           out          []]
                      (if (empty? clauses)
                        (vswap! adorned-rules
                                (fn [m]
                                  (update m adorned-rule (fnil conj [])
                                          (into [new-head]
                                                (concat (when magic-call
                                                          [magic-call])
                                                        out)))))
                        (let [clause (first clauses)]
                          (if (adornable-call? rules-context clause)
                            (let [args        (shape/clause-args clause)
                                  call-head   (shape/clause-head clause)
                                  raw-pattern (binding-pattern args bound)
                                  ;; For recursive calls within stratum, filter
                                  ;; pattern to stable indices only to avoid
                                  ;; over-adornment that causes seed explosion.
                                  ;; Only filter when stable indices exist; if
                                  ;; empty, keep original pattern to allow magic
                                  ;; propagation.
                                  call-pattern
                                  (let [stable (stable-cache call-head)]
                                    (if (seq stable)
                                      (vec
                                        (map-indexed
                                          (fn [idx p]
                                            (if (and (= p :b)
                                                     (not (contains?
                                                            stable idx)))
                                              :f
                                              p))
                                          raw-pattern))
                                      raw-pattern))
                                  call-bound? (some #{:b} call-pattern)
                                  call-name   (if call-bound?
                                                (adorned-name call-head
                                                              call-pattern)
                                                call-head)
                                  replaced    (replace-rule-head clause
                                                                 call-name)]
                              (when call-bound?
                                (let [call-magic-name (magic-name call-name)
                                      call-b-idxs     (vec (bound-indices
                                                             call-pattern))
                                      bound-args      (mapv #(nth args %)
                                                            call-b-idxs)
                                      magic-vars      (ensure-magic-heads
                                                        call-magic-name
                                                        (count call-b-idxs))
                                      bind-clauses    (magic-bind-clauses
                                                        magic-vars bound-args)
                                      magic-body      (concat magic-prefix
                                                              bind-clauses)]
                                  (add-magic-branch
                                    call-magic-name
                                    (into [(list* call-magic-name magic-vars)]
                                          magic-body))
                                  (vswap! queue conj [(shape/clause-head clause)
                                                      call-pattern])))
                              (recur (rest clauses)
                                     (conj prefix replaced)
                                     (conj magic-prefix clause)
                                     (into bound (clause-output-vars
                                                   clause rules-context))
                                     (conj out replaced)))
                            (recur (rest clauses)
                                   (conj prefix clause)
                                   (conj magic-prefix clause)
                                   (into bound (clause-output-vars
                                                 clause rules-context))
                                   (conj out clause))))))))))
            (recur))
          (let [final-magic-rules
                (reduce-kv
                  (fn [m magic-name magic-vars]
                    (if (contains? m magic-name)
                      m
                      (assoc m magic-name
                             [[(list* magic-name magic-vars)
                               [(list '= 0 1)]]])))
                  @magic-rules @magic-heads)]
            {:rules       (merge rules @adorned-rules final-magic-rules)
             :magic-heads @magic-heads
             :goal        (adorned-name goal-name goal-pattern)}))))))

(defn- duplicates-unrestricted-recursion?
  [branches rewritten stratum-set]
  ;; A restricted call gets a new name and drops out of the original
  ;; stratum. Compare all calls, but count each relation once per branch.
  (let [inputs (fn [branch]
                 (keep (fn [call]
                         (let [head (shape/clause-head call)]
                           (when (stratum-set head)
                             [(shape/clause-source call '$) head])))
                       (rest branch)))
        calls  (map inputs rewritten)]
    (and (some #(< 1 (long %)) (vals (frequencies (mapcat distinct calls))))
         (= calls (map inputs branches)))))

(defn plan-magic-rewrite
  "Return a magic program when it can narrow recursion. Keep required
   inputs even when the rewrite would repeat a full traversal."
  [rules rule-name pattern stratum-set required-idxs]
  (when (and (positive-recursive? rules stratum-set)
             (not (magic-head? rule-name))
             (magic-effective? rules rule-name (bound-indices pattern)
                               stratum-set))
    (let [{:keys [goal] :as program}
          (magic-rewrite-program rules rule-name pattern stratum-set)]
      (when-not (and (empty? required-idxs)
                     (every? #(zero? (clause/required-count (rules %)))
                             stratum-set)
                     (duplicates-unrestricted-recursion?
                       (rules rule-name) (get-in program [:rules goal])
                       stratum-set))
        program))))

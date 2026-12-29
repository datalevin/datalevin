;;
;; Copyright (c) Huahai Yang. All rights reserved.
;; The use and distribution terms for this software are covered by the
;; Eclipse Public License 2.0 (https://opensource.org/license/epl-2-0)
;; which can be found in the file LICENSE at the root of this distribution.
;; By using this software in any fashion, you are agreeing to be bound by
;; the terms of this license.
;; You must not remove this notice, or any other, from this software.
;;
(ns ^:no-doc datalevin.query.optimizer.rewrite
  "Input substitution, equality disjunctions, unused-variable rewrites,
  and query graph construction."
  (:require
   [clojure.set :as set]
   [clojure.walk :as w]
   [datalevin.bits :as bits]
   [datalevin.db :as db]
   [datalevin.parser :as dp]
   [datalevin.query.shape :as shape]
   [datalevin.query-util :as qu]
   [datalevin.query.optimizer.estimates
    :refer [variable-ref-count]]
   [datalevin.query.optimizer.graph :as qog]
   [datalevin.query.optimizer.requirements :as req]
   [datalevin.query.explain :as qe]
   [datalevin.query.plan :as qplan]
   [datalevin.query.resolve :as qresolve]
   [datalevin.rules.clause :as clause]
   [datalevin.util :as u
    :refer [raise]])
  (:import
   [datalevin.parser And BindColl BindScalar BindTuple Constant
    Function Or Variable Pattern Predicate Not RuleExpr]))

(def ^:const ^long collection-input-plugin-threshold
  128)

(defn scalar-coll-bind-var
  "Return the parsed variable of a flat collection binding."
  [qin]
  (when (instance? BindColl qin)
    (let [binding (:binding qin)]
      (when (instance? BindScalar binding)
        (:variable binding)))))

(defn- small-distinct-coll-values
  [value]
  (when (u/seqable? value)
    (let [values (vec (take (inc collection-input-plugin-threshold) value))]
      (when (and (seq values)
                 (<= (long (count values)) collection-input-plugin-threshold)
                 (apply distinct? values))
        values))))

(defn- pattern-value-form-idx
  ^long [form]
  (+ (if (and (seq form)
              (shape/source? (first form))) 1 0) 2))

(defn- value-pattern-for-var?
  [parsed-clause orig-clause sym]
  (and (instance? Pattern parsed-clause)
       (vector? orig-clause)
       (let [pattern (:pattern parsed-clause)
             idx     (pattern-value-form-idx orig-clause)]
         (and (<= 3 (count pattern))
              (< idx (count orig-clause))
              (= sym (nth orig-clause idx))
              (let [a (nth pattern 1)
                    v (nth pattern 2)]
                (and (instance? Constant a)
                     (keyword? (:value a))
                     (instance? Variable v)
                     (= sym (:symbol v))))))))

(defn- substitutable-input?
  "Keep key-sensitive inputs as bindings when a literal could broaden a match.
  In particular, nil in a pattern would turn a binding into a wildcard.
  Predicate/function-only inputs still substitute. Native fixed-width integer
  entity IDs and typed long values retain their indexed constant access paths."
  [parsed-q inputs sym value]
  (cond
    ;; Reparsed symbols can become variables, sources or wildcards.
    (symbol? value) (not (or (shape/free-var? value)
                             (shape/source? value)
                             (dp/parse-placeholder value)))
    (or (boolean? value) (string? value) (keyword? value)
        (uuid? value) (bytes? value)
        (= java.util.Date (class value))) true
    :else
    (let [sources (into {} (map (fn [qin input]
                                 [(get-in qin [:variable :symbol]) input])
                               (:qin parsed-q) inputs))]
      (every?
        (fn [{:keys [source pattern]}]
          (let [database (get sources (dp/source-symbol source))
                attr     (:value (nth pattern 1 nil))]
            (every?
              (fn [[idx term]]
                (or (not= sym (:symbol term))
                    (and (int? value)
                         (db/-searchable? database)
                         (or (zero? (long idx))
                             (and (= idx 2)
                                  (#{:db.type/long :db.type/ref}
                                    (get-in (db/-schema database)
                                            [attr :db/valueType])))))))
              (map-indexed vector pattern))))
        (dp/collect #(instance? Pattern %) (:qwhere parsed-q))))))

(defn- join-value-use?
  "An input function can replace a call head inside a join. Protect the
  symbol if it also occurs in a declaration, binding or argument. An empty
  call map leaves heads out of the variable visitor, including nested calls."
  [clause sym]
  (let [found? (volatile! false)]
    (clause/substitute-parsed-vars
      (fn [v]
        (when (= v sym) (vreset! found? true))
        v)
      {} (:source (meta clause)) clause)
    @found?))

(defn- binding-input?
  "Keep inputs that constrain function outputs or participate in a
  logical clause's scope. Only a function used solely as a call head can
  be substituted across a logical clause."
  [parsed-q sym value]
  (some (fn [clause]
          (cond
            (instance? Function clause)
            (contains? (shape/collect-vars (:binding clause)) sym)

            (or (instance? Not clause) (instance? Or clause))
            (and (contains? (shape/collect-vars clause) sym)
                 (or (not (fn? value))
                     (join-value-use? clause sym)))))
        (:qwhere parsed-q)))

(defn- collection-input-candidate
  [parsed-q inputs input-idx qin]
  (when-let [v (scalar-coll-bind-var qin)]
    (let [sym (:symbol v)]
      (when-let [values (small-distinct-coll-values (nth inputs input-idx))]
        (when (and (= 1 (count values))
                   (substitutable-input? parsed-q inputs sym (first values))
                   (not (contains? (req/basis parsed-q) sym))
                   (not (binding-input? parsed-q sym (first values)))
                   (= 1 (variable-ref-count (:qwhere parsed-q) sym)))
          (let [matches (keep-indexed
                          (fn [clause-idx [parsed-clause orig-clause]]
                            (when (value-pattern-for-var?
                                    parsed-clause orig-clause sym)
                              clause-idx))
                          (map vector (:qwhere parsed-q)
                               (:qorig-where parsed-q)))]
            (when (= 1 (count matches))
              {:input-idx  input-idx
               :clause-idx (first matches)
               :values     values})))))))

(defn- expand-collection-input-pattern
  [orig-clause values]
  (let [idx      (pattern-value-form-idx orig-clause)
        branches (map #(assoc orig-clause idx %) values)]
    (if (= 1 (count branches))
      (first branches)
      (apply list 'or branches))))

(defn- substitute-where
  "Keep literal values opaque and derive parsed clauses and their source
  metadata from the same rewritten forms."
  [parsed-q replacements]
  (if (empty? replacements)
    parsed-q
    (let [replace-var #(get replacements % %)
          forms       (mapv #(clause/substitute-parsed-vars
                               replace-var replacements %1 %2)
                            (:qorig-where parsed-q) (:qwhere parsed-q))]
      (assoc parsed-q :qorig-where forms :qwhere (dp/parse-where forms)))))

(defn- plugin-scalar-inputs
  [parsed-q inputs]
  (let [qins    (:qin parsed-q)
        finds   (tree-seq sequential? seq (:qorig-find parsed-q))
        to-rm   (keep-indexed
                  (fn [i qin]
                    (let [v   (:variable qin)
                          s   (:symbol v)
                          val (nth inputs i)]
                      (when (and (instance? BindScalar qin)
                                 (instance? Variable v)
                                 ;; Sequential values could evaluate as forms.
                                 (not (sequential? val))
                                 (substitutable-input? parsed-q inputs s val)
                                 (not (some #(= s %) finds))
                                 (not (binding-input? parsed-q s val)))
                        [i s])))
                  qins)
        rm-idxs (into #{} (map first) to-rm)
        smap    (reduce (fn [m [i s]] (assoc m s (nth inputs i))) {} to-rm)]
    [(assoc (substitute-where parsed-q smap) :qin (u/remove-idxs rm-idxs qins))
     (u/remove-idxs rm-idxs inputs)]))

(defn- plugin-collection-inputs
  [parsed-q inputs]
  (loop [parsed-q parsed-q
         inputs   inputs]
    (if-let [{:keys [^long input-idx ^long clause-idx values]}
             (first (keep-indexed
                      #(collection-input-candidate parsed-q inputs %1 %2)
                      (:qin parsed-q)))]
      (let [qorig-where (assoc (:qorig-where parsed-q) clause-idx
                               (expand-collection-input-pattern
                                 (nth (:qorig-where parsed-q) clause-idx)
                                 values))]
        (recur (assoc parsed-q
                      :qorig-where qorig-where
                      :qwhere (dp/parse-where qorig-where)
                      :qin (u/remove-idxs #{input-idx} (:qin parsed-q)))
               (u/remove-idxs #{input-idx} inputs)))
      [parsed-q inputs])))

(defn- plugin-inputs*
  [parsed-q inputs]
  (let [[parsed-q inputs] (plugin-scalar-inputs parsed-q inputs)]
    (plugin-collection-inputs parsed-q inputs)))

(defn plugin-inputs
  "optimization that plugs simple value inputs into where clauses"
  [parsed-q inputs]
  (let [ins (:qin parsed-q)
        cb  (count ins)
        cv  (count inputs)]
    (cond
      (< cb cv) (raise "Extra inputs passed, expected: "
                       (mapv #(:source (meta %)) ins) ", got: " cv
                       {:error :query/inputs :expected ins :got inputs})
      (> cb cv) (raise "Too few inputs passed, expected: "
                       (mapv #(:source (meta %)) ins) ", got: " cv
                       {:error :query/inputs :expected ins :got inputs})
      :else     (plugin-inputs* parsed-q inputs))))

(defn pattern-var-symbol
  [x]
  (when (instance? Variable x)
    (:symbol x)))

(defn- form-var-symbols
  [form]
  (let [vars (volatile! #{})]
    (w/postwalk
      (fn [x]
        (cond
          (instance? Variable x) (vswap! vars conj (:symbol x))
          (shape/binding-var? x)     (vswap! vars conj x))
        x)
      form)
    @vars))

(defn- or-join-form-parts
  [form]
  (when (shape/or-join-form? form)
    (let [body (shape/strip-clause-source form)]
      (when (and (vector? (second body))
                 (every? shape/binding-var? (second body)))
        {:source   (shape/clause-source form)
         :vars     (second body)
         :branches (nnext body)}))))

(defn- equality-target
  [value-sym clause]
  (when (shape/predicate-clause? clause)
    (let [call (first clause)]
      (when (and (= 3 (count call))
                 (u/sym-name-eqs (first call) "="))
        (let [[_ left right] call]
          (cond
            (and (= value-sym left)
                 (shape/binding-var? right)
                 (not= value-sym right))
            right

            (and (= value-sym right)
                 (shape/binding-var? left)
                 (not= value-sym left))
            left))))))

(defn- rewrite-equality-branch
  [pattern ^long value-idx value-sym branch]
  (let [and?    (shape/and-branch? branch)
        clauses (if and? (vec (next branch)) [branch])
        matches (keep-indexed
                  (fn [idx clause]
                    (when-let [target (equality-target value-sym clause)]
                      [idx target]))
                  clauses)]
    (when (= 1 (count matches))
      (let [[idx target] (first matches)
            remaining    (u/remove-idxs #{idx} clauses)]
        (when (not-any? #(contains? (shape/collect-vars %) value-sym) remaining)
          (let [rewritten (assoc clauses idx (assoc pattern value-idx target))]
            {:target target
             :branch (if and?
                       (apply list 'and rewritten)
                       (first rewritten))}))))))

(defn rel-bound-var?
  [context sym]
  (some #(contains? (:attrs %) sym) (:rels context)))

(defn- selectively-bound-vars
  [{:keys [parsed-q rels]}]
  (into (qu/rels-vars rels)
        (keep
          (fn [clause]
            (when (instance? Pattern clause)
              (let [[e _ v] (:pattern clause)]
                (cond
                  (instance? Constant v) (pattern-var-symbol e)
                  (instance? Constant e) (pattern-var-symbol v))))))
        (:qwhere parsed-q)))

(defn- equality-key-type [value-type]
  ;; Decimal scale, signed zero and nested data can distinguish join keys
  ;; that compare equal in a predicate. Keep the predicate in those cases.
  (case value-type
    (:db.type/long :db.type/ref) :db.type/long
    (:db.type/string :db.type/keyword :db.type/symbol :db.type/uuid
     :db.type/boolean :db.type/instant :db.type/bytes) value-type
    nil))

(defn- equality-key?
  "An AV lookup encodes its input and can resolve lookup refs. Only
  replace a predicate if the target already has the required key type."
  [{:keys [parsed-q rels sources]} key-type sym]
  (if-let [rel (some #(when (contains? (:attrs %) sym) %) rels)]
    (let [idx (int (get (:attrs rel) sym))]
      (every? #(bits/valid-data? (aget ^objects % idx) key-type) (:tuples rel)))
    (some (fn [{:keys [source pattern] :as clause}]
            (when (instance? Pattern clause)
              (let [[e a v]  pattern
                    database (get sources (dp/source-symbol source))]
                (and (db/-searchable? database)
                     (or (and (= sym (pattern-var-symbol e))
                              (= key-type :db.type/long))
                         (and (= sym (pattern-var-symbol v))
                              (= key-type
                                 (equality-key-type
                                   (get-in (db/-schema database)
                                           [(:value a) :db/valueType])))))))))
          (:qwhere parsed-q))))

(defn- protected-query-vars
  [parsed-q]
  (set/union
    (req/basis parsed-q)
    (form-var-symbols (:qin parsed-q))
    (form-var-symbols (:qhaving parsed-q))
    (form-var-symbols (:qorder parsed-q))))

(defn- equality-or-joins
  [forms]
  (keep-indexed
    (fn [idx form]
      (when-let [{:keys [branches vars] :as join} (or-join-form-parts form)]
        (when (<= 2 (count branches))
          (assoc join :idx idx :var-set (set vars)))))
    forms))

(defn- only-patterns-between?
  "Moving a binding past a logical clause can change its local variables.
  Moving it past a call can change which rows reach the call."
  [forms ^long i ^long j]
  (every? #(shape/eav-pattern? (shape/pattern-form (nth forms %)))
          (range (inc (min i j)) (max i j))))

(defn- rewrite-equality-or-join
  [qorig-where target? pattern-idx orig-pattern e-sym value-sym
   {:keys [idx source vars branches var-set]}]
  (when (and (var-set value-sym)
             (not (var-set e-sym))
             (only-patterns-between? qorig-where pattern-idx idx)
             (not-any? #(contains? (shape/collect-vars %) e-sym) branches))
    ;; A source-qualified disjunction changes the default source
    ;; of an unqualified pattern moved inside its branches.
    (let [pattern   (if (and source
                             (not= '$ source)
                             (not (shape/clause-source orig-pattern)))
                      (into ['$] orig-pattern)
                      orig-pattern)
          value-idx (pattern-value-form-idx pattern)
          rewrites  (mapv #(rewrite-equality-branch
                             pattern value-idx value-sym %)
                          branches)]
      (when (every? some? rewrites)
        (let [targets (map :target rewrites)]
          (when (and (every? var-set targets)
                     (every? target? targets)
                     (not-any? #(contains? (shape/collect-vars %) value-sym)
                               (u/remove-idxs #{pattern-idx idx} qorig-where)))
            (let [new-vars     (mapv #(if (= value-sym %) e-sym %) vars)
                  new-branches (mapv :branch rewrites)]
              (if source
                (apply list source 'or-join new-vars new-branches)
                (apply list 'or-join new-vars new-branches)))))))))

(defn- equality-pushdown-candidate
  [{:keys [parsed-q sources] :as context} protected anchored joins pattern-idx
   parsed-pattern]
  (when (instance? Pattern parsed-pattern)
    (let [where                  (:qorig-where parsed-q)
          orig-pattern           (nth where pattern-idx)
          [e attr v :as pattern] (:pattern parsed-pattern)]
      (when (and (vector? orig-pattern)
                 (= 3 (count pattern))
                 (instance? Constant attr)
                 (keyword? (:value attr)))
        (let [e-sym     (pattern-var-symbol e)
              value-sym (pattern-var-symbol v)
              source    (get sources
                             (dp/source-symbol (:source parsed-pattern)))]
          (when (and e-sym
                     value-sym
                     (not= e-sym value-sym)
                     (not (anchored e-sym))
                     (not (protected value-sym))
                     (db/-searchable? source))
            (let [value-type (get-in (db/-schema source)
                                     [(:value attr) :db/valueType])
                  key-type   (equality-key-type value-type)
                  target?    #(and key-type
                                   (anchored %)
                                   (equality-key? context key-type %))]
              (some
                (fn [{:keys [idx] :as join}]
                  (when-let [or-clause
                             (rewrite-equality-or-join
                               where target? pattern-idx orig-pattern e-sym
                               value-sym join)]
                    {:pattern-idx pattern-idx
                     :or-idx      idx
                     :or-clause   or-clause}))
                joins))))))))

(defn- first-equality-pushdown
  [{:keys [parsed-q] :as context}]
  (when-let [joins (seq (equality-or-joins (:qorig-where parsed-q)))]
    (let [protected (protected-query-vars parsed-q)
          ;; The candidate pattern binds two variables, and the disjunction
          ;; is not a data pattern. Neither contributes a constant anchor.
          anchored  (selectively-bound-vars context)]
      (reduce-kv
        (fn [_ idx pattern]
          (when-let [candidate
                     (equality-pushdown-candidate
                       context protected anchored joins idx pattern)]
            (reduced candidate)))
        nil (:qwhere parsed-q)))))

(defn push-down-equality-disjunctions
  "Push a filter-only pattern into simple equality or-join branches. This lets
   runtime lookup costing use a small set of bound AV values instead of first
   materializing an entire attribute relation. The rewrite is deliberately
   limited to selectively bound branch targets and unanchored entity vars."
  [{:keys [parsed-q] :as context}]
  (loop [parsed-q parsed-q]
    (let [context (assoc context :parsed-q parsed-q)]
      (if-let [{:keys [^long pattern-idx ^long or-idx or-clause]}
               (first-equality-pushdown context)]
        (let [qorig-where (u/remove-idxs
                            #{pattern-idx}
                            (assoc (:qorig-where parsed-q)
                                   or-idx or-clause))]
          (recur (assoc parsed-q
                        :qorig-where qorig-where
                        :qwhere (dp/parse-where qorig-where))))
        (assoc context :parsed-q parsed-q)))))

(defn- var-symbol
  [v]
  (when (instance? Variable v)
    (:symbol v)))

(defn- collect-var-usage
  [qwhere]
  (let [counts    (volatile! {})
        kinds     (volatile! {})
        protected (volatile! #{})]
    (letfn [(note-var! [sym kind]
              (when (shape/binding-var? sym)
                (vswap! counts update sym (fnil inc 0))
                (vswap! kinds update sym (fnil conj #{}) kind)))
            (protect-var! [sym]
              (when (shape/free-var? sym)
                (vswap! protected conj sym)))
            (note-var [v kind]
              (when-let [sym (var-symbol v)]
                (note-var! sym kind)))
            (protect-var [v]
              (when-let [sym (var-symbol v)]
                (protect-var! sym)))
            (protect-vars-in-form [form]
              (doseq [sym (shape/collect-vars form)]
                (protect-var! sym)))
            (protect-arg-vars [arg]
              (when (instance? Constant arg)
                (protect-vars-in-form (:value arg))))
            (walk-binding [binding]
              (cond
                (instance? BindScalar binding)
                (note-var (:variable binding) :binding)

                (instance? BindTuple binding)
                (doseq [b (:bindings binding)]
                  (walk-binding b))

                (instance? BindColl binding)
                (walk-binding (:binding binding))

                :else nil))
            (walk-clause [clause]
              (cond
                (instance? Pattern clause)
                (doseq [el (:pattern clause)]
                  (note-var el :pattern))

                (instance? Function clause)
                (do
                  (protect-var (:fn clause))
                  (doseq [arg (:args clause)]
                    (protect-var arg)
                    (protect-arg-vars arg))
                  (walk-binding (:binding clause)))

                (instance? Predicate clause)
                (do
                  (protect-var (:fn clause))
                  (doseq [arg (:args clause)]
                    (protect-var arg)
                    (protect-arg-vars arg)))

                (instance? RuleExpr clause)
                (doseq [arg (:args clause)]
                  (protect-var arg))

                (instance? And clause)
                (doseq [c (:clauses clause)]
                  (walk-clause c))

                (instance? Or clause)
                (doseq [c (:clauses clause)]
                  (protect-vars-in-form c)
                  (walk-clause c))

                (instance? Not clause)
                (doseq [c (:clauses clause)]
                  (protect-vars-in-form c)
                  (walk-clause c))

                :else nil))]
      (doseq [c qwhere] (walk-clause c))
      {:counts @counts :kinds @kinds :protected @protected})))

(defn unused-var-replacements
  ([parsed-q]
   (unused-var-replacements parsed-q nil))
  ([parsed-q bound-vars]
   (let [inputs (dp/collect-vars-distinct (:qin parsed-q))
         used   (set/union (req/basis parsed-q) (set bound-vars)
                           (into #{} (map :symbol) inputs))
         {:keys [counts kinds protected]}
         (collect-var-usage (:qwhere parsed-q))]
     (into {}
           (keep (fn [[sym n]]
                   (when (and (= 1 n)
                              (not (contains? used sym))
                              (not (contains? protected sym)))
                     (let [kind (get kinds sym)]
                       [sym (if (contains? kind :binding)
                              '_
                              (qu/placeholder-sym sym))]))))
           counts))))

(def ^:private graph-deps
  {:resolve-pattern-lookup-refs qresolve/resolve-pattern-lookup-refs
   :make-call qresolve/make-call
   :prepare-call qresolve/prepare-call
   :resolve-pred qresolve/resolve-pred
   :map->Clause qresolve/map->Clause
   :map->Node qplan/map->Node
   :link qplan/->Link
   :or-join-link qresolve/->OrJoinLink})

(defn prepare-patterns
  "Prepare the immutable part of a conjunction after scalar elision."
  [parsed bound]
  (let [replacements (unused-var-replacements parsed bound)
        rewritten    (substitute-where parsed replacements)
        prepared     (qog/prepare-patterns graph-deps rewritten)]
    (vary-meta parsed assoc ::prepared
               {:query parsed :bound bound :replacements replacements
                :rewritten prepared})))

(defn rewrite-unused-vars
  [{:keys [parsed-q rels] :as context}]
  (let [bound    (qu/rels-vars rels)
        prepared (::prepared (meta parsed-q))
        reuse?   (and prepared
                      (= bound (:bound prepared))
                      (= parsed-q (:query prepared)))
        replacements
        (if reuse? (:replacements prepared)
            (unused-var-replacements parsed-q bound))
        rewritten
        (if reuse? (:rewritten prepared)
            (substitute-where parsed-q replacements))]
    (cond-> (assoc context :parsed-q rewritten)
      (and qe/*explain*
           (seq replacements))
      (assoc ::req/original-vars (set/map-invert replacements)))))

(defn build-graph [context]
  (qog/build-graph graph-deps context))

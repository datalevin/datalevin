;;
;; Copyright (c) Huahai Yang. All rights reserved.
;; The use and distribution terms for this software are covered by the
;; Eclipse Public License 2.0 (https://opensource.org/license/epl-2-0)
;; which can be found in the file LICENSE at the root of this distribution.
;; By using this software in any fashion, you are agreeing to be bound by
;; the terms of this license.
;; You must not remove this notice, or any other, from this software.
;;
(ns ^:no-doc datalevin.query.execute.rewrite
  "Elimination and materialization of redundant data patterns."
  (:refer-clojure :exclude [update])
  (:require
   [datalevin.db :as db]
   [datalevin.inline :as inl :refer [update]]
   [datalevin.join :as j]
   [datalevin.parser :as dp]
   [datalevin.query.optimizer.memo.choice :as mc]
   [datalevin.query.shape :as shape]
   [datalevin.query-util :as qu]
   [datalevin.query.optimizer.requirements :as req]
   [datalevin.query.optimizer.rewrite :as rewrite]
   [datalevin.query.explain :as qe]
   [datalevin.query.resolve :as qresolve]
   [datalevin.relation :as r]
   [datalevin.util :as u])
  (:import
   [datalevin.storage Store]
   [java.util List]
   [datalevin.parser BindColl BindScalar BindTuple Constant FindRel
    FindScalar Function Pattern Predicate Variable]
   [org.eclipse.collections.impl.list.mutable FastList]))

(defn- native-subquery-output?
  [context outputs]
  (some
    (fn [clause]
      (when (instance? Pattern clause)
        (let [source (get (:sources context)
                          (or (get-in clause [:source :symbol]) '$))]
          (and source
               (db/-searchable? source)
               (some #(outputs (:symbol %)) (:pattern clause))))))
    (get-in context [:parsed-q :qwhere])))

(defn- indexed-group-output?
  [context elements bindings]
  (let [outputs (into #{}
                      (keep (fn [[element binding]]
                              (when (and (instance? Variable element)
                                         (shape/binding-var? binding))
                                binding)))
                      (map vector elements bindings))]
    (some
      (fn [clause]
        (when (instance? Pattern clause)
          (let [[entity attr value]
                (:pattern clause)
                source (get (:sources context)
                            (or (get-in clause [:source :symbol]) '$))]
            (and source
                 (db/-searchable? source)
                 (or (outputs (:symbol entity))
                     (and (keyword? (:value attr))
                          (not (get-in (db/-schema source)
                                       [(:value attr) :db/noindex]))
                          (outputs (:symbol value))))))))
      (get-in context [:parsed-q :qwhere]))))

(defn- grouped-subquery?
  [context query output]
  (when (native-subquery-output? context (shape/collect-vars output))
    (let [query    (dp/parse-query query)
          elements (dp/find-elements (:qfind query))]
      (and (seq (dp/collect dp/aggregate? elements))
           ;; HAVING already produces an early driver. Otherwise a grouping
           ;; key must supply an entity or indexed value lookup.
           (or (seq (:qhaving query))
               (indexed-group-output? context elements (first output)))))))

(defn- scalar-comparison?
  [parsed output]
  (and (instance? Predicate parsed)
       (contains? '#{< <= > >=} (get-in parsed [:fn :symbol]))
       (= 2 (count (:args parsed)))
       (every? #(or (instance? Variable %) (instance? Constant %))
               (:args parsed))
       (some #(= output (:symbol %)) (:args parsed))))

(defn- form-index
  "Index of a form satisfying `pred`, wherever the query wrote it. The forms
  matched are identified by their dataflow; a position only names one."
  [forms pred]
  (first (keep-indexed (fn [i form] (when (pred form) i)) forms)))

(defn- guarded-extremum
  "Find, anywhere in the where forms, the guard, extreme, expansion and
  equality clauses of a guarded min/max over `relation-var`."
  [relation-var forms]
  (let [guard     (form-index forms #(= % [(list 'not-empty relation-var)]))
        extreme   (form-index
                    forms
                    #(shape/looks-like?
                       [(list 'apply '#{min max}
                              (list 'map '#{first second last} relation-var))
                        shape/binding-var?]
                       %))
        expansion (form-index
                    forms
                    #(shape/looks-like? [(list 'identity relation-var) '[[*]]]
                                        %))]
    (when (and guard extreme expansion)
      (let [[[_ operator [_ selector]] extreme-var] (nth forms extreme)
            bindings (first (second (nth forms expansion)))]
        (when (and (vector? bindings)
                   (every? shape/binding-var? bindings)
                   (apply distinct? relation-var extreme-var bindings))
          {:operator    operator
           :selector    selector
           :extreme-var extreme-var
           :bindings    bindings
           :idxs        [guard extreme expansion]})))))

(defn- private-extremum-vars?
  [{:keys [parsed-q] :as context} idxs relation-var extreme-var]
  (let [{:keys [qfind qwith qorder qhaving qorig-where]}
        parsed-q
        private-vars #{relation-var extreme-var}]
    (and (not-any? private-vars (qresolve/bound-vars context))
         (not-any? private-vars (dp/find-vars qfind))
         (not-any? private-vars
                   (shape/collect-vars [qwith qorder qhaving
                                     (u/remove-idxs idxs qorig-where)])))))

(defn- independent-extremum-subquery
  "Recognize a guarded min/max over a grouped aggregate relation. The block
  retains every tie before running the enclosing query's indexed lookups."
  [context idx parsed query relation-var]
  (let [forms (vec (get-in context [:parsed-q :qorig-where]))]
    (when-let [{:keys [operator selector extreme-var bindings]
                :as   found}
               (guarded-extremum relation-var forms)]
      (let [inner     (dp/parse-query query)
            elements  (vec (dp/find-elements (:qfind inner)))
            position  (case selector
                        first  0
                        second 1
                        last   (dec (count elements)))
            aggregate (get elements position)
            value-var (get bindings position)
            equality  (form-index
                        forms
                        #(or (= % [(list '= value-var extreme-var)])
                             (= % [(list '= extreme-var value-var)])))
            idxs      (into [idx] (conj (:idxs found) equality))]
        (when (and equality
                   (apply distinct? idxs)
                   (private-extremum-vars? context (set idxs) relation-var
                                           extreme-var)
                   (instance? FindRel (:qfind inner))
                   (= (count elements) (count bindings))
                   (dp/aggregate? aggregate)
                   (#{'sum 'avg 'count 'count-distinct}
                     (get-in aggregate [:fn :symbol]))
                   (indexed-group-output? context elements bindings))
          {:idxs         (set idxs)
           :clauses      (mapv forms idxs)
           :parsed       parsed
           :bindings     bindings
           :relation-var relation-var
           :extremum     operator})))))

(defn- scalar-subquery?
  [context parsed query output]
  (let [clauses (get-in context [:parsed-q :qwhere])]
    ;; A comparison supplies a native access bound. Keep other producers
    ;; and scoped uses on the ordinary execution path.
    (when (and (not (contains? (qresolve/bound-vars context) output))
               (every? #(or (= parsed %) (instance? Predicate %)
                            (not (contains? (shape/collect-vars %) output)))
                       clauses)
               (some (fn [pred]
                       (and (scalar-comparison? pred output)
                            (native-subquery-output?
                              context (disj (shape/collect-vars (:args pred))
                                            output))))
                     clauses))
      (let [find (:qfind (dp/parse-query query))]
        (and (instance? FindScalar find)
             (dp/aggregate? (:element find)))))))

(defn- independent-subquery
  [context idx parsed clause]
  (let [[[_ query & inputs] output] clause
        binding                     (:binding parsed)]
    (when (and (or (vector? query) (map? query))
               ;; The literal query has its own scope. Only the call's
               ;; arguments can depend on outer tuple bindings.
               (every? #(if (shape/source? %)
                          (contains? (:sources context) %)
                          (and (not (symbol? %))
                               (not (list? %))))
                       inputs))
      (cond
        (and (instance? BindColl binding)
             (instance? BindTuple (:binding binding)))
        (when (grouped-subquery? context query output)
          {:idxs #{idx} :clauses [clause] :parsed parsed})

        (instance? BindScalar binding)
        (when (shape/binding-var? output)
          (if (scalar-subquery? context parsed query output)
            {:idxs #{idx} :clauses [clause] :parsed parsed}
            (independent-extremum-subquery context idx parsed query
                                           output)))))))

(defn- first-independent-subquery
  "An independent subquery to materialize next. Each is resolved on its own
  and they are all materialized before planning, so which goes first does
  not change the result or the plan."
  [{:keys [parsed-q] :as context}]
  (let [{:keys [qwhere qorig-where]} parsed-q]
    (reduce-kv
      (fn [_ idx parsed]
        (when (and (instance? Function parsed)
                   (= 'q (get-in parsed [:fn :symbol])))
          (when-let [candidate
                     (independent-subquery context idx parsed
                                           (nth qorig-where idx))]
            (reduced candidate))))
      nil qwhere)))

(defn- compatible-scalar-bound?
  [context pred output value]
  (let [vars (disj (shape/collect-vars (:args pred)) output)]
    (every?
      (fn [pattern]
        (let [[_ attr term] (:pattern pattern)
              source        (get (:sources context)
                                 (or (get-in pattern [:source :symbol]) '$))]
          (or (not (vars (:symbol term)))
              (not (and source
                        (db/-searchable? source)))
              ;; Do not narrow a fractional mean to an integer/float index
              ;; boundary. Keeping the binding preserves exact comparison.
              (case (get-in (db/-schema source) [(:value attr) :db/valueType])
                (:db.type/long :db.type/ref)        (int? value)
                :db.type/double                     (instance? Double value)
                :db.type/float                      (instance? Float value)
                (nil :db.type/data :db.type/bigdec) true
                false))))
      (filter #(instance? Pattern %) (get-in context [:parsed-q :qwhere])))))

(defn- specialize-scalar-comparisons
  [context parsed rels]
  (let [output (get-in parsed [:binding :variable :symbol])
        rel    (first rels)
        tuples ^List (:tuples rel)]
    (if (and output
             (= 1 (.size tuples)))
      (let [value (aget ^objects (.get tuples 0) (int ((:attrs rel) output)))]
        (if (number? value)
          (let [forms
                (mapv
                  (fn [pred form]
                    (if (and (scalar-comparison? pred output)
                             (compatible-scalar-bound?
                               context pred output value))
                      [(apply list (ffirst form)
                              (map #(if (= output %) value %)
                                   (rest (first form))))]
                      form))
                  (get-in context [:parsed-q :qwhere])
                  (get-in context [:parsed-q :qorig-where]))
                needed?
                (or (contains? (shape/collect-vars forms) output)
                    (contains? (req/basis (:parsed-q context)) output))]
            ;; Preserve projected bindings; a bound used only for planning
            ;; need not be cross-joined back onto every candidate tuple.
            (cond-> (-> context
                        (assoc-in [:parsed-q :qorig-where] forms)
                        (assoc-in [:parsed-q :qwhere] (dp/parse-where forms)))
              (not needed?)
              (update :rels #(filterv (fn [r] (not (identical? r rel))) %))))
          context))
      context)))

(defn- shared-relation-call
  [context idx clause]
  (when (and (vector? clause) (= 2 (count clause))
             (seq? (first clause)) (vector? (second clause)))
    (let [[[f query source & args :as call] output] clause
          columns (first output)]
      (when (and (= 'q f) (or (vector? query) (map? query))
                 (shape/source? source)
                 (instance? Store (:store (get (:sources context) source)))
                 (every? #(and (not (symbol? %)) (not (coll? %))) args)
                 (= 1 (count output)) (vector? columns)
                 (seq columns) (apply distinct? columns)
                 (every? shape/binding-var? columns))
        {:index idx :call call :columns columns}))))

(defn- simple-native-relation?
  [query width]
  (let [{:keys [qfind qwhere qwith qorder qoffset qlimit qhaving qreturn-map]}
        (dp/parse-query query)
        elements (dp/find-elements qfind)]
    (and (instance? FindRel qfind)
         (= width (count elements))
         (every? #(instance? Variable %) elements)
         (not-any? seq [qwith qorder qhaving])
         (nil? qoffset) (nil? qlimit) (nil? qreturn-map)
         (every? (fn [clause]
                   (or (instance? Pattern clause)
                       (and (instance? Predicate clause)
                            (#{'= 'not= '< '<= '> '>=}
                              (get-in clause [:fn :symbol])))))
                 qwhere))))

(defn share-independent-relations
  "Evaluate repeated independent native selections once per query. Use the
  resulting relation as a source so consumers retain ordinary join ordering."
  [{:keys [parsed-q] :as context}]
  (if (:run? context)
    (let [forms (:qorig-where parsed-q)
          calls (keep-indexed (partial shared-relation-call context) forms)
          groups (filter #(<= 2 (count %)) (vals (group-by :call calls)))]
      (reduce
        (fn [ctx group]
          (let [{:keys [call columns]} (first group)]
            (if (and (simple-native-relation? (second call) (count columns))
                     (= :share (mc/prefer :independent-relation
                                          :share :separate)))
              (let [source (gensym "$shared")
                    ;; The selection already returns the exact tuple layout.
                    ;; Keep its rows in order without binding each cell to a
                    ;; singleton relation and joining those relations back.
                    select (qresolve/-call-fn ctx (r/prod-rel)
                                              (first call) (rest call))
                    rows   (vec (select (object-array 0)))
                    where
                    (reduce (fn [forms {:keys [index columns]}]
                              (assoc forms index (into [source] columns)))
                            (get-in ctx [:parsed-q :qorig-where]) group)]
                (when qe/*explain*
                  (vswap! qe/*explain* update :shared-independent-relations
                          (fnil conj []) {:rows (count rows)
                                          :consumers (count group)}))
                (-> ctx
                    (assoc-in [:sources source] rows)
                    (assoc-in [:parsed-q :qorig-where] where)
                    (assoc-in [:parsed-q :qwhere] (dp/parse-where where))))
              ctx)))
        context groups))
    context))

(defn materialize-independent-subqueries
  "Resolve independent aggregates before native planning. Grouped relations
  and guarded extrema seed indexed lookups; scalar results specialize ranges.
  Correlated calls and plan-only explanations retain late-clause execution."
  [context]
  (cond
    (not (:run? context))              context
    (some r/rel-empty (:rels context)) (assoc context :result-set #{})
    :else
    (loop [context context]
      (if-let [{:keys [idxs clauses parsed bindings relation-var extremum]}
               (when (not= #{} (:result-set context))
                 (first-independent-subquery context))]
        (let [clause     (first clauses)
              [produced resolved]
              (binding [qu/*implicit-source* (get (:sources context) '$)]
                (let [produced (qresolve/resolve-clause
                                 (assoc context :rels []) clause)]
                  [produced (reduce
                              qresolve/resolve-clause
                              produced (next clauses))]))
              rels
              (if bindings
                ;; Drop the aggregate collection and extremum scalar before
                ;; joining dimensions. Neither is visible outside the block.
                [(if (some r/rel-empty (:rels resolved))
                   (r/relation! (zipmap bindings (range)) (FastList.))
                   (r/project-distinct
                     (reduce j/hash-join (:rels resolved)) bindings))]
                (:rels resolved))
              bound-rels (reduce qresolve/collapse-rels (:rels context) rels)
              rows       (.size ^List (:tuples (first rels)))
              stage
              (cond-> {:clause clause :rows rows
                       :vars (vec (keys (:attrs (first rels))))}
                bindings
                (assoc :kind :aggregate-extremum :extremum extremum
                       :clauses clauses
                       :group-count
                       (let [rel (first (:rels produced))]
                         (count (aget ^objects (first (:tuples rel))
                                      (int ((:attrs rel) relation-var)))))))]
          (when qe/*explain*
            (vswap! qe/*explain* update :pre-materialized-subqueries
                    (fnil conj []) stage))
          (recur
            (cond-> (-> context
                        (assoc :rels bound-rels)
                        (update-in [:parsed-q :qwhere]
                                   #(u/remove-idxs idxs %))
                        (update-in [:parsed-q :qorig-where]
                                   #(u/remove-idxs idxs %)))
              (not bindings)
              (specialize-scalar-comparisons parsed rels)
              (some r/rel-empty bound-rels)
              (assoc :result-set #{}))))
        context))))

(defn- redundant-pattern-group-strategy
  [sources patterns]
  (let [{:keys [source pattern]} (first patterns)
        attr-term                (nth pattern 1 nil)
        attr                     (when (instance? Constant attr-term)
                                  (:value attr-term))
        source                   (get sources (or (:symbol source) '$))]
    (when source
      (if (and (keyword? attr)
               (db/-searchable? source))
        (if (identical? :db.cardinality/many
                        (get-in (db/-schema source) [attr :db/cardinality]))
          :materialize
          :elide)
        :materialize))))

(defn- pattern-value
  [pattern]
  (nth (:pattern pattern) 2 nil))

(defn- constant-value-pattern
  [patterns]
  (some #(when (instance? Constant (pattern-value %)) %) patterns))

(defn- remove-pattern-clause
  [context pattern]
  (let [qwhere (get-in context [:parsed-q :qwhere])]
    (if-some [idx (u/index-of #(= pattern %) qwhere)]
      (-> context
          (update-in [:parsed-q :qwhere] #(u/remove-idxs #{idx} %))
          (update-in [:parsed-q :qorig-where] #(u/remove-idxs #{idx} %)))
      context)))

(defn- elide-cardinality-one-patterns
  [context patterns]
  (let [v (:value (pattern-value (constant-value-pattern patterns)))]
    (reduce
      (fn [context pattern]
        (let [value (pattern-value pattern)]
          (cond
            (instance? Variable value)
            (-> context
                (remove-pattern-clause pattern)
                (update ::bindings conj [(:symbol value) v]))

            (not (instance? Constant value))
            (remove-pattern-clause context pattern)

            :else
            context)))
      context patterns)))

(defn- materialize-repeated-patterns
  [context patterns]
  (let [patterns (sort-by #(if (instance? Constant (pattern-value %)) 0 1)
                          patterns)
        context  (binding [qu/*implicit-source* (get (:sources context) '$)]
                   (reduce (fn [context pattern]
                             (qresolve/resolve-clause
                               context (dp/source pattern)))
                           context patterns))]
    (reduce remove-pattern-clause context patterns)))

(defn- redundant-groups [qwhere]
  (->> qwhere
       (filter #(instance? Pattern %))
       (group-by (fn [{:keys [source pattern]}]
                   [source (first pattern) (second pattern)]))
       vals
       (filterv #(and (< 1 (count %))
                      (constant-value-pattern %)))))

(defn- bind-constants [context bindings]
  (reduce (fn [c [sym v]]
            (update c :rels conj
                    (r/relation! {sym 0}
                                 (doto (FastList.) (.add (inl/array v))))))
          context bindings))

(defn- pattern-template [parsed]
  (let [groups (redundant-groups (:qwhere parsed))
        {query :parsed-q bindings ::bindings}
        (reduce elide-cardinality-one-patterns
                {:parsed-q parsed ::bindings []} groups)]
    {:original parsed
     :groups   groups
     :bindings bindings
     :query    (rewrite/prepare-patterns query (set (map first bindings)))}))

(defn prepare-query
  "Retain only syntax in the parsed query. No source, relation or estimate
  belongs to the template. Recheck cardinality on every invocation."
  [{:keys [qin qorig-where] :as parsed}]
  (if (and (= 1 (count qin))
           (= '$ (get-in (first qin) [:variable :symbol]))
           (< 1 (count qorig-where))
           (every? shape/entity-var-eav-pattern? qorig-where))
    (vary-meta parsed assoc ::template (delay (pattern-template parsed)))
    parsed))

(defn resolve-redudants
  "Elide redundant scalar values. For many-valued attributes keep every
  matching value, resolving the constant pattern first."
  [{:keys [parsed-q sources rels] :as context}]
  (let [prepared (when-let [entry (::template (meta parsed-q))]
                   (when (and (empty? rels)
                              (= parsed-q (:original @entry)))
                     @entry))]
    (if (and prepared
             (every? #(= :elide (redundant-pattern-group-strategy sources %))
                     (:groups prepared)))
      (bind-constants (assoc context :parsed-q (:query prepared))
                      (:bindings prepared))
      (reduce
        (fn [c patterns]
          (case (redundant-pattern-group-strategy sources patterns)
            :elide
            (let [out (elide-cardinality-one-patterns
                        {:parsed-q (:parsed-q c) ::bindings []} patterns)]
              (bind-constants (assoc c :parsed-q (:parsed-q out))
                              (::bindings out)))
            :materialize (materialize-repeated-patterns c patterns)
            c))
        context
        (or (:groups prepared) (redundant-groups (:qwhere parsed-q)))))))

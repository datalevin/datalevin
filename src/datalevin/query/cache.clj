;;
;; Copyright (c) Huahai Yang. All rights reserved.
;; The use and distribution terms for this software are covered by the
;; Eclipse Public License 2.0 (https://opensource.org/license/epl-2-0)
;; which can be found in the file LICENSE at the root of this distribution.
;; By using this software in any fashion, you are agreeing to be bound by
;; the terms of this license.
;; You must not remove this notice, or any other, from this software.
;;
(ns ^:no-doc datalevin.query.cache
  "Query parsing and result cache."
  (:require
   [clojure.edn :as edn]
   [datalevin.built-ins :as built-ins]
   [datalevin.constants :as c]
   [datalevin.db :as db]
   [datalevin.db.read-cache :as read-cache]
   [datalevin.interface :refer [db-name dir]]
   [datalevin.parser :as dp]
   [datalevin.pull-api :as pull]
   [datalevin.query.execute :as qexec]
   [datalevin.query.resolve :as qresolve]
   [datalevin.query.shape :as shape]
   [datalevin.query.snapshot :as snapshot]
   [datalevin.storage :as s])
  (:import
   [datalevin.db DB]
   [datalevin.parser Aggregate BindScalar Constant Function Pattern Predicate
    RuleExpr RulesVar SrcVar Variable]
   [datalevin.storage Store]
   [datalevin.utl LRUCache]))

(def ^:dynamic *query-cache* (LRUCache. c/query-result-cache-size))

(def ^:dynamic *cache?* true)

(defn run-query
  "Execute a cache miss, after the caller establishes its query runtime."
  [parsed-q inputs execute]
  ;; Refresh live store metadata, including document indexes. Native queries
  ;; take their schema from the same reader as the datoms.
  (letfn [(run [remaining]
            (if (seq remaining)
              (let [input (first remaining)
                    store (when (db/db? input) (.-store ^DB input))]
                (when (and store (not (db/pending-tx-cache? input)))
                  (s/maybe-ensure-current! store))
                (if (and (instance? Store store)
                         (not (read-cache/writing-view? store)))
                  (snapshot/with-reader
                    (.-lmdb ^Store store) (read-cache/cache-for-store store)
                    #(s/capture-read-schema store %)
                    #(run (next remaining)))
                  (recur (next remaining))))
              (if execute (execute inputs) (qexec/q* parsed-q inputs))))]
    (run inputs)))

(defn- cache-enabled? []
  (boolean *cache?*))

(defn- resolve-qualified-fns
  "Convert qualified fns to fn-objects so that function implementation
  changes invalidate query result cache."
  [qualified-fns]
  (into #{} (map #(some-> % resolve deref)) qualified-fns))

(defn- qualified-fn-cache-token
  [qualified-fns]
  (if (qresolve/server-safe-resolver?)
    qualified-fns
    (resolve-qualified-fns qualified-fns)))

(defn- query-uses-udf?
  [parsed-q]
  (boolean
    (some #(= 'udf (some-> ^Function % :fn :symbol))
          (dp/collect #(instance? Function %) (:qwhere parsed-q)))))

(defn- contains-nested-query?
  "Whether a query invokes the built-in `q` function. The nested query owns its
  result-cache entry, but the containing query cannot safely cache until cache
  dependency analysis descends into literal nested queries."
  [parsed-q]
  (boolean
    (seq (dp/collect #(and (sequential? %)
                           (= 'q (first %)))
                     (:qorig-where parsed-q)))))

(defn- udf-cache-token
  [inputs]
  (mapv #(when (db/-searchable? %) (db/udf-cache-token %)) inputs))

(defn- merge-deps [x y]
  (if (or (:all? x) (:all? y))
    {:all? true}
    {:all? false :attrs (into (:attrs x #{}) (:attrs y #{}))}))

(defn- pull-deps-reader
  "Resolve literal or scalar-input pull patterns against the current source."
  [parsed-q]
  (let [pulls (filterv dp/pull? (dp/find-elements (:qfind parsed-q)))]
    (when (seq pulls)
      (let [input-index (into {} (keep-indexed
                                   (fn [idx binding]
                                     (when (instance? BindScalar binding)
                                       [(:variable binding) idx]))
                                   (:qin parsed-q)))
            readers
            (mapv
              (fn [{:keys [source pattern]}]
                (let [source-idx  (get input-index source)
                      pattern-idx (get input-index pattern)]
                  (when (and source-idx
                             (or (instance? Constant pattern) pattern-idx))
                    (fn [inputs]
                      (let [source  (nth inputs source-idx)
                            pattern (if pattern-idx
                                      (nth inputs pattern-idx)
                                      (:value pattern))]
                        (if (db/db? source)
                          (pull/pattern-deps source pattern)
                          {:all? true}))))))
              pulls)]
        (if (some nil? readers)
          (constantly {:all? true})
          (fn [inputs]
            (try
              (reduce (fn [deps reader]
                        (let [deps (merge-deps deps (reader inputs))]
                          (if (:all? deps) (reduced deps) deps)))
                      {:all? false :attrs #{}} readers)
              ;; Empty queries need not evaluate invalid pull expressions.
              (catch Exception _ {:all? true}))))))))

(defn- add-lookup
  "An entity or reference value can be a lookup ref or a keyword ident."
  [attrs term]
  (let [v (:value term)]
    (cond
      (shape/lookup-ref? v) (conj attrs (first v))
      (keyword? v)          (conj attrs :db/ident)
      :else                 attrs)))

(defn- add-attributes
  [attrs terms]
  (when (and (seq terms)
             (every? #(keyword? (:value %)) terms))
    (into attrs (map :value) terms)))

(defn- call-attrs
  "Return nil for opaque calls, dynamic attributes and nested expressions
  whose reads cannot be inferred from the outer function."
  [attrs {:keys [args] :as call}]
  (let [f (get-in call [:fn :symbol])
        f (if (and (symbol? f)
                   (= "datalevin.built-ins" (namespace f)))
            (symbol (name f))
            f)]
    (when-not (some #(list? (:value %)) args)
      (cond
        (contains? qresolve/tuple-producing-fns f)
        (add-attributes attrs [(second args)])

        (#{'get-else 'get-some 'get-some-else 'missing?} f)
        (let [attrs (add-lookup attrs (second args))
              terms (case f
                      get-some      (drop 2 args)
                      get-some-else (drop 3 args)
                      [(nth args 2 nil)])
              attr  (:value (first terms))]
          (if (and (= f 'missing?)
                   (keyword? attr)
                   (db/reverse-ref? attr))
            (conj attrs (db/reverse-ref attr))
            (add-attributes attrs terms)))

        (and (contains? built-ins/query-fns f)
             (not (#{'apply 'udf 'q} f))
             (not-any? #(instance? SrcVar %) args))
        attrs))))

(defn- dependency-nodes [clauses]
  (dp/collect #(or (instance? Pattern %)
                   (instance? Function %)
                   (instance? Predicate %)
                   (instance? RuleExpr %)
                   (instance? Aggregate %))
              clauses))

(defn- node-attrs [attrs node]
  (cond
    (instance? Pattern node)
    (let [[e a v] (:pattern node)]
      (when (keyword? (:value a))
        (-> (conj attrs (:value a)) (add-lookup e) (add-lookup v))))

    (instance? RuleExpr node)
    (reduce add-lookup attrs (:args node))

    (instance? Aggregate node)
    (when (contains? built-ins/aggregates (get-in node [:fn :symbol]))
      attrs)

    :else (call-attrs attrs node)))

(defn- query-cache-deps [nodes]
  (if-let [attrs (reduce (fn [attrs node]
                           (or (node-attrs attrs node) (reduced nil)))
                         #{} nodes)]
    {:all? false :attrs attrs}
    {:all? true}))

(defn- rule-deps
  "Read the supplied % program, including all branches of recursive rules.
  Walking each definition once avoids expanding cycles."
  [rules]
  (try
    (let [rules (if (string? rules) (edn/read-string rules) rules)
          nodes (dependency-nodes (dp/parse-rules rules))]
      (if (seq nodes)
        (query-cache-deps nodes)
        {:all? true}))
    ;; Execution owns validation, including rules on skipped query paths.
    (catch Exception _ {:all? true})))

(defn- variable-lookup?
  "Inputs, computed values and join keys can supply lookup refs. Repeated
  entity variables alone are already resolved entity IDs."
  [bindings nodes]
  (let [bound    (into (set (dp/collect-vars-distinct bindings))
                       (mapcat #(dp/collect-vars-distinct (:binding %)))
                       nodes)
        values   (keep #(let [v (nth (:pattern %) 2 nil)]
                          (when (instance? Variable v) v))
                       nodes)
        entities (into bound (keep #(first (:pattern %))) nodes)]
    (or (some entities values)
        (not (dp/distinct? values))
        (some (fn [node]
                (or (contains? bound (first (:pattern node)))
                    (and (instance? Variable (second (:args node)))
                         (instance? SrcVar (first (:args node))))))
              nodes))))

(defn- input-deps-reader
  "Rules and pull patterns can vary between executions of a prepared query.
  For identifiers with unknown provenance, include every unique attribute."
  [parsed-q nodes]
  (let [bindings (:qin parsed-q)
        pulls    (pull-deps-reader parsed-q)
        rules?   (some #(instance? RuleExpr %) nodes)
        rule-idx (when rules?
                   (first (keep-indexed
                            (fn [i b]
                              (when (instance? RulesVar (:variable b)) i))
                            bindings)))]
    (when (or pulls rules? (variable-lookup? bindings nodes))
      (fn [inputs]
        (if-let [source (some #(when (db/db? %) %) inputs)]
          (let [deps {:attrs (conj (db/-attrs-by source :db/unique) :db/ident)}
                deps (if pulls (merge-deps deps (pulls inputs)) deps)]
            (cond
              (:all? deps) deps
              rule-idx     (merge-deps deps (rule-deps
                                              (nth inputs rule-idx nil)))
              rules?       {:all? true}
              :else        deps))
          {:all? true})))))

(defn- cache-input-token
  [input]
  (if (db/-searchable? input)
    (let [store (.-store ^DB input)]
      [:db-input
       (db-name store)
       (dir store)
       (when (instance? Store store)
         (s/async-idoc-cache-token store))])
    input))

(deftype ^:no-doc CacheAnalysis [nested? deps udf? qualified? input-deps])

(defn- analyze-query
  [parsed-q]
  (let [nodes (dependency-nodes [(:qwhere parsed-q) (:qfind parsed-q)
                                 (:qhaving parsed-q)])
        deps  (query-cache-deps nodes)]
    (CacheAnalysis. (contains-nested-query? parsed-q)
                    deps
                    (query-uses-udf? parsed-q)
                    (boolean (seq (:qwhere-qualified-fns parsed-q)))
                    (when-not (:all? deps)
                      (input-deps-reader parsed-q nodes)))))

(defn parsed-q
  ([q] (parsed-q q *query-cache*))
  ([q ^LRUCache cache]
   (or (.get cache q)
       (let [parsed (qexec/prepare-query (dp/parse-query q))
             ;; Keep structural analysis with the bounded parse-cache entry.
             ;; Metadata leaves query equality/hash unchanged, and the delay
             ;; avoids these walks for explain or result-cache-disabled calls.
             res    (vary-meta parsed assoc ::cache-analysis
                               (delay (analyze-query parsed)))]
         (.put cache q res)
         res))))

(defn- query-analysis
  [parsed-q]
  (if-let [analysis (::cache-analysis (meta parsed-q))]
    @analysis
    (analyze-query parsed-q)))

(defn- single-input-store
  "A store's result cache tracks only its own writes. Multiple database sources
  must execute until their revisions can be tracked together."
  [inputs]
  (loop [inputs (seq inputs)
         store  nil]
    (if inputs
      (let [input (first inputs)]
        (if (db/-searchable? input)
          (when-not (or store (db/pending-tx-cache? input))
            (recur (next inputs) (.-store ^DB input)))
          (recur (next inputs) store)))
      store)))

(defn q-result
  ([parsed-q inputs]
   (q-result parsed-q inputs nil (cache-enabled?) run-query))
  ([parsed-q inputs analysis execute]
   (q-result parsed-q inputs analysis execute (cache-enabled?) run-query))
  ([parsed-q inputs execute cache? run]
   (q-result parsed-q inputs nil execute cache? run))
  ([parsed-q inputs analysis execute cache? run]
   (let [^CacheAnalysis analysis
         (when cache? (or analysis (query-analysis parsed-q)))
         parsed-q (qexec/resolve-window parsed-q inputs)]
     (if (and analysis
              (not (.-nested? analysis)))
       (if-let [store (when-let [store (single-input-store inputs)]
                        (when (db/cache-active? store) store))]
         (let [;; Capture the generation before resolving schema-dependent
               ;; inputs so a concurrent change prevents publication.
               token     (db/cache-token store)
               parsed-q' (if (.-qualified? analysis)
                           (update parsed-q :qwhere-qualified-fns
                                   qualified-fn-cache-token)
                           parsed-q)
               deps      (.-deps analysis)
               deps      (if-let [reader (.-input-deps analysis)]
                           (merge-deps deps (reader inputs))
                           deps)
               udf-token (when (.-udf? analysis) (udf-cache-token inputs))
               ;; Custom decoders can change without a storage write or an
               ;; explicit UDF call in the query. Share index-cache identity.
               k         (db/index-cache-key
                           store
                           [:query-result deps :exact-window-v1
                            qresolve/*resolver-mode* parsed-q' udf-token
                            (mapv cache-input-token inputs)])]
           (if-let [cached (db/cache-get store k)]
             cached
             (let [res (run parsed-q inputs execute)]
               (db/cache-result store token k res))))
         (run parsed-q inputs execute))
       (run parsed-q inputs execute)))))

(defn prepare-result-reader
  "Retain query-invariant cache analysis and execution metadata. Input tokens,
  function implementations, UDF bindings and database revisions stay dynamic.
  An optional runner establishes the caller's runtime only on cache misses."
  ([parsed-q] (prepare-result-reader parsed-q run-query))
  ([parsed-q run]
   (let [analysis (query-analysis parsed-q)
         execute  (qexec/query-runner parsed-q)]
     (fn
       ([inputs]
        (q-result parsed-q inputs analysis execute (cache-enabled?) run))
       ([inputs cache?]
        (q-result parsed-q inputs analysis execute cache? run))))))

;;
;; Copyright (c) Huahai Yang. All rights reserved.
;; The use and distribution terms for this software are covered by the
;; Eclipse Public License 2.0 (https://opensource.org/license/epl-2-0)
;; which can be found in the file LICENSE at the root of this distribution.
;; By using this software in any fashion, you are agreeing to be bound by
;; the terms of this license.
;; You must not remove this notice, or any other, from this software.
;;
(ns ^:no-doc datalevin.query.source.driver
  "Public v2 query/explain invocation boundary."
  (:require
   [datalevin.query.source.context :as context]
   [datalevin.query.source.control :as control]
   [datalevin.query.source.pre-aggregate :as pre-aggregate]
   [datalevin.query.source.program :as program]
   [datalevin.query.source.runtime :as rt]
   [datalevin.spill :as spill]
   [datalevin.timeout :as timeout])
  (:import
   [clojure.lang IPersistentCollection]))

(defn- structure
  "A generated query as explanations may show it: its shape only. Options
  such as authorization are dropped, and every constant in a clause becomes
  _, except attributes of patterns."
  [query]
  (let [constant? #(not (or (symbol? %) (coll? %)))
        clause    (fn clause [form]
                    (cond
                      (and (vector? form)
                           (not (coll? (first form))))
                      ;; A pattern: [src? e a v], with the attribute kept.
                      (let [at (if (and (symbol? (first form))
                                        (.startsWith (name (first form)) "$"))
                                 2
                                 1)]
                        (vec (map-indexed
                               (fn [i x]
                                 (cond (and (= i at) (keyword? x)) x
                                       (constant? x)               '_
                                       :else                       (clause x)))
                               form)))
                      (coll? form)
                      (into (empty form)
                            (map #(if (constant? %) '_ (clause %)))
                            (cond-> form (seq? form) reverse))
                      :else form))]
    (cond-> (select-keys query [:find :with :in])
      (:where query)  (assoc :where (mapv clause (:where query)))
      (:having query) (assoc :having (mapv clause (:having query))))))

(defn- pre-aggregated
  "Run the source part first, then the rest of the query over its partial
  aggregates, under one runtime and its limits. A plan-only explanation
  plans the rest of the query over no partial rows."
  [runtime {:keys [inner inner-args outer outer-args]} explain-options
   reduction]
  (let [;; Partial rows feed the outer query; only its rows are results.
        staged  (assoc runtime :intermediate? true)
        rows    #(program/query! staged inner inner-args)]
    (if (nil? explain-options)
      (program/query! runtime outer (conj outer-args (rows)) nil reduction)
      (let [inner-plan (program/explain! staged inner inner-args
                                         explain-options)
            partials   (if (:run? explain-options) (rows) [])]
        (assoc (program/explain! runtime outer (conj outer-args partials)
                                 explain-options)
               :pre-aggregate {:inner       inner-plan
                               :inner-query (structure inner)
                               :outer-query (structure outer)})))))

(defn- delegated-fusions
  "The fused variant pairs whose source part one source runs whole."
  [runtime variants fused]
  (filterv (fn [{:keys [present inner]}]
             (some? (program/estimate! runtime inner
                                       (:inner-args (variants present)))))
           fused))

(defn- fused-rows
  "Read a fused pair's source part once, then run each variant's rest of
  the query over its share of the rows: {variant-index rows}."
  [runtime variants {:keys [present absent inner at]}]
  (let [{:keys [inner-args]} (variants present)
        parts  (group-by #(nil? (nth % at))
                         (program/query! runtime inner inner-args))
        absent-rows (mapv (fn [row]
                            (let [row (vec row)]
                              (into (subvec row 0 at)
                                    (subvec row (inc at)))))
                          (get parts true))
        outer  (fn [{:keys [outer outer-args]} partials]
                 (program/query! runtime outer (conj outer-args partials)))]
    {present (outer (variants present) (vec (get parts false)))
     absent  (outer (variants absent) absent-rows)}))

(defn- combined
  "Run each body variant split, as intermediate rows tagged with its index,
  then add their aggregates per group. A fused pair of variants reads its
  source once for both. A plan-only explanation plans the combining query
  over no rows."
  [runtime {:keys [variants combine fused]} explain-options reduction]
  (let [staged (assoc runtime :intermediate? true)
        fused  (delegated-fusions staged variants fused)
        rows   #(let [done (into {}
                                 (map (fn [pair]
                                        (fused-rows staged variants pair)))
                                 fused)]
                  (into []
                        (comp (map-indexed
                                (fn [i part]
                                  (map (fn [row] (conj (vec row) i))
                                       (if (contains? done i)
                                         (done i)
                                         (pre-aggregated staged part nil
                                                         nil)))))
                              cat)
                        variants))]
    (if (nil? explain-options)
      (program/query! runtime combine [(rows)] nil reduction)
      (assoc (program/explain! runtime combine
                               [(if (:run? explain-options) (rows) [])]
                               explain-options)
             :pre-aggregate
             {:variants (mapv (fn [{:keys [inner outer]}]
                                {:inner-query (structure inner)
                                 :outer-query (structure outer)})
                              variants)
              :fused (mapv #(select-keys % [:present :absent :at]) fused)
              :combine-query (structure combine)}))))

(defn- unioned
  "Run the query once per combination of rule bodies, under one runtime,
  each charging its rows as results, and return the set union of their
  rows; a row two variants return is charged twice. An explanation is the
  first variant's, with each variant's query and plan."
  [runtime variants options explain-options]
  (if (nil? explain-options)
    (let [rows (spill/new-spillable-set
                 nil {:spill-threshold Long/MAX_VALUE})]
      (doseq [{:keys [query arguments]} variants
              row (program/query! runtime query arguments options nil)]
        (control/check-active! (:control runtime))
        (.cons ^IPersistentCollection rows row))
      rows)
    (let [plans (mapv (fn [{:keys [query arguments]}]
                        (program/explain! runtime query arguments
                                          explain-options options))
                      variants)]
      (assoc (first plans) :rule-variants
             (mapv (fn [{:keys [query]} plan]
                     {:query (structure query) :plan plan})
                   variants plans)))))

(defn- memory-limit?
  [e]
  (let [{:keys [error category]} (ex-data e)]
    (and (= :query-source/limit error)
         (contains? #{:retained-bytes :spill-bytes} category))))

(def ^:private group-ratio
  "Split first only when the groups are this many times fewer than the rows
  an unsplit plan reads."
  8)

(defn- split-first?
  "Whether the source's estimates make aggregating first clearly cheaper:
  G * group-ratio < R, for the G groups and R rows before grouping. A
  filtered rest lets semijoin placement restrict the source by the rest's
  join keys, and pricing that needs the rest's distinct keys. Counting them
  would acquire the rest's sources outside this invocation, consuming
  one-shot sources and rereading others, so such queries keep the placed
  plan. The estimates touch only the aggregated source, in their own
  runtime, and open no cursor; a failure only declines."
  [attempt {:keys [inner probe inner-args filtered? native-rest?]}]
  ;; A fragment plan groups a native join's part itself when it applies;
  ;; the split only rescues a plan that ran out of memory.
  (when-not (or filtered? native-rest?)
    (let [estimate #(try (attempt (fn [runtime]
                                    (program/estimate! runtime % inner-args)))
                         (catch clojure.lang.ExceptionInfo _ nil))
          grouped  (estimate inner)
          groups   (:rows grouped)
          ;; Rows before grouping, when the source reports them.
          read     (when groups
                     (or (:join-rows grouped) (:rows (estimate probe))))]
      (boolean (and groups read
                    (< (* (double group-ratio) (double groups))
                       (double read)))))))

(defn- requests-spent ^long [ctl]
  (long (:external-requests (control/usage ctl))))

(defn run
  "Run or explain a query without native parse/result caches. Accept the
  normal query, argument collection and optional explain map. Embedded context
  options, query timeouts and inherited limits are enforced before callbacks.
  Fresh invocations may adjust defaults; nested invocations retain parent caps."
  ([query arguments explain-options]
   (run query arguments explain-options nil))
  ([query arguments explain-options reduction]
   ;; Discover local options under bounded admission before constructing the
   ;; actual root control. Its defaults are configurable, not a hidden parent
   ;; cap. A real caller runtime remains the parent of both phases.
   (let [{:keys [options timeout-ms deadline]}
         (rt/with-runtime
           {:timeout-ms (timeout/time-left)}
           #(context/read! % query nil))]
     (binding [timeout/*deadline* deadline]
       ;; Each attempt (estimate, execution, fallback) has its own runtime, so
       ;; a failed one cannot cancel the next. External requests are never
       ;; refunded: carry the invocation's total into each new ledger. A
       ;; nested invocation's attempts already share the caller's ledger.
       (let [requests (atom 0)
             attempt  (fn [f]
                        (let [ctl (atom nil)]
                          (try
                            (rt/with-runtime
                              {:limits     (:limits options)
                               :timeout-ms (or (timeout/time-left)
                                               timeout-ms)}
                              (fn [runtime]
                                (let [c (:control runtime)
                                      n (- (long @requests) (requests-spent c))]
                                  (reset! ctl c)
                                  (when (pos? n)
                                    (control/reserve!
                                      c {:external-requests n}))
                                  (f runtime))))
                            (finally
                              ;; Read after cleanup, which can send requests.
                              (when-let [c @ctl]
                                (swap! requests max (requests-spent c)))))))
             whole    (fn [runtime]
                        (if (nil? explain-options)
                          (program/query! runtime query arguments options
                                          reduction)
                          (program/explain!
                            runtime query arguments explain-options options)))
             enabled? (get-in options [:planning :pre-aggregate?] true)
             split    (when enabled? (pre-aggregate/split query arguments))
             varied   (when (and enabled? (nil? split))
                        (pre-aggregate/variants query arguments))
             unions   (when (and enabled? (nil? split) (nil? varied)
                                 (nil? reduction))
                        (pre-aggregate/rule-unions query arguments))
             ;; The rewritten plan, and whether estimates choose it first.
             [rewrite first?]
             (cond
               split  [#(pre-aggregated % split explain-options reduction)
                       (split-first? attempt split)]
               varied [#(combined % varied explain-options reduction)
                       (every? #(split-first? attempt %)
                               (:variants varied))])
             ;; Run the plan as placed, and rerun it as f when it ran out
             ;; of memory, in a fresh runtime. A one-shot source cannot be
             ;; acquired again; its limit is the failure to report.
             fallback (fn [f]
                        (try (attempt whole)
                             (catch clojure.lang.ExceptionInfo e
                               (if (memory-limit? e)
                                 (try (attempt f)
                                      (catch clojure.lang.ExceptionInfo again
                                        (throw
                                          (if (= :query-source/snapshot-lost
                                                 (:error (ex-data again)))
                                            e
                                            again))))
                                 (throw e)))))]
         (cond
           (some? rewrite) (if first? (attempt rewrite) (fallback rewrite))
           ;; Rule bodies can plan better alone: rerun once per body.
           (some? unions)
           (fallback #(unioned % unions options explain-options))
           ;; A projection without its entity can repeat rows: ask for the
           ;; provider's DISTINCT up front. Fact access, which keeps every
           ;; repeat, runs only when the provider declines.
           (pre-aggregate/drops-entity? query)
           (attempt #(whole (assoc % :delegate-distinct? true)))
           :else           (attempt whole)))))))

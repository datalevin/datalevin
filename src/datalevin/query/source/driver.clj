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
   [datalevin.timeout :as timeout]))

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
  [attempt {:keys [inner probe inner-args filtered?]}]
  (when-not filtered?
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
             spent    #(long (:external-requests (control/usage %)))
             attempt  (fn [f]
                        (let [ctl (atom nil)]
                          (try
                            (rt/with-runtime
                              {:limits     (:limits options)
                               :timeout-ms (or (timeout/time-left)
                                               timeout-ms)}
                              (fn [runtime]
                                (let [c (:control runtime)
                                      n (- (long @requests) (spent c))]
                                  (reset! ctl c)
                                  (when (pos? n)
                                    (control/reserve!
                                      c {:external-requests n}))
                                  (f runtime))))
                            (finally
                              ;; Read after cleanup, which can send requests.
                              (when-let [c @ctl]
                                (swap! requests max (spent c)))))))
             whole    (fn [runtime]
                        (if (nil? explain-options)
                          (program/query! runtime query arguments options
                                          reduction)
                          (program/explain!
                            runtime query arguments explain-options options)))
             split    (when (get-in options [:planning :pre-aggregate?]
                                    true)
                        (pre-aggregate/split query arguments))]
         (cond
           (nil? split)
           (attempt whole)

           (split-first? attempt split)
           (attempt #(pre-aggregated % split explain-options reduction))

           ;; Otherwise run the plan as placed, and rerun split a plan that
           ;; ran out of memory, in a fresh runtime.
           :else
           (try (attempt whole)
                (catch clojure.lang.ExceptionInfo e
                  (if (memory-limit? e)
                    ;; A one-shot source cannot be acquired again; its
                    ;; limit is the failure to report.
                    (try (attempt #(pre-aggregated % split explain-options
                                                   reduction))
                         (catch clojure.lang.ExceptionInfo again
                           (throw (if (= :query-source/snapshot-lost
                                         (:error (ex-data again)))
                                    e
                                    again))))
                    (throw e))))))))))

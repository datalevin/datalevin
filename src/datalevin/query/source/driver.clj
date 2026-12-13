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
   [datalevin.query.source.pre-aggregate :as pre-aggregate]
   [datalevin.query.source.program :as program]
   [datalevin.query.source.runtime :as rt]
   [datalevin.timeout :as timeout]))

(defn- pre-aggregated
  "Run the source part first, then the rest of the query over its partial
  aggregates, under one runtime and its limits. A plan-only explanation
  plans the rest of the query over no partial rows."
  [runtime {:keys [inner inner-args outer outer-args]} explain-options
   reduction]
  (let [rows #(program/query! runtime inner inner-args)]
    (if (nil? explain-options)
      (program/query! runtime outer (conj outer-args (rows)) nil reduction)
      (let [inner-plan (program/explain! runtime inner inner-args
                                         explain-options)
            partials   (if (:run? explain-options) (rows) [])]
        (assoc (program/explain! runtime outer (conj outer-args partials)
                                 explain-options)
               :pre-aggregate {:inner       inner-plan
                               :inner-query inner
                               :outer-query outer})))))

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
  "Whether aggregating first moves clearly fewer rows into the core than
  the placed plan. Both read the source's filtered rows; the split returns
  its G groups. Semijoin placement restricts the R rows before grouping by
  its best join key k: of the source's G_k values of k, the rest of the
  query yields D_k, so about R * D_k / G_k rows remain. Split when
  G * group-ratio < R * min(1, D_k / G_k) for every key. G, R and G_k are
  the source's estimates. D_k is measured: the rest's distinct values,
  stopped at the count that decides. An unfiltered rest restricts nothing.
  Estimates and key counts run in their own runtimes; a failure only
  declines."
  [attempt {:keys [inner probe inner-args filtered? outer-args]
            join-keys :keys}]
  (let [estimate #(try (attempt (fn [runtime]
                                  (program/estimate! runtime % inner-args)))
                       (catch clojure.lang.ExceptionInfo _ nil))
        rows     #(some-> (:rows %) double (max 1.0))
        grouped  (estimate inner)
        groups   (rows grouped)
        ;; Rows before grouping, when the source reports them.
        read     (when groups
                   (some-> (or (:join-rows grouped) (:rows (estimate probe)))
                           double))
        ratio    (double group-ratio)
        ;; Whether the rest yields at least needed distinct values.
        reaches? (fn [rest-query needed]
                   (>= (try (count (attempt
                                     (fn [runtime]
                                       (program/query!
                                         runtime
                                         (assoc rest-query :limit needed)
                                         outer-args))))
                            (catch clojure.lang.ExceptionInfo _ 0))
                       (long needed)))]
    (boolean
      (and groups read
           (< (* ratio groups) read)
           (or (not filtered?)
               (and (seq join-keys)
                    (every?
                      (fn [{rest-query :rest source-query :source}]
                        (when-let [values (rows (estimate source-query))]
                          (reaches? rest-query
                                    (long (Math/ceil
                                            (/ (* ratio groups values)
                                               read))))))
                      join-keys)))))))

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
       (let [attempt (fn [f]
                       (rt/with-runtime {:limits     (:limits options)
                                         :timeout-ms (or (timeout/time-left)
                                                         timeout-ms)}
                         f))
             whole   (fn [runtime]
                       (if (nil? explain-options)
                         (program/query! runtime query arguments options
                                         reduction)
                         (program/explain!
                           runtime query arguments explain-options options)))
             split   (when (get-in options [:planning :pre-aggregate?] true)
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
                    (attempt #(pre-aggregated % split explain-options
                                              reduction))
                    (throw e))))))))))

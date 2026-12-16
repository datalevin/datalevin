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
   [datalevin.query.source.planning :as planning]
   [datalevin.query.source.program :as program]
   [datalevin.query.source.rewrite :as rewrite]
   [datalevin.query.source.runtime :as rt]
   [datalevin.timeout :as timeout])
  (:import
   [java.util IdentityHashMap]))

(defn- memory-limit?
  [e]
  (let [{:keys [error category]} (ex-data e)]
    (and (= :query-source/limit error)
         (contains? #{:retained-bytes :spill-bytes} category))))

(defn- requests-spent ^long [ctl]
  (long (:external-requests (control/usage ctl))))

(defn- retry?
  [reason e]
  (case reason
    :placed  (memory-limit? e)
    :keys    (#{:query-source/limit :query-source/unsupported}
               (:error (ex-data e)))
    false))

(defn- run-attempts
  [attempt query arguments options mode]
  (loop [previous nil
         original nil]
    (let [retry (volatile! nil)
          plan  (second previous)
          q     (if plan (:query plan) query)
          args  (if plan (:arguments plan) arguments)
          opts  (if plan (:query-source q) options)
          result
          (try
            (let [out (attempt
                        (fn [runtime]
                          (program/with-query!
                            runtime q args opts (:explain-options mode)
                            #(rewrite/execute! %1 %2 mode retry previous))))]
              [out])
            (catch clojure.lang.ExceptionInfo e
              (let [reason (first @retry)]
                (if (retry? reason e)
                  [nil e]
                  ;; A one-shot source can refuse reacquisition. Once
                  ;; acquired, snapshot loss is the current attempt's error.
                  (throw (if (and original
                                  (= :acquisition (:phase (ex-data e)))
                                  (= :query-source/snapshot-lost
                                     (:error (ex-data e))))
                           original
                           e))))))]
      (if-let [e (second result)]
        (recur @retry (if (= :placed (first @retry)) e original))
        (first result)))))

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
       ;; Each placement attempt has its own control so cancellation of
       ;; a failed plan cannot cancel the next. External requests are never
       ;; refunded: carry the invocation's total into each new ledger. A
       ;; nested invocation's attempts already share the caller's ledger.
       (let [descriptors (IdentityHashMap.)
             requests    (atom 0)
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
                                  (f (planning/with-descriptors
                                       runtime descriptors)))))
                            (finally
                              ;; Read after cleanup, which can send requests.
                              (when-let [c @ctl]
                                (swap! requests max (requests-spent c)))))))
             mode {:explain-options explain-options
                   :reduction reduction
                   :pre-aggregate? (get-in options [:planning :pre-aggregate?]
                                           true)}]
         (run-attempts attempt query arguments options mode))))))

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
   [datalevin.query.source.program :as program]
   [datalevin.query.source.runtime :as rt]
   [datalevin.timeout :as timeout]))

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
       (rt/with-runtime {:limits (:limits options) :timeout-ms timeout-ms}
         (fn [runtime]
           (if (nil? explain-options)
             (program/query! runtime query arguments options reduction)
             (program/explain!
               runtime query arguments explain-options options))))))))

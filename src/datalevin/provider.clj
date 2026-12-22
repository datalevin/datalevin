;;
;; Copyright (c) Huahai Yang. All rights reserved.
;; The use and distribution terms for this software are covered by the
;; Eclipse Public License 2.0 (https://opensource.org/license/epl-2-0)
;; which can be found in the file LICENSE at the root of this distribution.
;; By using this software in any fashion, you are agreeing to be bound by
;; the terms of this license.
;; You must not remove this notice, or any other, from this software.
;;
(ns ^:no-doc datalevin.provider
  "Shared lifecycle and validation for embedding and generation providers."
  (:require
   [datalevin.util :refer [raise]]))

(defn ensure-max-tokens
  [max-tokens]
  (when-not (integer? max-tokens)
    (raise "max-tokens must be an integer"
           {:max-tokens max-tokens}))
  (when (neg? (long max-tokens))
    (raise "max-tokens must be non-negative"
           {:max-tokens max-tokens}))
  (long max-tokens))

(defn compact-metadata
  "Drop nil fields and empty sections from two-level provider metadata."
  [metadata]
  (reduce-kv
    (fn [acc k v]
      (let [v (if (map? v)
                (not-empty (into {} (remove (comp nil? val)) v))
                v)]
        (if (nil? v) acc (assoc acc k v))))
    {}
    (or metadata {})))

(defn lazy-lifecycle
  "Initialize once on demand and allow retry after a failed initialization.
  If close wins during initialization, dispose of the unpublished provider."
  [spec init-fn close-fn closed-message]
  (let [state  (atom nil)
        closed (Object.)]
    (letfn [(initialize! []
              (locking state
                (or @state
                    (let [provider (init-fn spec)]
                      (if (compare-and-set! state nil provider)
                        provider
                        (do (close-fn provider) closed))))))
            (ensure! []
              (let [provider (or @state (initialize!))]
                (when (identical? provider closed)
                  (throw (ex-info closed-message {:provider-spec spec})))
                provider))
            (close! []
              (let [[provider] (reset-vals! state closed)]
                (when (and provider
                           (not (identical? provider closed)))
                  (close-fn provider))))]
      {:ensure! ensure! :close! close!})))

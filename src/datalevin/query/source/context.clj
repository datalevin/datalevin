;;
;; Copyright (c) Huahai Yang. All rights reserved.
;; The use and distribution terms for this software are covered by the
;; Eclipse Public License 2.0 (https://opensource.org/license/epl-2-0)
;; which can be found in the file LICENSE at the root of this distribution.
;; By using this software in any fashion, you are agreeing to be bound by
;; the terms of this license.
;; You must not remove this notice, or any other, from this software.
;;
(ns ^:no-doc datalevin.query.source.context
  "Bounded invocation context extraction before copying query/input values."
  (:require
   [datalevin.parser :as parser]
   [datalevin.query.source.control :as control]
   [datalevin.query.source.input-program :as input-program]
   [datalevin.query.source.inputs :as inputs]
   [datalevin.query.source.runtime :as rt]
   [datalevin.query.source.value :as value :refer [fail!]]
   [datalevin.timeout :as timeout]))

(defn- header!
  "Borrow only top-level context fields. Do not traverse query constants or
  materialize an unbounded sequence before discovering invocation limits."
  [runtime query]
  (let [ctl (:control runtime)]
    (control/check-active! ctl)
    (cond
      (value/plain-map? query) (select-keys query [:query-source :timeout])
      (sequential? query)
      (let [tokens (volatile! [])
            read!  (inputs/item-reader query)]
        (try
          (loop [section nil
                 header  {}]
            (control/check-active! ctl)
            ;; Retain a conservative work charge until this walk completes;
            ;; an infinite top-level query cannot bypass the invocation quota.
            (vswap! tokens conj (control/reserve! ctl {:retained-bytes 512}))
            (if-let [[form] (read!)]
              (cond
                (not form) header ; ordinary query->map stops at nil/false

                (keyword? form)                           (recur form header)
                (not (#{:query-source :timeout} section)) (recur section header)
                (contains? header section)
                (if (= :query-source section)
                  (fail! :query-source/invalid :context)
                  (recur section header))
                :else
                (recur section (assoc header section form)))
              header))
          (finally (doseq [token @tokens] (control/release! token)))))
      :else (fail! :query-source/invalid :syntax))))

(defn- timeout!
  [runtime form]
  ;; Ordinary timeout syntax follows the first item of a sequential form.
  ;; Bound that descent without copying or walking an unused timeout tail.
  (loop [form  form
         depth 0]
    (control/check-active! (:control runtime))
    (when (> depth 128) (fail! :query-source/limit :syntax))
    (if (sequential? form) (recur (first form) (inc depth))
        (input-program/parse! parser/parse-timeout form))))

(defn- deadline
  [millis]
  (let [local (when millis
                (try
                  (Math/addExact (System/currentTimeMillis) (long millis))
                  (catch ArithmeticException _ Long/MAX_VALUE)))]
    (cond (nil? local)              timeout/*deadline*
          (nil? timeout/*deadline*) local
          :else                     (min (long timeout/*deadline*)
                                         (long local)))))

(defn- options!
  [options]
  (let [options (or options {})]
    (when-not (value/plain-map? options)
      (fail! :query-source/invalid :context))
    options))

(defn grouped-query-map!
  "Read a grouped query already charged to the parent. Its context can only
  constrain admission, so it needs neither a child control nor a deadline."
  [runtime form]
  (let [vector-form? (vector? form)
        ;; A custom value supplied its own charge, even if it looks like syntax.
        _            (when (value/custom-value? form) (header! runtime form))
        qm           (if vector-form? (parser/query->map form) form)
        options      (:query-source qm)
        timeout      (:timeout qm)]
    (when (and vector-form?
               (next options)) (fail! :query-source/invalid
                                                   :context))
    (cond-> qm
      (some? options)
      (assoc :query-source (options! (if vector-form? (first options) options)))
      (some? timeout)
      (assoc :timeout (timeout! runtime (if vector-form? (first timeout)
                                          timeout))))))

(defn read!
  "Read a bounded invocation header without copying query constants or input
  values. The caller still owns this syntax; limits are validated on control
  creation and complete context validation precedes provider callbacks."
  [runtime query options]
  (let [header    (header! runtime query)
        options   (options! (if (nil? options) (:query-source header) options))
        millis    (timeout! runtime (:timeout header))
        inherited (timeout/time-left)
        duration  (cond (nil? millis)    inherited
                        (nil? inherited) millis
                        :else            (min (long millis) (long inherited)))]
    {:options options :timeout-ms duration :deadline (deadline millis)}))

(defn open!
  "Create the invocation's child control before copying query values. Explicit
  source options take precedence over the embedded :query-source map. All
  later work, including parsing and shared key workspaces, uses this control."
  [runtime query options]
  (let [{:keys [options timeout-ms deadline]}
        (read! runtime query options)
        ctl (control/create {:parent     (:control runtime)
                             :limits     (:limits options)
                             :timeout-ms timeout-ms})]
    (rt/own! runtime #(control/close! ctl))
    {:runtime  (assoc runtime :control ctl :deadline deadline)
     :options  options
     :deadline deadline}))

;;
;; Copyright (c) Huahai Yang. All rights reserved.
;; The use and distribution terms for this software are covered by the
;; Eclipse Public License 2.0 (https://opensource.org/license/epl-2-0)
;; which can be found in the file LICENSE at the root of this distribution.
;; By using this software in any fashion, you are agreeing to be bound by
;; the terms of this license.
;; You must not remove this notice, or any other, from this software.
;;
(ns ^:no-doc datalevin.query.optimizer.hash-probe
  "Choose target access before publishing any joined tuples. The input
  domain is complete and remains available to both implementations."
  (:require
   [datalevin.query.optimizer.allowance :as allowance]
   [datalevin.constants :as c]
   [datalevin.query.optimizer.acquisition :as acq]
   [datalevin.timeout :as timeout]))

(set! *warn-on-reflection* true)
(set! *unchecked-math* :warn-on-boxed)

(defn input-limit
  "Bound how long a secondary lookup can hold back a piped target scan."
  [target]
  (when (:lookup target) 4096))

(defn- above-sip-threshold?
  "Compare nonnegative row estimates without overflowing the cutoff."
  [^long domain ^long rows]
  (let [ratio (long c/sip-ratio-threshold)]
    (and (pos? rows)
         (or (zero? ratio)
             (<= domain (quot (dec rows) ratio))))))

(defn late-sip? [link ^long in-size ^long tgt-size]
  (and (identical? (:type link) :_ref)
       (above-sip-threshold? in-size tgt-size)))

(defn reuse-domain?
  [^long cardinality ^long in-size ^long tgt-size]
  (and (pos? cardinality)
       (above-sip-threshold? cardinality (min in-size tgt-size))))

(defn decide
  "Price probes from distinct keys and live posting sizes. A partial sum
  can only rule out probing. Only a complete pass may select it. The
  callback measures a half-open slice and retains its keys for execution."
  [database {:keys [attr initial-rows]} ^long n measure]
  (let [seeks (* (double n) (double c/magic-cost-link-probe))
        unit  (double c/magic-cost-link-retrieval)
        scan  (* (double initial-rows) unit)
        limit (/ scan (double c/sip-ratio-threshold))]
    (loop [i    0
           rows 0]
      (timeout/assert-time-left)
      (let [cost (+ seeks (* (double rows) unit))
            stop (cond
                   (> cost limit) :dense-domain
                   (= i n) :probe
                   (and (zero? i)
                        (acq/policy database)
                        (= :skip
                           (acq/decide
                             database
                             {:quantity :hash-probe :attr attr :domain-size n
                              :scan-cost scan :minimum-probe-cost seeks}
                             :count #{:count :skip})))
                   :policy
                   (not (allowance/admit! :positions :hash-probe
                                          (min 1024 (- n i))))
                   :budget)]
        (if stop
          (cond-> {:domain-size n :degree-lookups i :candidate-rows rows
                   :probe-cost cost :scan-cost scan
                   :method (if (= stop :probe) :probe :scan)}
            (not= stop :probe) (assoc :reason stop))
          (let [end (min n (+ i 1024))]
            (recur end (+ rows (long (measure i end))))))))))

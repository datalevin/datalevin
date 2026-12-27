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
   [datalevin.query.view :as view]
   [datalevin.timeout :as timeout]))

(set! *warn-on-reflection* true)
(set! *unchecked-math* :warn-on-boxed)

(defn input-limit
  "Bound how long a secondary lookup can hold back a piped target scan.
  Materialized input can spend more on collapsing repeated bitmap keys
  because the target scan cannot overlap production of those rows."
  ([target] (input-limit target false))
  ([{:keys [lookup bitmap? initial-rows]} materialized?]
   (when lookup
     (if bitmap?
       (max 4096 (min (long c/hash-join-max-probe-keys)
                      (quot (long initial-rows) (if materialized? 16 64))))
       4096))))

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

(defn- bitmap-size
  "Use a power of two for masking. Budget one byte per estimated point
  entry, rounded down and capped at one MiB per active filter."
  ^long [^long entries]
  (* 8 (Long/highestOneBit (min 1048576 entries))))

(defn- bitmap-cost
  "Price both posting walks and bitmap initialization in scan units.
  A scalar posting can contribute at most one true match per entity.
  Allow additional lookups for collisions, assuming uniform low bits."
  ^double [^double postings ^double scan ^long rows ^long bits]
  (let [unit      (double c/magic-cost-link-retrieval)
        lookup    (double c/magic-cost-merge-scan-v)
        occupancy (min 1.0 (/ (double rows) bits))
        visits    (+ postings scan (* unit (quot bits 64)))]
    (+ (* visits (/ unit lookup)) (* unit rows) (* scan occupancy))))

(defn decide
  "Price probes from distinct keys and live posting sizes. A partial sum
  can only rule out probing. Only a complete pass may select it. The
  callback measures a half-open slice and retains its keys for execution."
  [database {:keys [attr initial-rows bitmap?]} ^long n measure]
  (let [bits  (when (and bitmap?
                         (view/revision database))
                (bitmap-size (long initial-rows)))
        seeks (* (double n) (double c/magic-cost-link-probe))
        unit  (double c/magic-cost-link-retrieval)
        scan  (* (double initial-rows) unit)
        ratio (double c/sip-ratio-threshold)]
    (loop [i    0
           rows 0]
      (timeout/assert-time-left)
      (let [cost   (+ seeks (* (double rows) unit))
            ;; The existing SIP threshold discounts a sequential scan
            ;; relative to the random lookups of a direct probe.
            direct (* cost ratio)
            bitmap (if bits
                     (bitmap-cost cost scan rows (long bits))
                     Double/POSITIVE_INFINITY)
            stop
            (cond
              ;; Both costs are lower bounds until the final batch.
              (and (> direct scan)
                   (>= bitmap scan)) :dense-domain
              (= i n) (if (< bitmap direct) :posting-bitmap :probe)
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
          (let [method (case stop
                         (:probe :posting-bitmap) stop
                         :scan)]
            (allowance/record! :hash-probe method)
            (cond-> {:domain-size n :degree-lookups i :candidate-rows rows
                     :probe-cost cost :scan-cost scan :method method}
              bits (assoc :bitmap-cost bitmap :bitmap-bits bits
                          :direct-cost direct)
              (= method :scan) (assoc :reason stop)))
          (let [end (min n (+ i 1024))]
            (recur end (+ rows (long (measure i end))))))))))

;;
;; Copyright (c) Huahai Yang. All rights reserved.
;; The use and distribution terms for this software are covered by the
;; Eclipse Public License 2.0 (https://opensource.org/license/epl-2.0)
;; which can be found in the file LICENSE at the root of this distribution.
;; By using this software in any fashion, you are agreeing to be bound by
;; the terms of this license.
;; You must not remove this notice, or any other, from this software.
;;
(ns ^:no-doc datalevin.query.optimizer.allowance
  "An invocation shares its admission limits across competing families,
  nested planning and workers. These are search limits. They do not
  replace the cost of the work actually observed."
  (:require
   [datalevin.constants :as c])
  (:import
   [java.util.concurrent ConcurrentHashMap]
   [java.util.concurrent.atomic AtomicLong]))

(set! *warn-on-reflection* true)
(set! *unchecked-math* :warn-on-boxed)

(def defaults
  ;; A position is one proposed input to a sample, check or degree read.
  ;; Materializations have independent fanout and residual cost guards.
  {:positions 1048576 :trials 64})

(def ^:dynamic *limits* defaults)
(def ^:dynamic *account* nil)

(defn- effective-limits []
  (if (identical? *limits* defaults)
    defaults
    (merge defaults *limits*)))

(defn account
  ([] (account false))
  ([explain?]
   (or *account*
       (let [limits (effective-limits)]
         (when-not (every? defaults (keys limits))
           (throw (ex-info "Invalid acquisition limits" {:limits limits})))
         (doseq [k (keys defaults)]
           (let [n (get limits k)]
             (when-not (and (int? n)
                            (<= 0 (long n)))
               (throw (ex-info "Invalid acquisition limit" {:key k :n n})))))
         {:limits limits
          :ratios (ConcurrentHashMap.)
          :positions (AtomicLong. (long (:positions limits)))
          :trials (AtomicLong. (long (:trials limits)))
          :declines (AtomicLong.)
          :prices (when explain? (atom {}))
          :decisions (when explain? (atom {}))
          :charges (when explain? (atom {}))}))))

(defn constrained?
  "Cache reuse requires default limits and no refused work."
  []
  (if-let [a *account*]
    (or (not= (:limits a) defaults)
        (pos? (.get ^AtomicLong (:declines a))))
    (not= (effective-limits) defaults)))

(defn available?
  "Quote optional work without charging it. Concurrent workers can still
  spend this allowance, so the reader must reserve it with admit!."
  [unit ^long n]
  (if-let [a *account*]
    (<= n (.get ^AtomicLong (get a unit)))
    true))

(defn- reserve! [^AtomicLong counter ^long n]
  (loop []
    (let [left (.get counter)]
      (cond
        (> n left) false
        (.compareAndSet counter left (- left n)) true
        :else (recur)))))

(defn admit!
  "Reserve before touching the input. A refused batch reads nothing.
  A losing trial cannot return its spent allowance."
  [unit family ^long n]
  (when (neg? n)
    (throw (IllegalArgumentException. "Negative acquisition charge")))
  (if-let [a *account*]
    (let [ok? (reserve! (get a unit) n)]
      (when-not ok? (.incrementAndGet ^AtomicLong (:declines a)))
      (when-let [charges (:charges a)]
        (swap! charges update-in [family (if ok? unit :declined)]
               (fnil + 0) (if ok? n 1)))
      ok?)
    true))

(def ^:const prior-positions
  ;; Store.default-ratio checks the counter and counts the attribute rows.
  ;; legacy-fanout then visits up to limit + 1 distinct keys and reads
  ;; both a sampled entry and its posting length for each rank.
  (+ 2 (inc c/legacy-fanout-limit) (* 2 c/legacy-fanout-limit)))

(defn admit-prior!
  "Reserve the worst-case native fanout work before a possible cache miss."
  []
  (admit! :positions :fanout-prior prior-positions))

(defn record!
  "Count outcomes by fixed operation and reason. Never retain query data."
  [operation reason]
  (when-let [decisions (:decisions *account*)]
    (swap! decisions update-in [operation reason] (fnil inc 0))))

(defn record-choice!
  "Keep only the latest pair of prices per operation. Retain no row data."
  [operation winner incumbent rival]
  (record! operation winner)
  (when-let [prices (:prices *account*)]
    (swap! prices assoc operation
           {:winner winner
            :costs {(:kind incumbent) (:cost incumbent)
                    (:kind rival)     (:cost rival)}})))

(defn report []
  (when-let [{:keys [limits charges] :as a} *account*]
    {:limits limits
     :remaining (update-vals (select-keys a (keys defaults))
                             #(.get ^AtomicLong %))
     :charges (when charges @charges)
     :prices (some-> (:prices a) deref)
     :decisions (some-> (:decisions a) deref)
     :declines (.get ^AtomicLong (:declines a))}))

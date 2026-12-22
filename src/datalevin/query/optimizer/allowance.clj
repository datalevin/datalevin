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
  (:import
   [java.util.concurrent.atomic AtomicLong]))

(set! *warn-on-reflection* true)
(set! *unchecked-math* :warn-on-boxed)

(def defaults
  ;; A position is one proposed input to a sample, check or degree read.
  ;; Materializations have independent fanout and residual cost guards.
  {:positions 1048576 :trials 64})

(def ^:dynamic *limits* defaults)
(def ^:dynamic *account* nil)

(defn account
  ([] (account false))
  ([explain?]
   (or *account*
       (let [limits (merge defaults *limits*)]
         (doseq [k (keys defaults)]
           (let [n (get limits k)]
             (when-not (and (int? n)
                            (<= 0 (long n)))
               (throw (ex-info "Invalid acquisition limit" {:key k :n n})))))
         {:limits limits
          :positions (AtomicLong. (long (:positions limits)))
          :trials (AtomicLong. (long (:trials limits)))
          :declines (AtomicLong.)
          :charges (when explain? (atom {}))}))))

(defn constrained? []
  (or (not= *limits* defaults)
      (and *account*
           (pos? (.get ^AtomicLong (:declines *account*))))))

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

(defn report []
  (when-let [{:keys [limits charges] :as a} *account*]
    {:limits limits
     :remaining (update-vals (select-keys a (keys defaults))
                             #(.get ^AtomicLong %))
     :charges (when charges @charges)
     :declines (.get ^AtomicLong (:declines a))}))

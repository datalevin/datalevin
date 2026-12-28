;;
;; Copyright (c) Huahai Yang. All rights reserved.
;; The use and distribution terms for this software are covered by the
;; Eclipse Public License 2.0 (https://opensource.org/license/epl-2-0)
;; which can be found in the file LICENSE at the root of this distribution.
;; By using this software in any fashion, you are agreeing to be bound by
;; the terms of this license.
;; You must not remove this notice, or any other, from this software.
;;
(ns ^:no-doc datalevin.timeout
  "Timeout for Datalog query processing"
  (:require
   [datalevin.util :refer [raise]]))

(def ^:dynamic *deadline*
  "Wall-clock deadline in milliseconds for query and pull, or nil if unbound."
  nil)

(defn to-deadline
  "Convert a timeout in milliseconds to a deadline, capping overflow at
  Long/MAX_VALUE. A nil timeout has no deadline."
  [timeout-in-ms]
  (when (some? timeout-in-ms)
    (try
      (Math/addExact (System/currentTimeMillis) (long timeout-in-ms))
      (catch ArithmeticException _ Long/MAX_VALUE))))

(defn min-millis
  "Return the smaller of two durations or deadlines. Nil means unbounded."
  [a b]
  (cond
    (nil? a) b
    (nil? b) a
    :else    (min (long a) (long b))))

(defn ^:no-doc effective-deadline
  "Return the earliest of the currently bound deadline and a query-local
  timeout. A nested query without its own timeout inherits its parent's
  deadline, and an explicit nested timeout cannot extend the parent deadline."
  [timeout-in-ms]
  (min-millis *deadline* (to-deadline timeout-in-ms)))

(defn time-left
  "Returns the remaining timeout in milliseconds, or nil when no deadline is
  active. Uses the bound deadline by default."
  ([] (time-left *deadline*))
  ([deadline]
   (when deadline
     (max 0 (- (long deadline) (System/currentTimeMillis))))))

(defn raise-timeout
  "Throw the query timeout for the supplied deadline."
  [deadline]
  (raise "Query and/or pull expression took too long to run."
         {:type :query/timeout :deadline deadline}))

(defn assert-time-left
  "Throw when the active or supplied deadline has passed."
  ([] (assert-time-left *deadline*))
  ([deadline]
   (when (and deadline
              (<= (long deadline) (System/currentTimeMillis)))
     (raise-timeout deadline))))

;; Power-of-two intervals minus one. Use shorter intervals when each
;; iteration does more work.
(def ^:const check-mask 4095)
(def ^:const medium-mask 1023)
(def ^:const short-mask 255)

(defmacro check-every!
  "Check the deadline at zero and every 4096 iterations by default.
  Supply a check form for parallel cancellation, a captured deadline or a
  local callback. Return its value at check boundaries and nil otherwise."
  ([i] `(check-every! ~i (assert-time-left)))
  ([i check] `(check-every! ~i check-mask ~check))
  ([i mask check] `(when (zero? (bit-and (long ~i) ~mask)) ~check)))

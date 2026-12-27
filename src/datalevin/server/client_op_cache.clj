;;
;; Copyright (c) Huahai Yang. All rights reserved.
;; The use and distribution terms for this software are covered by the
;; Eclipse Public License 2.0 (https://opensource.org/license/epl-2.0)
;; which can be found in the file LICENSE at the root of this distribution.
;; By using this software in any fashion, you are agreeing to be bound by
;; the terms of this license.
;; You must not remove this notice, or any other, from this software.
;;
(ns ^:no-doc datalevin.server.client-op-cache
  "In-flight replay coordination with expiration ordered by completion."
  (:import
   [java.util ArrayDeque]
   [java.util.concurrent ConcurrentHashMap]))

(def ^:private retain-nanos 60000000000)

(defn create
  ([] (create #(System/nanoTime)))
  ([now-nanos]
   {:pending   (ConcurrentHashMap.)
    :completed (ArrayDeque.)
    :now-nanos now-nanos}))

(defn prune!
  "Remove expired completions without traversing live or in-flight requests.
  Each completed entry is visited once when it expires."
  [{:keys [^ConcurrentHashMap pending ^ArrayDeque completed now-nanos]
    :as cache}]
  (locking completed
    (let [now (long (now-nanos))]
      (loop []
        (when-let [entry (.peekFirst completed)]
          (let [finished (long (:completed-at-nanos @(:result-promise entry)))]
            (when (>= (unchecked-subtract now finished) (long retain-nanos))
              (.removeFirst completed)
              (.remove pending (get-in entry [:request :client-op-id]) entry)
              (recur)))))))
  cache)

(defn complete!
  "Publish a result and queue its expiration. In-flight entries are never
  queued. Taking the timestamp under the queue lock preserves completion order."
  [{:keys [^ArrayDeque completed now-nanos]} entry result]
  (locking completed
    (deliver (:result-promise entry)
             (assoc result :completed-at-nanos (now-nanos)))
    (.addLast completed entry))
  nil)

(defn fail!
  "A writer slot timeout precedes execution. Let a retry claim the same ID
  while callers already waiting on this attempt receive its rejection."
  [{:keys [^ConcurrentHashMap pending] :as cache} entry failure]
  (let [{:keys [error reason retryable? outcome]} (ex-data failure)
        result {:status :error :exception failure}]
    (if (and (= :server/busy error)
             (= :write-transaction-open reason)
             (true? retryable?)
             (or (nil? outcome) (= :not-committed outcome)))
      (do
        (.remove pending (get-in entry [:request :client-op-id]) entry)
        (deliver (:result-promise entry) result))
      (complete! cache entry result))))

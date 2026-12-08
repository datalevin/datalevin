;;
;; Copyright (c) Huahai Yang. All rights reserved.
;; The use and distribution terms for this software are covered by the
;; Eclipse Public License 2.0 (https://opensource.org/license/epl-2-0)
;; which can be found in the file LICENSE at the root of this distribution.
;; By using this software in any fashion, you are agreeing to be bound by
;; the terms of this license.
;; You must not remove this notice, or any other, from this software.
;;
(ns ^:no-doc datalevin.client.ha
  "Endpoint selection, replay rules, and retry rounds for HA requests."
  (:require
   [clojure.string :as s]
   [datalevin.client.request :as cr]
   [datalevin.client.response :as response]
   [datalevin.command :as cmd]
   [datalevin.constants :as c]
   [datalevin.native-value :as nv])
  (:import
   [java.util.concurrent.atomic AtomicBoolean]))

(def ^:private minimum-ha-write-retry-timeout-ms 5000)
(def ^:private default-ha-write-retry-delay-ms 100)

(defn derived-default-ha-write-retry-timeout-ms
  [time-out]
  (let [connection-budget-ms
        (long (or time-out c/default-connection-timeout))
        failover-budget-ms
        (+ (long (or c/*ha-lease-timeout-ms* 0))
           (long (or c/*ha-demotion-drain-ms* 0))
           (long (or c/*ha-promotion-base-delay-ms* 0))
           (long (or c/*ha-promotion-rank-delay-ms* 0)))
        default-budget-ms
        (long (max (long minimum-ha-write-retry-timeout-ms)
                   (long failover-budget-ms)))]
    (long (max 0
               (min connection-budget-ms default-budget-ms)))))

(defn normalize-ha-write-retry-settings
  [time-out opts]
  {:ha-write-retry-timeout-ms
   (long
     (max 0
          (long
            (or (:ha-write-retry-timeout-ms opts)
                (derived-default-ha-write-retry-timeout-ms time-out)))))
   :ha-write-retry-delay-ms
   (long
     (max 0
          (long
            (or (:ha-write-retry-delay-ms opts)
                default-ha-write-retry-delay-ms))))})

(defn endpoint-key
  [host port]
  (str host ":" port))

(defn retryable-ha-write-reject?
  "Internal retry API: true only for a server HA write rejection explicitly
  marked retryable. Other errors must retain their original failure semantics."
  [err-data]
  (and (map? err-data)
       (= :ha/write-rejected (:error err-data))
       (true? (:retryable? err-data))))

(defn retryable-ha-read-reject?
  [err-data]
  (and (map? err-data)
       (= :ha/read-rejected (:error err-data))
       (true? (:retryable? err-data))))

(defn- retryable-ha-reject?
  [err-data]
  (or (retryable-ha-write-reject? err-data)
      (retryable-ha-read-reject? err-data)))

(def ^:private ha-endpoint-pattern
  #"^([^:]+):(\d+)$")

(defn parse-ha-endpoint
  [endpoint]
  (when-let [[_ host port-str]
             (and (string? endpoint)
                  (re-matches ha-endpoint-pattern endpoint))]
    {:endpoint endpoint
     :host     host
     :port     (Long/parseLong port-str)}))

(defn collect-ha-retry-endpoints
  [seen endpoints]
  (reduce
    (fn [[acc seen'] endpoint]
      (if-let [{:keys [host port] :as parsed} (parse-ha-endpoint endpoint)]
        (let [ek (endpoint-key host port)]
          (if (contains? seen' ek)
            [acc seen']
            [(conj acc parsed) (conj seen' ek)]))
        [acc seen']))
    [[] seen]
    endpoints))

(defn append-ha-retry-endpoint
  [endpoints endpoint]
  (cond-> (vec (or endpoints []))
    (and (string? endpoint)
         (not (s/blank? endpoint))
         (not (some #(= endpoint %) endpoints)))
    (conj endpoint)))

(def ^:private ha-kv-retry-request-types
  #{:transact-kv
    :update-kv
    :open-transact-kv
    :close-transact-kv
    :abort-transact-kv
    :open-dbi
    :register-type
    :clear-dbi
    :drop-dbi
    :kv-re-index})

(def ^:private ha-datalog-retry-request-types
  #{:assoc-opt
    :assoc-opts
    :opts
    :closed?
    :last-modified
    :schema
    :schema-snapshot
    :rschema
    :set-schema
    :index-attr
    :datalog-register-type
    :init-max-eid
    :max-tx
    :datom-count
    :fetch
    :populated?
    :size
    :a-size
    :e-size
    :av-size
    :v-size
    :head
    :tail
    :slice
    :rslice
    :start-sampling
    :stop-sampling
    :analyze
    :e-datoms
    :e-first-datom
    :av-datoms
    :av-first-datom
    :av-first-e
    :ea-first-datom
    :ea-first-v
    :v-datoms
    :size-filter
    :head-filter
    :tail-filter
    :slice-filter
    :rslice-filter
    :q
    :pull
    :pull-many
    :explain
    :fulltext-datoms
    :del-attr
    :rename-attr
    :load-datoms
    :db-info
    :tx-data
    :tx-data+db-info
    :tx-data-prepared
    :tx-data-ack
    :open-transact
    :close-transact
    :abort-transact
    :datalog-re-index})

(defn request-db-name
  [req]
  (let [db-name (or (:db-name req) (first (:args req)))]
    (when (string? db-name)
      db-name)))

(defn request-db-type
  [req]
  (or (:db-type req)
      (cmd/db-type (:type req))
      (let [req-type (:type req)]
        (cond
          (contains? ha-kv-retry-request-types req-type)
          c/db-store-kv

          (contains? ha-datalog-retry-request-types req-type)
          c/db-store-datalog

          :else nil))))

(defn transport-replay-safe?
  [{:keys [type writing? client-op-id client-op-hash client-op-response-kind]}]
  (or (and (not writing?)
           (cmd/read-only? type))
      (and (cmd/supports-client-op? type)
           (every? #(and (string? %) (not (s/blank? %)))
                   [client-op-id client-op-hash])
           (keyword? client-op-response-kind))))

(defn write-indeterminate?
  [e]
  (let [data (ex-data e)]
    (= :ha/write-indeterminate (or (:error data) (:error (:err-data data))))))

(defn reject-unsafe-transport-replay!
  [req endpoint e]
  (cr/rethrow-interrupted! e)
  (when (or (nv/decoding-error? e) (write-indeterminate? e))
    (throw e))
  (when-not (transport-replay-safe? req)
    (let [budget (cr/current)]
      (when (and budget
                 (not (.get ^AtomicBoolean (:uncertain? budget))))
        (throw e)))
    (let [message
          (clojure.core/str
            "Write outcome is unknown after transport failure; request was n"
            "ot retried")
          error {:error          :ha/write-indeterminate
                 :reason         :transport-failure
                 :indeterminate? true
                 :retryable?     false
                 :db-name        (or (:db-name req) (first (:args req)))
                 :type           (:type req)
                 :endpoint       endpoint}]
      (throw (ex-info message
                      (merge req {:err-data       error
                                  :server-message message
                                  :indeterminate? true})
                      e)))))

(defn- ha-retry-after-ms
  [err-data]
  (when (map? err-data)
    (when-let [retry-after-ms (:ha-retry-after-ms err-data)]
      (long (max 0 (long retry-after-ms))))))

(defn- merge-ha-retry-after-ms
  [current-ms err-data]
  (if-let [retry-after-ms (ha-retry-after-ms err-data)]
    (let [current-ms     (long (or current-ms 0))
          retry-after-ms (long retry-after-ms)]
      (long (if (> retry-after-ms current-ms)
              retry-after-ms
              current-ms)))
    (long (or current-ms 0))))

(defn next-ha-write-retry-round-delay-ms
  [retry-context remaining-ms round-retry-after-ms]
  (let [base-delay-ms
        (long (or (:ha-write-retry-delay-ms retry-context)
                  default-ha-write-retry-delay-ms))
        delay-ms
        (long (max base-delay-ms
                   (long (or round-retry-after-ms 0))))]
    (long (min delay-ms (long remaining-ms)))))

(defn- retry-context-with-attempt-timeout
  [retry-context remaining-ms]
  (let [attempt-timeout-ms
        (long
          (max 1
               (min (long remaining-ms)
                    (long (or (:time-out retry-context)
                              c/default-connection-timeout)))))]
    (assoc retry-context
           :time-out attempt-timeout-ms
           :ha-write-retry-timeout-ms attempt-timeout-ms)))

(defn retry-request
  "Try the server's endpoints in rounds within the request deadline.
  attempt! owns the session and returns a success, server error, or exception."
  [req message err-data retry-context check-parent-open! attempt!
   on-success-endpoint!]
  (let [budget      (cr/current)
        self-key    (endpoint-key (:host retry-context) (:port retry-context))
        _           (cr/enter-ha!)
        local-deadline
        (+ (System/nanoTime)
           (* 1000000
              (long (or (:ha-write-retry-timeout-ms retry-context)
                        (derived-default-ha-write-retry-timeout-ms
                          (:time-out retry-context))))))
        deadline-ns (if budget
                      (min local-deadline (cr/deadline))
                      local-deadline)
        [pending _]
        (collect-ha-retry-endpoints
          #{self-key}
          (:ha-retry-endpoints err-data))
        [round-order seen]
        (collect-ha-retry-endpoints
          #{}
          (append-ha-retry-endpoint
            (:ha-retry-endpoints err-data)
            self-key))]
    (binding [cr/*stage-deadline* (if cr/*stage-deadline*
                                    (min deadline-ns
                                         (long cr/*stage-deadline*))
                                    deadline-ns)]
      (loop [round        1
             remaining    pending
             round-order  round-order
             seen         seen
             round-retry-after-ms
             (merge-ha-retry-after-ms nil err-data)
             last-message message
             last-err     err-data
             attempts     []]
        (cr/check! :ha-retry)
        (when-let [client (:client retry-context)]
          (check-parent-open! client))
        (if-let [{:keys [endpoint host port]} (first remaining)]
          (let [remaining-ms (quot (+ 999999 (- deadline-ns (System/nanoTime)))
                                   1000000)]
            (if (<= remaining-ms 0)
              (response/raise-request-error
                req last-message last-err
                {:ha-retry-attempts attempts
                 :ha-retry-rounds   round})
              (let [attempt-context
                    (if budget
                      retry-context
                      (retry-context-with-attempt-timeout
                        retry-context remaining-ms))
                    outcome
                    (attempt! attempt-context host port)]
                (cond
                  (= :success (:kind outcome))
                  (do
                    (on-success-endpoint! endpoint)
                    (:result outcome))

                  (= :exception (:kind outcome))
                  (recur round
                         (rest remaining)
                         round-order
                         seen
                         round-retry-after-ms
                         last-message
                         last-err
                         (conj attempts
                               {:endpoint endpoint
                                :type     :exception
                                :message  (ex-message (:exception outcome))}))

                  :else
                  (let [retry-err     (:err-data outcome)
                        retry-message (:message outcome)]
                    (if (retryable-ha-reject? retry-err)
                      (let [[extra seen']
                            (collect-ha-retry-endpoints
                              seen
                              (:ha-retry-endpoints retry-err))
                            round-order'
                            (into round-order extra)]
                        (recur round
                               (concat (rest remaining) extra)
                               round-order'
                               seen'
                               (merge-ha-retry-after-ms
                                 round-retry-after-ms retry-err)
                               retry-message
                               retry-err
                               (conj attempts
                                     {:endpoint endpoint
                                      :type     :error-response
                                      :reason   (:reason retry-err)})))
                      (response/raise-request-error
                        req retry-message retry-err
                        {:ha-retry-attempts
                         (conj attempts
                               {:endpoint endpoint
                                :type     :error-response
                                :reason   (:reason retry-err)})})))))))
          (let [remaining-ms (quot (+ 999999 (- deadline-ns (System/nanoTime)))
                                   1000000)]
            (if (or (empty? round-order)
                    (<= remaining-ms 0))
              (response/raise-request-error
                req last-message last-err
                {:ha-retry-attempts attempts
                 :ha-retry-rounds   round})
              (do
                (let [retry-delay-ms
                      (long
                        (next-ha-write-retry-round-delay-ms
                          retry-context remaining-ms round-retry-after-ms))]
                  (when (pos? ^long retry-delay-ms)
                    (Thread/sleep ^long retry-delay-ms)))
                (recur (inc round)
                       round-order
                       round-order
                       seen
                       0
                       last-message
                       last-err
                       attempts)))))))))

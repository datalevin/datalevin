;;
;; Copyright (c) Huahai Yang. All rights reserved.
;; The use and distribution terms for this software are covered by the
;; Eclipse Public License 2.0 (https://opensource.org/license/epl-2.0)
;; which can be found in the file LICENSE at the root of this distribution.
;; By using this software in any fashion, you are agreeing to be bound by
;; the terms of this license.
;; You must not remove this notice, or any other, from this software.
;;
(ns ^:no-doc datalevin.ha.replication.replica-floor
  "Report follower progress and renew retention floors on the leader."
  (:require
   [clojure.string :as s]
   [datalevin.constants :as c]
   [datalevin.ha.client-cache :as cache]
   [datalevin.ha.replication.remote :as remote]
   [datalevin.ha.util :refer [ha-request-timeout-ms]]
   [datalevin.util :refer [raise]]
   [taoensso.timbre :as log]))

(defn report-ha-replica-floor!
  [db-name m leader-endpoint applied-lsn]
  (if-let [uri (remote/ha-endpoint-uri db-name leader-endpoint m)]
    (let [client-opts
          {:pool-size 1
           :time-out (ha-request-timeout-ms m 10000)}]
      (cache/with-cached-ha-client
        m uri db-name client-opts
        (fn [client]
          (cache/ha-client-request
           client
           :txlog-update-replica-floor!
           [db-name (:ha-node-id m) (long applied-lsn)]
           false))))
    (raise "Invalid HA leader endpoint for replica-floor update"
             {:error :ha/follower-invalid-leader-endpoint
              :leader-endpoint leader-endpoint
              :applied-lsn applied-lsn})))

(defn clear-ha-replica-floor!
  [db-name m leader-endpoint]
  (if-let [uri (remote/ha-endpoint-uri db-name leader-endpoint m)]
    (let [client-opts
          {:pool-size 1
           :time-out (long (max 500
                                (min 10000
                                     (long (or (:ha-lease-renew-ms m)
                                               c/*ha-lease-renew-ms*)))))}]
      (cache/with-cached-ha-client
        m uri db-name client-opts
        (fn [client]
          (cache/ha-client-request
           client
           :txlog-clear-replica-floor!
           [db-name (:ha-node-id m)]
           false))))
    (raise "Invalid HA leader endpoint for replica-floor clear"
             {:error :ha/follower-invalid-leader-endpoint
              :leader-endpoint leader-endpoint})))

(defn- ha-replica-floor-reset-required?
  [e]
  (boolean
    (some
      (fn [cause]
        (let [data     (ex-data cause)
              err-data (:err-data data)
              type*    (or (:type err-data) (:type data))
              old-lsn  (or (:old-lsn data) (:old-lsn err-data))
              new-lsn  (or (:new-lsn data) (:new-lsn err-data))
              message  (ex-message cause)]
          (and (= :txlog/invalid-floor-provider-state type*)
               (or (and (integer? old-lsn)
                        (integer? new-lsn)
                        (< (long new-lsn) (long old-lsn)))
                   (and (string? message)
                        (s/includes?
                          message
                          "Replica floor LSN cannot move backward"))))))
      (take-while some? (iterate ex-cause e)))))

(defn- replica-floor-report-due?
  [m leader-endpoint leader-term applied-lsn now-nanos]
  (let [applied-lsn (long applied-lsn)
        now-nanos   (long now-nanos)
        {:keys [ttl-ms reported-at-nanos] :as previous}
        (:ha-follower-replica-floor-report m)]
    (or (nil? previous)
        (not= leader-endpoint (:leader-endpoint previous))
        (not= leader-term (:leader-term previous))
        (< applied-lsn (long (:applied-lsn previous)))
        ;; Older leaders do not advertise their TTL. Keep reporting each poll
        ;; rather than risk expiring a floor under an unknown retention policy.
        (nil? ttl-ms)
        (let [heartbeat-ms  (if (pos? (long ttl-ms))
                              (max 1 (min 10000 (quot (long ttl-ms) 3)))
                              10000)
              interval-ms   (if (> applied-lsn (long (:applied-lsn previous)))
                              (min 1000 heartbeat-ms)
                              heartbeat-ms)
              elapsed-nanos (- now-nanos (long reported-at-nanos))]
          (or (neg? elapsed-nanos)
              (>= (quot elapsed-nanos 1000000) interval-ms))))))

(defn maybe-report-ha-replica-floor*
  [db-name m leader-endpoint leader-term applied-lsn now-nanos report! clear!]
  (if-not (replica-floor-report-due?
            m leader-endpoint leader-term applied-lsn now-nanos)
    m
    (try
      (let [result
            (try
              (report! db-name m leader-endpoint applied-lsn)
              (catch Exception e
                (if (ha-replica-floor-reset-required? e)
                  (do
                    (log/info
                      (clojure.core/str
                        "HA follower cleared stale leader replica floor "
                        "after local reset")
                      {:db-name         db-name
                       :ha-node-id      (:ha-node-id m)
                       :leader-endpoint leader-endpoint
                       :applied-lsn     applied-lsn})
                    (clear! db-name m leader-endpoint)
                    (report! db-name m leader-endpoint applied-lsn))
                  (throw e))))]
        ;; Busy writers and store swaps can skip the update without throwing.
        ;; Only an acknowledged report can postpone the next attempt.
        (if (:ok? result)
          (assoc m :ha-follower-replica-floor-report
                 {:leader-endpoint   leader-endpoint
                  :leader-term       leader-term
                  :applied-lsn       applied-lsn
                  :reported-at-nanos now-nanos
                  :ttl-ms            (:ttl-ms result)})
          m))
      (catch Exception e
        (if (remote/transport-failure? e)
          (log/debug
            (clojure.core/str
              "HA follower skipped replica-floor update because the leader e"
              "ndpoint is unavailable")
            {:db-name         db-name
             :ha-node-id      (:ha-node-id m)
             :leader-endpoint leader-endpoint
             :applied-lsn     applied-lsn
             :message         (ex-message e)})
          (log/warn
            e "HA follower failed to update leader replica floor"
            {:db-name         db-name
             :ha-node-id      (:ha-node-id m)
             :leader-endpoint leader-endpoint
             :applied-lsn     applied-lsn}))
        m))))

;;
;; Copyright (c) Huahai Yang. All rights reserved.
;; The use and distribution terms for this software are covered by the
;; Eclipse Public License 2.0 (https://opensource.org/license/epl-2.0)
;; which can be found in the file LICENSE at the root of this distribution.
;; By using this software in any fashion, you are agreeing to be bound by
;; the terms of this license.
;; You must not remove this notice, or any other, from this software.
;;
(ns ^:no-doc datalevin.server.handlers.read
  "HA read admission, snapshot pinning, and publication checks."
  (:require
   [clojure.string :as s]
   [datalevin.command :as cmd]
   [datalevin.constants :as c]
   [datalevin.core :as d]
   [datalevin.db.read-cache :as cache]
   [datalevin.ha :as ha]
   [datalevin.ha.authority :as ha-auth]
   [datalevin.interface :as i]
   [datalevin.kv :as kv]
   [datalevin.server.connection :as connection]
   [datalevin.server.ha :as sha]
   [datalevin.server.handlers.common :refer [db-state]]
   [datalevin.storage :as st]
   [datalevin.util :refer [raise]])
  (:import
   [datalevin.storage Store]))

(defn- ha-read-min-tx
  [message]
  (when-let [tx (:ha-read-min-tx message)]
    (when (integer? tx)
      (long tx))))

(defn durable-dt-store-max-tx ^long
  [dt-store]
  (long
   (or (when (and connection/*read-db*
                  (instance? Store dt-store))
         (i/max-tx dt-store))
       (when (instance? Store dt-store)
         (try
           (when-let [durable-max-tx
                      (i/get-value (kv/raw-lmdb (.-lmdb ^Store dt-store))
                                   c/meta
                                   :max-tx
                                   :attr
                                   :long)]
             (try
               (st/sync-max-tx-floor! dt-store durable-max-tx)
               (catch Throwable _
                 nil))
             durable-max-tx)
           (catch Throwable _
             nil)))
       (try
         (i/max-tx dt-store)
         (catch Throwable _
           nil))
       0)))

(defn- dt-store-max-tx ^long
  [dt-store]
  (long
   (or (try
         (i/max-tx dt-store)
         (catch Throwable _
           nil))
       0)))

(defn- ha-read-retry-endpoints
  [db-state]
  (let [owner-node-id  (:ha-authority-owner-node-id db-state)
        owner-endpoint (or (get-in db-state
                                   [:ha-authority-lease :leader-endpoint])
                           (some->> (:ha-members db-state)
                                    (filter #(= owner-node-id (:node-id %)))
                                    first
                                    :endpoint))]
    (->> (cond-> []
           (and (string? owner-endpoint)
                (not (s/blank? owner-endpoint)))
           (conj owner-endpoint)
           :always
           (into (keep :endpoint (:ha-members db-state))))
         (remove s/blank?)
         distinct
         vec)))

(defn ha-runtime-read-state?
  [state]
  (or (:ha-authority state)
      (:ha-role state)
      (:replica/read-only? state)
      (ha/consensus-runtime-opts state)))

(defn- ha-read-lease-error
  [state now-ms]
  (let [deadline-nanos (:ha-lease-local-deadline-nanos state)
        deadline-ms    (:ha-lease-local-deadline-ms state)
        now-nanos      (when (integer? deadline-nanos) (System/nanoTime))]
    (when (if (some? now-nanos)
            (>= (long now-nanos) (long deadline-nanos))
            (and (integer? deadline-ms)
                 (>= (long now-ms) (long deadline-ms))))
      {:reason                     :lease-expired
       :lease-until-ms             (:ha-lease-until-ms state)
       :lease-local-deadline-ms    deadline-ms
       :lease-local-deadline-nanos deadline-nanos
       :ha-authority-now-ms        (:ha-authority-now-ms state)
       :now-ms                     now-ms
       :now-nanos                  (or now-nanos (System/nanoTime))})))

(defn- ha-read-admission-error
  [db-name state follower?]
  (if (:ha-authority state)
    (let [role (:ha-role state)
          details
          (if (or (= :leader role) follower?)
            (let [now-ms (System/currentTimeMillis)]
              (cond
                (not (ha-auth/ha-authority-read-fresh? state now-ms))
                (ha-auth/ha-authority-read-failure-details state now-ms)

                (not (integer? (:ha-last-authority-refresh-ms state)))
                {:reason :authority-read-stale}

                (not (or (integer? (:ha-lease-local-deadline-nanos state))
                         (integer? (:ha-lease-local-deadline-ms state))))
                {:reason :lease-deadline-missing}

                (:ha-db-identity-mismatch? state)
                {:reason :db-identity-mismatch}

                (:ha-membership-mismatch? state)
                {:reason :membership-mismatch}

                (true? (:ha-clock-skew-paused? state))
                {:reason :clock-skew-paused
                 :ha-clock-skew-last-result (:ha-clock-skew-last-result state)}

                (and (not follower?)
                     (not= (:ha-node-id state)
                           (:ha-authority-owner-node-id state)))
                {:reason :owner-mismatch}

                :else (ha-read-lease-error state now-ms)))
            {:reason :not-leader})]
      (when details
        (merge {:error :ha/read-rejected
                :db-name db-name
                :ha-role role
                :ha-node-id (:ha-node-id state)
                :ha-authoritative-leader-node-id (:ha-authority-owner-node-id
                                                   state)
                :ha-authoritative-leader-endpoint (get-in state
                                                          [:ha-authority-lease
                                                            :leader-endpoint])
                :ha-retry-endpoints (ha-read-retry-endpoints state)
                :retryable? true}
               details)))
    (when-let [opts (ha/consensus-runtime-opts state)]
      {:error :ha/read-rejected
       :reason :authority-unavailable
       :retryable? true
       :db-name db-name
       :ha-retry-endpoints (ha-read-retry-endpoints opts)})))

(defn- follower-read? [state min-lsn]
  (and (some? min-lsn)
       (= :follower (:ha-role state))))

(defn requested-read-lsn [message]
  (when (= :open-read-transaction (:type message))
    (:ha-min-lsn message)))

(defn- ensure-ha-read-floor!
  [deps server db-name writing? message dt-store]
  (when-not writing?
    (when-let [state (db-state deps server db-name)]
      (when-let [err (ha-read-admission-error
                       db-name state
                       (follower-read? state (requested-read-lsn message)))]
        (raise "HA read admission rejected" err))
      (when-let [min-tx (ha-read-min-tx message)]
        (let [min-tx       (long min-tx)
              max-tx       (durable-dt-store-max-tx dt-store)
              store-max-tx (dt-store-max-tx dt-store)]
          (when (< max-tx min-tx)
            (raise "HA read floor not satisfied"
                     {:error :ha/read-rejected
                      :reason :read-floor-not-satisfied
                      :retryable? true
                      :indeterminate? true
                      :db-name db-name
                      :ha-read-min-tx min-tx
                      :ha-local-max-tx max-tx
                      :ha-local-store-max-tx store-max-tx
                      :ha-role (:ha-role state)
                      :ha-node-id (:ha-node-id state)
                      :ha-authoritative-leader-node-id
                      (:ha-authority-owner-node-id state)
                      :ha-authoritative-leader-endpoint
                      (get-in state [:ha-authority-lease :leader-endpoint])
                      :ha-retry-endpoints
                      (ha-read-retry-endpoints state)}))))
      (when (and (instance? datalevin.interface.IStore dt-store)
                 (ha-runtime-read-state? state))
        (cache/refresh-cache-if-stale dt-store))
      (when (:ha-authority state) state))))

(defn- payload-lsn ^long [^Store store]
  (long (or (i/get-value (kv/raw-lmdb (.-lmdb store)) c/kv-info
                         c/wal-local-payload-lsn :keyword :data)
            0)))

(defn- synced-follower? [state lease ^long local]
  ;; A former leader can have a private tail. Require a successful replay
  ;; from this term covering the payload, even if the LSN alone looks fresh.
  (and (= :follower (:ha-role state))
       (not (:ha-follower-degraded? state))
       (nil? (:ha-follower-last-error state))
       (= (:ha-follower-last-applied-term state) (:term lease))
       (= (:ha-follower-leader-endpoint state) (:leader-endpoint lease))
       (some? (:leader-endpoint lease))
       (not= (:ha-node-id state) (:leader-node-id lease))
       (<= local (long (or (:ha-local-last-applied-lsn state) 0)))
       (< local (long (or (:ha-follower-next-lsn state) 0)))))

(defn- check-publication! [deps server db-name expected local min-lsn]
  ;; Data stays pinned. Authority must still be live before every frame.
  (let [state     (get ((:dbs deps) server) db-name)
        lease     (:ha-authority-lease state)
        confirmed (:leader-last-applied-lsn lease)
        follower? (follower-read? expected min-lsn)]
    (when-let [err (ha-read-admission-error db-name state follower?)]
      (raise "HA read admission rejected" err))
    (when-not (and (sha/same-ha-runtime-state?
                     state expected :ha-renew-loop-running?)
                   (some? (:db-identity lease))
                   (= (:ha-db-identity state) (:db-identity lease))
                   (some? (:ha-node-id state))
                   (some? (:leader-node-id lease))
                   (= (:ha-authority-owner-node-id state)
                      (:ha-authority-owner-node-id expected)
                      (:leader-node-id lease))
                   (integer? (:term lease))
                   (= (:ha-authority-term expected)
                      (:ha-authority-term state) (:term lease))
                   (if follower?
                     (and (synced-follower? expected lease local)
                          (synced-follower? state lease local))
                     (= (:ha-leader-term expected) (:ha-leader-term state)
                        (:term lease)))
                   (integer? confirmed)
                   (<= (long local) (long confirmed)))
      (raise "HA read includes data without authority confirmation"
             {:error :ha/read-rejected :reason :unconfirmed-read
              :retryable? true :db-name db-name
              :ha-local-payload-lsn local :ha-confirmed-lsn confirmed
              :ha-retry-endpoints (ha-read-retry-endpoints state)}))))

(defn check-ha-read-publication! [deps server db-name expected store]
  (check-publication! deps server db-name expected (payload-lsn store) nil))

(defn- admitted-read [deps server db-name message store f]
  (let [state   (ensure-ha-read-floor! deps server db-name false message store)
        minimum (requested-read-lsn message)]
    (when (and minimum
               (not (and state
                         (instance? Store store))))
      (raise "An LSN floor requires a consensus HA database"
             {:error :ha/read-unsupported :db-name db-name}))
    (if (and state
             (instance? Store store))
      (let [local (payload-lsn store)]
        (when (and minimum
                   (< local (long minimum)))
          (raise "HA snapshot is behind the requested LSN"
                 {:error :ha/read-rejected :reason :read-lsn-not-satisfied
                  :retryable? true :db-name db-name :ha-min-lsn minimum
                  :ha-local-payload-lsn local}))
        (binding [connection/*before-response-send*
                  #(check-publication! deps server db-name state local minimum)]
          (f local)))
      (f nil))))

(defn with-pinned-read [deps server db-name message store f]
  ;; Resolve the HA view first. Resolving it invalidates the thread reader.
  ;; A KV-only open can leave the Datalog runtime inactive.
  (let [db     (when (and (instance? Store store)
                          (:get-db deps))
                 ((:get-db deps) server db-name false))
        source (or db (st/store->lmdb store))]
    (d/with-read-transaction [view source]
      (binding [connection/*read-view* (when db view)
                connection/*read-db*   db-name]
        (admitted-read deps server db-name message store f)))))

(defn with-ha-read-floor
  [deps server db-name writing? message store f]
  (cond
    ;; Explicit scopes already check their own snapshot on every frame.
    (or writing? connection/*read-db*) (f)

    (and (instance? Store store)
         (cmd/read-only? (:type message))
         (ha-runtime-read-state? (db-state deps server db-name)))
    (with-pinned-read deps server db-name message store (fn [_] (f)))

    :else
    (do (ensure-ha-read-floor! deps server db-name false message store)
        (f))))

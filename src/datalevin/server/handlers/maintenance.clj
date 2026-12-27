;;
;; Copyright (c) Huahai Yang. All rights reserved.
;; The use and distribution terms for this software are covered by the
;; Eclipse Public License 2.0 (https://opensource.org/license/epl-2.0)
;; which can be found in the file LICENSE at the root of this distribution.
;; By using this software in any fashion, you are agreeing to be bound by
;; the terms of this license.
;; You must not remove this notice, or any other, from this software.
;;
(ns ^:no-doc datalevin.server.handlers.maintenance
  "HA watermarks, snapshots, log maintenance, and retention floors."
  (:require
   [clojure.string :as s]
   [datalevin.ha.replication.store :as store]
   [datalevin.ha.control :as ctrl]
   [datalevin.interface :as i]
   [datalevin.kv :as kv]
   [datalevin.server.api :refer [write-result!]]
   [datalevin.server.auth :refer [alter-act database-obj]]
   [datalevin.server.handlers.common
    :refer [db-alter-permission! db-state kv-store wire-safe-diagnostic
            with-direct-db-transaction-slot with-permission!]]
   [datalevin.storage :as st]
   [datalevin.util :refer [cause-chain raise]])
  (:import
   [datalevin.storage Store]
   [java.util.concurrent Semaphore]))

(def ^:private transient-runtime-store-max-attempts 8)
(def ^:private transient-runtime-store-retry-sleep-ms 25)

(defn- ha-rejoin-unconfirmed-local-tail
  [db-state txlog-watermarks txlog-lsn]
  (let [role               (:ha-role db-state)
        local-node-id      (:ha-node-id db-state)
        authority-owner-id (:ha-authority-owner-node-id db-state)
        authority-lsn*     (get-in db-state
                                   [:ha-authority-lease
                                    :leader-last-applied-lsn])
        authority-lsn      (long (or authority-lsn* 0))
        txlog-lsn          (long (or txlog-lsn 0))
        committed-lsn      (long (or (:last-committed-lsn txlog-watermarks)
                                     txlog-lsn
                                     0))
        durable-lsn        (long (or (:last-durable-lsn txlog-watermarks)
                                     txlog-lsn
                                     0))
        applied-lsn        (long (or (:last-applied-lsn txlog-watermarks)
                                     txlog-lsn
                                     0))
        max-local-lsn      (max committed-lsn durable-lsn applied-lsn)
        count-from-authority
        (fn [lsn]
          (long (max 0 (- (long lsn) authority-lsn))))
        rejoining-follower?
        (and (= :follower role)
             (integer? local-node-id)
             (integer? authority-owner-id)
             (not= (long local-node-id) (long authority-owner-id))
             (integer? authority-lsn*))
        ^long upper-bound  (count-from-authority max-local-lsn)]
    (when (and rejoining-follower?
               (< 0 upper-bound))
      {:ha-rejoin-unconfirmed-local-tail? true
       :ha-rejoin-unconfirmed-local-tail-lsn-count upper-bound
       :ha-rejoin-unconfirmed-local-committed-lsn-count
       (count-from-authority committed-lsn)
       :ha-rejoin-unconfirmed-local-durable-lsn-count
       (count-from-authority durable-lsn)
       :ha-rejoin-unconfirmed-local-applied-lsn-count
       (count-from-authority applied-lsn)
       :ha-rejoin-authority-confirmed-lsn authority-lsn
       :ha-rejoin-local-committed-lsn committed-lsn
       :ha-rejoin-local-durable-lsn durable-lsn
       :ha-rejoin-local-applied-lsn applied-lsn})))

(defn- with-runtime-store-read-access
  [deps server db-name f]
  (if-let [with-read-access (:with-db-runtime-store-read-access deps)]
    (with-read-access server db-name f)
    (f)))

(defn- with-best-effort-db-transaction-slot
  [deps server db-name f]
  (let [^Semaphore lock ((:get-lock deps) server db-name)]
    (if (.tryAcquire lock)
      (try
        (binding [kv/*server-write-slot-held?* true] (f))
        (finally
          (.release lock)))
      {:ok? false
       :skipped? true
       :reason :write-transaction-open
       :db-name db-name})))

(defn- transient-runtime-store-error?
  [e]
  (boolean
    (some
      (fn [cause]
        (let [message   (or (ex-message cause) "")
              data      (or (ex-data cause) {})
              err-data  (or (:err-data data) {})
              cause-msg (or (:cause data) (:cause err-data) "")]
          (or (s/includes? message
                           "Please do not open multiple LMDB connections")
              (s/includes? message "LMDB env is closed")
              (s/includes? message "Invalid argument")
              (and (string? cause-msg)
                   (s/includes? cause-msg "Invalid argument")))))
      (cause-chain e))))

(defn- with-transient-runtime-store-retry
  [f]
  (loop [attempt 0]
    (let [outcome (try
                    {:ok? true
                     :value (f)}
                    (catch Throwable e
                      {:ok? false
                       :error e}))]
      (if (:ok? outcome)
        (:value outcome)
        (let [e       (:error outcome)
              attempt (long attempt)]
          (if (and (< attempt (long transient-runtime-store-max-attempts))
                   (transient-runtime-store-error? e))
            (let [attempt' (unchecked-inc attempt)]
              (Thread/sleep
               (unchecked-multiply
                (long transient-runtime-store-retry-sleep-ms)
                (long attempt')))
              (recur attempt'))
            (throw e)))))))

(defn- with-transient-runtime-store-skip
  [db-name op f]
  (try
    (with-transient-runtime-store-retry f)
    (catch Throwable e
      (if (transient-runtime-store-error? e)
        {:ok? false
         :skipped? true
         :reason :transient-runtime-store
         :operation op
         :db-name db-name}
        (throw e)))))

(defn- ha-watermark-details
  [db-state]
  (reduce (fn [details k] (assoc details k (get db-state k)))
          {}
          [:ha-membership-hash
           :ha-authority-membership-hash
           :ha-membership-mismatch?
           :ha-demotion-reason
           :ha-demotion-details
           :ha-demoted-at-ms
           :ha-demotion-drain-until-ms
           :udf-ready?
           :udf-missing
           :udf-readiness-token
           :ha-follower-next-lsn
           :ha-follower-last-batch-size
           :ha-follower-last-sync-ms
           :ha-follower-leader-endpoint
           :ha-follower-source-endpoint
           :ha-follower-source-order
           :ha-follower-last-bootstrap-ms
           :ha-follower-bootstrap-source-endpoint
           :ha-follower-bootstrap-snapshot-last-applied-lsn
           :ha-follower-degraded?
           :ha-follower-degraded-reason
           :ha-follower-last-error
           :ha-follower-last-error-details
           :ha-follower-next-sync-not-before-ms
           :ha-clock-skew-paused?
           :ha-clock-skew-last-observed-ms
           :ha-clock-skew-last-result
           :ha-lease-until-ms
           :ha-last-authority-refresh-ms
           :ha-authority-read-ok?
           :ha-promotion-last-failure
           :ha-promotion-failure-details
           :ha-rejoin-promotion-blocked?
           :ha-rejoin-promotion-blocked-until-ms
           :ha-rejoin-promotion-cleared-ms
           :ha-candidate-since-ms
           :ha-candidate-delay-ms
           :ha-candidate-pre-cas-wait-until-ms
           :ha-promotion-wait-before-cas-ms]))

(defn- local-ha-diagnostics [state store probe?]
  (when (and probe?
             (i/closed-kv? store))
    (raise "Replication watermark is unavailable"
           {:error :ha/store-unavailable :retryable? true}))
  (kv/with-metadata-reader store
    (fn []
      (let [runtime (when (:ha-authority state)
                      (store/fresh-ha-local-watermark-snapshot state store))
            max-tx  (when (and runtime
                               (not probe?)
                               (instance? Store (:store state)))
                      (st/transaction-max-tx store))
            log     (if probe?
                      {:last-applied-lsn (or (:watermark-lsn runtime)
                                             (kv/txlog-last-applied-lsn store))}
                      (kv/txlog-watermarks store))]
        [log (:local-last-applied-lsn runtime) (:payload-lsn runtime)
         max-tx]))))

(defn ha-watermark
  [deps server skey {:keys [args writing?]}]
  (let [db-name   (nth args 0)
        kv-store  (kv-store deps server skey db-name writing?)
        db-state  (db-state deps server db-name)
        authority (:ha-authority db-state)
        probe?    (= :replication (nth args 1 nil))
        [txlog-watermarks runtime-lsn payload-lsn max-tx]
        (try
          (with-transient-runtime-store-retry
            #(local-ha-diagnostics db-state kv-store probe?))
          (catch Throwable e
            ;; Status is best effort. Peers must not use a cached position
            ;; as evidence of a readable replication source.
            (when (or probe? (not (transient-runtime-store-error? e)))
              (throw e))
            [nil (when authority (:ha-local-last-applied-lsn db-state))]))
        txlog-lsn (long (or (:last-applied-lsn txlog-watermarks) 0))
        watermark
        (cond-> {:last-applied-lsn (long (or runtime-lsn txlog-lsn))
                 :txlog-last-applied-lsn txlog-lsn
                 :ha-runtime? (boolean authority)
                 :ha-authority-owner-node-id (:ha-authority-owner-node-id
                                               db-state)
                 :ha-authority-term (:ha-authority-term db-state)}
          authority
          (merge (ctrl/node-role-status authority)
                 {:ha-local-last-applied-lsn runtime-lsn
                  :ha-local-payload-lsn payload-lsn
                  :ha-role (:ha-role db-state)})
          max-tx (assoc :ha-local-max-tx max-tx))]
    (write-result!
      deps skey
      (if probe?
        watermark
        (wire-safe-diagnostic
          (merge watermark (ha-watermark-details db-state)
                 (ha-rejoin-unconfirmed-local-tail db-state txlog-watermarks
                                                   txlog-lsn)))))))

(defn- run-kv-maintenance!
  [deps server skey db-name operation]
  (let [store ((:get-kv-store deps) server db-name)]
    (db-alter-permission!
      deps server skey db-name
      "Don't have permission to alter the database"
      (fn []
        (write-result! deps skey
                       (with-direct-db-transaction-slot
                         deps server db-name false #(operation store)))))))

(defn force-txlog-sync!
  [deps server skey {:keys [args]}]
  (run-kv-maintenance! deps server skey (nth args 0) kv/force-txlog-sync!))

(defn force-lmdb-sync!
  [deps server skey {:keys [args]}]
  (run-kv-maintenance! deps server skey (nth args 0) kv/force-lmdb-sync!))

(defn create-snapshot!
  [deps server skey {:keys [args]}]
  (run-kv-maintenance! deps server skey (nth args 0) kv/create-snapshot!))

(defn gc-txlog-segments!
  [deps server skey {:keys [args] :as message}]
  (let [db-name (nth args 0)
        retain-floor-lsn
        (nth args 1 nil)
        opts    (merge (when (map? retain-floor-lsn) retain-floor-lsn)
                       (nth args 2 {}))
        floor   (if (map? retain-floor-lsn) (:retain-floor-lsn retain-floor-lsn)
                  retain-floor-lsn)]
    (when-not (or (nil? (:dry-run? opts)) (boolean? (:dry-run? opts)))
      (raise "GC dry-run flag must be boolean" {:error :admin/invalid-options}))
    ((:with-maintenance-source deps)
     server db-name message
     (fn [catalog]
       (with-permission! deps server skey alter-act database-obj
                         (:db/id catalog)
         "Don't have permission to alter the database" (constantly true)))
     (fn [source]
       (let [kv-store (if (instance? Store source) (.-lmdb ^Store source)
                        source)]
         (write-result!
           deps skey
           (with-direct-db-transaction-slot
             deps server db-name false
             #(kv/gc-txlog-segments! kv-store floor opts))))))))

(defn- change-retention-floor!
  "Resolve the store inside each write attempt under runtime read access.
  Only replica updates can skip a busy writer or a transient store error."
  ([deps server skey db-name change]
   (change-retention-floor! deps server skey db-name nil change))
  ([deps server skey db-name replica-op change]
   (let [apply! #(change ((:get-kv-store deps) server db-name))
         run!   (fn []
                  (if replica-op
                    (with-transient-runtime-store-skip
                      db-name replica-op
                      #(with-best-effort-db-transaction-slot
                         deps server db-name apply!))
                    (with-direct-db-transaction-slot
                      deps server db-name false apply!)))]
     (db-alter-permission!
       deps server skey db-name
       "Don't have permission to alter the database"
       #(write-result! deps skey
                       (with-runtime-store-read-access
                         deps server db-name run!))))))

(defn txlog-update-snapshot-floor!
  [deps server skey {:keys [args]}]
  (let [snapshot-lsn (nth args 1)
        previous-lsn (nth args 2 nil)]
    (change-retention-floor!
      deps server skey (nth args 0)
      #(kv/txlog-update-snapshot-floor! % snapshot-lsn previous-lsn))))

(defn txlog-clear-snapshot-floor!
  [deps server skey {:keys [args]}]
  (change-retention-floor!
    deps server skey (nth args 0) kv/txlog-clear-snapshot-floor!))

(defn txlog-update-replica-floor!
  [deps server skey {:keys [args]}]
  (let [replica-id  (nth args 1)
        applied-lsn (nth args 2)]
    (change-retention-floor!
      deps server skey (nth args 0) :txlog-update-replica-floor!
      #(kv/txlog-update-replica-floor! % replica-id applied-lsn))))

(defn txlog-clear-replica-floor!
  [deps server skey {:keys [args]}]
  (let [replica-id (nth args 1)]
    (change-retention-floor!
      deps server skey (nth args 0) :txlog-clear-replica-floor!
      #(kv/txlog-clear-replica-floor! % replica-id))))

(defn txlog-pin-backup-floor!
  [deps server skey {:keys [args]}]
  (let [pin-id     (nth args 1)
        floor-lsn  (nth args 2)
        expires-ms (nth args 3 nil)]
    (change-retention-floor!
      deps server skey (nth args 0)
      #(kv/txlog-pin-backup-floor! % pin-id floor-lsn expires-ms))))

(defn txlog-unpin-backup-floor!
  [deps server skey {:keys [args]}]
  (let [pin-id (nth args 1)]
    (change-retention-floor!
      deps server skey (nth args 0) #(kv/txlog-unpin-backup-floor! % pin-id))))

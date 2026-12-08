;;
;; Copyright (c) Huahai Yang. All rights reserved.
;; The use and distribution terms for this software are covered by the
;; Eclipse Public License 2.0 (https://opensource.org/license/epl-2-0)
;; which can be found in the file LICENSE at the root of this distribution.
;; By using this software in any fashion, you are agreeing to be bound by
;; the terms of this license.
;; You must not remove this notice, or any other, from this software.
;;
(ns ^:no-doc datalevin.ha.control.state
  "Apply replicated lease and membership commands to the HA control state."
  (:require
   [datalevin.ha.lease :as lease]
   [datalevin.util :as u :refer [raise]]))

(defn blank-state
  []
  {:leases {}
   :membership-hash nil
   :voters []})

(defn require-non-blank-string!
  [x where]
  (when-not (u/non-blank-string? x)
    (raise "HA control value must be a non-blank string"
           {:error :ha/control-invalid-request
            :where where
            :value x})))

(defn require-positive-int!
  [x where]
  (when-not (u/positive-int? x)
    (raise "HA control value must be a positive integer"
           {:error :ha/control-invalid-request
            :where where
            :value x})))

(defn- require-integer!
  [x where]
  (when-not (integer? x)
    (raise "HA control value must be an integer"
             {:error :ha/control-invalid-request
              :where where
              :value x})))

(defn- validate-acquire-request!
  [{:keys [db-identity leader-node-id leader-endpoint lease-renew-ms
           lease-timeout-ms now-ms observed-version observed-lease]}]
  (require-non-blank-string! db-identity :db-identity)
  (require-positive-int! leader-node-id :leader-node-id)
  (require-non-blank-string! leader-endpoint :leader-endpoint)
  (require-positive-int! lease-renew-ms :lease-renew-ms)
  (require-positive-int! lease-timeout-ms :lease-timeout-ms)
  (require-integer! now-ms :now-ms)
  (when (some? observed-version)
    (when-not (u/non-negative-int? observed-version)
      (raise "HA observed-version must be a non-negative integer"
             {:error :ha/control-invalid-request
              :where :observed-version
              :value observed-version})))
  (when (and observed-lease
             (some? (:db-identity observed-lease))
             (not= db-identity (:db-identity observed-lease)))
    (raise "HA observed lease db-identity mismatch"
           {:error                :ha/control-invalid-request
            :where                :observed-lease
            :db-identity          db-identity
            :observed-db-identity (:db-identity observed-lease)})))

(defn- validate-renew-request!
  [{:keys [db-identity leader-node-id leader-endpoint term lease-renew-ms
           lease-timeout-ms now-ms]}]
  (require-non-blank-string! db-identity :db-identity)
  (require-positive-int! leader-node-id :leader-node-id)
  (require-non-blank-string! leader-endpoint :leader-endpoint)
  (require-positive-int! term :term)
  (require-positive-int! lease-renew-ms :lease-renew-ms)
  (require-positive-int! lease-timeout-ms :lease-timeout-ms)
  (require-integer! now-ms :now-ms))

(defn- validate-release-request!
  [{:keys [db-identity leader-node-id term]}]
  (require-non-blank-string! db-identity :db-identity)
  (require-positive-int! leader-node-id :leader-node-id)
  (require-positive-int! term :term))

(defn validate-clock-skew-budget!
  [clock-skew-budget-ms where]
  (when (some? clock-skew-budget-ms)
    (require-positive-int! clock-skew-budget-ms where))
  clock-skew-budget-ms)

(defn- authority-clock-skew-result
  [now-ms authority-now-ms clock-skew-budget-ms]
  (when (some? clock-skew-budget-ms)
    (let [authority-now-ms
          (do
            (require-integer! authority-now-ms
                              :authority-now-ms)
            (long authority-now-ms))
          clock-skew-budget-ms
          (long (validate-clock-skew-budget!
                  clock-skew-budget-ms
                  :clock-skew-budget-ms))
          clock-skew-ms
          (Math/abs (long (- (long now-ms) authority-now-ms)))]
      (when (> clock-skew-ms clock-skew-budget-ms)
        {:ok?                  false
         :reason               :clock-skew-exceeded
         :now-ms               (long now-ms)
         :authority-now-ms     authority-now-ms
         :clock-skew-ms        clock-skew-ms
         :clock-skew-budget-ms clock-skew-budget-ms}))))

(defn stamp-lease-command
  [cmd clock-skew-budget-ms now-ms]
  ;; For JRaft-backed authorities this timestamp must be fixed by the leader
  ;; before the command is appended to the replicated log. Restamping inside
  ;; FSM apply would make different peers derive different lease records based
  ;; on their local clocks. The tradeoff is intentionally conservative: the
  ;; effective lease duration is shortened by Raft commit latency.
  (cond-> cmd
    (contains? #{:try-acquire-lease :renew-lease} (:op cmd))
    (assoc :authority-now-ms (long (now-ms))
           :clock-skew-budget-ms
           (some-> clock-skew-budget-ms
                   (validate-clock-skew-budget! :clock-skew-budget-ms)
                   long))))

(defn- require-authority-now-ms
  [authority-now-ms]
  (require-integer! authority-now-ms :authority-now-ms)
  (long authority-now-ms))

(defn lease-entry
  [state db-identity]
  (let [entry   (get-in state [:leases db-identity])
        entry   (if (map? entry) entry {})
        lease   (:lease entry)
        version (long (or (:version entry) 0))
        term    (long (max 0
                           (long (or (:term entry) 0))
                           (long (lease/observed-term lease))))
        leader-last-applied-lsn
        (long (max 0
                   (long (or (:leader-last-applied-lsn entry) 0))
                   (long (or (:leader-last-applied-lsn lease) 0))))]
    {:lease lease
     :version version
     :term term
     :leader-last-applied-lsn leader-last-applied-lsn}))

(defn- lease-entry-record
  [lease version term leader-last-applied-lsn]
  {:lease lease
   :version (long version)
   :term (long (max 0 (long (or term 0))))
   :leader-last-applied-lsn
   (long (max 0 (long (or leader-last-applied-lsn 0))))})

(defn apply-try-acquire-transition
  [state {:keys [db-identity leader-node-id leader-endpoint
                 lease-renew-ms lease-timeout-ms
                 leader-last-applied-lsn now-ms
                 observed-version observed-lease]
          :as   req}
   authority-now-ms
   clock-skew-budget-ms]
  (validate-acquire-request! req)
  (let [authority-now-ms (require-authority-now-ms authority-now-ms)
        skew-result      (authority-clock-skew-result
                           now-ms authority-now-ms clock-skew-budget-ms)
        effective-now-ms authority-now-ms
        {lease                         :lease
         version                       :version
         entry-term                    :term
         entry-leader-last-applied-lsn :leader-last-applied-lsn}
        (lease-entry state db-identity)
        observed-version (long (or observed-version 0))
        current-version  (long version)]
    (cond
      skew-result
      {:state  state
       :result (assoc skew-result
                      :authority-now-ms authority-now-ms
                      :lease lease
                      :version current-version)}

      (not= observed-version current-version)
      {:state  state
       :result {:ok?              false
                :reason           :cas-mismatch
                :authority-now-ms authority-now-ms
                :lease            lease
                :version          current-version}}

      (and (some? observed-lease)
           (not= observed-lease lease))
      {:state  state
       :result {:ok?              false
                :reason           :observed-lease-mismatch
                :authority-now-ms authority-now-ms
                :lease            lease
                :version          current-version}}

      (and lease
           (not= db-identity (:db-identity lease)))
      {:state  state
       :result {:ok?              false
                :reason           :db-identity-mismatch
                :authority-now-ms authority-now-ms
                :lease            lease
                :version          current-version}}

      (and lease
           (not (lease/lease-expired? lease effective-now-ms)))
      {:state  state
       :result {:ok?              false
                :reason           :lease-not-expired
                :authority-now-ms authority-now-ms
                :lease            lease
                :version          current-version}}

      (< (long (or leader-last-applied-lsn 0))
         (long entry-leader-last-applied-lsn))
      {:state  state
       :result {:ok?              false
                :reason           :leader-last-applied-lsn-regressed
                :authority-now-ms authority-now-ms
                :lease            lease
                :version          current-version
                :leader-last-applied-lsn
                (long (or leader-last-applied-lsn 0))
                :authority-leader-last-applied-lsn
                (long entry-leader-last-applied-lsn)}}

      :else
      (let [observed    (or observed-lease lease)
            new-term    (u/long-inc
                          (long (max (long (lease/observed-term observed))
                                     (long entry-term))))
            new-lsn     (long (or leader-last-applied-lsn 0))
            new-lease   (lease/new-lease-record
                          {:db-identity             db-identity
                           :leader-node-id          leader-node-id
                           :leader-endpoint         leader-endpoint
                           :term                    new-term
                           :lease-renew-ms          lease-renew-ms
                           :lease-timeout-ms        lease-timeout-ms
                           :now-ms                  effective-now-ms
                           :leader-last-applied-lsn new-lsn})
            new-version (inc current-version)]
        {:state  (assoc-in state [:leases db-identity]
                           (lease-entry-record new-lease
                                               new-version
                                               new-term
                                               new-lsn))
         :result {:ok?              true
                  :lease            new-lease
                  :version          new-version
                  :term             new-term
                  :authority-now-ms authority-now-ms}}))))

(defn- monotonic-leader-last-applied-lsn
  [entry leader-last-applied-lsn]
  (long (max 0
             (long (or (:leader-last-applied-lsn entry) 0))
             (long (or leader-last-applied-lsn 0)))))

(defn apply-renew-transition
  [state {:keys [db-identity leader-node-id leader-endpoint
                 term lease-renew-ms lease-timeout-ms
                 leader-last-applied-lsn now-ms]
          :as   req}
   authority-now-ms
   clock-skew-budget-ms]
  (validate-renew-request! req)
  (let [authority-now-ms (require-authority-now-ms authority-now-ms)
        skew-result      (authority-clock-skew-result
                           now-ms authority-now-ms clock-skew-budget-ms)
        effective-now-ms authority-now-ms
        {:keys [lease version] :as entry}
        (lease-entry state db-identity)
        current-version  (long version)]
    (cond
      skew-result
      {:state  state
       :result (assoc skew-result
                      :authority-now-ms authority-now-ms
                      :lease lease
                      :version current-version)}

      (nil? lease)
      {:state  state
       :result {:ok?              false
                :reason           :missing-lease
                :authority-now-ms authority-now-ms
                :version          current-version}}

      (not= db-identity (:db-identity lease))
      {:state  state
       :result {:ok?              false
                :reason           :db-identity-mismatch
                :authority-now-ms authority-now-ms
                :lease            lease
                :version          current-version}}

      (lease/lease-expired? lease effective-now-ms)
      {:state  state
       :result {:ok?              false
                :reason           :lease-expired
                :authority-now-ms authority-now-ms
                :lease            lease
                :version          current-version}}

      (not= leader-node-id (:leader-node-id lease))
      {:state  state
       :result {:ok?              false
                :reason           :owner-mismatch
                :authority-now-ms authority-now-ms
                :lease            lease
                :version          current-version}}

      (not= term (:term lease))
      {:state  state
       :result {:ok?              false
                :reason           :term-mismatch
                :authority-now-ms authority-now-ms
                :lease            lease
                :version          current-version}}

      :else
      (let [leader-last-applied-lsn
            (monotonic-leader-last-applied-lsn
              entry
              leader-last-applied-lsn)
            new-lease   (lease/new-lease-record
                          {:db-identity             db-identity
                           :leader-node-id          leader-node-id
                           :leader-endpoint         leader-endpoint
                           :term                    term
                           :lease-renew-ms          lease-renew-ms
                           :lease-timeout-ms        lease-timeout-ms
                           :now-ms                  effective-now-ms
                           :leader-last-applied-lsn leader-last-applied-lsn})
            new-version (inc current-version)]
        {:state  (assoc-in state [:leases db-identity]
                           (lease-entry-record new-lease
                                               new-version
                                               (max (long (:term entry))
                                                    (long term))
                                               leader-last-applied-lsn))
         :result {:ok?              true
                  :lease            new-lease
                  :version          new-version
                  :term             term
                  :authority-now-ms authority-now-ms}}))))

(defn apply-release-transition
  [state {:keys [db-identity leader-node-id term] :as req}]
  (validate-release-request! req)
  (let [{:keys [lease version] :as entry} (lease-entry state db-identity)
        current-version                   (long version)]
    (cond
      (nil? lease)
      {:state state
       :result {:ok? true
                :released? false
                :reason :missing-lease
                :version current-version}}

      (not= db-identity (:db-identity lease))
      {:state state
       :result {:ok? false
                :reason :db-identity-mismatch
                :lease lease
                :version current-version}}

      (not= leader-node-id (:leader-node-id lease))
      {:state state
       :result {:ok? false
                :reason :owner-mismatch
                :lease lease
                :version current-version}}

      (not= term (:term lease))
      {:state state
       :result {:ok? false
                :reason :term-mismatch
                :lease lease
                :version current-version}}

      :else
      (let [new-version   (inc current-version)
            retained-term (long (max (long (:term entry))
                                     (long (lease/observed-term lease))
                                     (long term)))
            retained-lsn  (max (long (:leader-last-applied-lsn entry))
                               (long (or (:leader-last-applied-lsn lease) 0)))]
        {:state (assoc-in state [:leases db-identity]
                          (lease-entry-record nil
                                              new-version
                                              retained-term
                                              retained-lsn))
         :result {:ok? true
                  :released? true
                  :lease nil
                  :version new-version}}))))

(defn- apply-init-membership-hash-transition
  [state membership-hash]
  (require-non-blank-string! membership-hash :membership-hash)
  (let [existing (:membership-hash state)]
    (cond
      (nil? existing)
      {:state (assoc state :membership-hash membership-hash)
       :result {:ok? true
                :initialized? true
                :membership-hash membership-hash}}

      (= existing membership-hash)
      {:state state
       :result {:ok? true
                :initialized? false
                :membership-hash existing}}

      :else
      {:state state
       :result {:ok? false
                :reason :membership-hash-mismatch
                :membership-hash existing
                :expected membership-hash}})))

(defn- apply-update-membership-hash-transition
  [state {:keys [expected-membership-hash membership-hash clear-leases?]}]
  (require-non-blank-string! membership-hash :membership-hash)
  (let [existing      (:membership-hash state)
        clear-leases? (not (false? clear-leases?))]
    (cond
      (= existing membership-hash)
      {:state  state
       :result {:ok?                      true
                :updated?                 false
                :idempotent?              true
                :membership-hash          existing
                :previous-membership-hash existing
                :cleared-leases           0}}

      (nil? existing)
      {:state  state
       :result {:ok?             false
                :reason          :membership-hash-uninitialized
                :membership-hash nil
                :expected        expected-membership-hash}}

      (not (u/non-blank-string? expected-membership-hash))
      {:state  state
       :result {:ok?             false
                :reason          :missing-expected-membership-hash
                :membership-hash existing
                :expected        expected-membership-hash}}

      (not= existing expected-membership-hash)
      {:state  state
       :result {:ok?             false
                :reason          :membership-hash-mismatch
                :membership-hash existing
                :expected        expected-membership-hash}}

      :else
      (let [lease-count (count (:leases state))]
        {:state  (cond-> (assoc state :membership-hash membership-hash)
                   clear-leases? (assoc :leases {}))
         :result {:ok?                      true
                  :updated?                 true
                  :membership-hash          membership-hash
                  :previous-membership-hash existing
                  :cleared-leases           (if clear-leases? lease-count
                                              0)}}))))

(defn- apply-read-state-transition
  [state db-identity now-ms]
  (let [{:keys [lease version]} (lease-entry state db-identity)]
    {:state state
     :result {:lease lease
              :version version
              :authority-now-ms (long (now-ms))
              :membership-hash (:membership-hash state)
              :voters (:voters state)}}))

(defn- attach-state-snapshot-to-result
  [{:keys [state result] :as transition}]
  (if (map? result)
    (assoc transition
           :result (assoc result
                          :membership-hash (:membership-hash state)
                          :voters (:voters state)))
    transition))

(defn apply-state-command
  [state {:keys [op authority-now-ms clock-skew-budget-ms] :as cmd} now-ms]
  ;; Lease transitions consume the leader-stamped :authority-now-ms carried in
  ;; the replicated command so every peer applies the same authoritative lease
  ;; state. This is why the lease start time cannot be moved to local FSM apply.
  (case op
    :try-acquire-lease
    (attach-state-snapshot-to-result
      (apply-try-acquire-transition
        state (:req cmd) authority-now-ms clock-skew-budget-ms))
    :renew-lease
    (attach-state-snapshot-to-result
      (apply-renew-transition
        state (:req cmd) authority-now-ms clock-skew-budget-ms))
    :release-lease
    (attach-state-snapshot-to-result
      (apply-release-transition state (:req cmd)))
    :init-membership-hash
    (apply-init-membership-hash-transition state (:membership-hash cmd))
    :update-membership-hash
    (apply-update-membership-hash-transition state (:req cmd))
    :read-state (apply-read-state-transition state (:db-identity cmd) now-ms)
    (raise "Unsupported HA control command"
           {:error   :ha/control-invalid-command
            :command cmd})))

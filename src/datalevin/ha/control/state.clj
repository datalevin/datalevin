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
   [datalevin.ha.util :as hu]
   [datalevin.util :as u :refer [raise]]))

(defn blank-state
  []
  {:leases {}
   :membership-hash nil
   :voters []})

(defn require-non-blank-string!
  [x where]
  (hu/require-non-blank-string!
    x where :ha/control-invalid-request "HA control value"))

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

(defn stamp-lease-command
  [cmd clock-skew-budget-ms now-ms]
  ;; For JRaft-backed authorities this timestamp must be fixed by the leader
  ;; before the command is appended to the replicated log. Restamping inside
  ;; FSM apply would make different peers derive different lease records based
  ;; on their local clocks. The tradeoff is intentionally conservative: the
  ;; effective lease duration is shortened by Raft commit latency.
  (case (:op cmd)
    (:try-acquire-lease :renew-lease)
    (assoc cmd :authority-now-ms (long (now-ms))
           :clock-skew-budget-ms
           (some-> clock-skew-budget-ms
                   (validate-clock-skew-budget! :clock-skew-budget-ms)
                   long))
    :release-lease (assoc cmd :authority-now-ms (long (now-ms)))
    cmd))

(defn- require-authority-now-ms
  [authority-now-ms]
  (require-integer! authority-now-ms :authority-now-ms)
  (long authority-now-ms))

(defn lease-entry
  "Normalize the retained term and LSN against the current lease so both
  survive a release, including for entries written without those fields."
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

(defn- lease-rejector
  [state {:keys [lease version]} authority-now-ms]
  (fn reject
    ([reason] (reject reason nil))
    ([reason details]
     {:state  state
      :result (merge {:ok?              false
                      :reason           reason
                      :authority-now-ms authority-now-ms
                      :lease            lease
                      :version          version}
                     details)})))

(defn- clock-skew-rejection
  [reject now-ms authority-now-ms clock-skew-budget-ms]
  (when (some? clock-skew-budget-ms)
    (let [budget (long (validate-clock-skew-budget!
                         clock-skew-budget-ms :clock-skew-budget-ms))
          skew   (Math/abs (- (long now-ms) (long authority-now-ms)))]
      (when (> skew budget)
        (reject :clock-skew-exceeded
                {:now-ms               (long now-ms)
                 :clock-skew-ms        skew
                 :clock-skew-budget-ms budget})))))

(defn- db-identity-mismatch?
  [lease db-identity]
  (and lease
       (not= db-identity (:db-identity lease))))

(defn- ownership-error
  [lease {:keys [leader-node-id term]}]
  (cond
    (not= leader-node-id (:leader-node-id lease)) :owner-mismatch
    (not= term (:term lease))                     :term-mismatch))

(defn- grant-lease
  [state req entry authority-now-ms term lsn]
  (let [lease   (lease/new-lease-record
                  (assoc req :term term
                         :now-ms authority-now-ms
                         :leader-last-applied-lsn lsn))
        version (inc (long (:version entry)))
        updated {:lease                   lease
                 :version                 version
                 :term                    (max (long (:term entry)) (long term))
                 :leader-last-applied-lsn lsn}]
    {:state  (assoc-in state [:leases (:db-identity req)] updated)
     :result {:ok?              true
              :lease            lease
              :version          version
              :term             term
              :authority-now-ms authority-now-ms}}))

(defn apply-try-acquire-transition
  [state {:keys [db-identity now-ms observed-version observed-lease
                 leader-last-applied-lsn]
          :as req}
   authority-now-ms clock-skew-budget-ms]
  (validate-acquire-request! req)
  (let [authority-now-ms (require-authority-now-ms authority-now-ms)
        {:keys [lease version] :as entry}
        (lease-entry state db-identity)
        reject (lease-rejector state entry authority-now-ms)]
    (or
      (clock-skew-rejection reject now-ms authority-now-ms clock-skew-budget-ms)
      (cond
        (not= (long (or observed-version 0)) (long version))
        (reject :cas-mismatch)

        (and (some? observed-lease)
             (not= observed-lease lease))
        (reject :observed-lease-mismatch)

        (db-identity-mismatch? lease db-identity)
        (reject :db-identity-mismatch)

        (not (lease/lease-expired? lease authority-now-ms))
        (reject :lease-not-expired)

        :else
        (let [lsn   (long (or leader-last-applied-lsn 0))
              floor (long (:leader-last-applied-lsn entry))]
          (if (< lsn floor)
            (reject :leader-last-applied-lsn-regressed
                    {:leader-last-applied-lsn           lsn
                     :authority-leader-last-applied-lsn floor})
            (grant-lease state req entry authority-now-ms
                         (u/long-inc (long (:term entry))) lsn)))))))

(defn apply-renew-transition
  [state {:keys [db-identity now-ms term leader-last-applied-lsn] :as req}
   authority-now-ms clock-skew-budget-ms]
  (validate-renew-request! req)
  (let [authority-now-ms (require-authority-now-ms authority-now-ms)
        {:keys [lease] :as entry}
        (lease-entry state db-identity)
        reject   (lease-rejector state entry authority-now-ms)
        mismatch (ownership-error lease req)]
    (or
      (clock-skew-rejection reject now-ms authority-now-ms clock-skew-budget-ms)
      (cond
        (nil? lease) (reject :missing-lease)

        (db-identity-mismatch? lease db-identity)
        (reject :db-identity-mismatch)

        (lease/lease-expired? lease authority-now-ms)
        (reject :lease-expired)

        mismatch (reject mismatch)

        :else
        (grant-lease state req entry authority-now-ms term
                     (max (long (:leader-last-applied-lsn entry))
                          (long (or leader-last-applied-lsn 0))))))))

(defn apply-release-transition
  ([state req] (apply-release-transition state req nil))
  ([state {:keys [db-identity] :as req} authority-now-ms]
   (validate-release-request! req)
   ;; Older replicated releases have no timestamp. Never sample a peer's clock.
   (let [authority-now-ms (some-> authority-now-ms require-authority-now-ms)
         {:keys [lease version] :as entry}
         (lease-entry state db-identity)
         reject   (lease-rejector state entry authority-now-ms)
         mismatch (ownership-error lease req)]
     (cond
       (nil? lease)
       {:state  state
        :result {:ok?              true
                 :released?        false
                 :reason           :missing-lease
                 :authority-now-ms authority-now-ms
                 :lease            nil
                 :version          version}}

       (db-identity-mismatch? lease db-identity)
       (reject :db-identity-mismatch)

       mismatch (reject mismatch)

       :else
       (let [version (inc (long version))
             updated (assoc entry :lease nil :version version)]
         {:state  (assoc-in state [:leases db-identity] updated)
          :result {:ok?              true
                   :released?        true
                   :authority-now-ms authority-now-ms
                   :lease            nil
                   :version          version}})))))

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
      (apply-release-transition state (:req cmd) authority-now-ms))
    :init-membership-hash
    (apply-init-membership-hash-transition state (:membership-hash cmd))
    :update-membership-hash
    (apply-update-membership-hash-transition state (:req cmd))
    :read-state (apply-read-state-transition state (:db-identity cmd) now-ms)
    (raise "Unsupported HA control command"
           {:error   :ha/control-invalid-command
            :command cmd})))

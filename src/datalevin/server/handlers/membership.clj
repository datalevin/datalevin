;;
;; Copyright (c) Huahai Yang. All rights reserved.
;; The use and distribution terms for this software are covered by the
;; Eclipse Public License 2.0 (https://opensource.org/license/epl-2.0)
;; which can be found in the file LICENSE at the root of this distribution.
;; By using this software in any fashion, you are agreeing to be bound by
;; the terms of this license.
;; You must not remove this notice, or any other, from this software.
;;
(ns ^:no-doc datalevin.server.handlers.membership
  "HA membership validation, reconfiguration, and rollback."
  (:require
   [datalevin.ha.control :as ctrl]
   [datalevin.interface :as i]
   [datalevin.server.api :refer [write-result!]]
   [datalevin.server.auth :refer [control-act server-obj]]
   [datalevin.server.handlers.common
    :refer [db-alter-permission! db-state dt-store wire-safe-diagnostic
            with-direct-db-transaction-slot with-permission!]]
   [datalevin.util :as u :refer [raise]]
   [datalevin.validate :as vld]
   [taoensso.timbre :as log]))

(def ^:private ha-membership-update-spec-keys
  #{:ha-members
    :ha-control-plane
    :ha-control-plane-voters
    :expected-membership-hash
    :clear-leases?
    :replace-voters?
    :timeout-ms})

(defn- merge-ha-control-plane-opts
  [base overlay]
  (let [base    (or base {})
        overlay (or overlay {})]
    (cond-> (merge base overlay)
      (or (contains? base :ha-control-plane)
          (contains? overlay :ha-control-plane))
      (assoc :ha-control-plane
             (merge (:ha-control-plane base)
                    (:ha-control-plane overlay))))))

(defn- validate-ha-membership-update-spec!
  [spec]
  (when-not (map? spec)
    (raise "HA membership update expects a map"
             {:error :ha/membership-update-invalid-request
              :spec spec}))
  (when-let [unknown (seq (remove ha-membership-update-spec-keys (keys spec)))]
    (raise "HA membership update contains unknown keys"
             {:error :ha/membership-update-invalid-request
              :unknown-keys (vec unknown)}))
  (when (and (contains? spec :ha-control-plane)
             (not (map? (:ha-control-plane spec))))
    (raise "HA membership update :ha-control-plane expects a map"
             {:error :ha/membership-update-invalid-request
              :ha-control-plane (:ha-control-plane spec)}))
  (when-let [extra-cp-keys
             (seq (remove #{:voters}
                          (keys (:ha-control-plane spec))))]
    (raise "HA membership update can only change :ha-control-plane :voters"
             {:error :ha/membership-update-invalid-request
              :unsupported-control-plane-keys (vec extra-cp-keys)}))
  spec)

(defn- ha-update-voters
  [old-control-plane spec]
  (cond
    (contains? spec :ha-control-plane-voters)
    (:ha-control-plane-voters spec)

    (contains? (:ha-control-plane spec) :voters)
    (get-in spec [:ha-control-plane :voters])

    :else
    (:voters old-control-plane)))

(defn- persistable-ha-control-plane
  [cp]
  (apply dissoc cp [:local-peer-id :raft-dir]))

(defn- ha-voter-peer-ids
  [voters]
  (mapv :peer-id voters))

(defn- same-peer-ids?
  [a b]
  (= (vec (sort a))
     (vec (sort b))))

(defn- rollback-ha-membership-local-opts!
  [store old-kvs]
  (try
    (i/assoc-opts store old-kvs)
    (catch Throwable e
      (log/error e "Failed to roll back local HA membership options"))))

(defn- ha-membership-update-plan
  [deps store db-state spec]
  (let [old-opts        (i/opts store)
        runtime-opts    ((:current-runtime-opts deps) db-state)
        base-opts       (merge-ha-control-plane-opts old-opts runtime-opts)
        old-control     (:ha-control-plane old-opts)
        runtime-control (:ha-control-plane base-opts)
        new-members     (if (contains? spec :ha-members)
                          (:ha-members spec)
                          (:ha-members old-opts))
        new-voters      (ha-update-voters old-control spec)
        validation-cp   (assoc runtime-control :voters new-voters)
        persist-cp      (persistable-ha-control-plane
                         (assoc old-control :voters new-voters))
        validation-opts (-> base-opts
                            (assoc :ha-members new-members
                                   :ha-control-plane validation-cp)
                            (dissoc :ha-membership-hash))
        new-hash        (vld/derive-ha-membership-hash validation-opts)
        validation-opts (assoc validation-opts
                               :ha-membership-hash new-hash)
        persist-kvs     {:ha-members new-members
                         :ha-control-plane persist-cp
                         :ha-membership-hash new-hash}
        old-kvs         {:ha-members (:ha-members old-opts)
                         :ha-control-plane old-control
                         :ha-membership-hash
                         (:ha-membership-hash old-opts)}]
    (vld/validate-ha-store-opts validation-opts)
    {:old-opts old-opts
     :old-kvs old-kvs
     :persist-kvs persist-kvs
     :runtime-opts validation-opts
     :membership-hash new-hash
     :voter-peer-ids (ha-voter-peer-ids new-voters)}))

(defn ha-update-membership!
  [deps server skey {:keys [args writing?]}]
  (let [db-name (u/lisp-case (nth args 0 nil))
        spec    (validate-ha-membership-update-spec! (nth args 1))]
    (when writing?
      (raise "HA membership update must be issued outside with-transaction"
               {:error :ha/membership-update-invalid-request
                :db-name db-name}))
    (db-alter-permission!
     deps server skey db-name
     "Don't have permission to alter the database"
     (fn []
       (with-permission!
         deps server skey control-act server-obj nil
         "Server control permission is required to update HA membership"
         (fn []
           (with-direct-db-transaction-slot
             deps server db-name false
             (fn []
               (let [store     (dt-store deps server skey db-name false)
                     db-state  (db-state deps server db-name)
                     authority (:ha-authority db-state)]
                 (when-not authority
                   (raise "Database is not running consensus HA"
                            {:error :ha/not-enabled
                             :db-name db-name}))
                 (let [{:keys [old-kvs persist-kvs runtime-opts
                               membership-hash voter-peer-ids]}
                       (ha-membership-update-plan deps store db-state spec)
                       current-hash  (ctrl/read-membership-hash authority)
                       expected-hash (or (:expected-membership-hash spec)
                                         current-hash)]
                   (when-not (= current-hash expected-hash)
                     (raise "HA membership update expected hash does not "
                            "match authority"
                              {:error :ha/membership-hash-mismatch
                               :db-name db-name
                               :expected expected-hash
                               :membership-hash current-hash
                               :requested-membership-hash membership-hash}))
                   (let [replace-voters? (not (false? (:replace-voters? spec)))
                         current-voters  (ctrl/read-voters authority)
                         voters-changed? (not (same-peer-ids?
                                               current-voters
                                               voter-peer-ids))]
                     (i/assoc-opts store persist-kvs)
                     (let [voters-result
                           (try
                             (when (and replace-voters?
                                        voters-changed?)
                               (ctrl/replace-voters!
                                authority
                                (vec voter-peer-ids)))
                             (catch Throwable t
                               (rollback-ha-membership-local-opts!
                                store old-kvs)
                               (throw t)))
                           update-result
                           (try
                             (ctrl/update-membership-hash!
                              authority
                              {:expected-membership-hash expected-hash
                               :membership-hash membership-hash
                               :clear-leases? (not (false?
                                                    (:clear-leases? spec)))
                               :timeout-ms (:timeout-ms spec)})
                             (catch Throwable t
                               (rollback-ha-membership-local-opts!
                                store old-kvs)
                               (throw t)))]
                       (when-not (:ok? update-result)
                         (rollback-ha-membership-local-opts! store old-kvs)
                         (raise "HA membership update was rejected by the "
                                "control plane"
                                  {:error :ha/membership-update-rejected
                                   :db-name db-name
                                   :result update-result}))
                       ((:add-store deps) server db-name store true
                                          runtime-opts)
                       (write-result!
                        deps
                        skey
                        (wire-safe-diagnostic
                         (cond-> {:ok? true
                                  :db-name db-name
                                  :membership-hash membership-hash
                                  :previous-membership-hash
                                  (:previous-membership-hash update-result)
                                  :cleared-leases
                                  (:cleared-leases update-result)
                                  :voters voter-peer-ids
                                  :voters-changed? voters-changed?
                                  :membership-updated?
                                  (:updated? update-result)}
                           voters-result
                           (assoc :voter-update voters-result))))))))))))))))

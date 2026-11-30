;;
;; Copyright (c) Huahai Yang. All rights reserved.
;; The use and distribution terms for this software are covered by the
;; Eclipse Public License 2.0 (https://opensource.org/license/epl-2-0)
;; which can be found in the file LICENSE at the root of this distribution.
;; By using this software in any fashion, you are agreeing to be bound by
;; the terms of this license.
;; You must not remove this notice, or any other, from this software.
;;
(ns ^:no-doc datalevin.ha.control.snapshot
  "Persist and restore the replicated HA control state in JRaft snapshots."
  (:require
   [datalevin.bits :as b]
   [datalevin.ha.control.raft :as raft]
   [datalevin.ha.control.state :as state]
   [datalevin.util :as u :refer [raise]])
  (:import
   [com.alipay.sofa.jraft.storage.snapshot SnapshotReader SnapshotWriter]
   [java.nio.file AtomicMoveNotSupportedException Files Paths
    StandardCopyOption]))

(def ^:private fsm-snapshot-file
  "Serialized FSM state filename inside a JRaft snapshot directory."
  "fsm-state.nippy")

(defn- normalize-snapshot-state!
  [state]
  (when-not (map? state)
    (raise "HA control snapshot payload must be a map"
           {:error :ha/control-invalid-snapshot-state
            :state state}))
  (let [leases          (:leases state)
        membership-hash (:membership-hash state)
        voters          (or (:voters state) [])]
    (when-not (map? leases)
      (raise "HA control snapshot :leases must be a map"
             {:error  :ha/control-invalid-snapshot-state
              :leases leases}))
    (when-not (or (nil? membership-hash)
                  (u/non-blank-string? membership-hash))
      (raise
        "HA control snapshot :membership-hash must be nil or non-blank string"
        {:error           :ha/control-invalid-snapshot-state
         :membership-hash membership-hash}))
    (when-not (vector? voters)
      (raise "HA control snapshot :voters must be a vector"
             {:error  :ha/control-invalid-snapshot-state
              :voters voters}))
    (let [leases   (into {}
                         (map (fn [[db-identity entry]]
                                [db-identity
                                 (state/lease-entry
                                   {:leases {db-identity entry}} db-identity)]))
                         leases)
          peer-ids (mapv (fn [idx peer-id]
                           (state/require-non-blank-string!
                             peer-id [:snapshot :voters idx :peer-id])
                           (raft/parse-peer-id!
                             peer-id [:snapshot :voters idx :peer-id])
                           peer-id)
                         (range (count voters))
                         voters)]
      (when (not= (count peer-ids) (count (distinct peer-ids)))
        (raise "HA control snapshot voter peer IDs must be unique"
               {:error  :ha/control-invalid-snapshot-state
                :voters voters}))
      {:leases          leases
       :membership-hash membership-hash
       :voters          (vec (sort peer-ids))})))

(defn atomic-move-replace-existing-paths!
  [from-path to-path]
  (Files/move from-path
              to-path
              ^"[Ljava.nio.file.CopyOption;"
              (into-array java.nio.file.CopyOption
                          [StandardCopyOption/REPLACE_EXISTING
                           StandardCopyOption/ATOMIC_MOVE])))

(defn move-replace-existing!
  [^String from ^String to move-paths!]
  (let [from-path (Paths/get from (make-array String 0))
        to-path   (Paths/get to (make-array String 0))]
    (try
      (move-paths! from-path to-path)
      (catch AtomicMoveNotSupportedException e
        (raise
          "HA control snapshot save requires atomic file replacement"
          e
          {:error :ha/control-snapshot-atomic-move-unsupported
           :from  from
           :to    to})))))

(defn- snapshot-state-file
  [snapshot-root]
  (raft/path-join snapshot-root fsm-snapshot-file))

(defn save-fsm-snapshot!
  [state-atom ^SnapshotWriter writer move-paths!]
  (let [snapshot-root (.getPath writer)
        snapshot-path (snapshot-state-file snapshot-root)
        tmp-path      (str snapshot-path ".tmp")
        state         (normalize-snapshot-state!
                        (merge (state/blank-state) @state-atom))]
    (u/create-dirs snapshot-root)
    (u/dump-bytes tmp-path ^bytes (b/serialize state))
    (move-replace-existing! tmp-path snapshot-path move-paths!)
    (when-not (.addFile writer fsm-snapshot-file)
      (raise "Failed to add HA control FSM snapshot file"
               {:error :ha/control-snapshot-save-failed
                :snapshot-file fsm-snapshot-file
                :snapshot-root snapshot-root}))))

(defn load-fsm-snapshot!
  [state-atom ^SnapshotReader reader]
  (let [snapshot-root (.getPath reader)
        files         (set (.listFiles reader))]
    (when-not (contains? files fsm-snapshot-file)
      (raise "HA control FSM snapshot file is missing"
               {:error :ha/control-snapshot-load-failed
                :snapshot-file fsm-snapshot-file
                :snapshot-root snapshot-root
                :files files}))
    (let [snapshot-path (snapshot-state-file snapshot-root)
          state         (-> (Files/readAllBytes
                            (Paths/get snapshot-path (make-array String 0)))
                            b/deserialize
                            normalize-snapshot-state!)]
      (reset! state-atom state)
      true)))

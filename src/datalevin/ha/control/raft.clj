;;
;; Copyright (c) Huahai Yang. All rights reserved.
;; The use and distribution terms for this software are covered by the
;; Eclipse Public License 2.0 (https://opensource.org/license/epl-2-0)
;; which can be found in the file LICENSE at the root of this distribution.
;; By using this software in any fashion, you are agreeing to be bound by
;; the terms of this license.
;; You must not remove this notice, or any other, from this software.
;;
(ns ^:no-doc datalevin.ha.control.raft
  "JRaft peer configuration, runtime inspection, and leadership management."
  (:require
   [clojure.string :as s]
   [datalevin.ha.control.state :as state]
   [datalevin.ha.util :as hu]
   [datalevin.util :as u :refer [raise]]
   [taoensso.timbre :as log])
  (:import
   [com.alipay.sofa.jraft JRaftUtils Node NodeManager RaftGroupService Status]
   [com.alipay.sofa.jraft.conf Configuration]
   [com.alipay.sofa.jraft.entity PeerId]
   [com.alipay.sofa.jraft.error RaftError]
   [com.alipay.sofa.jraft.option NodeOptions]
   [com.alipay.sofa.jraft.rpc RaftRpcServerFactory RpcClient RpcServer]
   [java.io File]
   [java.util.concurrent TimeUnit]))

(def ^:private max-read-index-attempt-timeout-ms 500)
(def max-command-attempt-timeout-ms 5000)

;; Avoid top-level RaftError enum singletons in the image heap during Graal
;; native-image analysis by comparing stable names/codes instead.
(def ^:private read-retryable-error-names
  #{"EAGAIN"
    "EBUSY"
    "EPERM"
    "ETIMEDOUT"
    "ERAFTTIMEDOUT"})
(def ^:private not-leader-error-names
  #{"EPERM"
    "EBUSY"
    "EAGAIN"})

(defn- raft-error-name
  [raft-error]
  (some-> raft-error str))

(defn- status-raft-error-name
  [^Status status]
  (raft-error-name (.getRaftError status)))

(defn- status-has-raft-error?
  [^Status status error-names]
  (contains? error-names
             (status-raft-error-name status)))

(defn not-leader-status?
  [^Status status]
  (status-has-raft-error? status not-leader-error-names))

(defn raft-error-code
  [error-name]
  (int (.getNumber (RaftError/valueOf error-name))))

(defn retryable-read-status?
  [^Status status]
  (let [message (some-> status .getErrorMsg)]
    (or (status-has-raft-error? status
                                read-retryable-error-names)
        ;; JRaft wraps asynchronous transport exceptions and send failures in
        ;; EINTERNAL. Retrying the read-index barrier can reconnect to a leader.
        (and (= "EINTERNAL" (status-raft-error-name status))
             (string? message)
             (or (s/starts-with? message "RPC exception:")
                 (s/starts-with? message "Fail to send a RPC request:")))
        (and (string? message)
             (or (s/includes? message "leader stepped down")
                 (s/includes?
                   message "leader has not committed any log entry at its term")
                 (s/includes?
                   message
                   (clojure.core/str
                     "current node's apply index between leader's commit "
                     "index over maxReadIndexLag")))))))

(defn read-index-attempt-timeout-ms
  [remaining]
  (long (max 1
             (min (long remaining)
                  (long max-read-index-attempt-timeout-ms)))))

(defn command-attempt-timeout-ms
  [remaining rpc-timeout-ms]
  (long (max 1
             (min (long remaining)
                  (long (or rpc-timeout-ms max-command-attempt-timeout-ms))
                  (long max-command-attempt-timeout-ms)))))

(defn running?
  [running-v]
  (true? @running-v))

(defn ensure-running!
  [running-v]
  (when-not (running? running-v)
    (raise "HA lease authority is not started"
             {:error :ha/control-not-started})))

(defn require-raft-dir!
  [raft-dir group-id local-peer-id]
  (when-not (u/non-blank-string? raft-dir)
    (raise
      "HA control-plane :raft-dir is required for :sofa-jraft; use a "
      "durable directory outside tmp"
      {:error         :ha/control-missing-raft-dir
       :group-id      group-id
       :local-peer-id local-peer-id
       :raft-dir      raft-dir}))
  raft-dir)

(defn path-join
  [^String root ^String child]
  (.getAbsolutePath (File. root child)))

(defn parse-peer-id!
  [peer-id where]
  (let [p (PeerId.)]
    (when-not (.parse p peer-id)
      (raise "Invalid HA control peer-id"
               {:error :ha/control-invalid-peer-id
                :where where
                :peer-id peer-id}))
    p))

(defn validated-peer-ids!
  [voters where]
  (when-not (vector? voters)
    (raise "HA control-plane voters must be a vector"
           {:error  :ha/control-invalid-voters
            :where  where
            :voters voters}))
  (when (empty? voters)
    (raise "HA control-plane voters cannot be empty"
           {:error  :ha/control-invalid-voters
            :where  where
            :voters voters}))
  (let [peer-ids
        (mapv
          (fn [idx v]
            (when-not (map? v)
              (raise "HA control-plane voter must be a map"
                     {:error :ha/control-invalid-voters
                      :where [where idx]
                      :voter v}))
            (let [peer-id (:peer-id v)]
              (state/require-non-blank-string! peer-id [where idx :peer-id])
              (parse-peer-id! peer-id [where idx :peer-id])
              peer-id))
          (range (count voters))
          voters)]
    (when (not= (count peer-ids) (count (distinct peer-ids)))
      (raise "HA control-plane voter peer IDs must be unique"
             {:error    :ha/control-invalid-voters
              :where    where
              :peer-ids peer-ids}))
    peer-ids))

(defn leader-peer-id
  [^Node node]
  (let [p (.getLeaderId node)]
    (when (and p
               (not (.isEmpty p)))
      p)))

(defn peer-id-string
  [^PeerId p]
    (when (and p
               (not (.isEmpty p)))
      (.toString p)))

(defn peer-ids->configuration
  [peer-ids where]
  (let [peers (mapv #(parse-peer-id! % where) peer-ids)]
    (doto (Configuration.)
      (.setPeers peers))))

(defn node-peer-ids
  [^Node node]
  (->> (.listPeers node)
       (map peer-id-string)
       (remove nil?)
       sort
       vec))

(defn- safe-node-value
  [f]
  (try
    (f)
    (catch Exception e
      {:error (ex-message e)
       :class (some-> e class .getName)})))

(defn configuration-peer-ids
  [^Configuration conf]
  (->> (.listPeers conf)
       (map peer-id-string)
       (remove nil?)
       sort
       vec))

(defn status-data
  [^Status status]
  {:code (.getCode status)
   :raft-error (some-> status .getRaftError str)
   :message (.getErrorMsg status)})

(defn running-node!
  [{:keys [node-v]}]
  (if-let [^Node node @node-v]
    node
    (raise "HA control-plane node is unavailable"
             {:error :ha/control-node-unavailable})))

(defn running-runtime!
  [{:keys [node-v rpc-client-v]}]
  (let [^Node node            @node-v
        ^RpcClient rpc-client @rpc-client-v]
    (when-not node
      (raise "HA control-plane node is unavailable"
               {:error :ha/control-node-unavailable}))
    (when-not rpc-client
      (raise "HA control-plane rpc client is unavailable"
               {:error :ha/control-rpc-unavailable}))
    {:node node
     :rpc-client rpc-client}))

(defn- stop-rpc-pools! [{:keys [raft-pool cli-pool]}]
  (hu/shutdown-ha-executor! raft-pool "Raft RPC executor" {})
  (hu/shutdown-ha-executor! cli-pool "CLI RPC executor" {}))

(defn new-raft-service
  "Retain the per-node executors that JRaft leaves running on shutdown."
  [group-id ^PeerId peer ^NodeOptions opts]
  (let [raft-size (.getRaftRpcThreadPoolSize opts)
        cli-size  (.getCliRpcThreadPoolSize opts)
        raft-pool (JRaftUtils/createExecutor "RAFT-RPC-executor-" raft-size)
        cli-pool  (JRaftUtils/createExecutor "CLI-RPC-executor-" cli-size)
        pools     {:raft-pool raft-pool :cli-pool cli-pool}]
    (try
      (let [server (RaftRpcServerFactory/createRaftRpcServer
                     (.getEndpoint peer) raft-pool cli-pool)]
        (assoc pools :service (RaftGroupService. group-id peer opts server)))
      (catch Throwable e
        (stop-rpc-pools! pools)
        (throw e)))))

(defn- stop-raft-node!
  [^RaftGroupService service]
  (if (.isStarted service)
    (try
      (.shutdown service)
      (catch Exception e
        (log/warn e "Failed to shutdown HA control raft service")))
    ;; JRaft initializes the node before binding its RPC listener. If binding
    ;; throws, service.shutdown is a no-op because started is still false.
    (do
      (when-let [^RpcServer rpc-server (.getRpcServer service)]
        ;; Bolt closes a listener whose startup failed; shutdown is not
        ;; idempotent on that closed instance.
        (when (.isStarted rpc-server)
          (try
            (.shutdown rpc-server)
            (catch Exception e
              (log/warn e "Failed to stop HA control rpc server")))))
      (when-let [^Node node (.getRaftNode service)]
        (try
          (.shutdown node)
          (catch Exception e
            (log/warn e "Failed to stop partially started HA control node"))))
      (.removeAddress (NodeManager/getInstance)
                      (.getEndpoint (.getServerId service)))))
  (try
    (.join service)
    (catch Exception e
      (log/warn e "Failed to join HA control raft service"))))

(defn shutdown-raft-service!
  "Stop the RPC listener and node before releasing their executors."
  [runtime]
  (try
    (stop-raft-node! (:service runtime))
    (finally (stop-rpc-pools! runtime))))

(defn- preferred-leader-peer
  [{:keys [voters fsm-state election-timeout-ms clock-skew-budget-ms]} now-ms]
  (let [active-leases (->> (:leases @fsm-state)
                           vals
                           (keep :lease)
                           (filter #(< (long now-ms)
                                       (long (:lease-until-ms %)))))
        owners        (set (map :leader-node-id active-leases))
        ;; Allow a transfer timeout and another election before lease expiry.
        margin        (+ (* 2 (long election-timeout-ms))
                  (long (or clock-skew-budget-ms 0)))]
    ;; A shared control group cannot follow conflicting data leaders.
    (when (and (= 1 (count owners))
               (every? #(< margin (- (long (:lease-until-ms %))
                                    (long now-ms)))
                       active-leases))
      (let [owner   (first owners)
            targets (filter #(and (= owner (:ha-node-id %))
                                  (true? (:promotable? %))) voters)]
        (when (= 1 (count targets))
          (parse-peer-id! (:peer-id (first targets)) :preferred-leader))))))

(defn align-leadership!
  [authority clock-ms]
  (let [{:keys [node-v running-v local-peer-id election-timeout-ms
                leadership-transfer-state]} authority]
    (when (and leadership-transfer-state
               (running? running-v))
      (try
        (when-let [^Node node @node-v]
          (when (.isLeader node)
            (locking leadership-transfer-state
              (let [previous-nanos (:attempt-nanos @leadership-transfer-state)
                    now-nanos      (when previous-nanos (System/nanoTime))
                    cooldown-nanos
                    (.toNanos TimeUnit/MILLISECONDS
                              (max 1000 (* 3 (long election-timeout-ms))))]
                (when (or (nil? previous-nanos)
                          (>= (- (long now-nanos) (long previous-nanos))
                              cooldown-nanos))
                  (let [now-ms (long (clock-ms))
                        ^PeerId target
                        (preferred-leader-peer authority now-ms)]
                    (when (and target
                               (not= target (parse-peer-id!
                                              local-peer-id :local-peer-id))
                               (some #(= target %) (.listPeers node))
                               (some #(= target %) (.listAlivePeers node)))
                      (let [attempt {:attempt-ms     now-ms
                                     :attempt-nanos  (or now-nanos
                                                         (System/nanoTime))
                                     :target-peer-id (peer-id-string target)}
                            result
                            (try
                              (let [^Status status
                                    (.transferLeadershipTo node target)]
                                (assoc attempt
                                       :accepted? (.isOk status)
                                       :status (status-data status)))
                              (catch Exception e
                                (assoc attempt :accepted? false
                                       :error (ex-message e))))]
                        (reset! leadership-transfer-state result)
                        (when (:accepted? result)
                          (log/info
                            "Aligning HA control leadership with data leader"
                            {:group-id       (:group-id authority)
                             :peer-id        local-peer-id
                             :target-peer-id (:target-peer-id result)}))
                        (dissoc result :attempt-nanos)))))))))
        (catch Exception e
          ;; Alignment must never turn successful maintenance into a failure.
          (log/debug e "Could not align HA control leadership"))))))

(defn node-role-status
  [^Node node]
  (try
    {:ha-control-node-leader? (when node (.isLeader node))
     :ha-control-node-state
     (when node
       (some-> (safe-node-value #(.getNodeState node)) str))}
    (catch Exception _
      {:ha-control-node-leader? nil :ha-control-node-state nil})))

(defn diagnostics
  [authority]
  (let [{:keys [group-id local-peer-id voters
                rpc-timeout-ms election-timeout-ms
                operation-timeout-ms clock-skew-budget-ms
                fsm-state node-v running-v leadership-transfer-state]}
        authority
        snapshot       @fsm-state
        ^Node node     @node-v
        leader-id      (when node
                         (safe-node-value
                           #(peer-id-string (leader-peer-id node))))
        peer-ids       (when node
                         (safe-node-value
                           #(node-peer-ids node)))
        alive-peer-ids (when node
                         (safe-node-value
                           #(->> (.listAlivePeers node)
                                 (map peer-id-string)
                                 (remove nil?)
                                 sort
                                 vec)))]
    {:backend                :sofa-jraft
     :group-id               group-id
     :local-peer-id          local-peer-id
     :running?               (running? running-v)
     :configured-voters      (mapv :peer-id voters)
     :rpc-timeout-ms         rpc-timeout-ms
     :election-timeout-ms    election-timeout-ms
     :operation-timeout-ms   operation-timeout-ms
     :clock-skew-budget-ms   clock-skew-budget-ms
     :fsm-voters             (:voters snapshot)
     :fsm-membership-hash    (:membership-hash snapshot)
     :fsm-lease-count        (count (:leases snapshot))
     :node-available?        (some? node)
     :node-leader?           (when node (.isLeader node))
     :node-state             (when node
                               (safe-node-value
                                 #(some-> (.getNodeState node) str)))
     :last-log-index         (when node
                               (safe-node-value #(.getLastLogIndex node)))
     :last-committed-index   (when node
                               (safe-node-value
                                 #(.getLastCommittedIndex node)))
     :last-applied-log-index (when node
                               (safe-node-value
                                 #(.getLastAppliedLogIndex node)))
     :leader-peer-id         leader-id
     :leadership-transfer    (some-> leadership-transfer-state deref
                                     (dissoc :attempt-nanos))
     :node-peer-ids          peer-ids
     :alive-peer-ids         alive-peer-ids}))

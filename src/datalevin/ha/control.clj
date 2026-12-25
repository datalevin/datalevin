;;
;; Copyright (c) Huahai Yang. All rights reserved.
;; The use and distribution terms for this software are covered by the
;; Eclipse Public License 2.0 (https://opensource.org/license/epl-2-0)
;; which can be found in the file LICENSE at the root of this distribution.
;; By using this software in any fashion, you are agreeing to be bound by
;; the terms of this license.
;; You must not remove this notice, or any other, from this software.
;;
(ns ^:no-doc datalevin.ha.control
  "Consensus control-plane lease authority."
  (:require
   [datalevin.inline :as inl]
   [datalevin.bits :as b]
   [datalevin.ha.control.forwarding :as forwarding]
   [datalevin.ha.control.raft :as raft]
   [datalevin.ha.control.snapshot :as snapshot]
   [datalevin.ha.control.state :as state]
   [datalevin.ha.lease :as lease]
   [datalevin.util :as u :refer [raise]]
   [taoensso.timbre :as log])
  (:import
   [com.alipay.sofa.jraft Closure Iterator Node RaftGroupService
    Status]
   [com.alipay.sofa.jraft.closure ReadIndexClosure]
   [com.alipay.sofa.jraft.conf Configuration]
   [com.alipay.sofa.jraft.core StateMachineAdapter]
   [com.alipay.sofa.jraft.entity PeerId Task]
   [com.alipay.sofa.jraft.option NodeOptions]
   [com.alipay.sofa.jraft.rpc RpcClient RpcRequests$ErrorResponse]
   [com.alipay.sofa.jraft.storage.snapshot SnapshotReader SnapshotWriter]
   [com.alipay.sofa.jraft.util RpcFactoryHelper]
   [datalevin.ha LMDBJRaftServiceFactory PrivateRaftTimerFactory]
   [java.nio ByteBuffer]))

(defprotocol ILeaseAuthority
  (start-authority! [this] "Start authority lifecycle resources.")
  (stop-authority! [this] "Stop authority lifecycle resources.")
  (read-lease [this db-identity]
    "Linearizable read of authoritative lease and version for db-identity.")
  (try-acquire-lease [this req]
    "CAS lease acquisition attempt using observed lease/version.")
  (renew-lease [this req]
    "Owner + term guarded lease renew.")
  (release-lease [this req]
    "Owner + term guarded lease release.")
  (read-membership-hash [this]
    "Read authoritative membership hash (nil when unset).")
  (init-membership-hash! [this membership-hash]
    "Initialize authoritative membership hash once, compare-only afterwards.")
  (update-membership-hash! [this req]
    "CAS-update authoritative membership hash for manual reconfiguration.")
  (read-voters [this]
    "Read authoritative control-plane voter peer IDs.")
  (replace-voters! [this voters]
    "Replace authoritative control-plane voters using a manual
  reconfiguration."))

(defn current-term
  "Helper read: current authoritative term for db-identity, defaulting to 0."
  [authority db-identity]
  (lease/observed-term (:lease (read-lease authority db-identity))))

(defn owner
  "Helper read: current authoritative owner node-id for db-identity."
  [authority db-identity]
  (:leader-node-id (:lease (read-lease authority db-identity))))

(defn lease-key
  "Canonical authoritative lease key."
  [group-id db-identity]
  (lease/lease-key group-id db-identity))

(defn membership-hash-key
  "Canonical authoritative membership-hash key."
  [group-id]
  (lease/membership-hash-key group-id))

(defn control-now-ms [] (System/currentTimeMillis))

(defn- lease-clock
  "Lease timestamps share the authority's clock. RPC deadlines stay live."
  [authority]
  (or (:now-ms-fn authority) control-now-ms))

(defn authoritative-command
  [authority cmd]
  (state/stamp-lease-command cmd (:clock-skew-budget-ms authority)
                             (lease-clock authority)))

(defn- apply-state-command
  [state cmd]
  (state/apply-state-command state cmd #(control-now-ms)))

(def ^:private default-rpc-timeout-ms 2000)
(def ^:private default-election-timeout-ms 3000)
(def ^:private default-operation-timeout-ms 5000)
(def ^:private default-snapshot-interval-secs 300)

(def ^:private initial-command-retry-delay-ms 20)

(defn- rpc-budget-ms
  ^long [remaining rpc-timeout-ms]
  (let [timeout (or rpc-timeout-ms raft/max-command-attempt-timeout-ms)]
    (max 1 (min (long remaining) (long timeout)))))

(defn- command-retry-delay-ms
  ^long [attempt remaining rpc-timeout-ms]
  (let [cap-ms (rpc-budget-ms remaining rpc-timeout-ms)]
    (loop [delay-ms (long initial-command-retry-delay-ms)
           attempt  (long attempt)]
      (if (or (<= attempt 0) (>= delay-ms cap-ms))
        (min delay-ms cap-ms)
        (recur (* 2 delay-ms) (dec attempt))))))

(defn- sleep-command-retry!
  [attempt remaining rpc-timeout-ms]
  (Thread/sleep
    (long (command-retry-delay-ms attempt remaining rpc-timeout-ms))))

(defn- command-operation-timeout-ms
  [operation-timeout-ms timeout-ms]
  (when (some? timeout-ms)
    (state/require-positive-int! timeout-ms :timeout-ms))
  (long (max 1
             (min (long operation-timeout-ms)
                  (long (or timeout-ms operation-timeout-ms))))))

(defn atomic-move-replace-existing-paths!
  [from-path to-path]
  (snapshot/atomic-move-replace-existing-paths! from-path to-path))

(defn- invoke-forward-request
  [^RpcClient rpc-client rpc-timeout-ms ^PeerId leader request
   invoke-timeout attempt]
  (forwarding/invoke-forward-request
    rpc-client rpc-timeout-ms leader request invoke-timeout attempt
    forwarding/invoke-forward-with-fresh-rpc-client))

(defrecord CommandClosure [result-v result-p]
  Closure
  (run [_ status]
    (deliver result-p
             {:status status
              :result @result-v})))

(defrecord StatusClosure [status-p]
  Closure
  (run [_ status]
    (deliver status-p status)))

(defn- run-command-closure!
  ([^CommandClosure done ^Status status]
   (.run done status))
  ([^CommandClosure done result ^Status status]
   (vreset! (:result-v done) result)
   (.run done status)))

(defn- fsm-apply-error-status
  [^Exception e]
  (Status.
   (raft/raft-error-code "ESTATEMACHINE")
   (str "HA FSM apply failed: "
        (.getMessage e))))

(defn- command->byte-buffer
  [cmd]
  (ByteBuffer/wrap ^bytes (b/serialize cmd)))

(defn- local-result
  [status success failure-error]
  (cond
    (= ::timeout status) {:ok? false :error :timeout}
    (nil? status)        {:ok? false :error :missing-status}
    (.isOk ^Status status) success
    :else
    {:ok?    false
     :error  (if (raft/not-leader-status? status) :not-leader failure-error)
     :status status}))

(defn- apply-local-command-once!
  [^Node node cmd timeout-ms]
  (let [result-p (promise)
        closure  (->CommandClosure (volatile! nil) result-p)
        task     (doto (Task.)
                   (.setData (command->byte-buffer cmd))
                   (.setDone closure))]
    (.apply node task)
    (let [{:keys [status result]}
          (deref result-p (long timeout-ms) {:status ::timeout})]
      (local-result status {:ok? true :result result} :apply-failed))))

(defn- change-peers-once!
  [^Node node peer-ids timeout-ms]
  (let [status-p (promise)
        closure  (->StatusClosure status-p)
        conf     (raft/peer-ids->configuration peer-ids
                                               :ha-control-plane-voters)]
    (.changePeers node conf closure)
    (local-result (deref status-p (long timeout-ms) ::timeout)
                  {:ok? true} :change-peers-failed)))

(defn- authority-fsm-snapshot
  [{:keys [fsm-state]}]
  (some-> fsm-state deref))

(declare authority-diagnostics submit-command!)

(defn linearizable-read-snapshot!
  "Return the FSM snapshot captured by a successful Raft read barrier."
  ([authority]
   (linearizable-read-snapshot! authority nil))
  ([authority timeout-ms]
   (let [timeout-ms (long (command-operation-timeout-ms
                            (:operation-timeout-ms authority)
                            timeout-ms))
         deadline   (long (unchecked-add (long (control-now-ms))
                                         timeout-ms))]
     (loop [attempt 0]
       (let [remaining  (if (zero? attempt)
                          timeout-ms
                          (unchecked-subtract deadline (long (control-now-ms))))
             ^Node node (raft/running-node! authority)]
         (if (<= remaining 0)
           (raise "HA control readIndex timed out"
                  {:error     :ha/control-timeout
                   :where     :read-index
                   :attempt   attempt
                   :leader?   (.isLeader node)
                   :authority (authority-diagnostics authority)})
           (let [status-p   (promise)
                 timeout-ms (raft/read-index-attempt-timeout-ms remaining)
                 invoked?
                 (try
                   (.readIndex node (byte-array 0)
                               (proxy [ReadIndexClosure] []
                                 (run
                                   ([^Status status]
                                    (deliver status-p
                                             {:status status
                                              :snapshot
                                              (authority-fsm-snapshot
                                                authority)}))
                                   ([^Status status _index _request-ctx]
                                    (deliver status-p
                                             {:status status
                                              :snapshot
                                              (authority-fsm-snapshot
                                                authority)})))))
                   true
                   (catch Exception e
                     (log/warn e "HA control readIndex invocation failed")
                     false))]
             (if-not invoked?
               (do (Thread/sleep 20)
                   (recur (inc attempt)))
               (let [result (deref status-p timeout-ms ::timeout)
                     status (:status result)]
                 (cond
                   (= ::timeout result)
                   (do (Thread/sleep 20)
                       (recur (inc attempt)))

                   (.isOk ^Status status)
                   (:snapshot result)

                   (raft/retryable-read-status? ^Status status)
                   (do (Thread/sleep 20)
                       (recur (inc attempt)))

                   :else
                   (raise "HA control readIndex failed"
                          {:error     :ha/control-read-failed
                           :status    (raft/status-data ^Status status)
                           :authority (authority-diagnostics
                                        authority)})))))))))))

(defn await-read-state-barrier!
  ([authority]
   (linearizable-read-snapshot! authority))
  ([authority timeout-ms]
   (linearizable-read-snapshot! authority timeout-ms)))

(defn submit-read-state-command!
  [authority db-identity]
  (submit-command! authority {:op :read-state
                              :db-identity db-identity}))

(defn- forward-request-processor
  [authority]
  (forwarding/forward-request-processor
    authority authoritative-command apply-local-command-once!
    change-peers-once!))

(defn- forward-once!
  "Return a successful reply or nil to retry with the current leader."
  [rpc-client rpc-timeout-ms leader payload budget-ms attempt timeout-error]
  (let [request  (forwarding/control-message
                   forwarding/forward-request-code
                   (assoc payload :tag forwarding/forward-request-tag))
        response (invoke-forward-request rpc-client rpc-timeout-ms leader
                                         request budget-ms attempt)]
    ;; Transport failures and unrelated responses have no usable reply.
    (when (and (instance? RpcRequests$ErrorResponse response)
               (= forwarding/forward-response-code
                  (.getErrorCode ^RpcRequests$ErrorResponse response)))
      (let [reply (try
                    (forwarding/control-payload response)
                    (catch Exception e
                      (log/warn e "HA control payload decode failed")
                      {:ok? false :error :payload-decode-failed}))
            error (:error reply)]
        (cond
          (:ok? reply) reply
          (or (#{:not-leader :node-unavailable} error)
              (= timeout-error error)) nil
          :else
          (raise "HA control forward response failed"
                 {:error   :ha/control-forward-failed
                  :attempt attempt
                  :payload reply}))))))

(defn- submit-operation!
  "Resolve leadership anew on each attempt under one operation deadline.
  Keep the success envelope intact since a command result may be nil."
  [{:keys [rpc-timeout-ms] :as authority}
   {:keys [timeout-ms payload forward-timeout-error apply-local!
           on-timeout on-local-failure]}
   sleep-retry!]
  (let [deadline (+ (long (control-now-ms)) (long timeout-ms))]
    (loop [attempt   0
           remaining (long timeout-ms)]
      (when (<= remaining 0)
        (on-timeout attempt))
      (let [{:keys [^Node node rpc-client]} (raft/running-runtime! authority)
            reply
            (if (.isLeader node)
              (let [budget (raft/command-attempt-timeout-ms remaining
                                                            rpc-timeout-ms)
                    local  (apply-local! node budget)]
                (cond
                  (:ok? local) local
                  (#{:not-leader :timeout} (:error local)) nil
                  :else (on-local-failure attempt
                                          (some-> (:status local)
                                                  raft/status-data))))
              (when-let [leader (raft/leader-peer-id node)]
                (forward-once! rpc-client rpc-timeout-ms leader payload
                               (rpc-budget-ms remaining rpc-timeout-ms)
                               attempt forward-timeout-error)))]
        (if reply
          reply
          (let [left (- deadline (long (control-now-ms)))]
            (when (pos? left)
              (sleep-retry! attempt left rpc-timeout-ms))
            (recur (inc attempt) (- deadline (long (control-now-ms))))))))))

(defn- submit-command-with!
  [authority {:keys [op timeout-ms] :as cmd} apply-command! sleep-retry!]
  (:result
    (submit-operation!
      authority
      {:timeout-ms (command-operation-timeout-ms
                     (:operation-timeout-ms authority) timeout-ms)
       :payload {:command cmd}
       :forward-timeout-error :apply-timeout
       :apply-local!
       (fn [node budget]
         (apply-command! node (authoritative-command authority cmd) budget))
       :on-timeout
       (fn [attempt]
         (raise "HA control command timed out"
                {:error :ha/control-timeout :attempt attempt :command op}))
       :on-local-failure
       (fn [attempt status]
         (raise "HA control local apply failed"
                {:error   :ha/control-apply-failed
                 :attempt attempt
                 :command op
                 :status  status}))}
      sleep-retry!)))

(defn- submit-command!
  [authority cmd]
  (submit-command-with! authority cmd apply-local-command-once!
                        sleep-command-retry!))

(defn- new-jraft-fsm
  [state-atom]
  (proxy [StateMachineAdapter] []
    (onApply [^Iterator iter]
      ;; Apply and commit each log entry in order so the authoritative state
      ;; and closure outcomes track JRaft's committed-prefix semantics.
      (loop [state @state-atom]
        (if (.hasNext iter)
          (let [^ByteBuffer data (.getData iter)
                done             (.done iter)
                step
                (try
                  (let [cmd (b/deserialize-bf (.duplicate data))
                        {:keys [state result]}
                        (apply-state-command state cmd)]
                    {:state  state
                     :result result})
                  (catch Exception e
                    {:error e}))]
            (if-let [e (:error step)]
              (let [status (fsm-apply-error-status e)]
                (log/error e "HA control JRaft FSM apply failed")
                (when (instance? CommandClosure done)
                  (run-command-closure! done status))
                (.setErrorAndRollback iter 1 status))
              (do
                (reset! state-atom (:state step))
                (.commit iter)
                (when (instance? CommandClosure done)
                  (run-command-closure! done
                                        (:result step)
                                        (Status/OK)))
                (.next iter)
                (recur (:state step)))))
          nil)))

    (onSnapshotSave [^SnapshotWriter writer done]
      (try
        (snapshot/save-fsm-snapshot!
          state-atom writer atomic-move-replace-existing-paths!)
        (when done
          (.run ^Closure done (Status/OK)))
        (catch Exception e
          (log/error e "HA control JRaft FSM snapshot save failed"
                     {:snapshot-path (some-> writer .getPath)})
          (when done
            (.run ^Closure done
                  (Status.
                    (raft/raft-error-code "EIO")
                    (str "HA FSM snapshot save failed: "
                         (.getMessage e))))))))

    (onSnapshotLoad [^SnapshotReader reader]
      (try
        (snapshot/load-fsm-snapshot! state-atom reader)
        (catch Exception e
          (log/error e "HA control JRaft FSM snapshot load failed"
                     {:snapshot-path (some-> reader .getPath)})
          false)))

    (onConfigurationCommitted [^Configuration conf]
      (try
        (swap! state-atom assoc :voters (raft/configuration-peer-ids conf))
        (catch Exception e
          (log/warn e "HA control JRaft configuration callback failed"
                    {:configuration (str conf)}))))))

(defrecord SofaJraftLeaseAuthority [group-id local-peer-id voters
                                    rpc-timeout-ms election-timeout-ms
                                    operation-timeout-ms raft-dir
                                    clock-skew-budget-ms
                                    fsm-state node-v group-service-v
                                    rpc-client-v running-v
                                    leadership-transfer-state]
  ILeaseAuthority
  (start-authority! [this]
    (locking this
      (when-not (raft/running? running-v)
        (let [group-service-box (volatile! nil)
              rpc-client-box    (volatile! nil)]
          (try
            (forwarding/ensure-protobuf-loaded!)
            (let [^PeerId local-peer (raft/parse-peer-id! local-peer-id
                                                     :local-peer-id)
                  peer-ids           (raft/validated-peer-ids!
                                       voters
                                       :ha-control-plane-voters)
                  conf               (raft/peer-ids->configuration
                                       peer-ids
                                       :ha-control-plane-voters)
                  root-dir           (raft/require-raft-dir! raft-dir
                                                        group-id
                                                        local-peer-id)
                  log-dir            (raft/path-join root-dir "log")
                  meta-dir           (raft/path-join root-dir "meta")
                  snapshot-dir       (raft/path-join root-dir "snapshot")
                  _                  (doseq [d [root-dir log-dir
                                                meta-dir snapshot-dir]]
                                       (u/create-dirs d))
                  _                  (reset! fsm-state
                                             (assoc (state/blank-state)
                                                    :voters
                                                    (vec (sort peer-ids))))
                  _                  (reset! leadership-transfer-state nil)
                  fsm                (new-jraft-fsm fsm-state)
                  ^NodeOptions opts  (doto (NodeOptions.)
                                       (.setFsm fsm)
                                       (.setServiceFactory
                                         LMDBJRaftServiceFactory/INSTANCE)
                                       (.setInitialConf conf)
                                       (.setElectionTimeoutMs
                                         (int election-timeout-ms))
                                       (.setRpcConnectTimeoutMs
                                         (int rpc-timeout-ms))
                                       (.setRpcDefaultTimeout
                                         (int rpc-timeout-ms))
                                       (.setLogUri log-dir)
                                       (.setRaftMetaUri meta-dir)
                                       (.setSnapshotUri snapshot-dir)
                                       (.setSnapshotIntervalSecs
                                         (int default-snapshot-interval-secs)))
                  service            (RaftGroupService.
                                       group-id local-peer opts)
                  _                  (vreset! group-service-box service)
                  node               (PrivateRaftTimerFactory/start service)
                  client             (.createRpcClient
                                       (RpcFactoryHelper/rpcFactory))
                  _                  (vreset! rpc-client-box client)]
              (when-not node
                (raise "Failed to start HA control JRaft node"
                       {:error    :ha/control-start-failed
                        :group-id group-id
                        :peer-id  local-peer-id}))
              (when-not (.init ^RpcClient client opts)
                (raise "Failed to initialize HA control rpc client"
                       {:error    :ha/control-rpc-init-failed
                        :group-id group-id
                        :peer-id  local-peer-id}))
              (.registerProcessor
                (.getRpcServer service)
                (forward-request-processor this))
              (vreset! group-service-v service)
              (vreset! node-v node)
              (vreset! rpc-client-v client)
              (vreset! running-v true)
              (log/info "Started HA control JRaft authority"
                        {:group-id    group-id
                         :peer-id     local-peer-id
                         :voter-count (count voters)}))
            (catch Exception e
              (when-let [^RpcClient client @rpc-client-box]
                (try
                  (.shutdown client)
                  (catch Exception shutdown-e
                    (log/warn shutdown-e
                              "Failed to stop HA control rpc client"))))
              (when-let [^RaftGroupService service @group-service-box]
                (raft/shutdown-raft-service! service))
              (vreset! group-service-v nil)
              (vreset! node-v nil)
              (vreset! rpc-client-v nil)
              (vreset! running-v false)
              (throw e))))))
    this)

  (stop-authority! [this]
    (locking this
      (when (raft/running? running-v)
        (vreset! running-v false)
        (when-let [^RpcClient client @rpc-client-v]
          (try
            (.shutdown client)
            (catch Exception e
              (log/warn e "Failed to stop HA control rpc client"))))
        (when-let [^RaftGroupService service @group-service-v]
          (raft/shutdown-raft-service! service))
        (vreset! group-service-v nil)
        (vreset! node-v nil)
        (vreset! rpc-client-v nil)))
    this)

  (read-lease [this db-identity]
    (raft/ensure-running! running-v)
    (state/require-non-blank-string! db-identity :db-identity)
    (lease/validate-lease-key! group-id db-identity)
    (let [snapshot                (linearizable-read-snapshot! this)
          {:keys [lease version]} (state/lease-entry snapshot db-identity)]
      {:lease   lease
       :version version}))

  (try-acquire-lease [this req]
    (raft/ensure-running! running-v)
    (lease/validate-lease-key! group-id (:db-identity req))
    (submit-command! this {:op  :try-acquire-lease
                           :req req}))

  (renew-lease [this req]
    (raft/ensure-running! running-v)
    (lease/validate-lease-key! group-id (:db-identity req))
    (submit-command! this {:op         :renew-lease
                           :timeout-ms (:timeout-ms req)
                           :req        req}))

  (release-lease [this req]
    (raft/ensure-running! running-v)
    (lease/validate-lease-key! group-id (:db-identity req))
    (submit-command! this {:op  :release-lease
                           :req req}))

  (read-membership-hash [this]
    (raft/ensure-running! running-v)
    (lease/validate-membership-hash-key! group-id)
    (:membership-hash (linearizable-read-snapshot! this)))

  (init-membership-hash! [this membership-hash]
    (raft/ensure-running! running-v)
    (lease/validate-membership-hash-key! group-id)
    (submit-command! this {:op              :init-membership-hash
                           :membership-hash membership-hash}))

  (update-membership-hash! [this req]
    (raft/ensure-running! running-v)
    (lease/validate-membership-hash-key! group-id)
    (submit-command! this {:op         :update-membership-hash
                           :timeout-ms (:timeout-ms req)
                           :req        req}))

  (read-voters [this]
    (raft/ensure-running! running-v)
    (:voters (linearizable-read-snapshot! this)))

  (replace-voters! [this voters]
    (raft/ensure-running! running-v)
    (let [peer-ids (raft/validated-peer-ids! voters :ha-control-plane-voters)
          reply
          (submit-operation!
            this
            {:timeout-ms operation-timeout-ms
             :payload {:op :change-peers :voters voters}
             :forward-timeout-error :change-peers-timeout
             :apply-local!
             (fn [node budget]
               (let [res (change-peers-once! node peer-ids budget)]
                 (if (:ok? res)
                   (assoc res :voters (raft/node-peer-ids node))
                   res)))
             :on-timeout
             (fn [attempt]
               (raise "HA control voter reconfiguration timed out"
                      {:error    :ha/control-timeout
                       :where    :replace-voters
                       :attempt  attempt
                       :peer-ids peer-ids}))
             :on-local-failure
             (fn [attempt status]
               (raise "HA control voter reconfiguration failed"
                      {:error    :ha/control-change-peers-failed
                       :attempt  attempt
                       :peer-ids peer-ids
                       :status   status}))}
            sleep-command-retry!)]
      {:ok? true :voters (:voters reply)})))

(defn align-leadership!
  "Best-effort control leadership alignment with the committed data lease.
  Called by HA maintenance, outside publication and FSM apply. Only the current
  Raft leader initiates a transfer to a live voter. JRaft completes it
  asynchronously; failed attempts are rate-limited using monotonic time."
  [authority]
  (when (instance? SofaJraftLeaseAuthority authority)
    (raft/align-leadership! authority (lease-clock authority))))

(defn node-role-status
  "Read the local Raft role for a watermark response."
  [authority]
  (let [^Node node (when (instance? SofaJraftLeaseAuthority authority)
                     (some-> (:node-v authority) deref))]
    (raft/node-role-status node)))

(defn authority-diagnostics
  "Best-effort runtime snapshot for HA control authorities."
  [authority]
  (try
    (cond
      (instance? SofaJraftLeaseAuthority authority)
      (raft/diagnostics authority)

      :else
      {:backend :unknown
       :class   (some-> authority class .getName)})
    (catch Exception e
      {:backend :diagnostics-failed
       :class   (some-> authority class .getName)
       :message (ex-message e)})))

(defn read-state
  "Read the HA control snapshot for db-identity.

  For the SOFAJRaft backend this uses a linearizable readIndex barrier and then
  serves the snapshot from the local FSM state, avoiding a replicated command
  on every steady-state HA renew cycle. If readIndex itself times out, surface
  that failure to the caller instead of falling back to a replicated command.
  The startup path uses read-state-for-startup when it explicitly wants the
  slower command-based read."
  ([authority db-identity]
   (read-state authority db-identity nil))
  ([authority db-identity timeout-ms]
   (state/require-non-blank-string! db-identity :db-identity)
   (cond
     (instance? SofaJraftLeaseAuthority authority)
     (let [{:keys [group-id running-v]} authority]
       (raft/ensure-running! running-v)
       (lease/validate-lease-key! group-id db-identity)
       (let [snapshot                (await-read-state-barrier!
                                       authority timeout-ms)
             {:keys [lease version]} (state/lease-entry snapshot db-identity)]
         {:lease lease
          :version version
          :authority-now-ms (long ((lease-clock authority)))
          :membership-hash (:membership-hash snapshot)
          :voters (:voters snapshot)}))

     (inl/implements-protocol? ILeaseAuthority authority)
     (let [{:keys [lease version]} (read-lease authority db-identity)]
       {:lease lease
        :version version
        :membership-hash (read-membership-hash authority)
        :voters (read-voters authority)})

     :else
     (raise "Unsupported HA control authority type"
              {:error :ha/control-unsupported-authority
               :class (some-> authority class .getName)}))))

(defn read-state-for-startup
  "Read the HA control snapshot for db-identity during startup.

  For the SOFAJRaft backend this preserves the replicated command path because
  the full DB-server HA startup path can stall in readIndex even when the raft
  group is otherwise healthy."
  [authority db-identity]
  (state/require-non-blank-string! db-identity :db-identity)
  (if (instance? SofaJraftLeaseAuthority authority)
    (let [{:keys [group-id running-v]} authority]
      (raft/ensure-running! running-v)
      (lease/validate-lease-key! group-id db-identity)
      (submit-read-state-command! authority db-identity))
    (read-state authority db-identity)))

(defn new-sofa-jraft-authority
  "Create the SOFAJRaft-backed distributed lease authority."
  [{:keys [group-id local-peer-id voters rpc-timeout-ms
           election-timeout-ms operation-timeout-ms
           raft-dir clock-skew-budget-ms]}]
  (lease/validate-membership-hash-key! group-id)
  (let [rpc-timeout-ms       (long (or rpc-timeout-ms
                                       default-rpc-timeout-ms))
        election-timeout-ms  (long (or election-timeout-ms
                                       default-election-timeout-ms))
        operation-timeout-ms (long (or operation-timeout-ms
                                       default-operation-timeout-ms))
        raft-dir             (raft/require-raft-dir!
                               raft-dir group-id local-peer-id)
        clock-skew-budget-ms
        (some-> clock-skew-budget-ms
                (state/validate-clock-skew-budget! :clock-skew-budget-ms)
                long)]
    (->SofaJraftLeaseAuthority group-id
                               local-peer-id
                               voters
                               rpc-timeout-ms
                               election-timeout-ms
                               operation-timeout-ms
                               raft-dir
                               clock-skew-budget-ms
                               (atom (state/blank-state))
                               (volatile! nil)
                               (volatile! nil)
                               (volatile! nil)
                               (volatile! false)
                               (atom nil))))

(defn new-authority
  "Create an authority adapter by backend keyword."
  [{:keys [backend] :as opts}]
  (case backend
    :sofa-jraft (new-sofa-jraft-authority opts)
    (raise "Unsupported HA control-plane backend"
             {:error :ha/unsupported-backend
              :backend backend})))

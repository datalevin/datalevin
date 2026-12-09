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

;; Preserve the internal entry points used by the sibling HA tests.
#_{:clj-kondo/ignore [:unused-private-var]}
(def ^:private apply-try-acquire-transition state/apply-try-acquire-transition)
#_{:clj-kondo/ignore [:unused-private-var]}
(def ^:private apply-renew-transition state/apply-renew-transition)
#_{:clj-kondo/ignore [:unused-private-var]}
(def ^:private apply-release-transition state/apply-release-transition)
#_{:clj-kondo/ignore [:unused-private-var]}
(def ^:private parse-peer-id! raft/parse-peer-id!)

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

(defn ^:redef control-now-ms [] (System/currentTimeMillis))

(defn ^:redef authoritative-command
  [authority cmd]
  (state/stamp-lease-command cmd (:clock-skew-budget-ms authority)
                             #(control-now-ms)))

(defn- apply-state-command
  [state cmd]
  (state/apply-state-command state cmd #(control-now-ms)))

(def ^:private default-rpc-timeout-ms 2000)
(def ^:private default-election-timeout-ms 3000)
(def ^:private default-operation-timeout-ms 5000)
(def ^:private default-snapshot-interval-secs 300)

(def ^:private initial-command-retry-delay-ms 20)

(defn- command-retry-delay-ms
  ^long [attempt remaining rpc-timeout-ms]
  (let [attempt  (max 0 (int attempt))
        cap-ms   (long (max 1
                            (min (long remaining)
                                 (long
                                   (or
                                     rpc-timeout-ms
                                     raft/max-command-attempt-timeout-ms)))))
        delay-ms (loop [delay-ms (long initial-command-retry-delay-ms)
                        attempt  attempt]
                   (if (or (zero? attempt)
                           (>= delay-ms cap-ms))
                     delay-ms
                     (let [doubled-delay (* 2 delay-ms)]
                       (recur (if (< doubled-delay cap-ms)
                                doubled-delay
                                cap-ms)
                              (dec attempt)))))]
    (if (> (long delay-ms) cap-ms)
      cap-ms
      (long delay-ms))))

(defn- ^:redef sleep-command-retry!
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

(defn ^:redef atomic-move-replace-existing-paths!
  [from-path to-path]
  (snapshot/atomic-move-replace-existing-paths! from-path to-path))

#_{:clj-kondo/ignore [:unused-private-var]}
(defn- move-replace-existing!
  [^String from ^String to]
  (snapshot/move-replace-existing! from to atomic-move-replace-existing-paths!))

(def ^:private forward-request-code forwarding/forward-request-code)
(def ^:private forward-response-code forwarding/forward-response-code)
(def ^:private forward-request-tag forwarding/forward-request-tag)

(defn- control-message
  [code payload]
  (forwarding/control-message code payload))

(defn- control-payload
  [^RpcRequests$ErrorResponse msg]
  (forwarding/control-payload msg))

(def ^:private invoke-forward-with-fresh-rpc-client
  forwarding/invoke-forward-with-fresh-rpc-client)

(defn- invoke-forward-request
  [^RpcClient rpc-client rpc-timeout-ms ^PeerId leader request
   invoke-timeout attempt]
  (forwarding/invoke-forward-request
    rpc-client rpc-timeout-ms leader request invoke-timeout attempt
    invoke-forward-with-fresh-rpc-client))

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

(defn- ^:redef apply-local-command-once!
  [^Node node cmd timeout-ms]
  (let [result-p (promise)
        closure  (->CommandClosure (volatile! nil) result-p)
        task     (doto (Task.)
                   (.setData (command->byte-buffer cmd))
                   (.setDone closure))]
    (.apply node task)
    (let [outcome (deref result-p (long timeout-ms) ::timeout)]
      (if (= ::timeout outcome)
        {:ok? false
         :error :timeout}
        (let [^Status status (:status outcome)]
          (cond
            (nil? status)
            {:ok? false :error :missing-status}

            (.isOk status)
            {:ok? true :result (:result outcome)}

            (raft/not-leader-status? status)
            {:ok? false
             :error :not-leader
             :status status}

            :else
            {:ok? false
             :error :apply-failed
             :status status}))))))

(defn- change-peers-once!
  [^Node node peer-ids timeout-ms]
  (let [status-p (promise)
        closure  (->StatusClosure status-p)
        conf     (raft/peer-ids->configuration peer-ids
                                               :ha-control-plane-voters)]
    (.changePeers node conf closure)
    (let [outcome (deref status-p (long timeout-ms) ::timeout)]
      (if (= ::timeout outcome)
        {:ok? false
         :error :timeout}
        (let [^Status status outcome]
          (cond
            (nil? status)
            {:ok? false :error :missing-status}

            (.isOk status)
            {:ok? true}

            (raft/not-leader-status? status)
            {:ok? false
             :error :not-leader
             :status status}

            :else
            {:ok? false
             :error :change-peers-failed
             :status status}))))))

(defn- authority-fsm-snapshot
  [{:keys [fsm-state]}]
  (some-> fsm-state deref))

(declare authority-diagnostics submit-command!)

(defn- await-linearizable-read!
  ([authority]
   (await-linearizable-read! authority nil))
  ([{:keys [operation-timeout-ms] :as authority} timeout-ms]
   (let [timeout-ms (long (command-operation-timeout-ms
                            operation-timeout-ms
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

(defn ^:redef await-read-state-barrier!
  ([authority]
   (await-linearizable-read! authority))
  ([authority timeout-ms]
   (await-linearizable-read! authority timeout-ms)))

(defn ^:redef linearizable-read-snapshot!
  ([authority]
   (await-linearizable-read! authority))
  ([authority timeout-ms]
   (await-linearizable-read! authority timeout-ms)))

(defn- await-read-state-barrier-compat!
  [authority timeout-ms]
  (if (some? timeout-ms)
    (try
      (await-read-state-barrier! authority timeout-ms)
      (catch clojure.lang.ArityException e
        ;; Test overrides may still provide the older one-arg shape.
        (if (re-find #"Wrong number of args" (or (ex-message e) ""))
          (await-read-state-barrier! authority)
          (throw e))))
    (await-read-state-barrier! authority)))

(defn ^:redef submit-read-state-command!
  [authority db-identity]
  (submit-command! authority {:op :read-state
                              :db-identity db-identity}))

(defn- forward-request-processor
  [authority]
  (forwarding/forward-request-processor
    authority
    (fn [authority cmd] (authoritative-command authority cmd))
    (fn [node cmd timeout-ms] (apply-local-command-once! node cmd timeout-ms))
    change-peers-once!))

(defn- submit-command!
  [{:keys [rpc-timeout-ms operation-timeout-ms] :as authority}
   {:keys [timeout-ms] :as cmd}]
  (let [start-ms (long (control-now-ms))
        deadline (+ start-ms
                    (long (command-operation-timeout-ms
                            operation-timeout-ms
                            timeout-ms)))]
    (loop [attempt 0
           now-ms  start-ms]
      (let [remaining (- deadline now-ms)]
        (when (<= remaining 0)
          (raise "HA control command timed out"
                 {:error   :ha/control-timeout
                  :attempt attempt
                  :command (:op cmd)}))
        (let [{:keys [^Node node ^RpcClient rpc-client]}
              (raft/running-runtime! authority)]
          (if (.isLeader node)
            (let [cmd           (authoritative-command authority cmd)
                  local-timeout (raft/command-attempt-timeout-ms
                                  remaining
                                  rpc-timeout-ms)
                  local-res     (apply-local-command-once!
                                  node cmd local-timeout)]
              (cond
                (:ok? local-res)
                (:result local-res)

                (#{:not-leader :timeout} (:error local-res))
                (do (sleep-command-retry! attempt remaining rpc-timeout-ms)
                    (recur (inc attempt)
                           (long (control-now-ms))))

                :else
                (raise "HA control local apply failed"
                       {:error   :ha/control-apply-failed
                        :attempt attempt
                        :command (:op cmd)
                        :status  (some-> (:status local-res)
                                         raft/status-data)})))
            (if-let [^PeerId leader (raft/leader-peer-id node)]
              (let [request (control-message forward-request-code
                                             {:tag     forward-request-tag
                                              :command cmd})
                    invoke-timeout
                    (let [rpc-timeout (long
                                        (or
                                          rpc-timeout-ms
                                          raft/max-command-attempt-timeout-ms))
                          cap         (if (< remaining rpc-timeout)
                                        remaining
                                        rpc-timeout)]
                      (if (> cap 1) cap 1))
                    response
                    (invoke-forward-request
                      rpc-client rpc-timeout-ms leader request
                      invoke-timeout attempt)]
                (cond
                  (= ::invoke-failed response)
                  (do (sleep-command-retry! attempt remaining rpc-timeout-ms)
                      (recur (inc attempt)
                             (long (control-now-ms))))

                  (not (instance? RpcRequests$ErrorResponse response))
                  (do (sleep-command-retry! attempt remaining rpc-timeout-ms)
                      (recur (inc attempt)
                             (long (control-now-ms))))

                  :else
                  (let [^RpcRequests$ErrorResponse response-msg response
                        payload
                        (try
                          (control-payload response-msg)
                          (catch Exception e
                            (log/warn e "HA control payload decode failed")
                            {:ok?   false
                             :error :payload-decode-failed}))]
                    (cond
                      (not= forward-response-code
                            (.getErrorCode response-msg))
                      (do
                        (sleep-command-retry! attempt remaining rpc-timeout-ms)
                        (recur (inc attempt)
                               (long (control-now-ms))))

                      (:ok? payload)
                      (:result payload)

                      (contains? #{:not-leader :apply-timeout :node-unavailable}
                                 (:error payload))
                      (do
                        (sleep-command-retry! attempt remaining rpc-timeout-ms)
                        (recur (inc attempt)
                               (long (control-now-ms))))

                      :else
                      (raise "HA control forward response failed"
                             {:error   :ha/control-forward-failed
                              :attempt attempt
                              :payload payload})))))
              (do (sleep-command-retry! attempt remaining rpc-timeout-ms)
                  (recur (inc attempt)
                         (long (control-now-ms)))))))))))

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
          deadline (+ (long (control-now-ms)) (long operation-timeout-ms))]
      (loop [attempt 0]
        (let [remaining (if (zero? attempt)
                          (long operation-timeout-ms)
                          (- deadline (long (control-now-ms))))]
          (when (<= remaining 0)
            (raise "HA control voter reconfiguration timed out"
                   {:error    :ha/control-timeout
                    :where    :replace-voters
                    :attempt  attempt
                    :peer-ids peer-ids}))
          (let [{:keys [^Node node ^RpcClient rpc-client]}
                (raft/running-runtime! this)]
            (if (.isLeader node)
              (let [local-timeout (raft/command-attempt-timeout-ms
                                    remaining
                                    rpc-timeout-ms)
                    local-res     (change-peers-once!
                                    node peer-ids local-timeout)]
                (cond
                  (:ok? local-res)
                  {:ok?    true
                   :voters (raft/node-peer-ids node)}

                  (#{:not-leader :timeout} (:error local-res))
                  (do (Thread/sleep 20)
                      (recur (inc attempt)))

                  :else
                  (raise "HA control voter reconfiguration failed"
                         {:error    :ha/control-change-peers-failed
                          :attempt  attempt
                          :peer-ids peer-ids
                          :status   (some-> (:status local-res)
                                            raft/status-data)})))
              (if-let [^PeerId leader (raft/leader-peer-id node)]
                (let [request        (control-message
                                       forward-request-code
                                       {:tag    forward-request-tag
                                        :op     :change-peers
                                        :voters voters})
                      invoke-timeout (long (max 1 (min remaining
                                                       (long rpc-timeout-ms))))
                      response       (invoke-forward-request
                                       rpc-client
                                       rpc-timeout-ms
                                       leader
                                       request
                                       invoke-timeout
                                       attempt)]
                  (cond
                    (= ::invoke-failed response)
                    (do (Thread/sleep 20)
                        (recur (inc attempt)))

                    (not (instance? RpcRequests$ErrorResponse response))
                    (do (Thread/sleep 20)
                        (recur (inc attempt)))

                    :else
                    (let [^RpcRequests$ErrorResponse response-msg
                          response
                          payload
                          (try
                            (control-payload response-msg)
                            (catch Exception e
                              (log/warn e "HA control payload decode failed")
                              {:ok?   false
                               :error :payload-decode-failed}))]
                      (cond
                        (not= forward-response-code
                              (.getErrorCode response-msg))
                        (do (Thread/sleep 20)
                            (recur (inc attempt)))

                        (:ok? payload)
                        {:ok?    true
                         :voters (:voters payload)}

                        (contains? #{:not-leader :change-peers-timeout
                                     :node-unavailable}
                                   (:error payload))
                        (do (Thread/sleep 20)
                            (recur (inc attempt)))

                        :else
                        (raise "HA control forward response failed"
                               {:error   :ha/control-forward-failed
                                :attempt attempt
                                :payload payload})))))
                (do (Thread/sleep 20)
                    (recur (inc attempt)))))))))))

(defn align-leadership!
  "Best-effort control leadership alignment with the committed data lease.
  Called by HA maintenance, outside publication and FSM apply. Only the current
  Raft leader initiates a transfer to a live voter. JRaft completes it
  asynchronously; failed attempts are rate-limited using monotonic time."
  [authority]
  (when (instance? SofaJraftLeaseAuthority authority)
    (raft/align-leadership! authority #(control-now-ms))))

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
       (let [snapshot                (await-read-state-barrier-compat!
                                      authority
                                      timeout-ms)
             {:keys [lease version]} (state/lease-entry snapshot db-identity)]
         {:lease lease
          :version version
          :authority-now-ms (long (control-now-ms))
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

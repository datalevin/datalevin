;;
;; Copyright (c) Huahai Yang. All rights reserved.
;; The use and distribution terms for this software are covered by the
;; Eclipse Public License 2.0 (https://opensource.org/license/epl-2-0)
;; which can be found in the file LICENSE at the root of this distribution.
;; By using this software in any fashion, you are agreeing to be bound by
;; the terms of this license.
;; You must not remove this notice, or any other, from this software.
;;
(ns ^:no-doc datalevin.ha.control.forwarding
  "Encode and forward control commands between JRaft peers."
  (:require
   [datalevin.bits :as b]
   [datalevin.ha.control.raft :as raft]
   [datalevin.util :refer [raise]]
   [taoensso.timbre :as log])
  (:import
   [com.alipay.sofa.jraft Node]
   [com.alipay.sofa.jraft.entity PeerId]
   [com.alipay.sofa.jraft.option RpcOptions]
   [com.alipay.sofa.jraft.rpc RpcClient RpcContext RpcProcessor
    RpcRequests$ErrorResponse ProtobufMsgFactory]
   [com.alipay.sofa.jraft.util RpcFactoryHelper]
   [java.net ConnectException InetSocketAddress NoRouteToHostException Socket]
   [java.util Base64]))

(defonce ^:private protobuf-loaded?
  (delay (do (ProtobufMsgFactory/load) true)))

(defn ensure-protobuf-loaded!
  []
  @protobuf-loaded?)

(def ^:private forward-interest
  (.getName RpcRequests$ErrorResponse))

(def forward-request-code 9201)
(def forward-response-code 9202)
(def forward-request-tag :dtlv-ha-forward-v1)

(defn- freeze->base64
  [x]
  (.encodeToString (Base64/getUrlEncoder)
                   ^bytes (b/serialize x)))

(defn- thaw-from-base64
  [^String s]
  (b/deserialize (.decode (Base64/getUrlDecoder) s)))

(defn control-message
  [code payload]
  (.build
    (doto (RpcRequests$ErrorResponse/newBuilder)
      (.setErrorCode (int code))
      (.setErrorMsg (freeze->base64 payload)))))

(defn control-payload
  [^RpcRequests$ErrorResponse msg]
  (thaw-from-base64 (.getErrorMsg msg)))

(defn- root-cause
  [^Throwable e]
  (loop [t e]
    (if-let [cause (some-> t .getCause)]
      (recur cause)
      t)))

(defn- forward-connect-failure?
  [^Throwable e]
  (let [cause (root-cause e)]
    (or (instance? ConnectException cause)
        (instance? NoRouteToHostException cause))))

(defn- plain-socket-connect-diagnostics
  [^PeerId leader timeout-ms]
  (let [endpoint (.getEndpoint leader)
        host     (.getIp endpoint)
        port     (.getPort endpoint)
        timeout  (int (max 1 (long timeout-ms)))]
    (try
      (with-open [socket (Socket.)]
        (.connect socket (InetSocketAddress. host port) timeout)
        {:ok? true
         :host host
         :port port
         :local-socket (some-> socket .getLocalSocketAddress str)
         :remote-socket (some-> socket .getRemoteSocketAddress str)})
      (catch Throwable t
        {:ok? false
         :host host
         :port port
         :error-class (.getName (class t))
         :message (.getMessage t)}))))

(defn- fresh-rpc-client
  [rpc-timeout-ms]
  (let [timeout-ms        (long (or rpc-timeout-ms
                                    raft/max-command-attempt-timeout-ms))
        ^RpcClient client (.createRpcClient (RpcFactoryHelper/rpcFactory))
        ^RpcOptions opts  (doto (RpcOptions.)
                            (.setRpcConnectTimeoutMs (int timeout-ms))
                            (.setRpcDefaultTimeout (int timeout-ms)))]
    (when-not (.init client opts)
      (raise "Failed to initialize HA control rpc client"
               {:error :ha/control-rpc-init-failed}))
    client))

(defn invoke-forward-with-fresh-rpc-client
  [rpc-timeout-ms ^PeerId leader request invoke-timeout]
  (let [^RpcClient fresh-client (fresh-rpc-client rpc-timeout-ms)]
    (try
      (.invokeSync fresh-client
                   (.getEndpoint leader)
                   request
                   invoke-timeout)
      (finally
        (try
          (.shutdown fresh-client)
          (catch Exception shutdown-e
            (log/warn shutdown-e
                      "Failed to stop temporary HA control rpc client"
                      {:leader (raft/peer-id-string leader)})))))))

(defn invoke-forward-request
  [^RpcClient rpc-client rpc-timeout-ms ^PeerId leader request
   invoke-timeout attempt invoke-fresh]
  (let [leader-str (raft/peer-id-string leader)]
    (try
      (.invokeSync rpc-client
                   (.getEndpoint leader)
                   request
                   invoke-timeout)
      (catch InterruptedException _
        (.interrupt (Thread/currentThread))
        (raise "HA control forward interrupted"
               {:error   :ha/control-interrupted
                :attempt attempt}))
      (catch Exception e
        (if (forward-connect-failure? e)
          (let [plain-socket (plain-socket-connect-diagnostics
                               leader invoke-timeout)]
            (log/warn
              e (clojure.core/str
                  "HA control forward failed with cached rpc client; "
                  "retrying with fresh client")
              {:attempt      attempt
               :leader       leader-str
               :plain-socket plain-socket})
            (try
              (invoke-fresh
                rpc-timeout-ms leader request invoke-timeout)
              (catch InterruptedException _
                (.interrupt (Thread/currentThread))
                (raise "HA control forward interrupted"
                       {:error   :ha/control-interrupted
                        :attempt attempt}))
              (catch Exception fresh-e
                (let [plain-socket (plain-socket-connect-diagnostics
                                     leader invoke-timeout)]
                  (log/warn fresh-e
                            "HA control forward with fresh rpc client failed"
                            {:attempt      attempt
                             :leader       leader-str
                             :plain-socket plain-socket})
                  :datalevin.ha.control/invoke-failed))))
          (do
            (log/warn e "HA control forward failed"
                      {:attempt attempt
                       :leader  leader-str})
            :datalevin.ha.control/invoke-failed))))))

(defn forward-request-processor
  [authority stamp-command apply-command! change-peers!]
  (reify RpcProcessor
    (^void handleRequest [_ ^RpcContext rpc-context req]
     (let [response
           (try
             (let [^RpcRequests$ErrorResponse req-msg req]
               (if (not= forward-request-code (.getErrorCode req-msg))
                 (control-message
                   forward-response-code
                   {:ok?   false
                    :error :unsupported-forward-code
                    :code  (.getErrorCode req-msg)})
                 (let [payload (control-payload req-msg)]
                   (if (not= forward-request-tag (:tag payload))
                     (control-message
                       forward-response-code
                       {:ok?   false
                        :error :invalid-forward-tag})
                     (let [^Node node (raft/running-node! authority)]
                       (if-not (.isLeader node)
                         (control-message
                           forward-response-code
                           {:ok?   false
                            :error :not-leader
                            :leader-peer-id
                            (raft/peer-id-string (raft/leader-peer-id node))})
                         (let [op (or (:op payload)
                                      (when (contains? payload :command)
                                        :apply-command))]
                           (case op
                             :apply-command
                             (let [cmd (stamp-command
                                         authority
                                         (:command payload))
                                   res (apply-command!
                                         node cmd
                                         (:operation-timeout-ms authority))]
                               (cond
                                 (:ok? res)
                                 (control-message
                                   forward-response-code
                                   {:ok?    true
                                    :result (:result res)})

                                 (= :not-leader (:error res))
                                 (control-message
                                   forward-response-code
                                   {:ok?    false
                                    :error  :not-leader
                                    :leader-peer-id
                                    (raft/peer-id-string
                                      (raft/leader-peer-id node))
                                    :status (some-> (:status res)
                                                    raft/status-data)})

                                 (= :timeout (:error res))
                                 (control-message
                                   forward-response-code
                                   {:ok?   false
                                    :error :apply-timeout})

                                 :else
                                 (control-message
                                   forward-response-code
                                   {:ok?    false
                                    :error  :apply-failed
                                    :status (some-> (:status res)
                                                    raft/status-data)})))

                             :change-peers
                             (let [peer-ids (raft/validated-peer-ids!
                                              (:voters payload)
                                              :ha-control-plane-voters)
                                   res
                                   (change-peers!
                                     node peer-ids
                                     (:operation-timeout-ms authority))]
                               (cond
                                 (:ok? res)
                                 (control-message
                                   forward-response-code
                                   {:ok?    true
                                    :voters (raft/node-peer-ids node)})

                                 (= :not-leader (:error res))
                                 (control-message
                                   forward-response-code
                                   {:ok?    false
                                    :error  :not-leader
                                    :leader-peer-id
                                    (raft/peer-id-string
                                      (raft/leader-peer-id node))
                                    :status (some-> (:status res)
                                                    raft/status-data)})

                                 (= :timeout (:error res))
                                 (control-message
                                   forward-response-code
                                   {:ok?   false
                                    :error :change-peers-timeout})

                                 :else
                                 (control-message
                                   forward-response-code
                                   {:ok?    false
                                    :error  :change-peers-failed
                                    :status (some-> (:status res)
                                                    raft/status-data)})))

                             (control-message
                               forward-response-code
                               {:ok?   false
                                :error :unsupported-forward-op
                                :op    op})))))))))
             (catch Exception e
               (log/warn e "HA control forward processor failed")
               (control-message
                 forward-response-code
                 {:ok?     false
                  :error   :forward-processor-failed
                  :message (.getMessage e)})))]
       (.sendResponse rpc-context response)))

    (interest [_]
      forward-interest)))

(ns datalevin.ha.control-test
  (:require
   [clojure.test :refer [deftest is testing]]
   [datalevin.ha.control :as ctrl]
   [datalevin.ha.control.forwarding :as forward]
   [datalevin.ha.control.raft :as raft])
  (:import
   [com.alipay.sofa.jraft Closure Node Status]
   [com.alipay.sofa.jraft.entity PeerId]
   [com.alipay.sofa.jraft.rpc RpcClient]))

(def ^:private peer (PeerId. "127.0.0.1" 9001))
(def ^:private voters [{:peer-id (str peer) :ha-node-id 1}])

(defn- follower [invoke!]
  (let [node   (reify Node
                 (isLeader [_] false)
                 (getLeaderId [_] peer))
        node-v (atom node)
        client (reify RpcClient
                 (invokeSync [_ _ request timeout]
                   (invoke! node-v (forward/control-payload request) timeout)))]
    (ctrl/map->SofaJraftLeaseAuthority
      {:running-v            (atom true)
       :node-v               node-v
       :rpc-client-v         (atom client)
       :rpc-timeout-ms       nil
       :operation-timeout-ms 10000})))

(defn- response [payload]
  (forward/control-message forward/forward-response-code payload))

(deftest voter-replacement-retries-without-an-rpc-timeout
  (let [calls (atom [])
        auth  (follower
                (fn [_ payload timeout]
                  (let [n (count (swap! calls conj [payload timeout]))]
                    (case n
                      1 (response {:ok? false :error :change-peers-timeout})
                      2 (response {:ok? false :error :node-unavailable})
                      (response {:ok? true :voters [(str peer)]})))))]
    (is (= {:ok? true :voters [(str peer)]}
           (ctrl/replace-voters! auth voters)))
    (is (= (repeat 3 [{:tag    forward/forward-request-tag
                       :op     :change-peers
                       :voters voters}
                      raft/max-command-attempt-timeout-ms])
           @calls))))

(deftest voter-replacement-follows-leadership-changes
  (let [leader (reify Node
                 (isLeader [_] true)
                 (changePeers [_ _ done] (.run ^Closure done (Status/OK)))
                 (listPeers [_] [peer]))
        auth   (follower
                 (fn [node-v _ _]
                   (reset! node-v leader)
                   (response {:ok? false :error :not-leader})))]
    (is (= {:ok? true :voters [(str peer)]}
           (ctrl/replace-voters! auth voters)))))

(deftest failed-voter-replacement-reports-the-local-status
  (let [status (Status. (raft/raft-error-code "EINTERNAL") "failed")
        leader (reify Node
                 (isLeader [_] true)
                 (changePeers [_ _ done] (.run ^Closure done status)))
        auth   (follower (fn [& _] (is false)))]
    (reset! (:node-v auth) leader)
    (is (= {:error    :ha/control-change-peers-failed
            :attempt  0
            :peer-ids [(str peer)]
            :status   (raft/status-data status)}
           (try
             (ctrl/replace-voters! auth voters)
             (catch clojure.lang.ExceptionInfo e (ex-data e)))))))

(deftest forwarded-commands-retry-before-returning-nil
  (let [calls  (atom [])
        cmd    {:op :renew-lease :timeout-ms 1000}
        auth   (follower
                 (fn [_ payload timeout]
                   (is (= {:tag forward/forward-request-tag :command cmd}
                          payload))
                   (is (<= 1 timeout 1000))
                   (case (count (swap! calls conj payload))
                     1 nil
                     2 (forward/control-message 0 {})
                     3 (response {:ok? false :error :apply-timeout})
                     (response {:ok? true :result nil}))))
        sleeps (atom [])
        sleep! (fn [attempt remaining rpc-timeout-ms]
                 (swap! sleeps conj
                        (#'ctrl/command-retry-delay-ms
                          attempt remaining rpc-timeout-ms)))]
    (is (nil? (#'ctrl/submit-command-with!
                auth cmd (fn [& _] (is false)) sleep!)))
    (is (= 4 (count @calls)))
    (is (= [20 40 80] @sleeps))))

(deftest forward-timeouts-are-operation-specific
  (doseq [[error submit!]
          [[:apply-timeout #(ctrl/replace-voters! % voters)]
           [:change-peers-timeout #(ctrl/submit-read-state-command! % "db")]]]
    (testing (name error)
      (let [reply {:ok? false :error error}
            auth  (follower (fn [_ _ _] (response reply)))]
        (is (= {:error :ha/control-forward-failed :attempt 0 :payload reply}
               (try
                 (submit! auth)
                 (catch clojure.lang.ExceptionInfo e (ex-data e)))))))))

(ns datalevin.ha.control.forwarding-test
  (:require
   [clojure.test :refer [deftest is testing]]
   [datalevin.ha.control.forwarding :as forward])
  (:import
   [com.alipay.sofa.jraft Node Status]
   [com.alipay.sofa.jraft.entity PeerId]
   [com.alipay.sofa.jraft.rpc RpcContext RpcProcessor
    RpcRequests$ErrorResponse]))

(defn- send-request [leader? payload result]
  (let [peer    (PeerId. "127.0.0.1" 9001)
        node    (reify Node
                  (isLeader [_] leader?)
                  (getLeaderId [_] peer)
                  (listPeers [_] [peer]))
        reply   (volatile! nil)
        context (reify RpcContext
                  (sendResponse [_ response] (vreset! reply response)))
        handler (forward/forward-request-processor
                  {:node-v (atom node) :operation-timeout-ms 42}
                  (fn [_ command] (assoc command :stamped true))
                  (fn [_ command timeout]
                    (is (= [{:stamped true} 42] [command timeout]))
                    result)
                  (fn [_ peers timeout]
                    (is (= [[(str peer)] 42] [peers timeout]))
                    result))]
    (.handleRequest ^RpcProcessor handler context
                    (forward/control-message forward/forward-request-code
                                             payload))
    (is (= forward/forward-response-code
           (.getErrorCode ^RpcRequests$ErrorResponse @reply)))
    (forward/control-payload @reply)))

(deftest forwarding-preserves-operation-specific-replies
  (let [command  {:tag forward/forward-request-tag :command {}}
        change   {:tag forward/forward-request-tag :op :change-peers
                  :voters [{:peer-id "127.0.0.1:9001"}]}
        redirect {:ok? false :error :not-leader
                  :leader-peer-id "127.0.0.1:9001"}]
    (is (= {:ok? true :result :applied}
           (send-request true command {:ok? true :result :applied})))
    (is (= {:ok? true :voters ["127.0.0.1:9001"]}
           (send-request true change {:ok? true})))
    (doseq [[payload timeout failure]
            [[command :apply-timeout :apply-failed]
             [change :change-peers-timeout :change-peers-failed]]]
      (testing (name failure)
        (is (= redirect (send-request false payload nil)))
        (is (= (assoc redirect :status nil)
               (send-request true payload {:error :not-leader})))
        (is (= {:ok? false :error timeout}
               (send-request true payload {:error :timeout})))
        (let [response (send-request true payload {:status (Status.)})]
          (is (= failure (:error response)))
          (is (false? (:ok? response)))
          (is (= 0 (get-in response [:status :code]))))))
    (is (= {:ok? false :error :invalid-forward-tag}
           (send-request true {} nil)))
    (is (= {:ok? false :error :unsupported-forward-op :op :unknown}
           (send-request true (assoc command :op :unknown) nil)))))

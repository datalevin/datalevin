(ns datalevin.jepsen.nemesis-test
  (:require
   [clojure.test :refer [deftest is testing use-fixtures]]
   [datalevin.jepsen.nemesis :as nemesis]
   [datalevin.jepsen.test-support :as test-support]
   [jepsen.nemesis :as jn]))

(use-fixtures :once test-support/quiet-logs-fixture)

(deftest restore-quorum-nodes-retries-pending-nodes-test
  (testing "restore-quorum retries nodes that fail a prior restart round"
    (let [attempts (atom {})
          result
          (#'nemesis/restore-quorum-nodes!
            :cluster ["n1" "n2"] 1000
            (fn [_cluster-id logical-node]
              (let [attempt (get (swap! attempts
                                        update
                                        logical-node
                                        (fnil inc 0))
                                 logical-node)]
                (when (and (= "n2" logical-node)
                           (= 1 attempt))
                  (throw (ex-info "retry me"
                                  {:logical-node
                                     logical-node
                                   :attempt attempt})))
                true)))]
      (is (= {:restarted ["n1" "n2"]
              :pending []
              :errors {}}
             result))
      (is (= {"n1" 1
              "n2" 2}
             @attempts)))))

(deftest restore-quorum-nodes-retains-pending-nodes-on-timeout-test
  (testing "restore-quorum leaves still-failed nodes pending for a later retry"
    (let [attempts (atom {})
          result
          (#'nemesis/restore-quorum-nodes!
            :cluster ["n2"] 1
            (fn [_cluster-id logical-node]
              (swap! attempts update logical-node
                     (fnil inc 0))
              (throw (ex-info "still down"
                              {:logical-node
                                 logical-node}))))]
      (is (= [] (:restarted result)))
      (is (= ["n2"] (:pending result)))
      (is (= "still down"
             (get-in result [:errors "n2" :message])))
      (is (pos? (get @attempts "n2" 0))))))

(deftest clock-skew-final-phase-stabilizes-leader-test
  (testing "clock skew cleanup waits for write admission to recover"
    (is (= [{:type :info :f :clear-clock-skew}
            {:type :info :f :stabilize-leader}]
           (vec (#'nemesis/final-phase-ops
                 {:clock-skew? true})))))
  (testing "clock skew plus failover keeps the existing restart step"
    (is (= [{:type :info :f :clear-clock-skew}
            {:type :info :f :restart-node}
            {:type :info :f :stabilize-leader}]
           (vec (#'nemesis/final-phase-ops
                 {:clock-skew? true
                  :failover? true}))))))

(deftest clock-skew-final-stabilize-is-hard-bounded-test
  (testing
    "stabilize-leader returns when the leader probe blocks past its deadline"
    (let [started? (promise)
          nemesis  (:nemesis (nemesis/nemesis-package
                               {:faults [:clock-skew-mixed]}))
          probe    (fn [_cluster-id _timeout-ms]
                     (deliver started? true)
                     (Thread/sleep 10000)
                     {:leader "n1"})
          test     {:datalevin/cluster-id :cluster
                    ::nemesis/stabilize-timeout-ms 50
                    ::nemesis/probe probe}
          start    (System/currentTimeMillis)
          op       (jn/invoke! nemesis test {:type    :info
                                             :process :nemesis
                                             :f       :stabilize-leader})
          elapsed  (- (System/currentTimeMillis) start)]
      (is (deref started? 500 false))
      (is
        (=
          {:type :info
           :process :nemesis
           :f :stabilize-leader
           :value
           {:leader nil
            :status :leader-timeout}}
          op))
      (is (< elapsed 1000)))))

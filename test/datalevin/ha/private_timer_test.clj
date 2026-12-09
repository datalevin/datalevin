(ns datalevin.ha.private-timer-test
  (:require [clojure.test :refer [deftest is]])
  (:import [com.alipay.sofa.jraft RaftGroupService]
           [com.alipay.sofa.jraft.util JRaftServiceLoader]
           [com.alipay.sofa.jraft.util.timer DefaultTimer HashedWheelTimer
            RaftTimerFactory Timer TimerTask]
           [datalevin.ha PrivateRaftTimerFactory]
           [java.util.concurrent TimeUnit]))

(defn- during-start [allocate!]
  (PrivateRaftTimerFactory/start
    (proxy [RaftGroupService] [nil nil nil nil]
      (start [] (allocate!) nil))))

(deftest node-timers-have-independent-lifetimes
  (let [^RaftTimerFactory factory (.first (JRaftServiceLoader/load RaftTimerFactory))
        timers (atom [])
        allocate! #(swap! timers into [(.getElectionTimer factory false "election")
                                       (.getVoteTimer factory false "vote")
                                       (.getStepDownTimer factory false "step-down")
                                       (.getSnapshotTimer factory false "snapshot")])]
    (try
      (during-start allocate!)
      (during-start allocate!)
      (is (every? #(instance? DefaultTimer %) @timers))
      (is (= 8 (count (set @timers))))
      (doseq [^Timer timer (take 4 @timers)] (.stop timer))
      (let [fired (promise)
            ^Timer election (nth @timers 4)]
        (.newTimeout election (reify TimerTask (run [_ _] (deliver fired true)))
                     1 TimeUnit/MILLISECONDS)
        (is (deref fired 5000 false)))
      (finally
        (doseq [^Timer timer @timers] (.stop timer))))
    (is (thrown? IllegalStateException
                 (during-start #(throw (IllegalStateException. "startup failed")))))
    (let [timer (.getElectionTimer factory false "other-jraft-user")]
      (try
        (is (instance? HashedWheelTimer timer))
        (finally (.stop timer))))))

(ns datalevin.server.ha-loop-test
  (:require
   [clojure.test :refer [deftest is testing]]
   [datalevin.ha :as runtime]
   [datalevin.server.ha :as ha])
  (:import
   [java.util.concurrent CountDownLatch ExecutorService Future
    RejectedExecutionException]
   [java.util.concurrent.atomic AtomicBoolean]))

(deftest follower-publication-and-runtime-cleanup
  (let [initial  {:ha-role :follower}
        local    {:store (Object.) :ha-local-last-applied-lsn 7}
        progress {:ha-follower-next-lsn 8 :ha-follower-last-sync-ms 12}
        debug    {:ha-follower-last-apply-readback {:lsn 7}}
        changes  (merge local progress debug)
        updated  (merge initial changes)]
    (is (= local (ha/ha-follower-local-side-effect-patch initial updated)))
    (is (= changes (ha/ha-follower-side-effect-patch initial updated)))
    (is (nil? (ha/ha-renew-state-patch initial updated)))
    (is (= (assoc debug :store (:store local))
           (runtime/clear-ha-runtime-state updated)))))

(def ^:private loops
  [[ha/ensure-ha-renew-loop ha/stop-ha-renew-loop
    :ha-renew-loop-running? :ha-renew-loop-future :ha-renew-loop-stopped-latch]
   [ha/ensure-ha-follower-sync-loop ha/stop-ha-follower-sync-loop
    :ha-follower-loop-running? :ha-follower-loop-future
    :ha-follower-loop-stopped-latch]])

(defn- loop-deps [state submit!]
  (let [executor (reify ExecutorService
                   (isShutdown [_] false)
                   (execute [_ task] (submit! task)))]
    {:work-executor-fn (constantly executor)
     :update-db-fn     (fn [_ _ f] (swap! state f))
     :running-fn       (constantly (AtomicBoolean. true))
     :dbs-fn           (fn [_] {"db" @state})}))

(deftest each-loop-owns-one-task
  (let [state (atom {:ha-authority :active})
        tasks (atom [])
        deps  (loop-deps state #(swap! tasks conj %))]
    (doseq [[start!] loops]
      (start! deps nil "db")
      (start! deps nil "db"))
    (is (= 2 (count @tasks)))
    (doseq [[_ stop! running task] loops]
      (is (.get ^AtomicBoolean (running @state)))
      (is (not (.isDone ^Future (task @state))))
      (stop! @state)
      (is (not (.get ^AtomicBoolean (running @state))))
      (is (.isCancelled ^Future (task @state))))))

(deftest stale-tasks-exit-before-stepping
  (doseq [[start! _ running task latch] loops]
    (testing (name running)
      (let [state       (atom {:ha-authority :active})
            pending     (atom nil)
            deps        (loop-deps state #(reset! pending %))
            replacement (AtomicBoolean. true)]
        (start! deps nil "db")
        (let [old @state]
          (swap! state assoc running replacement)
          (.run ^Runnable @pending)
          (is (nil? (.get ^Future (task old))))
          (is (not (.get ^AtomicBoolean (running old))))
          (is (.get replacement))
          (is (zero? (.getCount ^CountDownLatch (latch old)))))))))

(deftest failed-submission-cleans-up-only-its-own-task
  (doseq [[start! _ running task latch] loops
          replace? [false true]]
    (testing (str (name running) " replaced? " replace?)
      (let [state (atom {:ha-authority :active})
            old   (atom nil)
            deps  (loop-deps
                    state
                    (fn [_]
                      (reset! old @state)
                      (when replace?
                        (swap! state assoc task ::new-task latch ::new-latch))
                      (throw (RejectedExecutionException.))))]
        (is (thrown? RejectedExecutionException (start! deps nil "db")))
        (is (not (.get ^AtomicBoolean (running @old))))
        (is (.isCancelled ^Future (task @old)))
        (is (zero? (.getCount ^CountDownLatch (latch @old))))
        (is (= (when replace? ::new-task) (task @state)))
        (is (= (when replace? ::new-latch) (latch @state)))))))

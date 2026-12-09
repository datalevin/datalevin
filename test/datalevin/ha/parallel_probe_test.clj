;; Copyright (c) Huahai Yang. All rights reserved.
;; Distributed under the Eclipse Public License 2.0.
(ns datalevin.ha.parallel-probe-test
  (:require [clojure.test :refer [deftest is]]
            [datalevin.ha.replication :as repl])
  (:import [java.util.concurrent AbstractExecutorService]))

(deftest ready-probes-preserve-order-errors-and-interruption
  ;; Finish each task during submission, so its completion is already queued.
  (let [executor (proxy [AbstractExecutorService] []
                   (execute [^Runnable task] (.run task)))
        state {:ha-probe-executor executor :ha-probe-round-timeout-ms 1000}
        run   (fn [f] (#'repl/ha-parallel-mapv state f [:a :b] nil))]
    (is (= [:a :b] (run identity)))
    (is (= :ha/parallel-probe-failed
           (try (run (fn [p] (when (= p :b) (throw (ex-info "probe failed" {})))))
                (catch clojure.lang.ExceptionInfo e (:error (ex-data e))))))
    (try
      (.interrupt (Thread/currentThread))
      (is (thrown? InterruptedException (run identity)))
      (finally (Thread/interrupted)))))

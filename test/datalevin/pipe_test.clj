(ns datalevin.pipe-test
  (:require
   [clojure.test :refer [deftest is]]
   [datalevin.constants :as c]
   [datalevin.pipe :as pipe]
   [datalevin.timeout :as timeout]))

(deftest batched-pipes-keep-their-query-deadline
  (let [deadline (timeout/to-deadline 500)
        idle     (pipe/tuple-pipe deadline)
        buffered (binding [timeout/*deadline* deadline]
                   (pipe/counted-tuple-pipe))]
    (binding [timeout/*deadline*   nil
              c/query-pipe-timeout 1000]
      (pipe/add-batch buffered [1 2])
      (is (= 1 (pipe/produce buffered)))
      ;; The empty poll waits for the deadline. The next take already has
      ;; a buffered tuple, and finish checks the producer's deadline.
      (doseq [check [#(pipe/produce idle)
                     #(pipe/produce buffered)
                     #(pipe/finish buffered)]]
        (is (= {:type :query/timeout :deadline deadline}
               (try (check)
                    (catch clojure.lang.ExceptionInfo e
                      (select-keys (ex-data e) [:type :deadline]))))))
      (is (= 1 (pipe/total buffered))))))

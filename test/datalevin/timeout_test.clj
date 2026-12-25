(ns datalevin.timeout-test
  (:require
   [clojure.test :refer [deftest is]]
   [datalevin.timeout :as timeout]))

(deftest deadlines-cap-overflow-and-preserve-parent-limits
  (binding [timeout/*deadline* nil]
    (is (nil? (timeout/effective-deadline nil)))
    (is (= Long/MAX_VALUE (timeout/to-deadline Long/MAX_VALUE)))
    (is (= Long/MAX_VALUE (timeout/effective-deadline Long/MAX_VALUE))))
  (binding [timeout/*deadline* 0]
    (is (zero? (timeout/effective-deadline nil)))
    (is (zero? (timeout/effective-deadline Long/MAX_VALUE))))
  (binding [timeout/*deadline* Long/MAX_VALUE]
    (let [before   (System/currentTimeMillis)
          deadline (timeout/effective-deadline 0)]
      (is (<= before deadline (System/currentTimeMillis))))))

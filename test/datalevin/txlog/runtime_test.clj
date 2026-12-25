(ns datalevin.txlog.runtime-test
  (:require
   [clojure.test :refer [deftest is]]
   [datalevin.txlog :as wal]))

(deftest recover-watermarks-respects-writer-protocol-and-retention
  (let [metadata {:last-committed-lsn 40
                  :last-durable-lsn   10
                  :last-applied-lsn   35}
        recover  (fn [opts]
                   (#'wal/recover-watermarks opts "wal" metadata {:lsn 20}))
        result   (recover {:wal-writer-protocol true :wal-recovery-floor 30})]
    (is (= 30 (:last-committed-lsn result)))
    (is (= 30 (:last-applied-lsn result)))
    (is (= 10 (:last-durable-lsn result)))
    (is (= 20 (get-in result [:warning :scanned-last-lsn])))
    (is (= 20 (:last-durable-lsn (recover {}))))
    (is (= 30 (:last-durable-lsn (recover {:wal-recovery-floor 30}))))
    (is (nil? (:warning (#'wal/recover-watermarks {} "wal" {} nil))))))

(ns datalevin.ha.replication.bootstrap-test
  (:require
   [clojure.test :refer [deftest is]]
   [datalevin.ha.replication.bootstrap :as bootstrap]))

(deftest replay-stays-between-materialized-payload-and-copied-tail
  (let [manifest {:snapshot-last-applied-lsn 50
                  :txlog-last-applied-lsn    42}
        bounds   (fn [authority]
                   (#'bootstrap/snapshot-replay-bounds
                     {:leader-last-applied-lsn authority} manifest 48 30))]
    (is (= 30 (:materialized-floor-lsn (bounds 40))))
    (is (= 50 (:manifest-install-last-applied-lsn (bounds 40))))
    (is (= [30 40 42 42]
           (mapv (comp :snapshot-last-applied-lsn bounds) [20 40 60 0])))))

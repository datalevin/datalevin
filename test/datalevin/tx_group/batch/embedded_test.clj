(ns datalevin.tx-group.batch.embedded-test
  (:require
   [clojure.test :refer [deftest is]]
   [datalevin.tx-group.batch.charge :as charge]
   [datalevin.tx-group.batch.embedded :as embedded]))

(deftest collector-limits-clamp-request-count-and-charge-control-only
  (let [limits #(vector (:batch-limit %) (:rmw-allowance-bytes %))
        bundle charge/request-control-bundle
        bound  (long (:max-requests charge/default-limits))]
    (doseq [[requested expected] [[0 1] [8 8] [(inc bound) bound]]]
      (is (= [expected bundle]
             (limits (#'embedded/collector-limits
                       {:write-batch-size requested})))))))

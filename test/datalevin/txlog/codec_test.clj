(ns datalevin.txlog.codec-test
  (:require
   [clojure.test :refer [deftest is]]
   [datalevin.txlog.codec :as codec])
  (:import
   [java.util HexFormat]))

;; Fixed on-disk bytes catch incompatible changes even if both codecs agree.
(deftest meta-slot-format
  (let [hex    (HexFormat/of)
        data   {:revision           1
                :last-committed-lsn 2
                :last-durable-lsn   3
                :last-applied-lsn   4
                :segment-id         5
                :segment-offset     6
                :updated-ms         Long/MAX_VALUE}
        stored (str "444c544d0100000000000000000000010000000000000002"
                    "000000000000000300000000000000040000000000000005"
                    "00000000000000067fffffffffffffffc4786d4c")]
    (is (= stored (.formatHex hex ^bytes (codec/encode-meta-slot data))))
    (is (= (assoc data :checksum 0xc4786d4c)
           (codec/decode-meta-slot-bytes (.parseHex hex stored))))))

(deftest commit-marker-slot-formats
  (let [hex    (HexFormat/of)
        marker {:revision            5
                :applied-lsn         123
                :txlog-segment-id    789
                :txlog-record-offset 10
                :txlog-record-crc    0xffffffff
                :updated-ms          Long/MAX_VALUE}
        fields (str "0000000000000005000000000000007b0000000000000315"
                    "000000000000000affffffff7fffffffffffffff")]
    (doseq [[data stored checksum]
            [[marker
              (str "444c434d01000000" fields "0000000000000000fb87f86b")
              0xfb87f86b]
             [(assoc marker :txlog-record-end 34)
              (str "444c434d02000000" fields "00000000000000229d3216bb")
              0x9d3216bb]]]
      (let [^bytes encoded (codec/encode-commit-marker-slot data)]
        (is (= stored (.formatHex hex encoded)))
        (is (= (assoc data :checksum checksum)
               (codec/decode-commit-marker-slot-bytes
                 (.parseHex hex ^String stored))))))))

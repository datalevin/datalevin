(ns datalevin.ha.endpoint-test
  (:require
   [clojure.test :refer [deftest is]]
   [datalevin.client.ha :as client]
   [datalevin.client.routing :as routing]
   [datalevin.ha.replication.remote :as remote]
   [datalevin.ha.util :as hu]))

(def invalid-endpoints
  [nil 123 "" ":80" "  :80" "host" "host:" "host:+1" "host:-1"
   "host:0" "host:65536" "host:999999999999999999999999"])

(deftest shared-endpoint-parsing
  (doseq [[endpoint host port] [["localhost:1" "localhost" 1]
                                ["127.0.0.1:65535" "127.0.0.1" 65535]
                                ["[::1]:8898" "[::1]" 8898]
                                ["2001:db8::1:8898" "2001:db8::1" 8898]]]
    (is (= {:host host :port port} (hu/parse-endpoint endpoint)))
    (is (= {:endpoint endpoint :host host :port port}
           (client/parse-ha-endpoint endpoint))))
  (doseq [endpoint invalid-endpoints]
    (is (nil? (hu/parse-endpoint endpoint)))
    (is (nil? (client/parse-ha-endpoint endpoint)))
    (is (nil? (remote/ha-endpoint-uri "db" endpoint {}))))
  (doseq [endpoint ["[::1]:8898" "::1:8898"]]
    (is (= "dtlv://user:pass@[::1]:8898/db"
           (remote/ha-endpoint-uri
             "db" endpoint
             {:ha-client-credentials {:username "user" :password "pass"}})))))

(deftest retry-endpoints-skip-invalid-ports-and-deduplicate
  (is (= [[{:endpoint "[::1]:08898" :host "[::1]" :port 8898}]
          #{"[::1]:8898"}]
         (client/collect-ha-retry-endpoints
           #{} (concat invalid-endpoints ["[::1]:08898" "[::1]:8898"])))))

(deftest pinned-write-routing
  (let [send! (fn [endpoint]
                (routing/normal-request
                  nil :tx-data ["db"] true nil nil
                  {:client-routing-context (constantly {})
                   :client-retry-context (constantly nil)
                   :read-preferred-ha-endpoint (constantly endpoint)
                   :attempt-ha-endpoint-request
                   (fn [_ _ host port & _] {:kind :success :result [host port]})
                   :request (constantly {:result :ordinary})}))]
    (is (= ["::1" 8898] (send! "::1:8898")))
    (doseq [endpoint invalid-endpoints]
      (is (= :ordinary (send! endpoint))))))

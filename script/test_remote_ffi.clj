;; Run the C ABI round trip against a temporary JVM server.
;; clojure -M:test script/test_remote_ffi.clj

(set! *warn-on-reflection* true)
(set! *unchecked-math* :warn-on-boxed)

(require '[datalevin.client :as client]
         '[datalevin.test.core :as test])

(test/server-fixture
  (fn []
    (let [cmd    ["cargo" "test" "--locked" "--manifest-path"
                  "src/rust/Cargo.toml" "-p" "datalevin-ffi" "--features"
                  "graal" "--test" "ffi" "remote_round_trip_through_c_abi"
                  "--" "--ignored" "--exact"]
          runner (ProcessBuilder. ^java.util.List cmd)]
      (.put (.environment runner) "DATALEVIN_TEST_SERVER"
            (str "127.0.0.1:" client/*default-port*))
      (when-not (zero? (.waitFor (.start (.inheritIO runner))))
        (throw (ex-info "Remote C ABI test failed" {}))))))

(shutdown-agents)

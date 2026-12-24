(ns datalevin.json-convert-test
  (:require
   [clojure.test :refer [deftest is]]
   [datalevin.json-api.request :as request]
   [datalevin.mcp.arguments :as arg])
  (:import
   [java.util HashMap]))

(deftest object-arguments-preserve-api-errors
  (let [args {"x" 1}]
    (doseq [[normalize message data]
            [[request/require-map "Request args must be a JSON object."
              {:code :invalid-request}]
             [#(arg/require-map % "opts") "opts must be an object."
              {:code :invalid-params :field "opts"}]]]
      (is (= {} (normalize nil)))
      (is (identical? args (normalize args)))
      (let [converted (normalize (HashMap. args))]
        (is (map? converted))
        (is (= args converted)))
      (is (= [message data]
             (try (normalize [])
                  (catch clojure.lang.ExceptionInfo e
                    [(ex-message e) (ex-data e)])))))))

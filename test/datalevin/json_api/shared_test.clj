(ns datalevin.json-api.shared-test
  (:require
   [clojure.test :refer [deftest is]]
   [datalevin.json-api.shared :as shared]
   [datalevin.json-convert :as jc]))

(deftest validation-errors-preserve-message-and-field
  (doseq [[op field value message]
          [["hexify-string" "s" 42 "s must be a string."]
           ["squuid-time-millis" "uuid" "bad" "uuid must be a valid UUID."]]]
    (let [request  {"op" op "args" {field value}}
          response (-> request jc/write-json-string shared/exec
                       jc/read-json-string)]
      (is (false? (get response "ok")))
      (is (= message (get response "error")))
      (is (= {:code :invalid-request :field field} (get response "data"))))))

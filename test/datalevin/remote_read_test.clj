(ns datalevin.remote-read-test
  (:require
   [clojure.test :refer [deftest is use-fixtures]]
   [datalevin.core :as d]
   [datalevin.interpret :refer [inter-fn]]
   [datalevin.test.core :refer [server-fixture]]))

(use-fixtures :once server-fixture)

(deftest visit-with-explicit-types-defaults-to-raw-pairs
  (let [uri     (str "dtlv://datalevin:datalevin@localhost/" (random-uuid))
        visitor (inter-fn [_pair] :datalevin/terminate-visit)]
    (d/with-kv [kv uri]
      (d/open-dbi kv "items")
      (d/transact-kv kv "items" [[:put 1 "one"]] :long :string)
      (is (nil? (d/visit kv "items" visitor [:all] :long :string))))))

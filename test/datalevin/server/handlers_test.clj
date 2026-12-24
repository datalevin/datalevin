(ns datalevin.server.handlers-test
  (:require
   [clojure.test :refer [deftest is testing]]
   [datalevin.bits :as b]
   [datalevin.constants :as c]
   [datalevin.interpret :refer [inter-fn]]
   [datalevin.server.api :as api]
   [datalevin.server.handlers :as handlers]))

(deftest function-decoding-only-changes-the-function-argument
  (let [frozen (b/serialize (inter-fn [x] (inc x)))
        decode (#'handlers/with-function-arg (fn [_ _ _ msg] (:args msg)))]
    (doseq [args [["db" :attr frozen frozen] (list "db" :attr frozen frozen)]]
      (let [[db attr f value] (decode nil nil nil {:args args})]
        (is (= ["db" :attr] [db attr]))
        (is (= 2 (f 1)))
        (is (identical? frozen value))))))

(deftest result-streaming-threshold
  (let [limit c/+wire-datom-batch-size+
        deps  {:write-message (fn [_ reply] reply)
               :copy-out      (fn [_ data size] [:copy data size])}
        batch (vec (range limit))]
    (doseq [value [nil false 42 (pop batch)]]
      (is (= {:type :command-complete :result value}
             (api/write-or-copy-result! deps nil value))))
    (is (= [:copy batch limit] (api/write-or-copy-result! deps nil batch)))))

(deftest follower-rejects-application-reads-before-dispatch
  (let [deps {:db-state  (constantly {:ha-authority :active
                                      :ha-role      :follower})
              :get-store (constantly nil)
              :store     (constantly nil)}]
    (doseq [op [:get-range :batch-kv :entries :range-filter :list-range-keep
                :doc-count :search-vec :pull :q :fulltext-datoms]]
      (testing (name op)
        (let [message {:type op :args ["db"]}
              error   (try
                        ((handlers/handler-map op) deps nil nil message)
                        (catch clojure.lang.ExceptionInfo e (ex-data e)))]
          (is (= :ha/read-rejected (:error error)))
          (is (= :not-leader (:reason error))))))))

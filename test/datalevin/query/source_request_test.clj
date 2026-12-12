(ns datalevin.query.source-request-test
  (:require
   [clojure.test :refer [deftest is]]
   [datalevin.query.source :as source]
   [datalevin.query.source.control :as control]))

(defn- category
  [f]
  (try (f) nil (catch clojure.lang.ExceptionInfo e (:category (ex-data e)))))

(deftest continuations-are-not-counted-as-external-requests
  ;; A cursor's later pages wait for concurrency like any request but do not
  ;; spend :external-requests, which bounds the requests that start work.
  (let [ctl     (control/create {:limits {:external-requests 2
                                          :concurrent-requests 1}})
        limiter (source/request-limiter ctl {:max-concurrent-requests 1
                                             :rate-limit nil})]
    (try
      (.close (source/acquire-request! limiter))
      (dotimes [_ 100]
        (.close (source/acquire-request! limiter {:continuation? true})))
      (is (= 1 (:external-requests (control/usage ctl))))
      (is (zero? (:concurrent-requests (control/usage ctl))))
      (.close (source/acquire-request! limiter))
      (is (= 2 (:external-requests (control/usage ctl))))
      (is (= :external-requests
             (category #(.close (source/acquire-request! limiter)))))
      (.close (source/acquire-request! limiter {:continuation? true}))
      (finally
        (.close ^java.io.Closeable limiter)
        (control/close! ctl)))))

(ns datalevin.provider-test
  (:require
   [clojure.test :refer [deftest is]]
   [datalevin.embedding :as embedding]
   [datalevin.provider :as provider]))

(deftest lazy-provider-retries-and-closes-once
  (let [calls  (atom 0)
        closed (atom [])
        init   (fn [_]
                 (when (= 1 (swap! calls inc))
                   (throw (ex-info "unavailable" {})))
                 :ready)
        {:keys [ensure! close!]}
        (provider/lazy-lifecycle {} init #(swap! closed conj %) "closed")]
    (is (thrown-with-msg? Exception #"unavailable" (ensure!)))
    (is (= :ready (ensure!) (ensure!)))
    (close!)
    (close!)
    (is (thrown-with-msg? Exception #"closed" (ensure!)))
    (is (= 2 @calls))
    (is (= [:ready] @closed))))

(deftest close-during-provider-initialization
  (let [started (promise)
        resume  (promise)
        closed  (atom [])
        init    (fn [_]
                  (deliver started true)
                  (deref resume 5000 nil)
                  :late)
        {:keys [ensure! close!]}
        (provider/lazy-lifecycle {} init #(swap! closed conj %) "closed")
        result  (future
                  (try (ensure!)
                       (catch clojure.lang.ExceptionInfo e (ex-message e))))]
    (try
      (is (true? (deref started 5000 false)))
      (close!)
      (finally (deliver resume true)))
    (is (= "closed" (deref result 5000 :timeout)))
    (close!)
    (is (= [:late] @closed))))

(deftest invalid-metadata-does-not-publish-dimensions
  (let [spec {:provider           :openai-compatible
              :model              "test"
              :endpoint           "https://example.invalid/embeddings"
              :embedding-metadata {:embedding/output "invalid"}}]
    (binding [embedding/*openai-compatible-request!*
              (fn [_]
                {:status 200 :body {:data [{:embedding [1.0 2.0]}]}})]
      (with-open [^java.lang.AutoCloseable provider
                  (embedding/init-embedding-provider spec)]
        (is (thrown-with-msg? Exception #"metadata section must be a map"
              (embedding/embed-text provider "test")))
        (is (thrown-with-msg? Exception #"metadata section must be a map"
              (embedding/embedding-dimensions provider)))))))

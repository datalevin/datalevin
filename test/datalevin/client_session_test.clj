(ns datalevin.client-session-test
  (:require
   [clojure.test :refer [deftest is testing]]
   [datalevin.client.request :as cr]
   [datalevin.client.session :as session]))

(deftest checkout-retries-only-after-pool-replacement
  (doseq [bulk? [false true]
          renew? [false true]]
    (testing (str "bulk " bulk? ", renewed " renew?)
      (let [pool   (atom :old)
            events (atom [])
            req    {:type (if bulk? :transact-kv :get-value) :args ["items"]}
            done   {:type :command-complete :result :ok}
            ops
            {:get-pool deref
             :checkout
             (fn [observed read?]
               (swap! events conj [:checkout observed read?])
               (when (= :old observed)
                 (when renew? (reset! pool :new))
                 (throw (ex-info "checkout failed" {})))
               :socket)
             :send-n-receive
             (fn [conn _]
               (swap! events conj [:send conn])
               (if bulk? {:type :copy-in-response} done))
             :copy-in*
             (fn [conn _ data _]
               (swap! events conj [:payload conn data])
               done)
             :release-connection #(swap! events conj [:release %1 %2])}
            run!
            (fn []
              (cr/with-budget (cr/budget 5000 0 nil req)
                (if bulk?
                  (session/copy-in! pool req [:item] 1 ops)
                  (session/request-bound! pool req "localhost" 0 ops))))
            first-try [[:checkout :old (not bulk?)]]]
        (if renew?
          (do
            (is (= done (run!)))
            (is (= (cond-> first-try
                     true (conj [:checkout :new (not bulk?)] [:send :socket])
                     bulk? (conj [:payload :socket [:item]])
                     true (conj [:release :new :socket]))
                   @events)))
          (do
            (is (thrown-with-msg? Exception #"checkout failed" (run!)))
            (is (= first-try @events))))))))

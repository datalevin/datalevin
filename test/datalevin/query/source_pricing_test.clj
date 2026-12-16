(ns datalevin.query.source-pricing-test
  (:require
   [clojure.test :refer [deftest is testing]]
   [datalevin.core :as d]
   [datalevin.query.source :as source]
   [datalevin.query.source.control :as control]
   [datalevin.query.source.fake :as fake]))

(def ^:private query
  '[:find ?key (count ?id) :in $rows $keys
    :where [$rows ?id :row/value ?key] [$keys ?k :key/value ?key]])

(defn- priced-source [facts estimate! & [open!]]
  ;; Offer a relational plan and ordinary fact access if declined.
  (reify
    source/IQuerySource
    (-source-info [_] (source/-source-info facts))
    (-plan-source [_ session request]
      (source/-plan-source facts @session request))
    (-open-session [_ request]
      (let [session (source/-open-session facts request)]
        (reify
          clojure.lang.IDeref
          (deref [_] session)
          source/IQuerySourceSession
          (-session-info [_] (source/-session-info session))
          (-open-cursor [_ open] (source/-open-cursor session open))
          (-cancel-session! [_ reason] (source/-cancel-session! session reason))
          (-close-session! [_] (source/-close-session! session))
          source/IRelationalQuerySession
          (-open-relational-cursor [_ open]
            (if open! (open! open)
                (throw (AssertionError. "Unexpected aggregate execution"))))
          source/IRelationalEstimateSession
          (-estimate-relational [_ open] (estimate! open)))))
    source/IRelationalQuerySource
    (-plan-relational [_ request]
      {:plan {:projection (mapv :variable (:find request))}
       :columns (:columns request)})))

(defn- projected-cursor [{:keys [columns control plan]}]
  (let [rows (case (:projection plan)
               [?v]    [[7] [8]]
               [?e ?v] [[1 7] [2 7] [3 8]])
        n    (count rows)]
    (reify source/IQuerySourceCursor
      (-next-batch! [_ _]
        (let [size (source/batch-charge-bytes columns rows)]
          {:columns columns :rows rows :row-count n :byte-count size
           :exhausted? true
           :reservation (source/reserve! control {:retained-bytes size
                                                  :in-flight-batches 1})}))
      (-cursor-metrics [_]
        {:rows n :read-rows n :batches 1 :read-bytes nil :charged-bytes 0
         :external-requests 0 :elapsed-ns 0})
      (-close-cursor! [_]))))

(deftest local-scalar-projection-pricing
  (let [facts (fake/source (fake/row-info :long)
                           (fake/row-facts [[1 7] [2 7] [3 8]]))
        q     '{:find [?x] :in [$s]
                :where [[$s ?e :row/value ?v] [(inc ?v) ?x]]}
        run   (fn [query distinct-rows expected projection probes]
                (let [estimates (atom [])
                      opens     (atom [])
                      provider
                      (priced-source
                        facts
                        (fn [open]
                          (let [cols (get-in open [:plan :projection])]
                            (swap! estimates conj cols)
                            (when distinct-rows
                              {:rows (if (= '[?v] cols) distinct-rows 10000)
                               :row-bytes 32 :request-ns 1 :fetch-rows 128
                               :source-cost (if (= '[?v] cols) 500 100)
                               :join-rows 10000})))
                        (fn [open]
                          (swap! opens conj (get-in open [:plan :projection]))
                          (projected-cursor open)))]
                  (is (= expected (set (d/q query provider))))
                  (is (= [projection] @opens))
                  (is (= probes (count @estimates)))))]
    (testing "only fewer distinct inputs justify source deduplication"
      (run q 2 #{[8] [9]} '[?v] 2)
      (run q 10000 #{[8] [9]} '[?e ?v] 2)
      (run q nil #{[8] [9]} '[?e ?v] 1)
      (doseq [planning [{:estimate-max-requests 1} {:estimate-budget-ms 0}
                        {:max-alternatives 1}]]
        (run (assoc q :query-source {:planning planning})
             2 #{[8] [9]} '[?e ?v] 0)))
    (testing "a calibrated source cost can outweigh the transfer savings"
      (let [opts {:source-ns-per-cost-unit 100000}]
        (run (assoc q :query-source {:planning opts})
             2 #{[8] [9]} '[?e ?v] 2)
        (run (assoc q :query-source
                    {:planning (assoc opts :cost-model :cardinality)})
             2 #{[8] [9]} '[?v] 2)))
    (testing "observable entities never compete with a narrower projection"
      (run (assoc q :find '[(count ?x)] :with '[?e]) 2 #{[3]} '[?e ?v] 0)
      (run (assoc q :find '[?e ?x]) 2 #{[1 8] [2 8] [3 9]} '[?e ?v] 0)
      (run (update q :where conj '[(> ?x ?e)]) 2 #{[8] [9]} '[?e ?v] 0)
      (run (assoc-in q [:where 1 0] '(+ ?v ?e))
           2 #{[8] [9] [11]} '[?e ?v] 0))
    (testing "a wildcard already exposes only the inputs"
      (run (assoc-in q [:where 0 1] '_) 2 #{[8] [9]} '[?v] 0))))

(defn- run-priced [estimate! & [hooks]]
  (let [info    (assoc-in (fake/row-info)
                          [:logical-schema :attributes :row/value :cardinality]
                          :one)
        facts   (fake/source info [[1 :row/value "a"]] {:hooks hooks})
        lookup  (fake/source
                  (fake/info {:key/value {:entity-type :long
                                          :value-type :string}}
                             {:compute-context-id :lookup})
                  [[2 :key/value "a"]])
        calls   (atom [])
        rows    (priced-source facts
                               (fn [{:keys [control]}]
                                 (swap! calls conj control)
                                 (estimate! control)))
        result  (try (d/q query rows lookup)
                     (catch clojure.lang.ExceptionInfo e (ex-data e)))
        events  (frequencies (map first @(:events facts)))]
    (is (= 1 (count @calls)))
    (is (= 1 (:acquire events) (:close-session events)))
    (doseq [ctl @calls]
      (is (zero? (:retained-bytes (control/usage ctl)))))
    [result (get events :open 0)]))

(deftest grouped-estimate-and-probe-share-a-budget
  ;; The anti-join allows the ungrouped probe to delegate too. Without
  ;; :join-rows, pricing needs both estimates to justify a split.
  (let [info   (-> (fake/row-info)
                   (assoc :datalevin.query.source/anti-join-relational? true)
                   (assoc-in [:logical-schema :attributes :row/value
                              :cardinality] :one))
        facts  (fake/source info [[1 :row/value "a"]])
        lookup (fake/source
                 (fake/info {:key/value {:entity-type :long
                                         :value-type :string}}
                            {:compute-context-id :lookup})
                 [[2 :key/value "a"]])
        q      (conj query '(not [$rows ?id :row/value "excluded"]))]
    (doseq [[requests millis expected] [[0 10000 0] [1 10000 1]
                                        [2 10000 2] [2 0 0] [2 1 1]]]
      (let [planning {:estimate-max-requests requests
                      :estimate-budget-ms millis}
            calls    (atom 0)
            rows     (priced-source
                       facts
                       (fn [_]
                         (swap! calls inc)
                         (when (= 1 millis) (Thread/sleep 10))
                         {:rows 1 :row-bytes 32 :request-ns 1 :fetch-rows 1}))
            query    (conj q :query-source {:planning planning})]
        (is (= #{["a" 1]} (set (d/q query rows lookup))))
        (is (= expected @calls) (pr-str planning))))))

(deftest terminal-pricing-failures-stop-execution
  (doseq [error [:query-source/cancelled :query/timeout
                 :query-source/unauthorized :query-source/stale-definition
                 :query-source/snapshot-lost :query-source/provider
                 :query-source/limit]]
    (testing (str error)
      (let [[result opens]
            (run-priced (fn [_] (throw (ex-info "Pricing failed"
                                                {:error error}))))]
        (is (= error (:error result)))
        (is (zero? opens)))))
  (testing "the estimator's own memory failure cannot trigger a fresh attempt"
    (let [[result opens]
          (run-priced #(source/reserve! % {:retained-bytes Long/MAX_VALUE}))]
      (is (= :query-source/limit (:error result)))
      (is (= :retained-bytes (:category result)))
      (is (zero? opens))))
  (testing "cancellation wins even when the estimator declines"
    (let [[result opens]
          (run-priced #(control/cancel! % {:error :query-source/cancelled
                                           :phase :planning}))]
      (is (= :query-source/cancelled (:error result)))
      (is (zero? opens)))))

(deftest snapshot-loss-during-pricing-after-a-memory-retry
  (let [attempts (atom 0)
        acquire! (fn [{:keys [control]}]
                   (when (= 1 (swap! attempts inc))
                     (source/reserve! control
                                      {:retained-bytes Long/MAX_VALUE})))
        [result opens]
        (run-priced (fn [_]
                      (throw (ex-info "Snapshot lost"
                                      {:error :query-source/snapshot-lost})))
                    {:acquire acquire!})]
    (is (= 2 @attempts))
    (is (= :query-source/snapshot-lost (:error result)))
    (is (zero? opens))))

(deftest declined-pricing-uses-the-original-session
  (doseq [estimate! [(constantly nil)
                     (fn [_]
                       (throw (ex-info "No estimate"
                                       {:error :query-source/unsupported})))]]
    (let [[result opens] (run-priced estimate!)]
      (is (= #{["a" 1]} (set result)))
      (is (= 1 opens)))))

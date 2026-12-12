(ns datalevin.query.bound-top-k-test
  (:require
   [clojure.test :refer [deftest is testing]]
   [datalevin.core :as d]
   [datalevin.query :as q]
   [datalevin.query.execute.bound-top-k :as bound-top-k]))

(def ^:private schema
  {:person/number {:db/valueType :db.type/long}
   :person/name   {:db/valueType :db.type/string}
   :person/alias  {:db/valueType :db.type/string
                   :db/cardinality :db.cardinality/many}})

(def ^:private query
  '{:find [?number ?name ?score]
    :in [$ [[?person ?score]]]
    :where [[?person :person/number ?number]
            [?person :person/name ?name]]
    :order-by [[?score :desc ?number :asc]]
    :offset 4
    :limit 7})

(defn- conventional [form db rows]
  (binding [bound-top-k/*enabled?* false]
    (d/q form db rows)))

(deftest bound-top-k-uses-a-tie-complete-prefix-after-enrichment
  (with-open [^java.lang.AutoCloseable conn
              (d/create-conn nil schema {:background-sampling? false})]
    (let [ids (range 1 1025)]
      (d/transact! conn
        (mapv (fn [id]
                (let [number (quot id 2)]
                  (cond-> {:db/id id :person/number number
                           :person/alias ["a" "b"]}
                    (< 16 id) (assoc :person/name (str "Person " number)))))
              ids))
      (binding [q/*cache?* false]
        (let [db   @conn
              rows (mapv #(vector % (- 200 (quot (dec %) 8))) ids)]
          (testing "missing and duplicate projections trigger wider prefixes"
            (let [expected (conventional query db rows)
                  explain  (d/explain {:run? true} query db rows)]
              (is (= 7 (count expected)))
              (is (= expected (:result explain)))
              (is (= expected ((d/prepare-q db query) [rows])))
              (is (= :bound-top-k
                     (get-in explain [:executed-plan-alternative :kind])))
              (is (= 3 (get-in explain [:bound-top-k :batches])))
              (is (= 64 (get-in explain [:bound-top-k :prefix-size])))))
          (testing "ascending order and numeric positions retain cutoff ties"
            (let [form (assoc query :order-by [[2 :asc 0 :desc]] :offset 3)
                  plan (d/explain {:run? true} form db rows)]
              (is (= (conventional form db rows) (:result plan)))
              (is (= 16 (get-in plan [:bound-top-k :prefix-size])))))
          (testing "a materialized set supports the same bounded plan"
            (let [input (set rows)
                  plan (d/explain {:run? true} query db input)]
              (is (= (conventional query db input) (:result plan)))
              (is (= :bound-top-k
                     (get-in plan [:executed-plan-alternative :kind])))))
          (testing "a large tie and unsupported key types use the full plan"
            (doseq [[input reason]
                    [[(mapv #(vector % 1) ids) :lookup-budget]
                     [(mapv #(vector % (str %)) ids) :unsupported-keys]]]
              (let [explain (d/explain {:run? true} query db input)]
                (is (= (conventional query db input) (d/q query db input)))
                (is (= reason (get-in explain [:bound-top-k :reason]))))))
          (testing "many-valued enrichment uses ordinary lookup"
            (let [form (assoc-in query [:where 1 1] :person/alias)
                  plan (d/explain {:run? true} form db rows)]
              (is (= (conventional form db rows) (d/q form db rows)))
              (is (nil? (:bound-top-k plan))))))))))

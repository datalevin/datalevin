(ns datalevin.query.source-rule-union-test
  (:require
   [clojure.test :refer [deftest is testing]]
   [datalevin.core :as d]
   [datalevin.query.source :as source]
   [datalevin.query.source.control :as control]
   [datalevin.query.source.fake :as fake]
   [datalevin.query.source.value :as value]))

(def ^:private query
  '{:find [?id] :in [$s %] :where [(match ?id)]})

(def ^:private rules
  '[[(match ?id) [$s ?id :row/value "a"]]
    [(match ?id) [$s ?id :row/value "b"]]])

(defn- run-union [rows limits explain-options]
  (let [first?   (atom true)
        opened   (atom [])
        acquire! (fn [{:keys [control]}]
                   ;; Force only the original plan over its memory limit.
                   (when (compare-and-set! first? true false)
                     (source/reserve! control
                                      {:retained-bytes Long/MAX_VALUE})))
        open!    (fn [{:keys [control]}]
                   (swap! opened conj [control (control/usage control)]))
        provider (fake/source (fake/row-info) (fake/row-facts rows)
                              {:hooks {:acquire acquire! :open open!}})
        q        (assoc query :query-source {:limits limits})
        result   (try
                   (if explain-options
                     (d/explain explain-options q provider rules)
                     (d/q q provider rules))
                   (catch clojure.lang.ExceptionInfo e (ex-data e)))]
    (doseq [[ctl] @opened]
      (is (every? zero? (map (control/usage ctl)
                             [:result-rows :result-bytes :retained-bytes]))))
    [result (mapv second @opened)]))

(deftest rule-union-owns-results-across-variants
  (let [rows   [[1 "a"] [2 "b"]]
        bytes  (+ 256 (long (value/copy-charge [1])))
        limits {:result-rows 2 :result-bytes (* 2 bytes)}
        [result usage] (run-union rows limits nil)]
    (is (= #{[1] [2]} result))
    (is (= [0 1] (mapv :result-rows usage)))
    (is (= [0 bytes] (mapv :result-bytes usage)))
    (let [[plan] (run-union rows limits {:run? true})]
      (is (= [1 1] (mapv #(get-in % [:plan :result-rows])
                         (:rule-variants plan)))))
    (testing "planning alone consumes no result quota"
      (let [[plan opened] (run-union rows {:result-rows 0} {:run? false})]
        (is (= 2 (count (:rule-variants plan))))
        (is (empty? opened))
        (is (not (contains? plan :result-rows)))))
    (testing "the next variant sees retained rows from the first"
      (let [[_ empty-first] (run-union [[1 "z"] [2 "b"]] limits nil)]
        (is (<= (+ bytes (long (:retained-bytes (second empty-first))))
                (long (:retained-bytes (second usage)))))))
    (doseq [options [nil {:run? true}]
            [category maximum] [[:result-rows 1] [:result-bytes bytes]]]
      (let [[error] (run-union rows {category maximum} options)]
        (is (= :query-source/limit (:error error)))
        (is (= category (:category error)))
        (is (= maximum (:maximum error)))))
    (testing "overlapping bodies charge both outputs before set union"
      (let [same [[1 "a"] [1 "b"]]]
        (is (= #{[1]} (first (run-union same {:result-rows 2} nil))))
        (is (= :result-rows
               (:category (first (run-union same {:result-rows 1} nil)))))))))

(ns datalevin.query.optimizer.hash-probe-test
  (:require
   [clojure.test :refer [deftest is use-fixtures]]
   [datalevin.bits :as bits]
   [datalevin.constants :as c]
   [datalevin.core :as d]
   [datalevin.query.optimizer.allowance :as allowance]
   [datalevin.query.optimizer.evidence :as evidence]
   [datalevin.query.optimizer.hash-probe :as probe]
   [datalevin.query.plan.hash-join :as hash-join]
   [datalevin.test.core :refer [db-fixture]])
  (:import
   [java.io Closeable]))

(use-fixtures :each db-fixture)

(deftest sip-cutoff-remains-strict-for-large-estimates
  (let [link   {:type :_ref}
        domain (quot Long/MAX_VALUE 5)
        cutoff (* 5 domain)]
    (binding [c/sip-ratio-threshold 5]
      (doseq [[n rows expected] [[domain cutoff false]
                                 [domain (inc cutoff) true]
                                 [(inc domain) Long/MAX_VALUE false]]]
        (is (= expected (probe/late-sip? link n rows)))
        (is (= expected (probe/reuse-domain? n rows Long/MAX_VALUE)))))
    (binding [c/sip-ratio-threshold 0]
      (is (probe/late-sip? link Long/MAX_VALUE 1))
      (is (not (probe/late-sip? link Long/MAX_VALUE 0))))))

(deftest sip-ranges-preserve-the-target-restriction
  (let [step   {:range [[[:closed -5] [:closed 5]]]}
        narrow #(#'hash-join/modify-init-step-for-sip step (bits/bitmap64 %))]
    (is (= [] (:range (narrow [8 9]))))
    (binding [c/sip-range-threshold 1]
      (is (= [] (:range (narrow [8 9]))))
      (let [{:keys [range pred]} (narrow [-3 2])]
        (is (= (:range step) range))
        (is (every? pred [-3 2]))
        (is (not (pred 0)))))))

(deftest probe-requires-a-complete-domain
  (with-open [^Closeable conn (d/create-conn nil {} {:wal? false})]
    (let [calls  (atom [])
          target {:attr :rank :initial-rows 10000000}
          choose (fn [database rows]
                   (reset! calls [])
                   (probe/decide database target 1025
                                 (fn [start end]
                                   (swap! calls conj [start end])
                                   rows)))
          skip   (evidence/with-acquisition-policy
                   @conn :no-degree-reads
                   #(when (= :hash-probe (:quantity %)) :skip))]
      (is (= :policy (:reason (choose skip 1))))
      (is (empty? @calls))
      (let [dense (choose @conn 100000000)]
        (is (= :scan (:method dense)))
        (is (= 1024 (:degree-lookups dense)))
        (is (= [[0 1024]] @calls)))
      (binding [allowance/*limits* {:positions 1024}]
        (binding [allowance/*account* (allowance/account true)]
          (let [partial (choose @conn 1)
                report  (allowance/report)]
            (is (= [:scan :budget 1024]
                   ((juxt :method :reason :degree-lookups) partial)))
            (is (= [[0 1024]] @calls))
            (is (= {:positions 1024 :declined 1}
                   (get-in report [:charges :hash-probe]))))))
      (let [sparse (choose @conn 1)]
        (is (= :probe (:method sparse)))
        (is (= 1025 (:degree-lookups sparse)))
        (is (= [[0 1024] [1024 1025]] @calls)))
      (is (thrown? ArithmeticException
                   (probe/decide @conn target 1
                                 (fn [_ _] (throw (ArithmeticException.)))))))))

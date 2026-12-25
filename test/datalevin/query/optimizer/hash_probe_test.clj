(ns datalevin.query.optimizer.hash-probe-test
  (:require
   [clojure.test :refer [deftest is use-fixtures]]
   [datalevin.bits :as bits]
   [datalevin.constants :as c]
   [datalevin.core :as d]
   [datalevin.pipe :as pipe]
   [datalevin.query.optimizer.allowance :as allowance]
   [datalevin.query.optimizer.evidence :as evidence]
   [datalevin.query.optimizer.hash-probe :as probe]
   [datalevin.query.optimizer.predicate-probe :as predicate-probe]
   [datalevin.query.plan :as plan]
   [datalevin.query.plan.hash-join :as hash-join]
   [datalevin.test.core :refer [db-fixture]])
  (:import
   [java.io Closeable]
   [org.eclipse.collections.impl.list.mutable FastList]))

(use-fixtures :each db-fixture)

(deftest piped-lookup-budget-scales-with-bitmap-scan
  (let [target {:lookup true :bitmap? true :initial-rows 524288}]
    (is (nil? (probe/input-limit (dissoc target :lookup))))
    (is (= 4096 (probe/input-limit (dissoc target :bitmap?))))
    (is (= 4096 (probe/input-limit (assoc target :initial-rows 256))))
    (is (= 8192 (probe/input-limit target)))
    (is (= 32768 (probe/input-limit target true)))
    (is (= 4096 (probe/input-limit (dissoc target :bitmap?) true)))
    (binding [c/hash-join-max-probe-keys 6000]
      (is (= 6000 (probe/input-limit target)))
      (is (= 6000 (probe/input-limit target true))))))

(deftest posting-bitmap-competes-only-on-a-complete-domain
  (with-open [^Closeable conn (d/create-conn nil {} {:wal? false})]
    (let [target {:attr :owner :initial-rows 1244716 :bitmap? true}
          choose (fn [db n]
                   (probe/decide db target 6706
                                 (fn [i end] (* n (- end i)))))]
      (is (= :scan (:method (choose @conn 70))))
      (d/with-read-transaction [db conn]
        (is (= :probe (:method (choose db 1))))
        (let [middle (choose db 70)]
          (is (= :posting-bitmap (:method middle)))
          (is (= 8388608 (:bitmap-bits middle)))
          (is (= 6706 (:degree-lookups middle)))
          (is (< (:bitmap-cost middle) (:scan-cost middle))))
        (is (= :scan (:method (choose db 200))))
        (binding [allowance/*limits* {:positions 4096}]
          (binding [allowance/*account* (allowance/account true)]
            (is (= [:scan :budget 4096]
                   ((juxt :method :reason :degree-lookups)
                    (choose db 70))))))))))

(deftest posting-bitmap-preserves-exact-join-and-multiplicity
  (let [schema {:owner {:db/valueType :db.type/ref}
                :tag   {:db/valueType :db.type/string}}
        cols   '[?e #{:tag ?v}]
        init   (plan/map->InitStep
                 {:attr :tag :vars '[?e ?v] :cols cols :mcount 256
                  :range [[[:closed "a"] [:closed "a"]]
                          [[:closed "b"] [:closed "b"]]]})
        lookup (plan/map->MergeScanStep
                 {:index 0 :attrs-v [[:owner {:skip? false}]]
                  :cols (conj cols #{:owner '?k})})
        step   (plan/map->HashJoinStep
                 {:link {:type :_ref :attr :owner :tgt '?e}
                  :link-e '?k :in-cols '[?k ?v] :tgt-size 256
                  :tgt-steps [init lookup]})
        rows   [[1 "a"] [1 "a"] [1 "b"]]]
    (with-open [^Closeable conn (d/create-conn nil schema {:wal? false})]
      (d/transact!
        conn
        (conj (mapv (fn [i]
                      {:db/id (+ 10 i) :owner (if (< i 64) 1 2)
                       :tag (if (zero? i) "a" "b")})
                    (range 255))
              ;; Same low bits as entity 10, different actual owner.
              {:db/id (+ 10 2048) :owner 2 :tag "a"}))
      (d/with-read-transaction [db conn]
        (binding [c/hash-join-min-input-size 32]
          (let [giant (apply str (repeat 600 "x"))
                large (assoc-in step [:tgt-steps 0 :range]
                                [[[:closed giant] [:closed giant]]])
                plan  (predicate-probe/annotate-target
                        db (assoc large :in-size 3))]
            (is (get-in plan [:tgt-steps 0 :sip-lookup]))
            (is (not (get-in plan [:tgt-steps 0 :bitmap?]))))
          (doseq [size [3 256]
                  pipe? [false true]]
            (binding [allowance/*account* (allowance/account true)]
              (let [marked (predicate-probe/annotate-target
                             db (assoc step :in-size size))
                    input  (FastList. ^java.util.Collection
                                      (mapv object-array rows))
                    output (if pipe?
                             (let [out (FastList.)]
                               (plan/step-execute-pipe
                                 marked db (pipe/list-tuple-pipe input) out)
                               out)
                             (plan/step-execute marked db input))]
                (is (= {:posting-bitmap 1}
                       (get-in (allowance/report) [:decisions :hash-probe])))
                (is (= (frequencies
                         (into [[1 "a" 10] [1 "a" 10]]
                               (map #(vector 1 "b" %)) (range 11 74)))
                       (frequencies (map vec output))))))))))))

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

;; clojure -J-Xms2g -J-Xmx8g -M:test script/bench_rule_rounds.clj
(load-file "benchmarks/Pokec-bench/src/pokec_bench/rounds.clj")
(require
 '[clojure.walk :as walk]
 '[datalevin.core :as d]
 '[datalevin.query.cache :as cache]
 '[datalevin.rules.round-test :as fixtures]
 '[pokec-bench.rounds :as rounds])

(def graph
  (vec (for [v (range 100)
             row (cons [v :person/age v]
                       (when-not (zero? (mod v 10))
                         (for [i (range (inc (mod v 5)))]
                           [v :person/friend (mod (+ v 1 (* i 7)) 100)])))]
         row)))

(def samples
  (vec (mapcat (fn [i [x y]] [[i :time x] [i :mass y]])
               (range 100) (cycle @#'fixtures/samples))))

(defn client-slope [limit]
  (loop [t 0
         p 0.01]
    (when rounds/*client-peak* (vreset! rounds/*client-peak* 1))
    (if (= t limit)
      p
      (let [g (d/q '[:find (avg ?g) . :with ?id :in $ ?p
                     :where [?id :time ?x] [?id :mass ?y]
                     [(* ?x ?p) ?prediction]
                     [(- ?prediction ?y) ?error]
                     [(* 2.0 ?error ?x) ?g]] samples p)]
        (recur (inc t) (- p (* 0.001 g)))))))

(defn run-cases [task limit]
  (if (= :rank task)
    (rounds/rank-cases graph limit)
    (let [program (walk/postwalk-replace {'(< ?t 100) (list '< '?t limit)}
                                         @#'fixtures/regression)]
      (rounds/modes
        (fn []
          (d/q '[:find ?p . :in $ % ?n :where (model ?n ?p)]
               samples program limit))
        #(client-slope limit)))))

(defn measure [task limit]
  (let [runs    (run-cases task limit)
        modes   [:full :live :client]
        times   (volatile! {})
        correct ((:full runs))]
    (assert (= correct ((:live runs))))
    (assert (rounds/close-results? correct ((:client runs))))
    (dotimes [pass 10]
      (doseq [mode (take 3 (drop (mod pass 3) (cycle modes)))]
        (let [start  (System/nanoTime)
              result ((runs mode))
              ms     (/ (- (System/nanoTime) start) 1e6)]
          (assert (rounds/close-results? correct result))
          (when (>= pass 3)
            (vswap! times update mode (fnil conj []) ms)))))
    (doseq [mode modes]
      (prn {:task task :updates limit :mode mode
            :median-ms (nth (sort (@times mode)) 3)
            :samples-ms (@times mode)
            :peak-rows (rounds/peak-rows (runs mode))})))
  (flush))

(binding [cache/*cache?* false]
  (doseq [task [:rank :slope]]
    (let [warmup (run-cases task 100)]
      (dotimes [_ 3]
        (doseq [run (vals warmup)] (run))))
    (doseq [limit [5 20 100]]
      (measure task limit))))
(shutdown-agents)

;; clojure -J-Xms2g -J-Xmx8g -M:test script/bench_rule_rounds.clj
;; For Pokec stores and update counts, see doc/measurements/pokec-cozo/rules.md.
(require
 '[clojure.walk :as walk]
 '[datalevin.core :as d]
 '[datalevin.query.cache :as cache]
 '[datalevin.rules :as rules]
 '[datalevin.rules.round :as round]
 '[datalevin.rules.round-test :as fixtures])

(def graph
  (vec (for [v (range 100)
             row (cons [v :node/id v]
                       (when-not (zero? (mod v 10))
                         (for [i (range (inc (mod v 5)))]
                           [v :edge/to (mod (+ v 1 (* i 7)) 100)])))]
         row)))

(def samples
  (vec (mapcat (fn [i [x y]] [[i :time x] [i :mass y]])
               (range 100) (cycle @#'fixtures/samples))))

(def ^:dynamic *client-peak* nil)

(defn client-rank [source limit [degrees vertices incoming]]
  (let [degree (into {} (d/q degrees source))
        nodes  (d/q vertices source)
        n      (count nodes)]
    (loop [t     0
           ranks (zipmap nodes (repeat (/ 1.0 n)))]
      (when *client-peak*
        (vswap! *client-peak* max (+ (count ranks) (count degree) 1)))
      (if (= t limit)
        ranks
        (let [parts (for [[v r] ranks :when (degree v)] [v (/ r (degree v))])
              in    (into {} (d/q incoming source parts))
              mass  (reduce + (for [[v r] ranks :when (nil? (degree v))] r))
              score (fn [v]
                      (+ (/ 0.15 n) (* 0.85 (+ (in v 0.0) (/ mass n)))))]
          (recur (inc t)
                 (into {} (map (fn [v] [v (score v)])) (keys ranks))))))))

(defn client-slope [limit]
  (loop [t 0
         p 0.01]
    (when *client-peak* (vreset! *client-peak* 1))
    (if (= t limit)
      p
      (let [g (d/q '[:find (avg ?g) . :with ?id :in $ ?p
                     :where [?id :time ?x] [?id :mass ?y]
                     [(* ?x ?p) ?prediction]
                     [(- ?prediction ?y) ?error]
                     [(* 2.0 ?error ?x) ?g]] samples p)]
        (recur (inc t) (- p (* 0.001 g)))))))

(defn modes [run client]
  {:full #(binding [rules/*keep-temporal-intermediates* true] (run))
   :live run
   :client client})

(defn rank-cases [source attributes limit]
  (let [forms   (assoc attributes '(< ?t 20) (list '< '?t limit))
        program (walk/postwalk-replace forms @#'fixtures/pagerank)
        queries (walk/postwalk-replace
                  forms
                  '[[:find ?v (count ?w) :where [?v :edge/to ?w]]
                    [:find [?v ...] :where [?v :node/id _]]
                    [:find ?w (sum ?p) :with ?v :in $ [[?v ?p]]
                     :where [?v :edge/to ?w]]])]
    (modes (fn []
             (into {} (d/q '[:find ?v ?r :in $ % ?n :where (rank ?n ?v ?r)]
                           source program limit)))
           #(client-rank source limit queries))))

(defn run-cases [task limit]
  (if (= :rank task)
    (rank-cases graph {} limit)
    (let [program (walk/postwalk-replace {'(< ?t 100) (list '< '?t limit)}
                                         @#'fixtures/regression)]
      (modes (fn []
               (d/q '[:find ?p . :in $ % ?n :where (model ?n ?p)]
                    samples program limit))
             #(client-slope limit)))))

(defn peak-rows [run]
  ;; The history and a recursive relation may share the same tuple array.
  (let [peak  (volatile! 0)
        watch (fn [_ history rels]
                (let [rows (java.util.IdentityHashMap.)]
                  (doseq [row history] (.put rows row true))
                  (doseq [rel (vals rels)
                          row (:tuples rel)]
                    (.put rows row true))
                  (vswap! peak max (.size rows))))]
    (binding [round/*observe-round* watch
              *client-peak* peak]
      (run))
    (assert (pos? @peak))
    @peak))

(defn close-results? [x y]
  (if (map? x)
    (and (= (set (keys x)) (set (keys y)))
         (every? #(close-results? (x %) (y %)) (keys x)))
    (if (or (zero? x) (zero? y))
      (.equals ^Double x y)
      (< (abs (- x y)) 1.0e-12))))

(defn measure [task limit]
  (let [runs    (run-cases task limit)
        modes   [:full :live :client]
        times   (volatile! {})
        correct ((:full runs))]
    (assert (= correct ((:live runs))))
    (assert (close-results? correct ((:client runs))))
    (dotimes [pass 10]
      (doseq [mode (take 3 (drop (mod pass 3) (cycle modes)))]
        (let [start  (System/nanoTime)
              result ((runs mode))
              ms     (/ (- (System/nanoTime) start) 1e6)]
          (assert (close-results? correct result))
          (when (>= pass 3)
            (vswap! times update mode (fnil conj []) ms)))))
    (doseq [mode modes]
      (prn {:task task :updates limit :mode mode
            :median-ms (nth (sort (@times mode)) 3)
            :samples-ms (@times mode)
            :peak-rows (peak-rows (runs mode))})))
  (flush))

(binding [cache/*cache?* false]
  (if (seq *command-line-args*)
    ((requiring-resolve 'bench-pokec-rules/run)
     *command-line-args* rank-cases peak-rows close-results?)
    (doseq [task [:rank :slope]]
      (let [warmup (run-cases task 100)]
        (dotimes [_ 3]
          (doseq [run (vals warmup)] (run))))
      (doseq [limit [5 20 100]]
        (measure task limit)))))
(shutdown-agents)

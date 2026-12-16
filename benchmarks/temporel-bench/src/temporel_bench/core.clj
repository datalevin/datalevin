(ns temporel-bench.core
  "Seeded inputs and independent checks for four Temporel workloads."
  (:require
   [datalevin.core :as d]
   [datalevin.query :as q]
   [datalevin.query.cache :as cache]
   [datalevin.timeout :as timeout]
   [temporel-bench.queries :as queries])
  (:import
   [java.util Random]))

(defn data [n]
  (let [rng (Random. 396)]
    (mapv (fn [i]
            {:db/id   i
             :v       (- (.nextInt rng 201) 100)
             :initial (.nextDouble rng)
             :factor  (+ 0.95 (* 0.1 (.nextDouble rng)))
             :x       (.nextInt rng 101)
             :y       (.nextInt rng 101)})
          (range 1 (inc n)))))

(defn- square [x] (* x x))

(defn- windows [rows width z?]
  ;; Rescan each complete window. Compute deviations from its mean directly.
  (let [xs (mapv :v rows)]
    (mapv (fn [i]
            (let [values (subvec xs (- i width) i)
                  sum    (reduce + values)
                  mean   (/ sum (double width))
                  sd     (when z?
                           (Math/sqrt
                             (/ (reduce + (map #(square (- % mean)) values))
                                width)))]
              [i (cond
                   (not z?) sum
                   (zero? sd) 0.0
                   :else (/ (- (peek values) mean) sd))]))
          (range width (inc (count xs))))))

(defn- products [rows steps]
  (mapv (fn [{:keys [db/id initial factor]}]
          [id (* initial (Math/pow factor steps))])
        rows))

(defn- centers [rows steps]
  (let [points (mapv (juxt :x :y) rows)
        dist   (fn [[x y] [a b]] (+ (square (- x a)) (square (- y b))))
        update-centers
        (fn [[a b]]
          (let [groups (group-by #(if (< (dist % b) (dist % a)) 1 0) points)]
            (mapv (fn [k]
                    (let [ps (groups k)]
                      (mapv #(double (/ (reduce + (map % ps)) (count ps)))
                            [first second])))
                  [0 1])))]
    (mapv into [[0] [1]]
          (nth (iterate update-centers [[25.0 25.0] [75.0 75.0]]) steps))))

(defn- matches? [expected actual]
  (if (double? expected)
    (and (double? actual)
         (<= (abs (- expected actual)) 1e-10))
    (= expected actual)))

(defn check! [task expected actual]
  (when-not (= (count expected) (count actual))
    (throw (ex-info "Wrong result size" {:task task :rows (count actual)
                                         :expected (count expected)})))
  (doseq [[a b] (map vector expected (sort-by first actual))]
    (when-not (and (= (count a) (count b))
                   (every? true? (map matches? a b)))
      (throw (ex-info "Wrong result" {:task task :expected a :actual b})))))

(def cases
  [[:win-sum 30] [:win-zscore 10] [:win-zscore 30]
   [:hadamard 10] [:k-means 10]])

(defn expected [rows task parameter]
  (case task
    :win-sum    (windows rows parameter false)
    :win-zscore (windows rows parameter true)
    :hadamard   (products rows parameter)
    :k-means    (centers rows parameter)))

(defn workloads [db rows]
  (for [[task parameter] cases
        :let [query (case task
                      :win-sum    queries/win-sum
                      :win-zscore queries/win-zscore
                      :hadamard   queries/hadamard
                      :k-means    queries/k-means)]]
    [task parameter (query db parameter) (expected rows task parameter)]))

(defn timed [run]
  (let [start  (System/nanoTime)
        result (run)]
    [(/ (- (System/nanoTime) start) 1e6) result]))

(defn- warmup [task trial]
  ;; The batch queries used to depend on the slow window queries to warm
  ;; shared JVM code. Give them their own warmup, capped for large inputs.
  (let [limit (case task :hadamard 128 :k-means 32 1)
        start (System/nanoTime)]
    (loop [i 1]
      (trial)
      (if (and (< i limit)
               (< (- (System/nanoTime) start) 2000000000))
        (recur (inc i))
        i))))

(defn measure
  "Warm up and time three calls, checking every materialized result.
   A native harness can supply its own elapsed time alongside the rows."
  [n task parameter answer run]
  (let [trial   (fn []
                  (let [[ms result] (run)]
                    (check! task answer result)
                    ms))
        warmups (warmup task trial)
        samples (vec (repeatedly 3 trial))]
    {:task task :n n :parameter parameter :rows (count answer)
     :warmups warmups :median-ms (second (sort samples)) :samples-ms samples}))

(defn- check-size [n]
  (when-not (and (pos-int? n)
                 (>= n 30))
    (throw (ex-info "Expected a size of at least 30" {:size n})))
  n)

(defn sizes [args]
  (if (seq args) (mapv (comp check-size parse-long) args) [512 2048]))

(defn- with-workloads [rows heads? f]
  (binding [q/*cache?* false
            cache/*cache?* false]
    (with-open [conn (d/create-conn nil {} {:background-sampling? false})]
      (d/transact! conn rows)
      (f (for [[task parameter run answer] (workloads @conn rows)
               :when (or heads? (not= task :k-means))]
           [task parameter answer
            #(binding [timeout/*deadline* (timeout/to-deadline 30000)]
               (timed run))])))))

(defn run-rows [rows heads?]
  (with-workloads rows heads?
    (fn [cases] (mapv #(apply measure (count rows) %) cases))))

(defn release-pass [n heads?]
  (with-workloads (data (check-size n)) heads?
    (fn [cases]
      (let [trial (fn [[task parameter answer run]]
                    (let [[ms result] (run)]
                      (check! task answer result)
                      {:task task :parameter parameter :ms ms}))]
        (run! trial cases)
        (mapv trial cases)))))

(defn run-benchmark [n heads?]
  (run-rows (data (check-size n)) heads?))

(defn -main [& args]
  (try
    (doseq [n (sizes args)
            report (run-benchmark n true)]
      (prn report))
    (finally (shutdown-agents))))

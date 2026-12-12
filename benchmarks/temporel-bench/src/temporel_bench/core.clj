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

(defn workloads [db rows]
  [[:win-sum 30 (queries/win-sum db 30) (windows rows 30 false)]
   [:win-zscore 10 (queries/win-zscore db 10) (windows rows 10 true)]
   [:win-zscore 30 (queries/win-zscore db 30) (windows rows 30 true)]
   [:hadamard 10 (queries/hadamard db 10) (products rows 10)]
   [:k-means 10 (queries/k-means db 10) (centers rows 10)]])

(defn- measure [n [task parameter run expected]]
  (let [trial (fn []
                (binding [timeout/*deadline* (timeout/to-deadline 30000)]
                  (let [start  (System/nanoTime)
                        result (run)
                        ms     (/ (- (System/nanoTime) start) 1e6)]
                    (check! task expected result)
                    ms)))]
    (trial)
    (let [samples (vec (repeatedly 3 trial))]
      {:task task :n n :parameter parameter :rows (count expected)
       :median-ms (second (sort samples)) :samples-ms samples})))

(defn run-benchmark [n heads?]
  (when-not (and (pos-int? n)
                 (>= n 30))
    (throw (ex-info "Expected a size of at least 30" {:size n})))
  (binding [q/*cache?* false
            cache/*cache?* false]
    (with-open [conn (d/create-conn nil {} {:background-sampling? false})]
      (let [rows (data n)]
        (d/transact! conn rows)
        (mapv #(measure n %)
              (for [[task :as work] (workloads @conn rows)
                    :when (or heads? (not= task :k-means))]
                work))))))

(defn -main [& sizes]
  (try
    (doseq [n (if (seq sizes) (map parse-long sizes) [512 2048])
            report (run-benchmark n true)]
      (prn report))
    (finally (shutdown-agents))))

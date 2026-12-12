;; clojure -J-Xmx8g -J-Dclojure.compiler.direct-linking=true -M padding.clj
(require
 '[datalevin.core :as d]
 '[datalevin.query :as q]
 '[datalevin.query.cache :as cache]
 '[temporel-bench.core :as bench]
 '[temporel-bench.queries :as queries])

(defn- run-padding [connections]
  (let [rows     (bench/data 8192)
        expected (mapv (fn [i]
                         [i (reduce + (map :v (subvec rows (- i 30) i)))])
                       (range 30 513))
        sizes    [512 2048 8192]
        runs
        (mapv (fn [conn n]
                ;; Leave entity 513 absent so all three recursions end at 512.
                (d/transact! conn (into (subvec rows 0 512)
                                        (map #(update % :db/id inc))
                                        (subvec rows 512 n)))
                {:pattern (queries/win-sum @conn 30)
                 :lookup (queries/win-sum @conn 30 :lookup)})
              connections sizes)]
    (dotimes [pass 7]
      (doseq [i (take 3 (drop pass (cycle (range 3))))
              mode (if (even? pass) [:pattern :lookup] [:lookup :pattern])
              :let [run ((runs i) mode)]]
        (let [start  (System/nanoTime)
              result (run)
              ms     (/ (- (System/nanoTime) start) 1e6)]
          (bench/check! :padding expected result)
          (when (pos? pass)
            (prn {:pass pass :stored (sizes i) :mode mode
                  :rows (count result) :ms ms})
            (flush)))))))

(binding [q/*cache?* false
          cache/*cache?* false]
  (let [open-store #(d/create-conn nil {} {:background-sampling? false})]
    (with-open [a (open-store)
                b (open-store)
                c (open-store)]
      (run-padding [a b c]))))
(shutdown-agents)

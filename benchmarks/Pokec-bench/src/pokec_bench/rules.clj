(ns pokec-bench.rules
  "Friends of friends, aggregates and PageRank on Pokec snapshots."
  (:require
   [clojure.java.io :as io]
   [datalevin.core :as d]
   [datalevin.query :as q]
   [datalevin.query.cache :as cache]
   [jsonista.core :as json]
   [pokec-bench.core :as pokec]
   [pokec-bench.rounds :as rounds]))

(def reads
  {"expansion_2_plain"
   '[[:find ?to :in $ % ?id :where (fof ?id ?to)]
     [[(fof [?id] ?to)
       [?id :person/friend ?mid] [?mid :person/friend ?to]]]]
   "neighbours_2_plain"
   '[[:find ?to :in $ % ?id :where (near ?id ?to)]
     [[(near [?id] ?to) [?id :person/friend ?to]]
      [(near [?id] ?to)
       [?id :person/friend ?mid] [?mid :person/friend ?to]]]]
   "aggregation_group"
   '[[:find ?age ?n :in $ % :where (ages ?age ?n)]
     [[(ages ?age (count ?v)) [?v :person/age ?age]]]]
   "aggregation_filter"
   '[[:find ?age ?n :in $ % :where (adults ?age ?n)]
     [[(adults ?age (count ?v))
       [?v :person/age ?age] [(<= 18 ?age)]]]]
   "aggregation_count"
   '[[:find ?n ?m :in $ % :where (totals ?n ?m)]
     [[(totals (count ?v) (count ?age)) [?v :person/age ?age]]]]
   ;; Rule heads do not yet support min/max. Reduce over the member rule.
   "aggregation_min_max"
   '[[:find (min ?v) (max ?v) (avg ?v) :in $ % :where (member ?v)]
     [[(member ?v) [?v :person/age]]]]})

(defn measure-read [db {:keys [name id] :as task} mode]
  (let [[query program] (reads name)
        form   (if (= mode :direct) (pokec/queries name) query)
        inputs (cond-> [db]
                 (= mode :rules) (conj program)
                 id (conj (long id)))
        start  (System/nanoTime)
        rows   (vec (apply d/q form inputs))
        ms     (/ (- (System/nanoTime) start) 1e6)]
    (when-not (pokec/matches? task rows)
      (throw (ex-info "Pokec read mismatch" {:task task :mode mode})))
    ms))

(defn- measure-reads [db {:keys [cases order]}]
  ;; Each global aggregate appears just once per shuffled pass.
  (let [passes (cons (first order) (take 8 (cycle (rest order))))]
    (doseq [[pass indices] (map-indexed vector passes)
            i indices
            :let [task (cases i)]
            :when (reads (:name task))
            mode (if (odd? pass) [:rules :direct] [:direct :rules])]
      (prn {:task (:name task) :id (:id task) :mode mode :pass pass
            :ms (measure-read db task mode)})))
  (flush))

(defn- measure-rank [db n limit]
  (let [runs  (rounds/rank-cases db limit)
        modes [:full :live :client]
        check (fn [result]
                (assert (= n (count result)))
                (assert (< (abs (- 1.0 (reduce + (vals result)))) 1e-10)))]
    ;; Collect boundary sizes on the untimed warmup only.
    (doseq [mode modes]
      (prn {:task :rank :updates limit :mode mode
            :peak-rows (rounds/peak-rows #(check ((runs mode))))})
      (flush))
    (dotimes [pass 3]
      (let [results
            (into {}
                  (for [mode (take 3 (drop pass (cycle modes)))
                        :let [start (System/nanoTime)
                              ranks ((runs mode))
                              ms    (/ (- (System/nanoTime) start) 1e6)]]
                    (do
                      (check ranks)
                      (prn {:task :rank :updates limit :mode mode
                            :pass (inc pass) :ms ms})
                      (flush)
                      [mode ranks])))]
        (assert (= (:full results) (:live results)))
        (assert (rounds/close-results? (:client results) (:live results)))))))

(defn -main [dataset store & limits]
  (let [bounds   (mapv parse-long limits)
        manifest (json/read-value (slurp (io/file dataset "cases.json"))
                                  json/keyword-keys-object-mapper)]
    (when-not (every? nat-int? bounds)
      (throw (ex-info "Expected nonnegative update counts" {:limits limits})))
    (pokec/prepare-store dataset store)
    (with-open [conn (d/get-conn store nil {:background-sampling? false})]
      (binding [q/*cache?* false
                cache/*cache?* false]
        (measure-reads @conn manifest)
        (doseq [limit bounds]
          (measure-rank @conn (:vertices manifest) limit)))))
  (shutdown-agents))

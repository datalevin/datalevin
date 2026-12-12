(ns pokec-bench.release
  "Oracle-checked samples for the shared release performance gate."
  (:require
   [clojure.java.io :as io]
   [datalevin.core :as d]
   [datalevin.query :as q]
   [datalevin.query.cache :as cache]
   [jsonista.core :as json]
   [pokec-bench.core :as pokec]
   [pokec-bench.rounds :as rounds]
   [pokec-bench.rules :as rules]))

(def ^:private aggregate-heads
  #{"aggregation_count" "aggregation_filter" "aggregation_group"})

(defn- direct-ms [db task]
  (let [{:keys [status ns] :as trial} (pokec/trial db task)]
    (when-not (= "ok" status)
      (throw (ex-info "Pokec read failed"
                      (assoc trial :case (select-keys task [:name :id])))))
    (/ ns 1e6)))

(defn check-rank [expected scores]
  (when-not (and (rounds/close-results? expected scores)
                 (< (abs (- 1.0 (reduce + (vals scores)))) 1e-10))
    (throw (ex-info "Pokec PageRank mismatch" {:vertices (count scores)}))))

(defn- rank-ms [expected run]
  (let [start  (System/nanoTime)
        scores (run)
        ms     (/ (- (System/nanoTime) start) 1e6)]
    (check-rank expected scores)
    ms))

(defn load-fixture [dataset]
  (let [{:keys [vertices edges cases order pagerank] :as manifest}
        (json/read-value (slurp (io/file dataset "cases.json"))
                         json/keyword-keys-object-mapper)
        ranks (into {} (map vec) pagerank)
        ids   (set (keep :id cases))
        names (concat (keys pokec/queries) (keys pokec/intermediate-hops))
        tasks (for [name names
                    id (if (.startsWith ^String name "aggregation_") [nil] ids)]
                [name id])]
    (when-not (and (= 10000 vertices (count ranks))
                   (= 121716 edges)
                   (= 12 (count ids))
                   (= 196 (count cases))
                   (= (set tasks) (set (map (juxt :name :id) cases)))
                   (= 3 (count order))
                   (every? #(= (range 196) (sort %)) order))
      (throw (ex-info "Incomplete Pokec release fixture" {:dataset dataset})))
    (assoc manifest :pagerank ranks)))

(defn checked-pass [db {:keys [cases pagerank]} indices heads?]
  (let [reads
        (reduce
          (fn [samples i]
            (let [{:keys [name] :as task} (cases i)]
              (cond-> (update samples (str "direct/" name "/ms")
                              (fnil conj []) (direct-ms db task))
                (and (rules/reads name)
                     (or heads? (not (aggregate-heads name))))
                (update (str "rules/" name "/ms")
                        (fnil conj []) (rules/measure-read db task :rules)))))
          {} indices)
        runs (rounds/rank-cases db 5)]
    (cond-> (assoc reads "pagerank/client/ms"
                   [(rank-ms pagerank (:client runs))])
      heads? (assoc "pagerank/rules/ms" [(rank-ms pagerank (:live runs))]))))

(defn samples [dataset store heads?]
  (let [{:keys [order] :as fixture} (load-fixture dataset)]
    (pokec/prepare-store dataset store)
    (with-open [conn (d/get-conn store nil {:background-sampling? false})]
      (binding [q/*cache?* false
                cache/*cache?* false]
        (let [pass #(checked-pass @conn fixture % heads?)]
          (dotimes [_ 2] (pass (first order)))
          (reduce (partial merge-with into) {}
                  (map pass (take 5 (cycle (rest order))))))))))

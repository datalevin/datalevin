(ns datahike-bench.core
  (:require
   [datahike-bench.workloads :as w]
   [datahike.api :as dh]
   [datahike.query :as dhq]
   [datalevin.core :as dl]
   [datalevin.query :as dlq]))

(defn select-fixtures [selectors]
  (let [cases (mapcat :cases w/fixtures)
        names (set (mapcat (juxt :group :id) cases))
        want  (set (map keyword selectors))
        keep? (fn [{:keys [group id]}]
                (or (empty? want) (want group) (want id)))]
    (when-let [unknown (seq (remove names want))]
      (throw (ex-info "Unknown benchmark selector" {:unknown unknown})))
    (for [fixture w/fixtures
          :let [jobs (filterv keep? (:cases fixture))]
          :when (seq jobs)]
      (assoc fixture :cases jobs))))

(defn- datahike-schema [schema]
  (mapv (fn [[attr props]]
          (merge {:db/ident attr :db/cardinality :db.cardinality/one} props))
        schema))

(defn- id-map [report]
  (into {} (for [[tempid eid] (:tempids report)
                 :when (string? tempid)]
             [eid tempid])))

(defn- normalize [columns ids rows]
  (let [lookup (fn [eid]
                 (or (ids eid)
                     (throw (ex-info "Missing fixture ID" {:eid eid}))))]
    (into #{} (map (fn [row]
                     (reduce #(update %1 %2 lookup) (vec row) columns)))
          rows)))

(defn- close-value? [x y]
  (if (and (number? x)
           (number? y))
    (let [a (double x)
          b (double y)]
      (and (Double/isFinite a)
           (Double/isFinite b)
           (<= (Math/abs (- a b))
               (* 1.0e-12 (max 1.0 (Math/abs a) (Math/abs b))))))
    (= x y)))

(defn- aggregates-match? [xs ys]
  ;; Every grouped query puts the group keys before its numeric results.
  (let [a (sort (map vec xs))
        b (sort (map vec ys))]
    (and (= (map count a) (map count b))
         (every? true? (map close-value? (mapcat identity a)
                                        (mapcat identity b))))))

(defn check-results!
  [{:keys [id group id-columns]} dl-ids dh-ids dl-rows dh-rows]
  (let [n (count dl-rows)]
    (when-not (and (pos? n)
                   (= n (count dh-rows))
                   (if (= group :aggregates)
                     (aggregates-match? dl-rows dh-rows)
                     (let [a (normalize id-columns dl-ids dl-rows)
                           b (normalize id-columns dh-ids dh-rows)]
                       (and (= n (count a))
                            (= a b)))))
      (throw (ex-info (str "Results differ or are empty for " (name id))
                      {:id id :datalevin n :datahike (count dh-rows)})))
    n))

(defn- window-ms [duration f]
  (let [start (System/nanoTime)
        limit (* duration 1000000)]
    (loop [calls 10]
      (dotimes [_ 10] (f))
      (let [elapsed (- (System/nanoTime) start)]
        (if (< elapsed limit)
          (recur (+ calls 10))
          (/ (double elapsed) 1e6 calls))))))

(defn- median [samples]
  (nth (sort samples) (quot (count samples) 2)))

(defn- measure [{:keys [warmup-ms sample-ms]} dl-run dh-run]
  (window-ms warmup-ms dl-run)
  (window-ms warmup-ms dh-run)
  (let [time-dl #(window-ms sample-ms dl-run)
        time-dh #(window-ms sample-ms dh-run)
        samples (mapv (fn [i]
                        (if (even? i)
                          [(time-dl) (time-dh)]
                          (let [dh-ms (time-dh)]
                            [(time-dl) dh-ms])))
                      (range 5))]
    [(median (map first samples)) (median (map second samples))]))

(defn- run-cases! [cases timing dl-db dh-db dl-ids dh-ids]
  (doseq [{:keys [id group query args] :as job} cases]
    (let [dl-run #(apply dl/q query dl-db args)
          dh-run #(apply dh/q query dh-db args)
          n      (check-results! job dl-ids dh-ids (dl-run) (dh-run))
          times  (when timing (measure timing dl-run dh-run))]
      (dl/write-csv *out* [(into [(name group) (name id) n] times)])
      (flush))))

(defn- run-fixture!
  [{:keys [schema data cases attribute-refs?] :or {attribute-refs? true}}
   timing]
  (let [cfg  {:store              {:backend :memory :id (random-uuid)}
              :schema-flexibility :write
              :keep-history?      false
              :attribute-refs?    attribute-refs?
              :search-cache-size  0
              :index              :datahike.index/persistent-set
              :value-caps         :default}
        opts {:wal? false :kv-opts {:inmemory? true :wal? false}}
        tx   (data)]
    (dh/create-database cfg)
    (try
      (let [h (dh/connect cfg)]
        (try
          (dh/transact h {:tx-data (datahike-schema schema)})
          (with-open [l (dl/create-conn nil schema opts)]
            (let [dh-ids (id-map (dh/transact h {:tx-data tx}))
                  dl-ids (id-map (dl/transact! l tx))]
              (run-cases! cases timing @l @h dl-ids dh-ids)))
          (finally (dh/release h))))
      (finally (dh/delete-database cfg)))))

(defn -main [& args]
  (let [timing   (cond
                   (some #{"--check"} args) nil
                   (some #{"--long"} args)  {:warmup-ms 2000 :sample-ms 2000}
                   :else                   {:warmup-ms 600 :sample-ms 350})
        fixtures (select-fixtures (remove #{"--check" "--long"} args))
        header   ["group" "case" "rows"]]
    (try
      (binding [dhq/*disable-planner*     false
                dhq/*query-result-cache?* false
                dlq/*cache?*              false]
        (dl/write-csv *out* [(cond-> header
                              timing (conj "datalevin_ms" "datahike_ms"))])
        (doseq [fixture fixtures]
          (run-fixture! fixture timing)))
      (finally (shutdown-agents)))))

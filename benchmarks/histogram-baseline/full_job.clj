(ns full-job
  (:require [clojure.java.io :as io]
            [job-catalog :as catalog]
            [jsonista.core :as json]
            [datalevin.core :as d]
            [datalevin.query.cache :as cache]
            [datalevin.query.execute :as exe]
            [datalevin.query.optimizer.histogram :as h]
            [datalevin.query.plan :as plan]
            [datalevin.timeout :as timeout])
  (:import [java.io PushbackReader]
           [java.security MessageDigest]
           [java.util ArrayList Collections Random HexFormat]))

(binding [*command-line-args* ["--library"]] (load-file "benchmarks/histogram-baseline/paired.clj"))

(def labels ["native" "histogram" "exact-one-hop" "exact-synopsis" "histogram-one-hop"])
(def deadline-ms 8000)
(defn shuffled [xs seed]
  (let [items (ArrayList. xs)] (Collections/shuffle items (Random. seed)) (vec items)))

(defn answers []
  (with-open [r (PushbackReader. (io/reader "benchmarks/JOB-bench/test/datalevin_bench/core_test.clj"))]
    (let [forms (vec (take-while some? (repeatedly #(read r false nil))))
          cases (first (filter #(and (seq? %) (= 'are (first %)) (= '[query result] (second %)))
                               (tree-seq coll? seq forms)))]
      (into {} (for [[query result] (partition 2 (drop 3 cases))]
                 [(subs (name query) 2) result])))))

(defn describe-step [ctx step]
  (let [children (or (:tgt-steps step) (:join-steps step))]
    (cond-> [(plan/step-explain step ctx) (pr-str (:out step))
             (when (some? (:result step)) (count (:result step)))]
      (seq children) (conj (mapv #(describe-step ctx %) children)))))

(defn stages [ctx]
  (vec (for [[_ comps] (:plan ctx) stages comps]
         (mapv (fn [{:keys [steps size]}]
                 {:steps (mapv #(describe-step ctx %) steps) :rows size}) stages))))

(defn digest [x]
  (.formatHex (HexFormat/of)
              (.digest (MessageDigest/getInstance "SHA-256") (.getBytes (pr-str x) "UTF-8"))))

(defn timed-out? [e]
  (some #(= :query/timeout (:type (ex-data %))) (take-while some? (iterate ex-cause e))))

(defn elapsed [start] (/ (- (System/nanoTime) start) 1e6))

(defn prepare [db query seed]
  (let [start (System/nanoTime)
        ctx (paired/fresh seed #(binding [timeout/*deadline* (timeout/to-deadline deadline-ms)]
                                  (exe/plan-context* (cache/parsed-q query) [db])))
        ms (elapsed start) stages (stages ctx)
        shape [(= #{} (:result-set ctx)) (mapv #(mapv :steps %) stages)
               (mapv str (:late-clauses ctx))]]
    {:ctx ctx :planning-ms ms :stages stages :plan (digest shape)}))

(defn replay [db ctx expected]
  (let [start (System/nanoTime)]
    (try
      (let [answer (binding [timeout/*deadline* (timeout/to-deadline deadline-ms)]
                     (#'exe/execute-planned-query (assoc ctx :run? true) [db]))
            ms (elapsed start)]
        (when-not (= expected answer)
          (throw (ex-info "JOB answer mismatch" {:expected expected :got answer})))
        {:status "ok" :ms ms})
      (catch Exception e
        (if (timed-out? e) {:status "timeout" :ms deadline-ms :wall-ms (elapsed start)} (throw e))))))

(defn trial! [out id seed pass label db expected]
  (println pass id label) (flush)
  (let [start (System/nanoTime)
        row (try
              (let [{:keys [ctx] :as selection} (prepare db (catalog/queries id) seed)]
                (merge (dissoc selection :ctx) (replay db ctx expected)))
              (catch Exception e
                (if (timed-out? e)
                  {:status "planning-timeout" :planning-ms (elapsed start)}
                  (throw (ex-info "Failed JOB trial" {:id id :arm label} e)))))]
    (.write ^java.io.Writer out (str (json/write-value-as-string
                                       (assoc row :id id :arm label :seed seed :pass pass)) "\n"))
    (.flush ^java.io.Writer out)))

(defn run-pass! [path stats out-path seed pass ids]
  (let [expected (answers)
        ids (if (seq ids) ids (shuffled (keys catalog/queries) (+ 814 pass)))
        file (io/file out-path)
        done (when (.exists file)
               (with-open [r (io/reader file)]
                 (set (for [line (line-seq r)
                            :let [row (json/read-value line)]]
                        (do (assert (= [seed pass] (mapv row ["seed" "pass"])))
                            [(row "id") (row "arm")])))))]
    (assert (= 113 (count expected) (count catalog/queries)))
    (assert (= (set (keys expected)) (set (keys catalog/queries))))
    (with-open [conn (d/get-conn path nil {:background-sampling? false})
                out (io/writer file :append true)]
      (let [db @conn catalog (catalog/read-catalog path db stats)
            views (zipmap labels (for [[base join] paired/arms]
                                   (if (= :native base) db (h/with-estimator db catalog base join))))]
        (doseq [label labels]
          (let [ctx (:ctx (prepare (views label) (catalog/queries "1b") seed))]
            (replay (views label) ctx (expected "1b"))))
        (doseq [id ids label (shuffled labels (+ (* 127 pass) (hash id)))
                :when (not (contains? done [id label]))]
          (trial! out id seed pass label (views label) (expected id)))))))

(when-not (= ["--library"] *command-line-args*)
  (let [[path stats file seed pass & ids] *command-line-args*]
    (try (run-pass! path stats file (parse-long seed) (parse-long pass) ids)
         (finally (plan/shutdown-pipe-thread-pool!) (shutdown-agents)))))

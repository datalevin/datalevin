(ns ldbc-snb-bench.bi.runner
  (:require
   [clojure.edn :as edn]
   [clojure.java.io :as io]
   [clojure.string :as str]
   [datalevin.core :as d]
   [datalevin.query :as q]
   [datalevin.query.cache :as cache]
   [datalevin.query.plan-cache :as pc]
   [datalevin.timeout :as timeout]
   [datalevin.util :as u]
   [jsonista.core :as json]
   [ldbc-snb-bench.bi.queries :as bi])
  (:import
   [datalevin.utl LRUCache]
   [java.util ArrayList Collections Random Timer TimerTask]))

(def variants ["2a" "2b" "3" "5" "7" "8a" "8b" "9" "11" "14a" "14b"
               "16a" "16b" "17" "18"])
(def indices (range 0 30 3))
(def optimizer-seed 396)
(def timeout-ms 30000)
(def watchdog-ms 45000)
(def watchdog-exit 75)

(defn read-panel [file sf1?]
  (with-open [reader (io/reader file)]
    (let [by-variant
          (->> (line-seq reader)
               (map #(str/split % #"\|" 4))
               (group-by second))]
      (when (and sf1? (not= (set variants) (set (keys by-variant))))
        (throw (ex-info "The SF1 BI oracle must cover all 15 variants"
                        {:path file})))
      (vec
        (for [variant variants
              :let [rows (get by-variant variant)
                    columns (bi/result-columns variant)
                    _ (assert (= (if sf1? 5 30) (count rows)) variant)]
              index (if sf1? (range 5) indices)
              :let [[_ _ params answer] (nth rows index)]]
          {:variant variant
           :index index
           :params (json/read-value params json/keyword-keys-object-mapper)
           :answer (mapv (fn [row] (mapv #(get row %) columns))
                         (json/read-value answer))})))))

(defn ordered [items seed]
  (let [order (ArrayList. ^java.util.Collection items)]
    (Collections/shuffle order (Random. seed))
    order))

(defn elapsed [start]
  (/ (double (- (System/nanoTime) start)) 1e6))

(defn timeout? [error]
  (some #(= :query/timeout (:type (ex-data %)))
        (take-while some? (iterate ex-cause error))))

(defn normalize-row [row]
  (mapv bi/normalize-value row))

(defn total-ms [key stages]
  (let [values (keep key stages)]
    (when (seq values)
      (transduce (map #(Double/parseDouble %)) + 0.0 values))))

(defn trial [db {:keys [variant index params answer]} pass trace?]
  (let [metrics  (volatile! [])
        start    (System/nanoTime)
        outcome  (try
                   (let [result
                         (binding [q/*cache?* false
                                   cache/*cache?* false
                                   pc/*plan-cache* (LRUCache. 20)
                                   u/*reservoir-sampling-seed* optimizer-seed
                                   timeout/*deadline*
                                   (timeout/to-deadline timeout-ms)
                                   bi/*deadline* timeout-ms
                                   bi/*metrics* (when trace? metrics)]
                           ((bi/queries variant) db params))]
                     {:result result})
                   (catch OutOfMemoryError _
                     {:status :heap-exhausted})
                   (catch Exception e
                     (cond
                       (timeout? e) {:status :timeout}
                       (some #(instance? OutOfMemoryError %)
                             (take-while some? (iterate ex-cause e)))
                       {:status :heap-exhausted}
                       :else
                       {:status :error :error (ex-message e)
                        :exception (str (class e))})))
        duration (elapsed start)
        result   (when-not (:status outcome)
                   (mapv normalize-row (:result outcome)))
        expected (mapv normalize-row answer)
        diff     (when (and result (not= result expected))
                   (first (remove #(apply = %) (map vector result expected))))
        stats    {:pass pass
                  :variant variant
                  :index index
                  :status (or (:status outcome)
                              (if (= result expected) :ok :mismatch))
                  :wall-ms duration
                  :planning-ms (total-ms :planning-time @metrics)
                  :prepare-ms (total-ms :prepare-time @metrics)
                  :execution-ms (total-ms :execution-time @metrics)
                  :row-count (count result)}]
    (cond-> (merge stats (dissoc outcome :result))
      diff (assoc :first-difference diff)
      (= :mismatch (:status stats))
      (assoc :expected-count (count expected))
      trace? (assoc :params params :stages @metrics))))

(defn watchdog-trial [^Timer timer db entry pass trace?]
  (let [running? (volatile! true)
        guard    (Object.)
        out      *out*
        start    (System/nanoTime)
        alarm    (proxy [TimerTask] []
                   (run []
                     (locking guard
                       (when @running?
                         (try
                           (binding [*out* out]
                             (prn {:pass pass
                                   :variant (:variant entry)
                                   :index (:index entry)
                                   :status :watchdog-timeout
                                   :row-count 0
                                   :wall-ms (elapsed start)})
                             (flush))
                           (finally
                             (.halt (Runtime/getRuntime) watchdog-exit)))))))]
    (.schedule timer ^TimerTask alarm (long watchdog-ms))
    (try
      (let [result (trial db entry pass trace?)]
        (locking guard (vreset! running? false))
        result)
      (finally
        (.cancel ^TimerTask alarm)
        (.purge timer)))))

(defn completed-trials [file]
  (if (and file (.exists (io/file file)))
    (with-open [r (io/reader file)]
      (into {}
            (comp (filter #(str/starts-with? % "{"))
                  (map edn/read-string)
                  (map (fn [{:keys [pass variant index status]}]
                         [[pass variant index] status])))
            (line-seq r)))
    {}))

(defn -main [& [mode path oracle prior-results]]
  (let [regular?  (= "sf1" mode)
        _         (when-not (and path
                                 oracle
                                 (or (not regular?) (nil? prior-results)))
                    (throw (ex-info
                             "Usage: clojure -M:bi-bench DB-PATH ORACLE-FILE"
                             {})))
        _         (assert (.exists (io/file path "BI-READY"))
                          "Incomplete Datalevin BI store")
        failure?  (if regular? #(not= % :ok) #(= % :mismatch))
        panel     (read-panel oracle (or regular? (= "pilot" mode)))
        passes    (case mode
                    "sf1" [[1 (ordered panel 396)]]
                    "pilot" [[-1 (ordered panel 396)]]
                    "check" [[-1 (filter #(zero? (:index %)) panel)]]
                    "trace" [[-2 (filter #(zero? (:index %)) panel)]]
                    "warmup" [[0 (ordered panel 396)]]
                    "measure" [[1 (ordered panel 397)]
                               [2 (ordered panel 398)]]
                    (throw (ex-info "Unknown BI run mode" {:mode mode})))
        completed (completed-trials prior-results)
        bad       (volatile! (into [] (keep (fn [[id status]]
                                              (when (failure? status) id)))
                                    completed))
        conn      (d/get-conn path nil {:background-sampling? false})
        timer     (Timer. "BI trial watchdog" true)]
    (try
      (let [db (d/db conn)]
        (doseq [[pass bindings] passes
                entry bindings
                :let [id [pass (:variant entry) (:index entry)]]
                :when (not (contains? completed id))
                :let [result (watchdog-trial timer db entry pass
                                              (= mode "trace"))]]
          (prn result)
          (flush)
          (when (failure? (:status result))
            (vswap! bad conj id))))
      (finally
        (.cancel timer)
        (d/close conn)))
    (when (seq @bad)
      (throw (ex-info "BI query validation failed" {:failures @bad})))))

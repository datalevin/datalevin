(ns datalevin.query.replay
  "Portable worker loaded by absolute path in the previous release JVM.
  Keep dependencies limited to public API and Clojure core libraries."
  (:require
   [clojure.edn :as edn]
   [clojure.java.io :as io]
   [clojure.string :as str]
   [datalevin.constants :as c]
   [datalevin.core :as d]))

(defn- answer [query db args]
  ;; Materialize lazy results while the reader is open. A scalar distinct
  ;; aggregate returns a set, whose order must remain immaterial.
  (let [result (apply d/q query db args)]
    (cond
      (set? result) (into #{} result)
      (sequential? result) (vec result)
      :else result)))

(defn validate! [{:keys [id probe-query pair-limit runs] :or {runs 1}}]
  (when-not (pos-int? runs)
    (throw (ex-info "Expected a positive run count" {:id id :runs runs})))
  (when (some? pair-limit)
    (when-not (pos-int? pair-limit)
      (throw (ex-info "Expected a positive pair limit" {:id id})))
    (when (empty? probe-query)
      (throw (ex-info "A pair limit requires a probe query" {:id id})))))

(defn probe [db {:keys [probe-query args]}]
  (let [calls (atom 0)
        keep? (fn [a b] (swap! calls inc) (not= a b))
        rows  (answer probe-query db (conj (vec args) keep?))]
    {:probe-answer rows :calls @calls}))

(defn facts-conn
  "Open an in-memory connection holding `facts`, each `[e a v]`."
  ([schema facts] (facts-conn schema facts {:wal? false :cache-limit 0}))
  ([schema facts opts]
   (let [conn (d/create-conn nil schema opts)]
     (when (seq facts)
       (d/transact! conn (mapv #(into [:db/add] %) facts)))
     conn)))

(defn- run-case
  [{:keys [id schema datoms query args runs pair-limit]
    :or   {runs 1}
    :as   example}]
  (validate! example)
  (with-open [^java.io.Closeable conn (facts-conn schema datoms)]
    (let [db @conn]
      (try
        (cond-> {:id id
                 :answers (vec (repeatedly runs #(answer query db args)))}
          pair-limit (merge (probe db example)))
        (catch Exception e
          {:id id :error (.getName (class e)) :message (ex-message e)})))))

(defn replay! [input output]
  (with-open [reader (io/reader input)
              writer (io/writer output)]
    (doseq [line (line-seq reader)]
      (.write writer (prn-str (run-case (edn/read-string line)))))))

(defn jar! [version role]
  (let [origin (str (io/resource "datalevin/core.clj"))]
    (when-not (and (= version c/version)
                   (str/starts-with? origin "jar:")
                   (str/ends-with? origin
                                   (str "/datalevin-" version
                                        ".jar!/datalevin/core.clj")))
      (throw (ex-info "Unexpected release on classpath"
                      {:expected version :actual c/version :origin origin})))
    (println "Replaying" origin)
    (replay! "cases.edn" (str role ".edn"))
    (shutdown-agents)))

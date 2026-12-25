(ns datalevin.query.replay
  "Portable worker loaded by absolute path in the previous release JVM.
  Keep dependencies limited to public API and Clojure core libraries."
  (:require
   [clojure.edn :as edn]
   [clojure.java.io :as io]
   [clojure.string :as str]
   [datalevin.constants :as c]
   [datalevin.core :as d]))

(defn- probe [db query]
  ;; #406 also needs a work comparison when the answers are identical.
  (let [calls (atom 0)
        keep? (fn [a b] (swap! calls inc) (not= a b))
        [_ p q] (first (peek query))
        form (into (into (subvec query 0 3) '[:in $ ?keep])
                   (subvec (pop query) 3))]
    (d/q (conj form [(list '?keep p q)]) db keep?)
    @calls))

(defn- run-case [{:keys [id schema datoms query args runs pair-limit]
                  :or   {runs 1}}]
  (with-open [conn (d/create-conn nil schema {:wal? false :cache-limit 0})]
    (when (seq datoms)
      (d/transact! conn (mapv #(into [:db/add] %) datoms)))
    (let [db @conn]
      (try
        (cond-> {:id id
                 :answers
                 (mapv (fn [_]
                         (let [answer (apply d/q query db args)]
                           (if (coll? answer) (vec answer) answer)))
                       (range runs))}
          pair-limit (assoc :calls (probe db query)))
        (catch Exception e
          {:id id :error (.getName (class e)) :message (ex-message e)})))))

(defn replay! [input output]
  (with-open [reader (io/reader input)
              writer (io/writer output)]
    (doseq [line (line-seq reader)]
      (.write writer (prn-str (run-case (edn/read-string line)))))))

(defn jar! [version]
  (let [origin (str (io/resource "datalevin/core.clj"))]
    (when-not (and (= version c/version)
                   (str/starts-with? origin "jar:")
                   (str/ends-with? origin
                                   (str "/datalevin-" version
                                        ".jar!/datalevin/core.clj")))
      (throw (ex-info "Unexpected baseline on classpath"
                      {:expected version :actual c/version :origin origin})))
    (println "Replaying" origin)
    (replay! "cases.edn" (str version ".edn"))
    (shutdown-agents)))

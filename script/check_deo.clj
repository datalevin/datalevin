(ns check-deo
  (:require
   [clojure.java.io :as io]
   [clojure.string :as str]
   [clojure.test :as test])
  (:import
   [java.io File]))

(def language-tests
  '[datalevin.test.query
    datalevin.test.query-aggregates
    datalevin.test.query-deadline
    datalevin.test.query-find-specs
    datalevin.test.query-fns
    datalevin.test.query-not
    datalevin.test.query-or
    datalevin.test.query-pull
    datalevin.test.query-rules
    datalevin.test.query-tuple])

(def access-tests
  '[datalevin.test.query-access-differential
    datalevin.test.query-access-fulltext
    datalevin.test.query-access-vector
    datalevin.test.query-access-idoc
    datalevin.test.query-access-function
    datalevin.test.query-limit-access
    datalevin.prepared-query-test
    datalevin.simulated-query-test
    datalevin.ordered-range-test
    datalevin.read-transaction-test])

(defn query-files [root]
  (let [dir (io/file root "query")]
    (when-not (.isDirectory dir)
      (throw (ex-info "Missing query test directory" {:path dir})))
    (concat (filter #(str/starts-with? (.getName ^File %) "query")
                    (.listFiles (io/file root)))
            (file-seq dir))))

(defn query-tests [sources?]
  (->> ["test/datalevin" "../dtlvtest/test/datalevin"]
       (mapcat query-files)
       (filter #(str/ends-with? (.getName ^File %) "_test.clj"))
       (map #(or (second (re-find #"\(ns\s+([\w.-]+)" (slurp %)))
                 (throw (ex-info "Missing test namespace" {:file %}))))
       (filter #(= sources? (str/starts-with? % "datalevin.query.source")))
       distinct
       sort
       (mapv symbol)))

(let [tests (case (first *command-line-args*)
              "native"  (query-tests false)
              "sources" (query-tests true)
              "access"  access-tests
              "language" language-tests
              (throw (Exception.
                       "Choose native, sources, access or language")))]
  (apply require tests)
  (let [{:keys [test fail error]} (apply test/run-tests tests)]
    (shutdown-agents)
    (System/exit (if (and (pos? test)
                           (zero? (+ fail error)))
                   0 1))))

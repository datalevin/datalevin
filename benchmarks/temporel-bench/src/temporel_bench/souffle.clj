(ns temporel-bench.souffle
  (:require
   [clojure.java.io :as io]
   [clojure.string :as str]
   [openrulebench.souffle :as compiler]
   [temporel-bench.core :as bench])
  (:import
   [java.util.concurrent TimeUnit]
   [java.lang ProcessBuilder$Redirect]))

(defn- write-facts! [dir rows product?]
  (let [file (if product? "element.facts" "sample.facts")]
    (with-open [out (io/writer (io/file dir file))]
      (doseq [{:keys [db/id v initial factor]} rows]
        (.write out (if product?
                      (str id "\t" initial "\t" factor "\n")
                      (str id "\t" v "\n")))))))

(defn- execute [binary dir integer?]
  (let [out   (io/file dir "rows.tsv")
        cmd   (doto (ProcessBuilder. ^java.util.List [binary dir])
                (.redirectOutput out)
                (.redirectError ProcessBuilder$Redirect/INHERIT))
        proc  (.start cmd)
        value (if integer? parse-long parse-double)]
    (when-not (.waitFor proc 30 TimeUnit/SECONDS)
      (.destroyForcibly proc)
      (.waitFor proc)
      (throw (ex-info "Soufflé query timed out" {})))
    (when-not (zero? (.exitValue proc))
      (throw (ex-info "Soufflé query failed" {:exit (.exitValue proc)})))
    (let [[ms & rows] (str/split-lines (slurp out))]
      [(parse-double ms)
       (mapv (fn [line]
               (let [[i x] (str/split line #"\t")]
                 [(parse-long i) (value x)]))
             rows)])))

(defn- run-case [task parameter inputs]
  (let [program (str/replace (slurp (str "souffle/" (name task) ".dl"))
                             #"WIDTH|STEPS" (str parameter))]
    (compiler/with-compiled-program
      program (slurp "souffle/harness.cpp")
      (fn [binary dir]
        (mapv
          (fn [rows]
            (let [answer (bench/expected rows task parameter)
                  run    #(execute binary dir (= task :win-sum))]
              (write-facts! dir rows (= task :hadamard))
              (assoc (bench/measure (count rows) task parameter answer run)
                     :engine :souffle)))
          inputs)))))

(defn run-benchmark [inputs]
  (mapcat (fn [[task parameter]] (run-case task parameter inputs))
          (remove #(= :k-means (first %)) bench/cases)))

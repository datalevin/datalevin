;; Run from the repository root with Java classes built.
;; clojure -M:dev script/check_compiler_warnings.clj
(ns check-compiler-warnings
  (:require
   [clojure.java.io :as io]
   [clojure.string :as str])
  (:import
   [java.io File StringWriter]))

(defn- source-ns [^File file]
  (when-let [[_ path] (re-matches #"src[/\\](.+)\.cljc?" (.getPath file))]
    (when-not (= path "data_readers")
      (-> path
          (str/replace #"[/\\]" ".")
          (str/replace "_" "-")
          symbol))))

(let [sources (sort (keep source-ns (file-seq (io/file "src"))))
      output  (StringWriter.)]
  (binding [*warn-on-reflection* true
            *unchecked-math*     :warn-on-boxed
            *err*                output]
    (require 'datalevin.main)
    (doseq [n sources] (require n)))
  (shutdown-agents)
  (let [local?   #"^(?:Boxed math|Reflection) warning, (?:datalevin|pod)/"
        warnings (filter #(re-find local? %) (str/split-lines (str output)))]
    (doseq [warning warnings] (println warning))
    (println "Checked" (count sources) "namespaces, found"
             (count warnings) "boxed math or reflection warnings.")
    (when (seq warnings) (System/exit 1))))

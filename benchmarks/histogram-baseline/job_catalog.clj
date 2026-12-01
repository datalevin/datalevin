(ns job-catalog
  (:require [clojure.edn :as edn]
            [clojure.java.io :as io]
            [datalevin.core :as d]
            [datalevin.query.optimizer.histogram :as h]
            [datalevin-bench.core :as job]))

(def queries
  (into (sorted-map) (for [q job/queries]
                       [(subs (name q) 2) (var-get (ns-resolve 'datalevin-bench.core q))])))

(def anchors
  [:aka-name/person :aka-title/movie :cast-info/movie :char-name/name
   :comp-cast-type/kind :company-name/name :company-type/kind :complete-cast/subject
   :info-type/info :keyword/keyword :kind-type/kind :link-type/link
   :movie-companies/movie :movie-info/movie :movie-info-idx/movie :movie-keyword/movie
   :movie-link/movie :name/name :person-info/person :role-type/role :title/title])

(def fk-target
  {"movie" :title "linked-movie" :title "episode-of" :title "person" :name
   "person-role" :char-name "role" :role-type "kind" :kind-type "link-type" :link-type
   "subject" :comp-cast-type "status" :comp-cast-type "keyword" :keyword
   "company" :company-name "company-type" :company-type "info-type" :info-type})

(defn relations []
  (let [used (set (filter job/schema (tree-seq coll? seq (vals queries))))]
    (into {} (for [anchor anchors
                   :let [rel (namespace anchor)
                         attrs (sort (filter #(= rel (namespace %)) (conj used anchor)))]]
               [(keyword rel)
                {:anchor anchor :columns attrs
                 :references (into {} (for [a attrs :when (= :db.type/ref (:db/valueType (job/schema a)))]
                                        [a (or (fk-target (name a)) (throw (ex-info "Unknown FK" {:attr a})))]))}]))))

(defn snapshot [path db]
  (let [file (.getCanonicalFile (io/file path "data.mdb"))]
    [(.getPath file) (.length file) (.lastModified file) (:max-eid db) (:max-tx db)]))

(defn collect! [path dest]
  (with-open [conn (d/get-conn path nil {:background-sampling? false})]
    (let [db @conn start (System/nanoTime)
          signature (snapshot path db)
          catalog (h/analyze db (relations) 100)]
      (assert (= signature (snapshot path db)))
      (spit dest (pr-str {:snapshot signature :catalog catalog
                          :elapsed-ms (/ (- (System/nanoTime) start) 1e6)})))))

(defn read-catalog [path db dest]
  (let [{:keys [snapshot catalog]} (edn/read-string (slurp dest))]
    (assert (= snapshot (job-catalog/snapshot path db)) "JOB snapshot changed")
    (with-meta catalog (meta (h/analyze db {} (:target catalog))))))

(when (= "collect" (first *command-line-args*))
  (apply collect! (rest *command-line-args*))
  (shutdown-agents))

(ns rdf-bench.core-test
  (:require
   [clojure.java.io :as io]
   [clojure.string :as str]
   [clojure.test :as t :refer [deftest is]]
   [datalevin.core :as d]
   [datalevin.query.plan-cache :as pc]
   [datalevin.util :as u]
   [jsonista.core :as json]
   [rdf-bench.core :as bench]
   [rdf-bench.prepare :as prep]
   [rdf-bench.sparql :as sparql])
  (:import
   [clojure.lang ExceptionInfo]
   [java.io Closeable]
   [java.nio.file Files]
   [java.nio.file.attribute FileAttribute]
   [org.apache.commons.compress.compressors.bzip2 BZip2CompressorOutputStream]))

(set! *warn-on-reflection* true)
(set! *unchecked-math* :warn-on-boxed)

(def facts
  (str "<urn:x> <urn:p> <urn:y> .\n"
       "<urn:x> <urn:p> <urn:z> .\n"
       "<urn:x> <urn:q> <urn:y> .\n"
       "<urn:y> <urn:label> \"two\"@en .\n"
       "<urn:y> <urn:label> \"two\"@fr .\n"
       "<urn:z> <urn:label> \"2\"^^<urn:count> .\n"))

(def projection
  {:id "project" :select ["?x"]
   :where [["?x" "<urn:p>" "?y"] ["?y" "<urn:label>" "?text"]]})

(def patterns
  [projection
   (assoc projection :id "unique" :distinct true)
   (assoc projection :id "literals" :select ["?text"])
   {:id "variable" :select ["?p"]
    :where [["<urn:x>" "?p" "<urn:y>"]]}
   {:id "self" :select ["?x"] :where [["?x" "<urn:p>" "?x"]]}
   {:id "empty" :select ["?x"] :where [["?x" "<urn:none>" "?y"]]}
   {:id "bound" :param "%v%" :value "<urn:x>" :select ["?y"]
    :where [["%v%" "<urn:p>" "?y"]]}])

(deftest projected-bags-and-rdf-identity
  (let [dir  (.toFile (Files/createTempDirectory
                        "rdf-test-" (make-array FileAttribute 0)))
        path (io/file dir "graph.nt")
        save (fn [cases]
               (json/write-value
                 (io/file dir "manifest.json")
                 {:graph "graph.nt" :sha256 (bench/sha256 path)
                  :suite "watdiv" :split "dev"
                  :cases (mapv #(assoc % :split "dev") cases)}))]
    (try
      (spit path facts)
      (save patterns)
      (let [results (bench/benchmark! (bench/read-input dir) nil 1)]
        (is (= [3 1 3 2 0 0 2] (mapv :rows results)))
        (is (every? #(= #{:datalevin :jena :fresh}
                        (set (keys (first (:samples-ms %)))))
                    (butlast results)))
        (is (number? (get-in (last results) [:samples-ms 0 :sequence]))))
      (let [traces (bench/benchmark! (bench/read-input dir) nil :trace)]
        (is (= [3 1 3 2 0 0 2] (mapv :rows traces)))
        (is (not-any? :samples-ms traces))
        (let [pass (:sequence (last traces))]
          (is (= #{:hit :miss :skip} (set (keys (:plan-cache pass)))))
          (is (every? #(contains? pass %) [:planning-time :execution-time]))))
      (sparql/with-store
        (io/file dir "tdb") path
        (fn [ds]
          (let [run (sparql/runner ds nil)
                q   (assoc projection :param "%x%"
                           :where [["%x%" "<urn:p>" "?y"]
                                   ["?y" "<urn:label>" "?text"]])]
            (is (= {"project" ["<urn:x>"]} (prep/matches run [q]))))))
      (is (thrown? ExceptionInfo (bench/release! "watdiv" dir "1.2.13")))
      (save [(assoc projection :select ["?missing"])])
      (is (thrown-with-msg? ExceptionInfo #"Unsupported RDF pattern"
                            (bench/benchmark! (bench/read-input dir) nil 1)))
      (spit path "")
      (is (thrown? ExceptionInfo (bench/read-input dir)))
      (doseq [cases [[] [projection projection]]]
        (save cases)
        (is (thrown? ExceptionInfo (bench/read-input dir))))
      (finally (u/delete-files dir)))))

(deftest normalized-graph-preserves-rdf-identity
  (let [dir    (.toFile (Files/createTempDirectory
                          "rdf-terms-" (make-array FileAttribute 0)))
        path   (io/file dir "source.nt")
        target (io/file dir "normalized.nt")
        edge   "<urn:s> <urn:p> _:b .\n"
        typed  (fn [value kind]
                 (str "_:b <urn:q> \"" value "\"^^<http://www.w3.org/"
                      "2001/XMLSchema#" kind "> .\n"))
        query  {:id "paths" :select ["?v"]
                :where [["<urn:s>" "<urn:p>" "?b"] ["?b" "<urn:q>" "?v"]]}]
    (try
      (with-open [out (io/writer path)]
        (.write out edge)
        (dotimes [_ 10001] (.write out "_:x <urn:q> \"a\" .\n"))
        (.write out edge)
        (.write out (str (typed "01" "integer") (typed "1" "integer")
                         (typed "+1.65" "decimal") (typed "1.65" "decimal")
                         "_:b <urn:q> \"two\"@EN .\n"
                         "_:b <urn:q> \"two\"@en .\n"
                         "_:b <urn:q> \"two\"@fr .\n")))
      (prep/prepare-graph! path target dir)
      (let [lines (str/split-lines (slurp target))]
        (is (= 8 (count lines)))
        (is (some #(.contains ^String % "<urn:datalevin:rdf:blank:b>") lines))
        (is (some #(.contains ^String % "\"+1.65\"^^") lines)))
      (let [input {:file path :cases [query]}
            rows  (bench/benchmark! input nil 1)]
        (is (= [6] (mapv :rows rows))))
      (spit path "<urn:datalevin:rdf:blank:b> <urn:p> _:b .\n")
      (is (thrown-with-msg? Exception #"reserved blank node"
                            (prep/prepare-graph! path target dir)))
      (finally (u/delete-files dir)))))

(deftest compressed-ntriples
  (let [dir   (.toFile (Files/createTempDirectory
                         "rdf-bz-" (make-array FileAttribute 0)))
        src   (io/file dir "input.nt.bz2")
        plain (io/file dir "input.nt")
        dst   (io/file dir "graph.nt")
        other (io/file dir "plain.nt")]
    (try
      (with-open [out (BZip2CompressorOutputStream. (io/output-stream src))]
        (.write out (.getBytes ^String facts "UTF-8")))
      (spit plain facts)
      (prep/prepare-graph! plain other dir)
      (prep/prepare-graph! src dst dir)
      (is (= (slurp other) (slurp dst)))
      (finally (u/delete-files dir)))))

(deftest preloaded-wdbench
  (let [dir    (.toFile (Files/createTempDirectory
                          "rdf-wd-" (make-array FileAttribute 0)))
        path   (io/file dir "answers.json")
        schema {:rdf/p31 {:db/valueType :db.type/ref
                          :db/cardinality :db.cardinality/many}}
        p      "<http://www.wikidata.org/prop/direct/P31>"
        q      "<http://www.wikidata.org/entity/Q76>"
        text   "\"two\"@en"
        cases  [{:id "p" :split "dev" :select ["?p"] :where [[q "?p" q]]}
                {:id "v" :split "dev" :select ["?v"] :where [[q p "?v"]]}]
        save   (fn [values]
                 (json/write-value path {:terms [[200000000 text]]
                                         :answers [["p" [[p]]] ["v" values]]})
                 (json/write-value
                   (io/file dir "manifest.json")
                   {:suite "wdbench" :split "dev" :profile "snapshot"
                    :encoding "wdbench-ids-v1" :synthetic false :triples 2
                    :cases cases :answers "answers.json"
                    :sha256 (bench/sha256 path)})
                 (bench/read-input dir))]
    (try
      (let [input (save [[text] [q]])]
        (is (thrown? ExceptionInfo (bench/benchmark! input nil 1)))
        (with-open [^Closeable conn
                    (d/create-conn (str (io/file dir "store")) schema
                                   {:wal? false})]
          (d/fill-db @conn [(d/datom 76 :rdf/p31 76)
                            (d/datom 76 :rdf/p31 200000000)]))
        (is (thrown-with-msg? ExceptionInfo #"index size"
                              (bench/benchmark! (assoc input :triples 3)
                                                nil 1)))
        (let [rows (bench/benchmark! input nil 1)]
          (is (= [1 2] (mapv :rows rows)))
          (is (= #{:fresh :datalevin}
                 (set (keys (get-in rows [0 :samples-ms 0]))))))
        (is (= [1 2] (mapv :rows (bench/benchmark! input nil :trace))))
        (is (= :mismatch
               (:failure (last (bench/benchmark! (save [[q] [q]]) nil 1)))))
        (spit path "[]")
        (is (thrown? ExceptionInfo (bench/read-input dir))))
      (finally (u/delete-files dir)))))

(deftest each-round-replays-bindings-in-a-new-cache
  (let [calls (atom [])
        group [{:id "S/a"} {:id "S/b"} {:id "S/a2"}]
        run   (fn [example]
                (swap! calls conj [(:id example) pc/*plan-cache*])
                [[:row]])
        rows  (#'bench/check-group group (constantly [[:row]])
                                   {:sequence run} 2)]
    (is (= (mapv :id group) (mapv :id rows)))
    (is (= (apply concat (repeat 3 (map :id group))) (map first @calls)))
    (is (= [3 3 3] (map count (partition-by second @calls))))
    (is (= 3 (count (set (map second @calls)))))
    (is (every? #(= 2 (count (:samples-ms %))) rows))
    (is (thrown-with-msg? ExceptionInfo #"lost its witness"
                          (#'bench/check-group [{:id "X" :nonempty true}]
                                               (constantly []) {} 1)))))

(deftest incorrect-multiplicity
  (is (thrown? ExceptionInfo
               (bench/verify! "id" :engine {["x"] 1} {["x"] 2}))))

(defn -main [& _]
  (let [{:keys [fail error]} (t/run-tests 'rdf-bench.core-test)]
    (shutdown-agents)
    (when (pos? (+ (long fail) (long error)))
      (System/exit 1))))

(ns rdf-bench.prepare
  "Stream a common graph and find WatDiv bindings outside the timed runs."
  (:require
   [clojure.java.io :as io]
   [jsonista.core :as json]
   [rdf-bench.graph :as graph]
   [rdf-bench.sparql :as sparql])
  (:import
   [java.io File InputStream Writer]
   [java.lang ProcessBuilder$Redirect]
   [java.net URLEncoder]
   [java.nio.charset StandardCharsets]
   [org.apache.commons.compress.compressors.bzip2 BZip2CompressorInputStream]
   [org.apache.jena.graph Node NodeFactory Triple]
   [org.apache.jena.riot Lang RDFParser]
   [org.apache.jena.riot.lang LabelToNode]
   [org.apache.jena.riot.system StreamRDFBase]))

(set! *warn-on-reflection* true)
(set! *unchecked-math* :warn-on-boxed)

(def ^:private blank-prefix "urn:datalevin:rdf:blank:")

(defn- serialize [^Node node]
  (cond
    (.isBlank node)
    (str "<" blank-prefix
         (URLEncoder/encode (.getBlankNodeLabel node) StandardCharsets/UTF_8)
         ">")

    (and (.isURI node)
         (.startsWith (.getURI node) blank-prefix))
    (throw (ex-info "Input uses the reserved blank node namespace"
                    {:iri (.getURI node)}))

    ;; TDB2's numeric storage can change the lexical form even when node
    ;; inlining is off. These BGPs only use RDF term equality. Preserve the
    ;; lexical form and carry the original datatype in an opaque URI.
    (and (.isLiteral node)
         (.isEmpty (.getLiteralLanguage node))
         (not= "http://www.w3.org/2001/XMLSchema#string"
               (.getLiteralDatatypeURI node)))
    (str (graph/term (NodeFactory/createLiteralString
                       (.getLiteralLexicalForm node)))
         "^^<urn:datalevin:rdf:type:" (.getLiteralDatatypeURI node) ">")

    :else (graph/term node)))

(defn- normalize!
  "Emit one canonical N-Triples line per input statement for external sort.
  Labels are scoped to the one input document and retained across batches."
  [file ^Writer out]
  (with-open [src (io/input-stream file)
              ^InputStream in
              (if (.endsWith (str file) ".bz2")
                (BZip2CompressorInputStream. src true)
                src)]
    (-> (RDFParser/create)
        (.source in)
        (.lang Lang/NTRIPLES)
        (.langTagLowerCase)
        (.labelToNode (LabelToNode/createUseLabelAsGiven))
        (.parse
          (proxy [StreamRDFBase] []
            (triple [^Triple t]
              (.write out (str (serialize (.getSubject t)) " "
                               (serialize (.getPredicate t)) " "
                               (serialize (.getObject t)) " .\n"))))))))

(defn prepare-graph!
  "Sort the normalized stream externally so duplicates in different
  batches also collapse."
  [source ^File target ^File scratch]
  (when (= (.getCanonicalFile (io/file source)) (.getCanonicalFile target))
    (throw (ex-info "Use a separate output file for the prepared graph" {})))
  (let [command ["sort" "-u" "-T" (.getAbsolutePath scratch)]
        builder (ProcessBuilder. ^java.util.List command)
        _       (.put (.environment builder) "LC_ALL" "C")
        process (-> builder
                    (.redirectOutput target)
                    (.redirectError ProcessBuilder$Redirect/INHERIT)
                    (.start))]
    (try
      (with-open [out (io/writer (.getOutputStream process) :encoding "UTF-8")]
        (normalize! source out))
      (when-not (and (zero? (.waitFor process))
                     (pos? (.length target)))
        (throw (ex-info "Failed to produce a nonempty RDF graph" {})))
      (finally
        (when (.isAlive process)
          (.destroyForcibly process)
          (.waitFor process))))))

(defn matches
  "Project each template's parameter over complete matches on this graph."
  [run cases]
  (into {}
        (for [{:keys [param id] :as c} cases
              :when param]
          (let [query (assoc c :select ["?input"] :value "?input"
                             :distinct true)]
            [id (mapv first (run query))]))))

(defn -main [mode file & [dir]]
  (try
    (case mode
      "normalize"
      (prepare-graph! file (io/file dir "graph.nt") (io/file dir))

      "matches"
      (let [cases (json/read-value (io/file dir "cases.json")
                                   json/keyword-keys-object-mapper)]
        (sparql/with-store
          (io/file dir "tdb") file
          #(json/write-value (io/file dir "matches.json")
                             (matches (sparql/runner % nil) cases)))))
    (finally (shutdown-agents))))

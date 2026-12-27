(ns rdf-bench.sparql
  "Embedded TDB2 and a read-only SPARQL client for a loaded Virtuoso graph."
  (:require
   [clojure.java.io :as io]
   [rdf-bench.graph :as graph])
  (:import
   [java.io ByteArrayInputStream]
   [java.net URI URLEncoder]
   [java.net.http HttpClient HttpRequest HttpRequest$BodyPublishers
    HttpResponse$BodyHandlers]
   [java.nio.charset StandardCharsets]
   [java.time Duration]
   [java.util.concurrent TimeUnit]
   [org.apache.jena.query Dataset QueryExecution QuerySolution ReadWrite]
   [org.apache.jena.riot Lang RDFDataMgr ResultSetMgr]
   [org.apache.jena.riot.resultset ResultSetLang]
   [org.apache.jena.tdb2 TDB2Factory]))

(set! *warn-on-reflection* true)
(set! *unchecked-math* :warn-on-boxed)

(defn with-store [dir file f]
  (let [ds (TDB2Factory/connectDataset (str dir))]
    (try
      ;; Repeated small commits copy the TDB2 indexes during bulk load.
      (.begin ds ReadWrite/WRITE)
      (try
        (with-open [in (io/input-stream file)]
          (RDFDataMgr/read (.getDefaultModel ds) in Lang/NTRIPLES))
        (.commit ds)
        (catch Throwable e
          (.abort ds)
          (throw e))
        (finally (.end ds)))
      (.begin ds ReadWrite/READ)
      (try (f ds)
           (finally (.end ds)))
      (finally (.close ds)))))

(defn- rows [rs columns]
  (mapv (fn [^QuerySolution solution]
          (mapv #(graph/term (.asNode (.get solution ^String %))) columns))
        (iterator-seq rs)))

(defn- remote [^HttpClient client endpoint ^String text columns]
  ;; Some Virtuoso builds serve SPARQL JSON with a text/html header.
  (let [body     (str "format=json&query="
                      (URLEncoder/encode text StandardCharsets/UTF_8))
        req      (-> (HttpRequest/newBuilder (URI/create endpoint))
                     (.header "Content-Type"
                              "application/x-www-form-urlencoded")
                     (.timeout (Duration/ofSeconds 120))
                     (.POST (HttpRequest$BodyPublishers/ofString body))
                     .build)
        response (.send client req (HttpResponse$BodyHandlers/ofByteArray))]
    (when-not (and (= 200 (.statusCode response))
                   (.isEmpty (.firstValue (.headers response) "X-SQL-State")))
      (throw (ex-info "Incomplete Virtuoso response"
                      {:status (.statusCode response)})))
    (with-open [in (ByteArrayInputStream. (.body response))]
      (rows (ResultSetMgr/read in ResultSetLang/RS_JSON) columns))))

(defn runner [^Dataset ds endpoint]
  (let [client (when endpoint (HttpClient/newHttpClient))]
    (fn [{:keys [select] :as example}]
      (let [text    (graph/sparql example (some? endpoint))
            columns (mapv #(subs % 1) select)]
        (if endpoint
          (remote client endpoint text columns)
          (with-open [exec (-> (QueryExecution/dataset ds)
                               (.query ^String text)
                               (.timeout 120 TimeUnit/SECONDS)
                               .build)]
            (rows (.execSelect exec) columns)))))))

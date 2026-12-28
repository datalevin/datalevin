(ns rdf-bench.graph
  "One RDF term dictionary and one cardinality-many reference per predicate."
  (:require
   [clojure.java.io :as io]
   [clojure.string :as str]
   [datalevin.core :as d])
  (:import
   [java.util ArrayList HashMap]
   [org.apache.jena.graph Node Triple]
   [org.apache.jena.riot Lang RDFDataMgr]
   [org.apache.jena.riot.out NodeFmtLib]))

(set! *warn-on-reflection* true)
(set! *unchecked-math* :warn-on-boxed)

(defn term [^Node node]
  (when (.isBlank node)
    (throw (ex-info "Blank nodes require a stable skolemization" {})))
  (NodeFmtLib/strNT node))

(defn- intern! [{:keys [^HashMap ids ^ArrayList terms]} text]
  (or (.get ids text)
      (let [id (long (.size terms))]
        (.add terms text)
        (.put ids text id)
        id)))

(defn- attr! [{:keys [^HashMap attrs] :as graph} text]
  (or (.get attrs text)
      (let [a (keyword "rdf" (str "p" (intern! graph text)))]
        (.put attrs text a)
        a)))

(defn- fact [graph ^Triple triple]
  (d/datom (intern! graph (term (.getSubject triple)))
           (attr! graph (term (.getPredicate triple)))
           (intern! graph (term (.getObject triple)))))

(defn load-graph!
  "Stream N-Triples in batches. Store even typed literals by RDF identity."
  [conn file]
  (let [graph {:terms (ArrayList. [nil]) :ids (HashMap.) :attrs (HashMap.)}
        attr  {:db/valueType :db.type/ref
               :db/cardinality :db.cardinality/many}]
    (with-open [in (io/input-stream file)]
      (let [it (RDFDataMgr/createIteratorTriples in Lang/NTRIPLES nil)]
        (doseq [batch (partition-all 10000 (iterator-seq it))]
          (let [n     (count (:attrs graph))
                facts (mapv #(fact graph %) batch)]
            (when (< n (count (:attrs graph)))
              (d/update-schema conn (zipmap (vals (:attrs graph))
                                            (repeat attr))))
            (d/fill-db @conn facts)))))
    graph))

(defn- variable? [^String token]
  (.startsWith token "?"))

(defn- wd-constant [position term]
  (or (if (= 1 position)
        (when-let [[_ p] (re-matches
                           #"<http://www\.wikidata\.org/prop/direct/P(\d+)>"
                           term)]
          (keyword "rdf" (str "p" p)))
        (when-let [[_ q] (re-matches
                           #"<http://www\.wikidata\.org/entity/Q(\d+)>" term)]
          (parse-long q)))
      (throw (ex-info "Unsupported WDBench constant" {:term term}))))

(defn wd-snapshot
  "The snapshot uses Q numbers directly and a sparse dictionary for the
  other terms in the checked answers."
  [entries]
  (let [terms (into {} entries)]
    {:encode wd-constant
     :decode
     (fn [x]
       (cond
         (keyword? x)
         (str "<http://www.wikidata.org/prop/direct/P" (subs (name x) 1) ">")
         (< 0 (long x) 150000000)
         (str "<http://www.wikidata.org/entity/Q" x ">")
         :else
         (or (terms x)
             (throw (ex-info "Unknown WDBench term" {:id x})))))}))

(defn compile-case
  "Find all hidden variables too. SPARQL projection can repeat a row even
  though the complete solutions of a basic graph pattern are distinct."
  [{:keys [id where select param value distinct] :as example} graph]
  (let [vars    (filter variable? (mapcat identity where))
        columns (vec (clojure.core/distinct (concat select vars)))
        lookup  (fn [i text]
                  (cond
                    (= param text) '?input
                    (variable? text) (symbol text)
                    (:encode graph) ((:encode graph) i text)
                    (= i 1) (attr! graph text)
                    :else (intern! graph text)))
        clauses (mapv #(mapv lookup (range) %) where)
        query   {:find (mapv symbol columns)
                 :in (if param '[$ ?input] '[$])
                 :where clauses :timeout 120000}
        preds   (into #{} (filter variable?) (map second where))]
    (when (or (empty? where) (empty? select)
              (not-every? (set (mapcat identity where)) select)
              (some preds (mapcat (juxt first last) where)))
      (throw (ex-info "Unsupported RDF pattern" {:id id})))
    (assoc example :query query
           :args (if param [(intern! graph value)] [])
           :distinct (boolean distinct))))

(defn project
  "Project complete solutions back to RDF terms, preserving bag semantics."
  [{:keys [^ArrayList terms decode]} {:keys [select distinct]} rows]
  (when-not (coll? rows)
    (throw (ex-info "Missing relation" {})))
  (let [decode (or decode
                   (fn [x]
                     (let [id (if (keyword? x)
                                (parse-long (subs (name x) 1))
                                x)]
                       (.get terms (int id)))))
        result (mapv #(mapv decode (take (count select) %)) rows)]
    (if distinct (set result) result)))

(defn run [db graph {:keys [query args] :as example}]
  (project graph example (apply d/q query db args)))

(defn sparql
  "Render the upstream projection and patterns without Datalog rewrites."
  [{:keys [where select distinct param value]} named?]
  (str "SELECT " (when distinct "DISTINCT ") (str/join " " select)
       (when named? " FROM <urn:wdbench>")
       " WHERE { "
       (str/join " . " (for [row where]
                         (str/join " " (replace {param value} row))))
       " }"))

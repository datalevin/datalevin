(ns rdf-bench.core
  "Check complete answers before reporting per-binding RDF timings."
  (:require
   [clojure.java.io :as io]
   [datalevin.constants :as c]
   [datalevin.core :as d]
   [datalevin.interface :as i]
   [datalevin.query :as q]
   [datalevin.query.cache :as cache]
   [datalevin.server :as server]
   [datalevin.util :as u]
   [jsonista.core :as json]
   [rdf-bench.graph :as graph]
   [rdf-bench.prepare :as prep]
   [rdf-bench.sparql :as sparql])
  (:import
   [datalevin.utl LRUCache]
   [java.io Closeable OutputStream]
   [java.net InetSocketAddress URI]
   [java.nio.channels ServerSocketChannel]
   [java.nio.file Files]
   [java.nio.file.attribute FileAttribute]
   [java.security DigestInputStream MessageDigest]
   [java.util HexFormat]))

(set! *warn-on-reflection* true)
(set! *unchecked-math* :warn-on-boxed)

(defn sha256 [file]
  (let [md (MessageDigest/getInstance "SHA-256")]
    (with-open [in (DigestInputStream. (io/input-stream file) md)]
      (.transferTo in (OutputStream/nullOutputStream)))
    (.formatHex (HexFormat/of) (.digest md))))

(defn read-input [dir]
  (let [file (io/file dir "manifest.json")
        data (json/read-value file json/keyword-keys-object-mapper)
        {:keys [cases split suite profile]} data
        graph (if (= "snapshot" profile) (:answers data) (:graph data))
        path (io/file graph)
        path (if (.isAbsolute path) path (io/file dir graph))
        ids  (map :id cases)]
    (when-not (and (#{"wdbench" "watdiv"} suite)
                   (#{"dev" "calibration" "reserved"} split)
                   (seq ids)
                   (every? string? ids)
                   (= (count ids) (count (set ids)))
                   (every? #(= split (:split %)) cases)
                   (= (:sha256 data) (sha256 path)))
      (throw (ex-info "Invalid RDF manifest or graph" {:file file})))
    (assoc data :file path :manifest (sha256 file))))

(defn- with-server [root f]
  (let [srv (server/create {:root (str (io/file root "server"))
                            :host "127.0.0.1" :port 0 :verbose false})]
    (try
      (server/start srv)
      (let [socket  (.-server-socket ^datalevin.server.Server srv)
            address (.getLocalAddress ^ServerSocketChannel socket)
            port    (.getPort ^InetSocketAddress address)
            login   (str c/default-username ":" (server/get-default-password))
            uri     (URI. "dtlv" login "127.0.0.1" port "/rdf" nil nil)]
        (f (.toASCIIString uri)))
      (finally (server/stop srv)))))

(defn- measure [run example]
  (let [start (System/nanoTime)
        rows  (run example)
        ms    (/ (- (System/nanoTime) start) 1e6)]
    [ms (frequencies rows)]))

(defn verify! [id engine expected actual]
  (when-not (= expected actual)
    (let [diff (fn [a b]
                 (first (remove (fn [[k n]] (= n (get b k))) a)))]
      (throw (ex-info "RDF answer mismatch"
                      {:failure :mismatch :id id :engine engine
                       :expected (diff expected actual)
                       :actual (diff actual expected)})))))

(def ^:private plan-cache
  ;; The cache moved after 1.2.13. Both JVMs need the same cache policy.
  (or (resolve 'datalevin.query.plan-cache/*plan-cache*)
      (resolve 'datalevin.query/*plan-cache*)))

(defn- group-key [{:keys [id param]}]
  (if param
    (or (second (re-matches #"(.+)/(?:a|b|a2)" id)) id)
    id))

(defn- reference [oracle example]
  (let [answer (frequencies (oracle example))]
    (when (and (:nonempty example)
               (empty? answer))
      (throw (ex-info "Nonempty binding lost its witness" {:id (:id example)})))
    answer))

(defn- check-group [examples oracle runners rounds]
  (let [expected (mapv #(reference oracle %) examples)
        order    (vec (keys runners))
        run-pass
        (fn [engine]
          (let [run (runners engine)
                pass
                (fn []
                  (mapv (fn [example answer]
                          (let [[ms actual] (measure run example)]
                            (verify! (:id example) engine answer actual)
                            ms))
                        examples expected))]
            ;; Discard warmup plans and share only within this A/B/A pass.
            (if (= engine :sequence)
              (with-bindings {plan-cache (LRUCache. 128)} (pass))
              (pass))))
        round
        (fn [n]
          (let [times (into {} (for [k (if (odd? (long n)) (rseq order) order)]
                                 [k (run-pass k)]))]
            (mapv (fn [i] (update-vals times #(nth % i)))
                  (range (count examples)))))]
    (run! run-pass order)
    (let [samples (mapv round (range rounds))]
      (mapv (fn [i example answer]
              {:id (:id example) :rows (reduce + 0 (vals answer))
               :samples-ms (mapv #(nth % i) samples)})
            (range) examples expected))))

(defn- sequence-trace [db graph {:keys [query args id] :as example} answer]
  ;; Evidence mode always isolates the plan cache. Collect cache events on
  ;; a separate replay, loading this instrumentation only on the checkout.
  (let [account ((requiring-resolve
                   'datalevin.query.optimizer.allowance/account) true)
        var     (requiring-resolve
                  'datalevin.query.optimizer.allowance/*account*)
        report  (with-bindings {var account}
                  (apply d/explain {:run? true} query db args))
        rows    (graph/project graph example (:result report))]
    (verify! id :sequence answer (frequencies rows))
    (assoc (select-keys report [:planning-time :execution-time])
           :plan-cache (merge {:hit 0 :miss 0 :skip 0}
                              (:plan-cache @(:decisions account))))))

(defn- diagnose [db graph oracle {:keys [id query args] :as example}]
  (let [opts   {:run? true :evidence? true :intermediate-counts? true}
        answer (reference oracle example)
        report (apply d/explain opts query db args)
        rows   (graph/project graph example (:result report))
        fields [:searches :component-sizes :join-exclusions
                :prefix-exclusions :work :omitted]]
    (verify! id :diagnostic answer (frequencies rows))
    (merge {:id id :rows (count rows)}
           (when (:param example)
             {:sequence (sequence-trace db graph example answer)})
           (select-keys report [:prepare-time :planning-time :execution-time
                                :max-intermediate-size])
           (select-keys (:evidence report) fields))))

(defn- run-cases [input conn graph oracle endpoint rounds]
  (let [cases  (mapv #(graph/compile-case % graph) (:cases input))
        dl     (partial graph/run @conn graph)
        remote (some? endpoint)
        fresh  (fn [example]
                 (with-bindings {plan-cache (LRUCache. 16)}
                   (dl example)))
        runs   (cond
                 remote {:remote dl :virtuoso (sparql/runner nil endpoint)}
                 (= "snapshot" (:profile input)) {:datalevin dl :fresh fresh}
                 :else {:datalevin dl :jena oracle :fresh fresh})]
    (with-bindings {#'q/*cache?* false
                    #'cache/*cache?* false
                    plan-cache (LRUCache. 128)
                    #'u/*reservoir-sampling-seed* 396}
      (into []
            (mapcat
              (fn [group]
                (try
                  (if (= :trace rounds)
                    (with-bindings {plan-cache (LRUCache. 128)}
                      (mapv #(diagnose @conn graph oracle %) group))
                    (check-group group oracle
                                 (cond-> runs
                                   (and (not remote)
                                        (:param (first group)))
                                   (assoc :sequence dl))
                                 rounds))
                  (catch Exception e
                    (let [error (ex-data e)]
                      (println "Failed" (mapv :id group) (ex-message e) error)
                      (mapv (fn [{:keys [id]}]
                              {:id id :failure (or (:failure error) :error)
                               :engine (:engine error) :message (ex-message e)})
                            group))))))
            (partition-by group-key cases)))))

(def release-manifests
  {"watdiv"
   "29b9d9330aac307b10abdb20b4d4e821ed423e893ab64ecf40e7e0622ffb8e75"
   "wdbench"
   "59d634437c5c34e9281ad49106d7c32e30e506a162a2271f0d2d94b2793b0157"})

(defn- prepared-input [input root]
  ;; The two pinned release graphs already contain unique triples and
  ;; need no term conversion. Also support direct calls on raw fixtures.
  (if (or (#{"rdf-terms-v1" "ntriples"} (:encoding input))
          (contains? (set (vals release-manifests)) (:manifest input)))
    input
    (let [target (io/file root "graph.nt")]
      (prep/prepare-graph! (:file input) target root)
      (assoc input :file target))))

(defn- run-snapshot [{:keys [file cases triples] :as input} rounds]
  (let [store (io/file (.getParentFile (io/file file)) "store")
        {:keys [terms answers]}
        (json/read-value file json/keyword-keys-object-mapper)
        rows  (into {} answers)]
    (when-not (and (= "wdbench" (:suite input))
                   (= "dev" (:split input))
                   (false? (:synthetic input))
                   (= "wdbench-ids-v1" (:encoding input))
                   (pos-int? triples)
                   (.isFile (io/file store "data.mdb"))
                   (.isFile (io/file store "VERSION"))
                   (= (map :id cases) (map first answers))
                   (every? vector? (vals rows)))
      (throw (ex-info "Invalid WDBench snapshot" {:store store})))
    (with-open [^Closeable conn (d/create-conn (str store) nil
                                               {:wal? false :cache-limit 0})]
      (doseq [index [:eav :ave]]
        (let [n (i/datom-count (:store @conn) index)]
          (when-not (= triples n)
            (throw (ex-info "Wrong WDBench index size"
                            {:index index :expected triples :actual n})))))
      (run-cases input conn (graph/wd-snapshot terms) (comp rows :id)
                 nil rounds))))

(defn- run-import [input endpoint rounds]
  (let [root (.toFile (Files/createTempDirectory
                        "rdf-bench-" (make-array FileAttribute 0)))
        run  (fn [path]
               (with-open [^Closeable conn
                           (d/create-conn path {} {:wal? false :cache-limit 0})]
                 (let [prepared (prepared-input input root)]
                   (sparql/with-store
                     (io/file root "tdb") (:file prepared)
                     #(run-cases prepared conn
                                 (graph/load-graph! conn (:file prepared))
                                 (sparql/runner % nil) endpoint rounds)))))]
    (try
      (if endpoint
        (with-server root run)
        (run (str (io/file root "dl"))))
      (finally (u/delete-files root)))))

(defn benchmark! [input endpoint rounds]
  (when-not (or (and (= rounds :trace)
                     (nil? endpoint))
                (and (pos-int? rounds)
                     (or (nil? endpoint) (= "wdbench" (:suite input)))))
    (throw (ex-info "Expected positive rounds and WDBench for Virtuoso" {})))
  (if (= "snapshot" (:profile input))
    (if endpoint
      (throw (ex-info "WDBench snapshot runs are embedded only" {}))
      (run-snapshot input rounds))
    (run-import input endpoint rounds)))

(defn- check-results! [rows]
  (when-let [errors (seq (filter :failure rows))]
    (throw (ex-info "Invalid RDF results" {:errors errors})))
  rows)

(defn release! [suite dir prior]
  (let [input (read-input dir)]
    (when-not (and (= suite (:suite input))
                   (= (:manifest input) (release-manifests suite)))
      (throw (ex-info "Unexpected RDF release fixture" {:suite suite})))
    ;; 1.2.13 returns false positives for [?e :p ?e]. Verify these
    ;; on the checkout but never time a wrong answer as the baseline.
    (let [excluded (if (= [suite prior] ["wdbench" "1.2.13"])
                     #{"single/213" "multiple/209"}
                     #{})
          baseline (System/getProperty "datalevin.release.baseline")
          results  (benchmark! input nil 5)]
      (when (seq excluded)
        (println "Correctness only against 1.2.13" (sort excluded)))
      (check-results!
        (remove #(and (= baseline prior)
                      (excluded (:id %))
                      (= :mismatch (:failure %))
                      (#{:datalevin :fresh} (:engine %)))
                results))
      (into {} (for [{:keys [id samples-ms]} results
                     :when (not (excluded id))]
                 [(str id "/ms") (nth (sort (map :fresh samples-ms)) 2)])))))

(defn -main [dir report & [rounds endpoint]]
  (try
    (let [input (read-input dir)
          mode  (if (= rounds "trace") :trace (parse-long (or rounds "3")))
          rows  (benchmark! input endpoint mode)
          meta  (-> (dissoc input :file :cases :inventory)
                    (assoc :rounds mode :seed 396
                           :jvm (System/getProperty "java.version")))]
      (json/write-value (io/file report)
                        (assoc meta :version c/version :results rows))
      (check-results! rows)
      (println (:suite input) (count rows) "checked cases in" report))
    (finally (shutdown-agents))))

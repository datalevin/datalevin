;;
;; Copyright (c) Huahai Yang. All rights reserved.
;; The use and distribution terms for this software are covered by the
;; Eclipse Public License 2.0 (https://opensource.org/license/epl-2-0)
;; which can be found in the file LICENSE at the root of this distribution.
;; By using this software in any fashion, you are agreeing to be bound by
;; the terms of this license.
;; You must not remove this notice, or any other, from this software.
;;
(ns ^:no-doc datalevin.query
  "Datalog query entry points."
  (:require
   [datalevin.query.optimizer.allowance :as allowance]
   [clojure.edn :as edn]
   [datalevin.db :as db]
   [datalevin.db.read-cache :as cache]
   [datalevin.parser :as dp]
   [datalevin.prepared :as prepared]
   [datalevin.query.cache :as qcache]
   [datalevin.query.execute :as qexec]
   [datalevin.query.execute.ordered-range :as ordered-range]
   [datalevin.query.execute.point-lookup :as point]
   [datalevin.query.optimizer.evidence :as evidence]
   [datalevin.query.optimizer.population :as population]
   [datalevin.query.optimizer.producer-trace :as producers]
   [datalevin.query.optimizer.requirements :as req]
   [datalevin.query.explain :as qe]
   [datalevin.query.plan :as qplan]
   [datalevin.query.plan-cache :as pc]
   [datalevin.query.resolve :as qresolve]
   [datalevin.read-encode :as enc]
   [datalevin.interface :as i]
   [datalevin.util :as u :refer [raise]])
  (:import
   [datalevin.utl LRUCache QuerySourceDispatch]
   [datalevin.db DB]
   [datalevin.parser BindScalar FindColl FindRel SrcVar]))

(def ^:dynamic *cache?*
  "Whether query result caching is enabled.

  Kept for compatibility with callers that bind `datalevin.query/*cache?*`;
  the implementation delegates to `datalevin.query.cache/*cache?*`."
  true)

(def ^:dynamic *query-cache*
  "Query parse/result cache, kept for compatibility with older callers."
  qcache/*query-cache*)

(defmacro ^:private with-query-runtime
  [& body]
  ;; Use an array-map literal to avoid building a temporary hash trie.
  `(do
     (push-thread-bindings {#'qcache/*cache?* (and qcache/*cache?*
                                                   *cache?*)
                            #'qcache/*query-cache* *query-cache*})
     (try ~@body (finally (pop-thread-bindings)))))

(defmacro ^:private source-inputs?
  [inputs]
  ;; Keep the primitive boolean branch in each caller; a predicate function
  ;; adds an object-returning Clojure call to native entrypoints.
  `(QuerySourceDispatch/hasSource ~inputs DB))

(defonce ^:private source-executor
  (delay (requiring-resolve 'datalevin.query.source.driver/run)))

(defn- run-source
  ([query inputs options] (run-source query inputs options nil))
  ([query inputs options reduction]
   ;; Source execution is JVM-only. Reject before lazy resolution, since a
   ;; native image need not contain the optional executor's compiled classes.
   (when (u/graal?)
     (raise "Query-source execution is unsupported in native images"
            {:error    :query-source/unsupported :phase :execution-mode
             :query-id (str (random-uuid))}))
   (@source-executor query inputs options reduction)))

(defn- run-native-query
  [parsed-q inputs execute]
  ;; Cache hits use explicit settings. Establish compatibility bindings only
  ;; when planning/execution (and user callbacks) actually need the runtime.
  (with-query-runtime
    (qcache/run-query parsed-q inputs execute)))

(defn- perform
  [q & inputs]
  (let [parsed-q (qcache/parsed-q q *query-cache*)]
    (qexec/mark-parsing-finished!)
    (qcache/q-result parsed-q inputs nil
                    (and qcache/*cache?*
                         *cache?*) run-native-query)))

(defn count-plan
  "Count tuples produced by an optimizable where-clause plan without retaining
  its final output. Intended for offline cardinality experiments."
  [query & inputs]
  (when (source-inputs? inputs)
    (raise "Query-source count-plan is unsupported"
           {:error :query-source/unsupported}))
  (with-query-runtime
    (let [parsed-q (qcache/parsed-q query)]
      (qexec/mark-parsing-finished!)
      (qcache/run-query parsed-q inputs #(qexec/count-plan* parsed-q %)))))

(defn- explain-inputs [inputs estimates]
  (if (some? estimates)
    (let [predict (evidence/cardinality-estimator estimates)]
      (mapv #(if (db/-searchable? %)
               (evidence/with-estimator % :explain predict)
               %)
            inputs))
    inputs))

(defn- explain-plan
  [{:keys [run? intermediate-counts? cardinality-estimates evidence?
           clause-schedule?]
    :or   {run? false intermediate-counts? true}} query & inputs]
  (binding [qe/*explain*                 (volatile! (if clause-schedule?
                                                     {:clause-schedule {}}
                                                     {}))
            qe/*intermediate-counts?*    intermediate-counts?
            qcache/*cache?*              false
            qcache/*query-cache*         *query-cache*
            ;; Keep experimental plans out of the application cache.
            pc/*plan-cache*              (if (or evidence?
                                                 (some? cardinality-estimates))
                                           (LRUCache. 16)
                                           pc/*plan-cache*)
            qplan/*start-time*           (System/nanoTime)]
    (let [inputs (explain-inputs inputs cardinality-estimates)
          parsed (qcache/parsed-q query)
          root   (qexec/resolve-window parsed inputs)]
      (qexec/mark-parsing-finished!)
      (qcache/run-query root inputs (when-not run? #(qexec/plan* root %)))
      ;; Rewrites and access subqueries may have a different projection.
      ;; Describe the requested result even on a point lookup or fast path.
      (cond-> (update @qe/*explain* :consumer-requirements
                      #(population/describe (merge (req/result root) %)))
        (not run?) (dissoc :actual-result-size :execution-time)))))

(defn- explain*
  [opts & args]
  (if (:evidence? opts)
    (binding [allowance/*account* (allowance/account true)
              producers/*trace*   (producers/new-trace)
              producers/*trial*   nil
              evidence/*trace*    (atom {:observations [] :omitted 0 :work {}})]
      (assoc (apply explain-plan opts args)
             :evidence (assoc @evidence/*trace* :allowance (allowance/report))
             :producer-search @producers/*trace*))
    (apply explain-plan opts args)))

(defn- only-remote-db
  "Return [remote-db [updated-inputs]] if the inputs contain only one db
  and its backing store is a remote one, where the remote-db in the inputs is
  replaced by `:remote-db-placeholder, otherwise return `nil`"
  [inputs]
  (loop [remaining  (seq inputs)
         idx        0
         remote-db  nil
         remote-idx nil]
    (if remaining
      (let [input (first remaining)]
        (if (db/-searchable? input)
          ;; A local source, or a second DB source, rules out remote execution.
          ;; The usual embedded call exits at its first argument.
          (when (and (nil? remote-db)
                     (db/remote-store? (.-store ^DB input))
                     (not (db/pending-tx-cache? input)))
            (recur (next remaining) (inc idx) input idx))
          (recur (next remaining) (inc idx) remote-db remote-idx)))
      (when (and remote-db
                 (db/db? remote-db))
        [(.-store ^DB remote-db)
         (assoc (vec inputs) remote-idx :remote-db-placeholder)]))))

(defn- remote-query-result
  ([store query inputs execute]
   (remote-query-result store query inputs nil execute))
  ([store query inputs validate execute]
   (cache/check-remote-read! store)
   ;; Secondary indexes, server functions and UDF registries can change without
   ;; a source transaction. Their result tokens are only available on the
   ;; server.
   ;; Inputs can supply index calls through rules or nested queries.
   (if (and *cache?*
            qcache/*cache?*
            (cache/cache-active? store)
            (not-any? #(and (symbol? %)
                            (or (namespace %) (= 'udf %)
                                (contains? qresolve/tuple-producing-fns %)))
                      (tree-seq coll? seq [query inputs])))
     (cache/cached-remote-read store [:q query inputs] validate execute)
     (execute))))

(defn q
  [query & inputs]
  (if (source-inputs? inputs)
    (run-source query inputs nil)
    (if-let [[store inputs'] (only-remote-db inputs)]
      (remote-query-result store query inputs' #(i/q store query inputs'))
      (apply perform query inputs))))

(defn- find-form
  [query]
  (cond
    (map? query)        (:find query)
    (sequential? query) (:find (dp/query->map query))
    (string? query)     (find-form (edn/read-string query))))

(defn- reduce-result
  "Reduce a materialized result by the shape of its :find."
  [query rf init result]
  (let [find (dp/parse-find (find-form query))]
    (if (or (instance? FindRel find) (instance? FindColl find))
      (reduce rf init result)
      (if (nil? result) init (unreduced (rf init result))))))

(defn- reduce-query
  [rf init query inputs]
  (if (source-inputs? inputs)
    (let [error    (volatile! nil)
          streamed (volatile! false)
          step     (fn [acc row]
                     (try (rf acc row)
                          (catch Throwable e (vreset! error e) (throw e))))
          ;; The executor redacts errors; rethrow the reducing function's own.
          result   (try
                     (run-source query inputs nil
                                 {:rf step :init init :streamed streamed})
                     (catch Throwable e (throw (or @error e))))]
      (if @streamed result (reduce-result query rf init result)))
    (reduce-result query rf init (apply q query inputs))))

(defn q-reducible
  [query & inputs]
  ;; Each reduction runs the query once; nothing runs until then.
  (reify
    clojure.lang.IReduceInit
    (reduce [_ rf init] (reduce-query rf init query inputs))
    clojure.lang.IReduce
    (reduce [_ rf]
      (let [result (reduce-query
                     (fn [acc x] (if (identical? acc ::none) x (rf acc x)))
                     ::none query inputs)]
        (if (identical? result ::none) (rf) result)))))

(defn- prepared-query
  [query]
  (let [parsed-q (qcache/parsed-q query *query-cache*)
        source   (first (:qin parsed-q))]
    (when-not (and (instance? BindScalar source)
                   (instance? SrcVar (:variable source)))
      (raise
        "A prepared query requires a database source as its first :in binding"
        {:error :prepared/query-inputs}))
    parsed-q))

(defn- check-query-input-count!
  [inputs ^long expected]
  (when-not (and (vector? inputs)
                 (== expected (long (count inputs))))
    (raise "Prepared query inputs must be a vector with " expected " values"
           {:error :prepared/query-inputs :expected expected})))

(defn- check-query-inputs!
  [inputs ^long expected]
  (check-query-input-count! inputs expected)
  (when (source-inputs? inputs)
    (raise "Prepared query sources are unsupported"
           {:error :query-source/unsupported})))

(defn- encoded-result
  "Pin one query reader per write, including retries after buffer growth.
  A writer may decline before emitting bytes if its layout no longer applies."
  [parsed-q inputs write execute]
  (let [mode qresolve/*resolver-mode*]
    (enc/read-result
      (fn [out]
        (qcache/run-query
          parsed-q inputs
          (fn [_]
            (when (identical? point/unsupported (write out))
              ;; Serialization can run outside the server's resolver binding.
              ;; Stay on this reader and bypass the whole-query result cache.
              (binding [qresolve/*resolver-mode* mode]
                (enc/write-value! out (execute inputs false))))))))))

(defn- run-prepared-point
  "Reuse matching cache bindings. Every invocation still pins its read view."
  [parsed-q inputs execute]
  (if (and (identical? qcache/*query-cache* *query-cache*)
           (or *cache?* (not qcache/*cache?*)))
    (qcache/run-query parsed-q inputs execute)
    (run-native-query parsed-q inputs execute)))

(defn- result-reader
  [parsed-q]
  (let [shape         (point/point-lookup-projection-shape parsed-q)
        execute       (qcache/prepare-result-reader
                        parsed-q (if shape run-prepared-point run-native-query))
        encoded-point (point/prepared-executor parsed-q shape true)
        encoded-range (ordered-range/prepared-encoded-executor parsed-q)
        expected      (count (:qin parsed-q))]
    (fn [db inputs encoded?]
      (check-query-inputs! inputs expected)
      (let [inputs (if (identical? db (nth inputs 0))
                     inputs
                     (assoc inputs 0 db))
            write
            (if encoded?
              (if encoded-range
                (let [resolved (qexec/resolve-window parsed-q inputs)
                      range-result
                      (ordered-range/transport-writer
                        encoded-range resolved inputs)]
                  (if (identical? range-result point/unsupported)
                    (encoded-point inputs)
                    range-result))
                (encoded-point inputs))
              point/unsupported)]
        (if (identical? write point/unsupported)
          (do
            (qexec/mark-parsing-finished!)
            (execute inputs (and qcache/*cache?*
                                 *cache?*)))
          (encoded-result parsed-q inputs write execute))))))

(defn query-reader
  "Compile a reader taking [db inputs encoded?]. Pass false for materialized
  results. With true, the reader may return a deferred Nippy writer. Even
  when an ordered page needs general execution, each write attempt reads
  the page on its own snapshot."
  [query]
  (result-reader (prepared-query query)))

(defn prepare-q
  "Prepare a query bound to a local or remote DB view. Its first :in binding
  must be a database source. Execute with a vector of the remaining inputs."
  [^DB db query]
  {:pre [(db/db? db)]}
  (let [parsed-q (prepared-query query)
        expected (dec (count (:qin parsed-q)))
        store    (.-store db)
        remote   (when (and (db/remote-prepared-store? store)
                            (not (db/pending-tx-cache? db)))
                   (i/prepare-remote-read store :q [query nil]))
        ;; The local reader checks the assembled inputs before using caches;
        ;; remote preparations check their supplied inputs before the RPC.
        reader   (when-not remote (result-reader parsed-q))]
    (if remote
      (prepared/prepared-read
        (fn [inputs]
          (check-query-inputs! inputs expected)
          (when (some db/-searchable? inputs)
            (raise "Prepared remote queries require exactly one database source"
                   {:error :prepared/query-sources}))
          (let [inputs (into [:remote-db-placeholder] inputs)]
            (remote-query-result store query inputs #(db/db? db)
                                 #(remote inputs)))))
      (prepared/prepared-read
        (fn [inputs]
          (check-query-input-count! inputs expected)
          (reader db (case expected
                       0 [db]
                       1 [db (nth inputs 0)]
                       (into [db] inputs))
                  false))))))

(defn ^:no-doc q-nested
  "Execute a query invoked by the query-language `q` function without sharing
  the containing query's explain accumulator."
  [query & inputs]
  (binding [qe/*explain* nil]
    (apply q query inputs)))

(defn explain
  [opts query & inputs]
  (if (source-inputs? inputs)
    ;; nil is the default explain options map, whereas the source executor
    ;; reserves nil for ordinary query execution.
    (run-source query inputs (if (nil? opts) {} opts))
    (if-let [[store inputs'] (only-remote-db inputs)]
      (i/explain store opts query inputs')
      (apply explain* opts query inputs))))

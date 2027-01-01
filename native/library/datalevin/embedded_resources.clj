(ns ^:no-doc datalevin.embedded-resources
  "Scoped host registries, indexes and model providers for the shared image."
  (:require
   [datalevin.analyzer :as analyzer]
   [datalevin.bits :as bits]
   [datalevin.core :as d]
   [datalevin.interface :as i]
   [datalevin.native-value :as nv]
   [datalevin.udf :as udf])
  (:import
   [datalevin NativeValue]
   [datalevin.db DB]
   [java.util.function BiFunction BiPredicate]))

(defonce host (atom nil))
(defonce ^:private services (atom {}))
(defonce ^:private ids (atom 0))
(defonce ^:private views (atom {}))

(defn callback-view [id] (get @views id))

(defn- invalid [op]
  (throw (ex-info (str "Unavailable resource operation " op)
                  {:error :embedded/unsupported})))

(declare invoke-host)

(defn serialize ^bytes [value]
  (binding [nv/*wire-native-value* true]
    (bits/serialize value)))

(defn deserialize [id ^bytes data]
  (let [equality (reify BiPredicate
                   (test [_ a b]
                     (boolean (invoke-host id :equal [a b]))))
        reader   (fn [type-name payload]
                   (NativeValue. (str id) type-name payload equality))]
    (binding [nv/*wire-native-value* true
              nv/*wire-reader* reader]
      (bits/deserialize data))))

(defn- host-reply [id request]
  (let [^BiFunction call @host
        response         (.apply call id (serialize request))
        [ok value]       (deserialize id response)]
    (if ok
      value
      (throw (ex-info (str "Host UDF failed: " value)
                      {:error :udf/callback :descriptor (first request)})))))

(defn- invoke-host [id desc args]
  ;; Transaction functions and :db/ensure see a borrowed database. Its
  ;; negative ID is valid only while this callback is running. These IDs
  ;; are predictable, so they provide no isolation between in-process callers.
  (if (instance? DB (first args))
    (let [token (- (long (swap! ids inc)))
          view  {:db (atom (first args)) :simulated? true :host id}]
      (swap! views assoc token view)
      (try
        (host-reply id [desc (vec (rest args)) token])
        (finally (swap! views dissoc token))))
    (host-reply id [desc (vec args)])))

(defn- service [id]
  (or (get @services id) (invalid :closed)))

(defn registry-id [id]
  (when (and id
             (= :registry (first (service id))))
    id))

(defn runtime-options [opts]
  (if-let [id (get-in opts [:runtime-opts :udf-registry])]
    (let [[kind registry] (service id)]
      (when-not (= :registry kind) (invalid kind))
      (assoc-in opts [:runtime-opts :udf-registry] registry))
    opts))

(defn open-service [kind opts]
  (let [id    (swap! ids inc)
        value (case kind
                :registry  (udf/create-registry)
                :llm       (d/new-llm-provider opts)
                :embedding (d/new-embedding-provider opts)
                (invalid kind))]
    (swap! services assoc id [kind value])
    id))

(defn service-call [id op args]
  (let [[kind obj :as entry] (service id)]
    (locking entry
      (when-not (identical? entry (service id)) (invalid :closed))
      (if (= :close op)
        (do
          (swap! services dissoc id)
          (case kind
            :embedding (d/close-embedding-provider obj)
            :llm       (d/close-llm-provider obj)
            nil)
          nil)
        (case kind
          :registry
          (let [[desc] args]
            (case op
              :register (udf/register! obj desc #(invoke-host id desc %&))
              :unregister (udf/unregister! obj desc)
              (invalid op))
            nil)
          :llm
          (case op
            :metadata     (d/llm-metadata obj)
            :context-size (d/llm-context-size obj)
            :generate     (apply d/generate-text obj args)
            :summarize    (apply d/summarize-text obj args)
            :token-count  (apply d/llm-token-count obj args)
            (invalid op))
          :embedding
          (case op
            :metadata      (d/embedding-metadata obj)
            :dimensions    (d/embedding-dimensions obj)
            :embed-text    (vec (apply d/embed-text obj args))
            :embed-texts   (mapv vec (apply d/embed-texts obj args))
            :token-count   (apply d/token-count obj args)
            :token-counts  (vec (apply d/token-counts obj args))
            :truncate-item (apply d/truncate-item obj args)
            :truncate-text (apply d/truncate-text obj args)
            (invalid op)))))))

(defn- token-filter [[kind & args]]
  (case kind
    :lower-case analyzer/lower-case-token-filter
    :unaccent   analyzer/unaccent-token-filter
    :prefix     analyzer/prefix-token-filter
    :english    analyzer/en-stop-words-token-filter
    :stop-words (analyzer/create-stop-words-token-filter (set (first args)))
    :ngram      (apply analyzer/create-ngram-token-filter args)
    :min-length (apply analyzer/create-min-length-token-filter args)
    :max-length (apply analyzer/create-max-length-token-filter args)
    :stemming   (apply analyzer/create-stemming-token-filter args)
    (invalid kind)))

(defn- make-analyzer [{:keys [regexp filters]}]
  (analyzer/create-analyzer
    (cond-> {:token-filters (mapv token-filter filters)}
      regexp (assoc :tokenizer (analyzer/create-regexp-tokenizer
                                 (re-pattern regexp))))))

(defn- index-options [opts registry]
  (reduce (fn [opts k]
            (if-let [spec (:embedded/analyzer (get opts k))]
              (assoc opts k (make-analyzer spec))
              opts))
          (cond-> opts registry (assoc :udf-registry registry))
          [:analyzer :query-analyzer]))

(defn- new-index [kv kind opts]
  (case kind
    :writer (d/search-index-writer kv opts)
    :search (d/new-search-engine kv opts)
    :vector (d/new-vector-index kv opts)
    (invalid kind)))

(defn- index-op [kind obj op args]
  (case kind
    :writer
    (case op
      :write  (do (apply d/write obj args) nil)
      :commit (d/commit obj)
      (invalid op))
    :search
    (case op
      :add     (do (apply d/add-doc obj args) nil)
      :remove  (do (apply d/remove-doc obj args) nil)
      :clear   (do (d/clear-docs obj) nil)
      :indexed (boolean (apply d/doc-indexed? obj args))
      :count   (d/doc-count obj)
      :search  (some-> (apply d/search obj args) vec)
      (invalid op))
    :vector
    (case op
      :info       (d/vector-index-info obj)
      :add        (do (apply d/add-vec obj args) nil)
      :remove     (do (apply d/remove-vec obj args) nil)
      :clear      (do (d/clear-vector-index obj) nil)
      :indexed    (boolean (apply i/vec-indexed? obj args))
      :search     (vec (apply d/search-vec obj args))
      :checkpoint (do (d/force-vec-checkpoint! obj) nil)
      :state      (d/vector-checkpoint-state obj)
      (invalid op))))

(defn index-call [kv indexes registry [id op & args]]
  (when-not indexes (invalid :transaction))
  (if (= op :open)
    (let [kind id
          opts (index-options (first args) registry)
          obj  (new-index kv kind opts)
          id   (swap! ids inc)]
      (swap! indexes assoc id (atom [kind obj opts]))
      id)
    (let [entry (or (get @indexes id) (invalid :closed))]
      (locking entry
        (let [[kind obj opts] (or @entry (invalid :closed))]
          (cond
            (= op :close)
            (do
              (swap! indexes dissoc id)
              (reset! entry nil)
              (when (= kind :vector) (d/close-vector-index obj))
              nil)

            (and (= op :re-index)
                 (not= kind :writer))
            (let [opts (merge opts (index-options (first args) registry))]
              (reset! entry [kind (d/re-index obj opts) opts])
              nil)

            :else
            (let [result (index-op kind obj op args)]
              (when (or (= op :commit)
                        (and (= kind :vector)
                             (= op :clear)))
                (swap! indexes dissoc id)
                (reset! entry nil))
              result)))))))

(defn close-indexes [indexes]
  (doseq [id (keys (some-> indexes deref))]
    (index-call nil indexes nil [id :close])))

;;
;; Copyright (c) Huahai Yang. All rights reserved.
;; The use and distribution terms for this software are covered by the
;; Eclipse Public License 2.0 (https://opensource.org/license/epl-2-0)
;; which can be found in the file LICENSE at the root of this distribution.
;; By using this software in any fashion, you are agreeing to be bound by
;; the terms of this license.
;; You must not remove this notice, or any other, from this software.
;;
(ns ^:no-doc datalevin.storage.domains
  "Search, vector, embedding, and document index domain initialization."
  (:refer-clojure :exclude [assoc])
  (:require
   [datalevin.constants :as c]
   [datalevin.embedding :as emb]
   [datalevin.idoc :as idoc]
   [datalevin.inline :as inl :refer [assoc]]
   [datalevin.search :as s]
   [datalevin.util :as u :refer [raise]]
   [datalevin.vector :as v]))

(declare provider-spec-for-domain)

(defn- text-domains
  [listed auto]
  ;; Preserve write order. Auto precedes explicit domains but follows the
  ;; implicit default.
  (if-let [domains (seq listed)]
    (vec (distinct (if auto (cons auto domains) domains)))
    (cond-> [c/default-domain]
      (and auto
           (not= auto c/default-domain)) (conj auto))))

(defn attr-index-domains
  "Return the distinct domains for an attribute in write order, or nil
  when this kind of index is disabled."
  [attr props kind]
  (case kind
    :fulltext
    (when (:db/fulltext props)
      (text-domains (:db.fulltext/domains props)
                    (when (:db.fulltext/autoDomain props)
                      (u/keyword->string attr))))

    :embedding
    (when (:db/embedding props)
      (text-domains (:db.embedding/domains props)
                    (when (:db.embedding/autoDomain props)
                      (v/attr-domain attr))))

    :vector
    (when (identical? :db.type/vec (:db/valueType props))
      (let [domain (v/attr-domain attr)
            listed (:db.vec/domains props)]
        (if (seq listed)
          (vec (distinct (conj (vec listed) domain)))
          [domain])))

    :idoc
    (when (identical? :db.type/idoc (:db/valueType props))
      [(or (:db/domain props) (u/keyword->string attr))])))

(defn reduce-index-domains
  "Call f with the accumulator, domain name and attribute properties for
  each attribute participating in this kind of index."
  [f init schema kind]
  (reduce-kv
    (fn [acc attr props]
      (if-let [domains (attr-index-domains attr props kind)]
        (reduce #(f %1 %2 props) acc domains)
        acc))
    init schema))

(def ^:private persisted-embedding-space-keys
  #{:dimensions :embedding-metadata})

(defn- runtime-provider-space
  [dir runtime-providers domain domain-opts]
  (let [provider-spec (provider-spec-for-domain
                        dir
                        runtime-providers
                        domain
                        (apply dissoc domain-opts
                               persisted-embedding-space-keys))]
    (emb/provider-space provider-spec)))

(defn- vector-dim
  [vec-data]
  (cond
    (u/array? vec-data)
    (java.lang.reflect.Array/getLength vec-data)

    (instance? java.util.List vec-data)
    (.size ^java.util.List vec-data)

    (sequential? vec-data)
    (count vec-data)

    :else
    (raise "Embedding provider returned an unsupported vector value"
             {:vector vec-data})))

(defn ensure-embedding-vector!
  [domain expected-dimensions vec-data]
  (let [dimensions (vector-dim vec-data)]
    (when (and expected-dimensions
               (not= (long expected-dimensions) (long dimensions)))
      (raise "Embedding vector dimensions do not match domain configuration"
               {:domain              domain
                :expected-dimensions expected-dimensions
                :actual-dimensions   dimensions}))
    vec-data))

(defn- init-search-domains
  [search-domains0 schema search-opts search-domains]
  (reduce-index-domains
    (fn [dms domain props]
      (let [defaults (when (and (= domain c/default-domain)
                                (not (seq (:db.fulltext/domains props))))
                       search-opts)
            opts     (or (get search-domains domain) defaults)]
        (assoc dms domain (assoc (merge (get dms domain) opts)
                                 :domain domain))))
    (or search-domains0 {}) schema :fulltext))

(defn init-engines
  [lmdb domains runtime-opts]
  (reduce-kv
    (fn [m domain opts]
      (assoc m domain
             (s/new-search-engine
               lmdb
               (cond-> opts
                 (:udf-registry runtime-opts)
                 (assoc :udf-registry (:udf-registry runtime-opts))))))
    {} domains))

(defn- init-vector-domains
  [vector-domains0 schema vector-opts vector-domains]
  (reduce-index-domains
    (fn [dms domain _]
      (let [opts (get vector-domains domain vector-opts)]
        (assoc dms domain (assoc (merge (get dms domain) opts)
                                 :domain domain))))
    (or vector-domains0 {}) schema :vector))

(def ^:private default-embedding-opts
  {:provider    :default
   :metric-type :cosine})

(defn embedding-index-domain
  [domain]
  (str "__embedding__/" domain))

(defn- init-embedding-domain-refs
  [embedding-domains0 schema embedding-opts embedding-domains]
  (reduce-index-domains
    (fn [dms domain props]
      (if (contains? dms domain)
        dms
        (let [listed (when-not (and (= domain c/default-domain)
                                    (not (seq (:db.embedding/domains props))))
                       (get embedding-domains domain))
              opts   (merge default-embedding-opts listed embedding-opts)]
          (assoc dms domain (assoc opts :domain domain)))))
    (or embedding-domains0 {}) schema :embedding))

(defn- provider-spec-for-domain
  [dir runtime-providers domain {:keys [provider] :as domain-opts}]
  (let [provider-id (or provider :default)
        runtime     (get runtime-providers provider-id)]
    (cond
      (inl/implements-protocol? emb/IEmbeddingProvider runtime)
      runtime

      (or (map? runtime) (keyword? runtime))
      (merge (if (map? runtime) runtime {:provider runtime})
             domain-opts
             {:provider provider-id :dir dir})

      runtime
      (raise "Embedding provider registry entry is invalid"
               {:domain domain
                :provider provider-id
                :entry runtime})

      (#{:default :llama.cpp :openai-compatible} provider-id)
      (assoc domain-opts :provider provider-id :dir dir)

      :else
      (raise "Embedding provider is not configured"
               {:domain domain :provider provider-id}))))

(defn complete-embedding-space?
  "Whether stored dimensions and metadata identify an existing embedding space."
  [{:keys [dimensions embedding-metadata]}]
  (and (integer? dimensions)
       (pos? (long dimensions))
       (map? embedding-metadata)
       (seq embedding-metadata)))

(defn- resolve-embedding-domain
  [dir runtime-providers explicit? [domain domain-opts]]
  (let [domain-opts         (merge default-embedding-opts domain-opts)
        {:keys [dimensions
                embedding-metadata]}
        (when (or explicit?
                 (not (complete-embedding-space?
                        domain-opts)))
          (runtime-provider-space
            dir runtime-providers
            domain domain-opts))
        provider-dimensions dimensions
        provider-metadata   embedding-metadata
        stored-dimensions   (:dimensions domain-opts)
        stored-metadata     (:embedding-metadata domain-opts)
        dimensions          (or stored-dimensions provider-dimensions)
        embedding-metadata  (or stored-metadata provider-metadata)]
    (when (and stored-dimensions
               provider-dimensions
               (not= (long stored-dimensions) (long provider-dimensions)))
      (raise "Embedding domain dimensions do not match the runtime provider"
               {:domain              domain
                :provider            (:provider domain-opts)
                :stored-dimensions   stored-dimensions
                :provider-dimensions provider-dimensions}))
    (when (and stored-metadata
               provider-metadata)
      (emb/ensure-compatible-metadata stored-metadata provider-metadata))
    (when-not dimensions
      (raise "Embedding domain dimensions could not be resolved"
               {:domain domain :provider (:provider domain-opts)}))
    [domain
     (-> domain-opts
         (assoc :provider (or (:provider domain-opts) :default)
                :dimensions dimensions
                :embedding-metadata embedding-metadata))]))

(defn- init-embedding-domains
  [dir embedding-domains0 schema embedding-opts embedding-domains
   runtime-providers]
  (let [domains (init-embedding-domain-refs embedding-domains0 schema
                                            embedding-opts embedding-domains)]
    (into {}
          (map (fn [[domain domain-opts :as entry]]
                 (resolve-embedding-domain
                   dir runtime-providers
                   (or (contains? runtime-providers
                                  (:provider domain-opts :default))
                       (seq embedding-opts)
                       (contains? embedding-domains domain))
                   entry)))
          domains)))

(defn- unavailable-provider
  [domain opts cause]
  (ex-info "Embedding provider is unavailable"
           {:error :embedding/provider-unavailable
            :domain domain :provider (:provider opts)} cause))

(defn- checked-domain-provider
  [dir runtime-providers domain opts]
  (let [provider (try
                   (emb/init-embedding-provider
                     (provider-spec-for-domain
                       dir runtime-providers domain
                       (apply dissoc opts persisted-embedding-space-keys)))
                   (catch Exception e
                     (throw (unavailable-provider domain opts e))))]
    (try
      (let [space (try
                    {:dimensions (emb/embedding-dimensions provider)
                     :metadata (emb/embedding-metadata provider)}
                    (catch Exception e
                      (throw (unavailable-provider domain opts e))))]
        (when-not (= (:dimensions opts) (:dimensions space))
          (raise "Embedding domain dimensions do not match the runtime provider"
                 {:error :embedding/dimensions-mismatch :domain domain}))
        (emb/ensure-compatible-metadata (:embedding-metadata opts)
                                        (:metadata space))
        provider)
      (catch Throwable e
        (try (emb/close-provider provider)
             (catch Throwable cleanup (.addSuppressed e cleanup)))
        (throw e)))))

(defn init-embedding-providers
  [dir domains runtime-providers]
  (reduce-kv
    (fn [m domain opts]
      (let [provider (get runtime-providers (or (:provider opts) :default))]
        (assoc m domain
               ;; Supplied instances were already validated during domain
               ;; resolution. Own them even when no embeddings are requested.
               (if (inl/implements-protocol? emb/IEmbeddingProvider provider)
                 provider
                 (emb/lazy-provider opts
                   (fn [_] (checked-domain-provider dir runtime-providers domain
                                                    opts)))))))
    {} domains))

(defn init-indices
  [lmdb domains]
  (reduce-kv
    (fn [m domain opts]
      (assoc m domain (v/new-vector-index lmdb opts)))
    {} domains))

(defn init-embedding-indices
  [lmdb domains]
  (reduce-kv
    (fn [m domain opts]
      (assoc m domain
             (v/new-vector-index
               lmdb
               (assoc opts :domain (embedding-index-domain domain)))))
    {}
    domains))

(defn- idoc-schema-domain-opts
  [props]
  (cond-> {}
    (contains? props :db.idoc/indexedPaths)
    (assoc :indexed-paths (:db.idoc/indexedPaths props))

    (contains? props :db.idoc/excludedPaths)
    (assoc :excluded-paths (:db.idoc/excludedPaths props))))

(defn- merge-idoc-path-option
  [a b]
  (cond
    (nil? a) b
    (nil? b) a
    :else (vec (distinct (concat a b)))))

(defn- merge-idoc-domain-opts
  [a b]
  (-> (merge a b)
      (assoc :indexed-paths
             (merge-idoc-path-option (:indexed-paths a)
                                     (:indexed-paths b)))
      (assoc :excluded-paths
             (merge-idoc-path-option (:excluded-paths a)
                                     (:excluded-paths b)))))

(defn- compute-idoc-domains
  [schema opts]
  (let [default-opts (:idoc-opts opts)
        domain-opts  (:idoc-domains opts)]
    (reduce-index-domains
      (fn [dms domain props]
        (let [prior (get dms domain)
              fmt   (or (:db/idocFormat props) :edn)
              fmt   (if (and prior
                             (not= (:format prior) fmt))
                      :mixed fmt)
              opts  (merge default-opts
                           (idoc-schema-domain-opts props)
                           (get domain-opts domain))
              opts  (assoc opts :domain domain :format fmt)]
          (assoc dms domain
                 (if prior (merge-idoc-domain-opts prior opts) opts))))
      {} schema :idoc)))

(def ^:private ^java.util.Map idoc-domains-cache
  ;; Schema and options maps are stable per open store, so identity is the right
  ;; key: an equality probe would walk the whole (possibly large) schema.
  (java.util.Collections/synchronizedMap (java.util.IdentityHashMap.)))

(defn init-idoc-domains
  "Document-index domains derived from the schema and options. Cached by the
  identity of both maps so unchanged writes do not rescan the schema."
  [schema opts]
  (let [^java.util.Map per-schema
        (or (.get idoc-domains-cache schema)
            (let [m (java.util.Collections/synchronizedMap
                      (java.util.IdentityHashMap.))]
              (.put idoc-domains-cache schema m)
              m))]
    (if-some [cached (.get per-schema opts)]
      cached
      (let [domains (compute-idoc-domains schema opts)]
        (when (> (.size idoc-domains-cache) 256)
          (.clear idoc-domains-cache))
        (.put per-schema opts domains)
        domains))))

(defn init-idoc-indices
  [lmdb domains]
  (reduce-kv
    (fn [m domain opts]
      (assoc m domain (idoc/new-idoc-index lmdb opts)))
    {} domains))

(defn init-store-domains
  [dir schema opts3 search-opts search-domains
   vector-opts vector-domains embedding-opts embedding-domains
   embedding-providers]
  (let [search-opts (merge (:search-opts opts3) search-opts)
        vector-opts (merge (:vector-opts opts3) vector-opts)
        s-domains   (init-search-domains (:search-domains opts3)
                                         schema search-opts search-domains)
        v-domains   (init-vector-domains (:vector-domains opts3)
                                         schema vector-opts vector-domains)
        e-domains   (init-embedding-domains dir
                                            (:embedding-domains opts3)
                                            schema
                                            embedding-opts
                                            embedding-domains
                                            embedding-providers)
        i-domains   (init-idoc-domains schema opts3)]
    {:s-domains s-domains
     :v-domains v-domains
     :e-domains e-domains
     :i-domains i-domains
     :opts4     (cond-> opts3
                  (seq e-domains)
                  (assoc :embedding-opts
                         (merge default-embedding-opts
                                (or (:embedding-opts opts3) embedding-opts))
                         :embedding-domains e-domains))}))

(defn transfer-engines
  [engines lmdb]
  (if (empty? engines)
    engines
    (zipmap (keys engines) (map #(s/transfer % lmdb) (vals engines)))))

(defn transfer-indices
  [indices lmdb]
  (if (empty? indices)
    indices
    (zipmap (keys indices) (map #(v/transfer % lmdb) (vals indices)))))

(defn transfer-idoc-indices
  [indices lmdb]
  (if (empty? indices)
    indices
    (zipmap (keys indices) (map #(idoc/transfer % lmdb) (vals indices)))))

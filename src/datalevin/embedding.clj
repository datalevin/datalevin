;;
;; Copyright (c) Huahai Yang. All rights reserved.
;; The use and distribution terms for this software are covered by the
;; Eclipse Public License 2.0 (https://opensource.org/license/epl-2-0)
;; which can be found in the file LICENSE at the root of this distribution.
;; By using this software in any fashion, you are agreeing to be bound by
;; the terms of this license.
;; You must not remove this notice, or any other, from this software.
;;
(ns ^:no-doc datalevin.embedding
  "Text embedding providers"
  (:require
   [datalevin.inline :as inl]
   [clojure.edn :as edn]
   [clojure.java.io :as io]
   [clojure.string :as s]
   [jsonista.core :as json]
   [datalevin.util :as u :refer [raise]])
  (:import
   [datalevin.llm LlamaEmbedder]
   [java.io InputStream]
   [java.lang AutoCloseable]
   [java.net URI]
   [java.net.http HttpClient HttpClient$Redirect HttpRequest HttpRequest$Builder
    HttpRequest$BodyPublishers HttpResponse
    HttpResponse$BodyHandlers]
   [java.nio.file Files Path Paths StandardCopyOption]
   [java.nio.file.attribute FileAttribute]
   [java.security MessageDigest]
   [java.time Duration]))

(defprotocol IEmbeddingProvider
  (embedding [this items opts]
    "Return one embedding vector per input item, in order.")
  (embedding-metadata [this]
    "Return stable metadata describing the embedding space for this provider.")
  (embedding-dimensions [this]
    "Return embedding dimensions for this provider.")
  (close-provider [this]
    "Release provider-owned resources. Must be idempotent."))

(defprotocol ITokenCounter
  (token-count* [this item opts]
    "Return the token count for a single input item.")
  (truncate-item* [this item max-tokens opts]
    "Truncate a single input item so it fits within `max-tokens`."))

(def ^:private built-in-provider-ids
  #{:default :llama.cpp :openai-compatible})

(def ^:private llama-provider-ids
  #{:default :llama.cpp})

(def ^:const default-model-file
  "multilingual-e5-small-Q8_0.gguf")

(def ^:const default-model-dimensions
  384)

(def ^:const default-model-repo
  "keisuke-miyako/multilingual-e5-small-gguf-q8_0")

(def ^:const default-model-id
  "intfloat/multilingual-e5-small")

(def ^:const default-model-url
  (str "https://huggingface.co/"
       default-model-repo
       "/resolve/main/"
       default-model-file
       "?download=true"))

(def ^:const default-model-manifest
  {:embedding/provider
   {:kind     :local
    :id       :default
    :model-id default-model-id}
   :embedding/output
   {:dimensions      default-model-dimensions
    :pooling         :mean
    :normalize?      true
    :max-tokens      512
    :query-prefix    "query: "
    :document-prefix "passage: "}
   :embedding/artifact
   {:format       :gguf
    :file         default-model-file
    :quantization :q8_0}})

(def ^:private default-model-lock
  (Object.))

(declare create-llama-provider init-embedding-provider
         perform-openai-compatible-request
         normalized-openai-compatible-base-url)

(def ^:private openai-compatible-default-base-url
  "https://api.openai.com/v1")

(def ^:private openai-compatible-default-probe-text
  "datalevin")

(def ^:private openai-json-read-mapper
  (json/object-mapper {:decode-key-fn keyword}))

(defn- ensure-item-text
  [item]
  (cond
    (string? item)
    item

    (map? item)
    (let [text (:text item)]
      (when-not (string? text)
        (raise "Embedding item map requires string :text"
               {:item item :value text}))
      text)

    :else
    (raise "Embedding items must be strings or maps with string :text"
           {:item item})))

(defn- item-kind-prefix
  [metadata item]
  (when (map? item)
    (let [output (:embedding/output metadata)]
      (case (or (:kind item) (:usage item))
        :query    (:query-prefix output)
        :document (:document-prefix output)
        nil))))

(defn- shaped-item-text
  [metadata item]
  (let [text   (ensure-item-text item)
        prefix (item-kind-prefix metadata item)]
    (if (and (string? prefix)
             (not (s/blank? prefix)))
      (str prefix text)
      text)))

(defn- ensure-provider
  [provider]
  (when-not (inl/implements-protocol? IEmbeddingProvider provider)
    (raise "Expected an embedding provider"
           {:input provider})))

(defn- ensure-token-counter
  [provider]
  (when-not (inl/implements-protocol? ITokenCounter provider)
    (raise "Embedding provider does not support token counting"
           {:provider provider})))

(defn- ensure-max-tokens
  [max-tokens]
  (when-not (integer? max-tokens)
    (raise "max-tokens must be an integer"
           {:max-tokens max-tokens}))
  (when (neg? (long max-tokens))
    (raise "max-tokens must be non-negative"
           {:max-tokens max-tokens}))
  (long max-tokens))

(defn- truncate-item-result
  [item prefix truncated]
  (let [text (if (and (string? prefix)
                      (not (s/blank? prefix)))
               (do
                 (when-not (s/starts-with? truncated prefix)
                   (raise "Unable to preserve embedding item prefix within t"
                          "oken budget"
                          {:item item
                           :prefix prefix
                           :truncated truncated}))
                 (subs truncated (count prefix)))
               truncated)]
    (if (map? item)
      (assoc item :text text)
      text)))

(defn- remove-nil-vals
  [m]
  (reduce-kv
    (fn [acc k v]
      (if (nil? v) acc (assoc acc k v)))
    {}
    (or m {})))

(defn- compact-metadata
  [metadata]
  (reduce-kv
    (fn [acc k v]
      (let [v (if (map? v) (not-empty (remove-nil-vals v)) v)]
        (if (nil? v) acc (assoc acc k v))))
    {}
    (or metadata {})))

(defn- coerce-long
  [label value]
  (when (some? value)
    (when-not (integer? value)
      (raise (str label " must be an integer")
             {:value value}))
    (long value)))

(defn- merge-metadata
  [base override]
  (reduce-kv
    (fn [acc k v]
      (assoc acc k
             (if (and (map? (get acc k))
                      (map? v))
               (merge (get acc k) v)
               v)))
    (or base {})
    (or override {})))

(defn- validate-metadata-shape
  [metadata]
  (when-not (map? metadata)
    (raise "Embedding metadata must be a map"
           {:metadata metadata}))
  (doseq [section [:embedding/provider
                   :embedding/output
                   :embedding/artifact]]
    (when-let [value (get metadata section)]
      (when-not (map? value)
        (raise "Embedding metadata section must be a map"
               {:section section :value value}))))
  metadata)

(def ^:private metadata-missing
  ::missing)

(defn- compatibility-metadata
  [metadata]
  (let [metadata (if (nil? metadata)
                   {}
                   (-> metadata
                       validate-metadata-shape
                       compact-metadata))]
    metadata))

(defn- metadata-mismatch
  [stored runtime path]
  (cond
    (map? stored)
    (cond
      (not (map? runtime))
      {:path    path
       :stored  stored
       :runtime runtime
       :reason  :shape}

      :else
      (some
        (fn [[k stored-v]]
          (let [next-path (conj path k)]
            (if (contains? runtime k)
              (metadata-mismatch stored-v (get runtime k) next-path)
              {:path    next-path
               :stored  stored-v
               :runtime metadata-missing
               :reason  :missing})))
        stored))

    (= stored runtime)
    nil

    :else
    {:path    path
     :stored  stored
     :runtime runtime
     :reason  :value}))

(defn ensure-compatible-metadata
  "Ensure stored embedding metadata remains compatible with the runtime
  provider.

  Metadata is part of the embedding-space contract, so missing or changed
  fields must be treated as incompatibilities."
  [stored runtime]
  (let [stored*  (compatibility-metadata stored)
        runtime* (compatibility-metadata runtime)]
    (when-let [mismatch (metadata-mismatch stored* runtime* [])]
      (raise "Embedding metadata does not match the runtime provider"
             {:stored-metadata  stored
              :runtime-metadata runtime
              :mismatch         mismatch}))
    stored))

(defn- ensure-provider-spec
  [provider-spec]
  (cond
    (inl/implements-protocol? IEmbeddingProvider provider-spec)
    provider-spec

    (keyword? provider-spec)
    {:provider provider-spec}

    (map? provider-spec)
    provider-spec

    :else
    (raise
      "Embedding provider spec must be a provider instance, keyword, or map"
      {:provider-spec provider-spec})))

(defn- model-manifest-path
  [model-path]
  (str model-path ".edn"))

(defn- read-model-manifest
  [model-path]
  (let [manifest-path (model-manifest-path model-path)
        manifest-file (io/file manifest-path)]
    (when (.exists manifest-file)
      (-> (slurp manifest-file)
          edn/read-string
          validate-metadata-shape))))

(defn- file-name [path] (.getName (io/file path)))

(defn- file-stem
  [name]
  (if-let [idx (s/last-index-of name ".")]
    (subs name 0 idx)
    name))

(defn- infer-artifact-format
  [name]
  (when-let [idx (s/last-index-of name ".")]
    (keyword (s/lower-case (subs name (unchecked-inc-int (int idx)))))))

(defn- infer-quantization
  [name]
  (when-let [[_ quantization]
             (re-find #"(?i)-([A-Za-z0-9_]+)\.[^.]+$" name)]
    (keyword (s/lower-case quantization))))

(defn- file-sha256
  [path]
  (with-open [in (io/input-stream path)]
    (let [^MessageDigest md (MessageDigest/getInstance "SHA-256")
          buf               (byte-array 8192)]
      (loop []
        (let [n (.read in buf)]
          (when (pos? n)
            (.update md buf 0 n)
            (recur))))
      (u/hexify (.digest md)))))

(defn- spec-output-metadata
  [spec dimensions]
  (cond-> {:dimensions dimensions}
    (contains? spec :pooling)
    (assoc :pooling (:pooling spec))
    (contains? spec :normalize?)
    (assoc :normalize? (:normalize? spec))
    (contains? spec :query-prefix)
    (assoc :query-prefix (:query-prefix spec))
    (contains? spec :document-prefix)
    (assoc :document-prefix (:document-prefix spec))
    (contains? spec :max-tokens)
    (assoc :max-tokens (:max-tokens spec))))

(defn- provider-model-id
  [spec model-path]
  (or (:model-id spec)
      (when (= (file-name model-path) default-model-file)
        default-model-id)
      (file-stem (file-name model-path))))

(defn- base-llama-metadata
  [spec model-path dimensions]
  (let [model-file (file-name model-path)
        artifact   (io/file model-path)]
    {:embedding/provider
     {:kind     :local
      :id       (or (:provider spec) :default)
      :model-id (provider-model-id spec model-path)
      :revision (:revision spec)}
     :embedding/output
     (spec-output-metadata spec dimensions)
     :embedding/artifact
     {:format       (infer-artifact-format model-file)
      :file         model-file
      :sha256       (file-sha256 artifact)
      :bytes        (.length artifact)
      :quantization (infer-quantization model-file)}}))

(defn- validate-metadata-dimensions
  [metadata dimensions]
  (when-let [value (get-in metadata [:embedding/output :dimensions])]
    (when-not (integer? value)
      (raise "Embedding metadata dimensions must be an integer"
             {:dimensions value :metadata metadata}))
    (when-not (= (long value) (long dimensions))
      (raise "Embedding metadata dimensions do not match provider output"
             {:metadata-dimensions value
              :provider-dimensions dimensions
              :metadata            metadata})))
  metadata)

(defn- llama-provider-metadata
  [spec model-path dimensions]
  (let [base     (merge-metadata
                   (when (= (file-name model-path) default-model-file)
                     default-model-manifest)
                   (base-llama-metadata spec model-path dimensions))
        manifest (read-model-manifest model-path)
        override (some-> (:embedding-metadata spec)
                         validate-metadata-shape)
        metadata (-> base
                     (merge-metadata manifest)
                     (merge-metadata override)
                     compact-metadata
                     validate-metadata-shape)]
    (validate-metadata-dimensions metadata dimensions)))

(defn- openai-compatible-model-id
  [spec]
  (or (:model spec)
      (:model-id spec)
      (raise "OpenAI-compatible embedding provider requires :model"
             {:provider-spec spec})))

(defn- openai-compatible-endpoint
  [spec]
  (if (contains? spec :endpoint)
    (let [endpoint (:endpoint spec)]
      (when-not (u/non-blank-string? endpoint)
        (raise
          "OpenAI-compatible embedding provider :endpoint must be a "
          "non-blank string"
          {:provider-spec spec}))
      endpoint)
    (let [base-url (normalized-openai-compatible-base-url spec)]
      (when-not (u/non-blank-string? base-url)
        (raise
          "OpenAI-compatible embedding provider requires a non-blank "
          ":base-url or :endpoint"
          {:provider-spec spec}))
      (str base-url "/embeddings"))))

(defn- normalized-openai-compatible-base-url
  [spec]
  (some-> (or (:base-url spec) openai-compatible-default-base-url)
          (s/replace #"/+$" "")))

(defn- openai-compatible-api-key
  [spec]
  (cond
    (u/non-blank-string? (:api-key spec))
    (:api-key spec)

    (contains? spec :api-key-env)
    (let [env-name (:api-key-env spec)
          value    (System/getenv env-name)]
      (when-not (u/non-blank-string? env-name)
        (raise
          "OpenAI-compatible embedding provider :api-key-env must be a "
          "non-blank string"
          {:provider-spec spec}))
      (when-not (u/non-blank-string? value)
        (raise
          "OpenAI-compatible embedding provider API key env var is missing o"
          "r blank"
          {:env env-name}))
      value)

    :else
    nil))

(defn- openai-compatible-output-metadata
  [spec dimensions]
  (cond-> {:dimensions dimensions}
    (contains? spec :query-prefix)
    (assoc :query-prefix (:query-prefix spec))
    (contains? spec :document-prefix)
    (assoc :document-prefix (:document-prefix spec))
    (contains? spec :max-tokens)
    (assoc :max-tokens (:max-tokens spec))))

(defn- openai-compatible-base-metadata
  [spec dimensions]
  (let [metadata
        (-> {:embedding/provider
             (cond-> {:kind     :remote
                      :id       :openai-compatible
                      :model-id (openai-compatible-model-id spec)}
               (not (contains? spec :endpoint))
               (assoc :base-url
                      (normalized-openai-compatible-base-url spec))

               (contains? spec :endpoint)
               (assoc :endpoint (:endpoint spec)))
             :embedding/output
             (openai-compatible-output-metadata spec dimensions)}
            (merge-metadata (some-> (:embedding-metadata spec)
                                    validate-metadata-shape))
            compact-metadata
            validate-metadata-shape)]
    (validate-metadata-dimensions metadata dimensions)))

(defn- openai-compatible-explicit-metadata
  [spec]
  (let [dimensions (or (:dimensions spec)
                       (get-in spec [:embedding/output :dimensions])
                       (get-in spec [:embedding-metadata
                                     :embedding/output
                                     :dimensions]))]
    (when (some? dimensions)
      (openai-compatible-base-metadata spec dimensions))))

(defn- openai-compatible-request-dimensions
  [spec]
  (or (:request-dimensions spec)
      (:dimensions spec)))

(defn- openai-compatible-configured-dimensions
  [spec]
  (or (openai-compatible-request-dimensions spec)
      (get-in spec [:embedding/output :dimensions])
      (get-in spec [:embedding-metadata :embedding/output :dimensions])))

(defn- openai-compatible-shaping-metadata
  [spec]
  {:embedding/output
   (cond-> {}
     (contains? spec :query-prefix)
     (assoc :query-prefix (:query-prefix spec))
     (contains? spec :document-prefix)
     (assoc :document-prefix (:document-prefix spec)))})

(defn- float-vector
  [values]
  (when-not (or (vector? values)
                (instance? java.util.List values))
    (raise "Embedding response vector must be a JSON array"
           {:embedding values}))
  (float-array
    (map-indexed
      (fn [idx value]
        (when-not (number? value)
          (raise "Embedding response vector contains a non-numeric value"
                 {:index idx :value value}))
        (float value))
      values)))

(defn- openai-compatible-response-vectors
  [body]
  (let [rows (or (:data body) (get body "data"))]
    (when-not (or (vector? rows) (instance? java.util.List rows))
      (raise "OpenAI-compatible embedding response missing :data"
             {:response body}))
    (mapv
      (fn [row]
        (let [embedding (or (:embedding row) (get row "embedding"))]
          (float-vector embedding)))
      rows)))

(defn- openai-compatible-response-error
  [body]
  (let [error (or (:error body) (get body "error"))]
    (cond
      (string? error)
      error

      (map? error)
      (or (:message error) (get error "message"))

      (instance? java.util.Map error)
      (or (get error "message") (.get ^java.util.Map error "message"))

      :else
      nil)))

(defn- openai-compatible-headers
  [spec]
  (when-not (or (nil? (:headers spec))
                (map? (:headers spec)))
    (raise "OpenAI-compatible provider :headers must be a map"
           {:provider-spec spec}))
  (let [api-key (openai-compatible-api-key spec)
        headers (cond-> {"Content-Type" "application/json"
                         "Accept"       "application/json"}
                  (some? api-key)
                  (assoc "Authorization" (str "Bearer " api-key)))]
    (reduce-kv
      (fn [acc k v]
        (let [header-name (cond
                            (keyword? k) (name k)
                            (string? k)  k
                            (symbol? k)  (name k)
                            :else        nil)]
          (when-not (and (u/non-blank-string? header-name)
                         (u/non-blank-string? v))
            (raise
              "OpenAI-compatible provider header keys and values must be "
              "non-blank strings"
              {:key k :value v}))
          (assoc acc header-name v)))
      headers
      (or (:headers spec) {}))))

(defn- openai-compatible-request-body
  [spec items]
  (cond-> {"model" (openai-compatible-model-id spec)
           "input" (mapv #(shaped-item-text (openai-compatible-shaping-metadata
                                              spec)
                               %)
                         items)}
    (some? (openai-compatible-request-dimensions spec))
    (assoc "dimensions" (openai-compatible-request-dimensions spec))))

(defn- parse-openai-json-response
  [body]
  (cond
    (string? body)
    (try
      (json/read-value body openai-json-read-mapper)
      (catch Exception e
        (raise "Unable to decode OpenAI-compatible embedding response"
               {:body body :cause (.getMessage e)})))

    (map? body)
    body

    (instance? java.util.Map body)
    (into {} body)

    :else
    (raise "Unsupported OpenAI-compatible embedding response body"
           {:body body})))

(deftype LlamaCppProvider [^LlamaEmbedder embedder provider-spec metadata]
  IEmbeddingProvider
  (embedding [_ items _opts]
    (mapv #(.embed embedder ^String (shaped-item-text metadata %)) items))
  (embedding-metadata [_]
    metadata)
  (embedding-dimensions [_]
    (.dimensions embedder))
  (close-provider [_]
    (.close embedder))

  ITokenCounter
  (token-count* [_ item _opts]
    (.tokenCount embedder ^String (shaped-item-text metadata item)))
  (truncate-item* [_ item max-tokens _opts]
    (let [prefix    (item-kind-prefix metadata item)
          truncated (.truncateText embedder
                                   ^String (shaped-item-text metadata item)
                                   (int (ensure-max-tokens max-tokens)))]
      (truncate-item-result item prefix truncated)))

  AutoCloseable
  (close [_]
    (.close embedder)))

(defn- ensure-provider-open
  [closed? provider-spec]
  (when @closed?
    (raise "Embedding provider is closed"
           {:provider-spec provider-spec})))

(defn- openai-compatible-space
  ([spec metadata* dimensions*]
   (openai-compatible-space spec metadata* dimensions* nil))
  ([spec metadata* dimensions* http-client]
   (or (when-let [dimensions @dimensions*]
         {:dimensions dimensions
          :metadata   (or @metadata*
                          (reset! metadata* (openai-compatible-base-metadata
                                              spec dimensions)))})
       (locking dimensions*
         (or (when-let [dimensions @dimensions*]
               {:dimensions dimensions
                :metadata   (or @metadata*
                                (reset! metadata*
                                        (openai-compatible-base-metadata
                                          spec dimensions)))})
             (let [vectors (openai-compatible-response-vectors
                             (perform-openai-compatible-request
                               spec
                               [openai-compatible-default-probe-text]
                               http-client))

                   _       (when-not (= 1 (count vectors))
                             (raise
                               "OpenAI-compatible embedding probe returned the "
                               "wrong number of vectors"
                               {:vectors (count vectors)}))

                   dims    (alength ^floats (first vectors))

                   _
                   (when-let [expected
                              (openai-compatible-configured-dimensions spec)]
                     (when-not (= (long expected) (long dims))
                       (raise
                         "Embedding dimensions do not match the "
                         "configured OpenAI-compatible provider dimensions"
                         {:expected-dimensions expected
                          :provider-dimensions dims
                          :provider-spec       spec})))

                   metadata
                   (openai-compatible-base-metadata spec dims)]
               (reset! dimensions* dims)
               (reset! metadata* metadata)
               {:dimensions dims
                :metadata   metadata}))))))

(defn- validate-openai-compatible-vectors
  [spec dimensions* metadata* items vectors]
  (when-not (= (count items) (count vectors))
    (raise
      "OpenAI-compatible embedding provider returned the wrong number of "
      "vectors"
      {:items         (count items)
       :vectors       (count vectors)
       :provider-spec spec}))
  (let [dims (when-let [vector (first vectors)]
               (alength ^floats vector))]
    (doseq [vector vectors]
      (when-not (= dims (alength ^floats vector))
        (raise
          "OpenAI-compatible embedding provider returned inconsistent "
          "vector dimensions"
          {:provider-spec       spec
           :expected-dimensions dims
           :actual-dimensions   (alength ^floats vector)})))
    (when dims
      (when-let [expected (or @dimensions*
                              (openai-compatible-configured-dimensions spec))]
        (when-not (= (long expected) (long dims))
          (raise
            "Embedding dimensions do not match the OpenAI-compatible "
            "provider output"
            {:expected-dimensions expected
             :provider-dimensions dims
             :provider-spec       spec})))
      (when-not @dimensions*
        (reset! dimensions* dims))
      (when-not @metadata*
        (reset! metadata* (openai-compatible-base-metadata spec dims)))))
  vectors)

(deftype OpenAICompatibleProvider [provider-spec metadata* dimensions* closed?
                                   ^HttpClient http-client]
  IEmbeddingProvider
  (embedding [_ items _opts]
    (ensure-provider-open closed? provider-spec)
    (let [vectors (openai-compatible-response-vectors
                    (perform-openai-compatible-request
                      provider-spec items http-client))]
      (validate-openai-compatible-vectors
        provider-spec dimensions* metadata* items vectors)))
  (embedding-metadata [_]
    (ensure-provider-open closed? provider-spec)
    (or @metadata*
        (:metadata (openai-compatible-space
                     provider-spec metadata* dimensions* http-client))))
  (embedding-dimensions [_]
    (ensure-provider-open closed? provider-spec)
    (or @dimensions*
        (:dimensions (openai-compatible-space
                       provider-spec metadata* dimensions* http-client))))
  (close-provider [_]
    (reset! closed? true))

  AutoCloseable
  (close [this]
    (close-provider this)))

(defn- default-embed-dir
  [spec]
  (or (:embed-dir spec)
      (some-> (:dir spec) (str u/+separator+ "embed"))
      (raise
        "Default embedding model requires :dir pointing to the DB root"
        {:provider-spec spec})))

(defn- default-model-path
  [spec]
  (str (default-embed-dir spec) u/+separator+ default-model-file))

(defn- create-http-client
  []
  (-> (HttpClient/newBuilder)
      (.followRedirects HttpClient$Redirect/NORMAL)
      (.build)))

(defn- http-request-timeout
  [spec]
  (coerce-long "OpenAI-compatible embedding provider :timeout-ms"
               (:timeout-ms spec)))

(defn- send-json-request
  [{:keys [url headers body timeout-ms client]}]
  (let [^HttpClient client (or client (create-http-client))
        ^HttpRequest$Builder builder
        (-> (HttpRequest/newBuilder (URI/create url))
            (.header "User-Agent" "Datalevin"))
        ^HttpRequest$Builder builder
        (reduce-kv
          (fn [^HttpRequest$Builder b k v]
            (.header b ^String k ^String v))
          builder
          headers)
        ^HttpRequest$Builder builder
        (if timeout-ms
          (.timeout builder (Duration/ofMillis (long timeout-ms)))
          builder)
        ^HttpRequest$Builder builder
        (.POST builder
               (HttpRequest$BodyPublishers/ofString
                 (json/write-value-as-string body)))
        ^HttpRequest req   (.build builder)
        ^HttpResponse resp (.send client req
                                  (HttpResponse$BodyHandlers/ofString))]
    {:status (.statusCode resp)
     :body   (.body resp)}))

(def ^:dynamic *openai-compatible-request!*
  send-json-request)

(defn- perform-openai-compatible-request
  ([spec items]
   (perform-openai-compatible-request spec items nil))
  ([spec items http-client]
   (let [resp (*openai-compatible-request!*
                (cond-> {:url        (openai-compatible-endpoint spec)
                         :headers    (openai-compatible-headers spec)
                         :body       (openai-compatible-request-body spec items)
                         :timeout-ms (http-request-timeout spec)}
                  http-client
                  (assoc :client http-client)))
         status
         (:status resp)
         body (parse-openai-json-response (:body resp))]
    (when-not (= 200 status)
      (raise "OpenAI-compatible embedding request failed"
             {:status status
              :error  (openai-compatible-response-error body)
              :body   body}))
    body)))

(defn- move-file!
  [^Path source ^Path target]
  (try
    (Files/move source target
                (into-array java.nio.file.CopyOption
                            [StandardCopyOption/ATOMIC_MOVE
                             StandardCopyOption/REPLACE_EXISTING]))
    (catch Exception _
      (Files/move source target
                  (into-array java.nio.file.CopyOption
                              [StandardCopyOption/REPLACE_EXISTING])))))

(defn- download-file!
  [url target-path]
  (let [^Path target       (Paths/get target-path (make-array String 0))
        ^Path parent       (.getParent target)
        tmp-dir            (or parent (Paths/get "." (make-array String 0)))

        _
        (when parent
          (Files/createDirectories parent (make-array FileAttribute 0)))

        prefix             (str (.getFileName target) ".part-")
        suffix             ".tmp"
        tmp                (Files/createTempFile tmp-dir prefix suffix
                                                 (make-array FileAttribute 0))
        ^HttpClient client (create-http-client)
        ^HttpRequest req   (-> (HttpRequest/newBuilder (URI/create url))
                               (.header "User-Agent" "Datalevin")
                               (.header "Accept" "application/octet-stream")
                               (.GET)
                               (.build))
        ^"[Ljava.nio.file.CopyOption;" copy-opts
        (into-array java.nio.file.CopyOption
                    [StandardCopyOption/REPLACE_EXISTING])]
    (try
      (let [^HttpResponse resp
            (.send client req (HttpResponse$BodyHandlers/ofInputStream))
            status (.statusCode resp)]
        (when-not (= 200 status)
          (raise "Failed to download embedding model"
                 {:url url :status status :target target-path}))
        (with-open [^InputStream in (.body resp)]
          (Files/copy in ^Path tmp copy-opts))
        (move-file! tmp target)
        target-path)
      (catch clojure.lang.ExceptionInfo e
        (throw e))
      (catch Exception e
        (raise "Unable to download default embedding model"
               {:url url :target target-path :cause (.getMessage e)}))
      (finally
        (when (Files/exists tmp (make-array java.nio.file.LinkOption 0))
          (try
            (Files/deleteIfExists tmp)
            (catch Exception _)))))))

(def ^:dynamic *download-default-model!*
  download-file!)

(defn- ensure-default-model!
  [spec]
  (let [path (default-model-path spec)]
    (locking default-model-lock
      (when-not (.exists (io/file path))
        (*download-default-model!* default-model-url path))
      path)))

(defn- create-llama-provider
  [spec]
  (let [model      (or (:model spec)
                       (:model-path spec)
                       (ensure-default-model! spec))
        gpu-layers (int (or (:gpu-layers spec) 0))
        ctx-size   (int (or (:ctx-size spec) 0))
        batch-size (int (or (:batch-size spec) 0))
        threads    (int (or (:threads spec) 0))
        embedder   (LlamaEmbedder. model gpu-layers ctx-size batch-size threads)
        metadata   (llama-provider-metadata spec model (.dimensions embedder))]
    (LlamaCppProvider.
      embedder
      (assoc spec :model-path model)
      metadata)))

(def ^:dynamic *llama-provider-factory*
  create-llama-provider)

(defn- create-openai-compatible-provider
  [spec]
  (let [dimensions (openai-compatible-configured-dimensions spec)
        metadata   (or (openai-compatible-explicit-metadata spec)
                       (when dimensions
                         (openai-compatible-base-metadata spec dimensions)))]
    (OpenAICompatibleProvider.
      spec
      (atom metadata)
      (atom dimensions)
      (atom false)
      (create-http-client))))

(def ^:dynamic *openai-compatible-provider-factory*
  create-openai-compatible-provider)

(defn- explicit-provider-space
  [spec]
  (let [dimensions (or (:dimensions spec)
                       (get-in spec [:embedding/output :dimensions])
                       (get-in spec [:embedding-metadata
                                     :embedding/output
                                     :dimensions]))
        metadata   (some-> (:embedding-metadata spec)
                           validate-metadata-shape)]
    (when (and dimensions
               (not (integer? dimensions)))
      (raise "Embedding dimensions must be an integer"
             {:dimensions dimensions
              :provider-spec spec}))
    (when (and metadata
               dimensions)
      (validate-metadata-dimensions metadata dimensions))
    (when (or dimensions metadata)
      {:dimensions         dimensions
       :embedding-metadata metadata})))

(defn provider-space
  "Resolve stable dimensions and metadata for an embedding provider spec.

  This prefers persisted config when available and only initializes a provider
  when the vector space cannot be determined from the spec alone."
  ([provider-spec]
   (provider-space provider-spec nil))
  ([provider-spec opts]
   (let [provider-spec (ensure-provider-spec provider-spec)]
     (cond
       (inl/implements-protocol? IEmbeddingProvider provider-spec)
       {:dimensions         (embedding-dimensions provider-spec)
        :embedding-metadata (embedding-metadata provider-spec)}

       :else
       (let [spec     (merge provider-spec opts)
             provider (or (:provider spec) :default)
             explicit (explicit-provider-space spec)
             dims     (:dimensions explicit)
             metadata (:embedding-metadata explicit)
             default? (and (llama-provider-ids provider)
                           (nil? (:model spec))
                           (nil? (:model-path spec)))]
         (cond
           (and default?
                (or dims metadata))
           (let [dimensions (or dims default-model-dimensions)
                 metadata   (-> default-model-manifest
                                (merge-metadata metadata)
                                compact-metadata
                                validate-metadata-shape)]
             {:dimensions         dimensions
              :embedding-metadata
              (validate-metadata-dimensions metadata dimensions)})

           default?
           {:dimensions         default-model-dimensions
            :embedding-metadata default-model-manifest}

           (and dims
                metadata)
           {:dimensions         dims
            :embedding-metadata metadata}

           :else
           (with-open [^AutoCloseable provider (init-embedding-provider spec)]
             {:dimensions         (embedding-dimensions provider)
              :embedding-metadata (embedding-metadata provider)})))))))

(defn ^:no-doc lazy-provider
  [provider-spec init-fn]
  (let [provider* (atom nil)
        closed?   (atom false)
        ensure!   (fn []
                    (when @closed?
                      (raise "Embedding provider is closed"
                             {:provider-spec provider-spec}))
                    (or @provider*
                        (locking provider*
                          (or @provider*
                              (let [provider (init-fn provider-spec)]
                                (reset! provider* provider)
                                provider)))))]
    (reify
      IEmbeddingProvider
      (embedding [_ items opts]
        (embedding (ensure!) items opts))
      (embedding-metadata [_]
        (embedding-metadata (ensure!)))
      (embedding-dimensions [_]
        (embedding-dimensions (ensure!)))
      (close-provider [_]
        (when (compare-and-set! closed? false true)
          (when-let [provider @provider*]
            (close-provider provider))))

      ITokenCounter
      (token-count* [_ item opts]
        (token-count* (ensure!) item opts))
      (truncate-item* [_ item max-tokens opts]
        (truncate-item* (ensure!) item max-tokens opts))

      AutoCloseable
      (close [this]
        (close-provider this)))))

(defn init-embedding-provider
  "Initialize an embedding provider.

  `provider-spec` may be:

  * an existing provider instance implementing `IEmbeddingProvider`
  * `:default`, `:llama.cpp`, or `:openai-compatible`
  * a map such as:

    `{:provider :default
      :model    \"/path/to/model.gguf\"}`

  For the built-in llama.cpp provider, `:model` or `:model-path` is optional.
  When omitted, Datalevin uses the default model
  `multilingual-e5-small-Q8_0.gguf` from `dir/embed/`, where `:dir` is the DB
  root. If the file is missing, Datalevin downloads it from Hugging Face on
  first use.

  The built-in `:openai-compatible` provider sends `POST` requests to an
  OpenAI-compatible `/embeddings` endpoint. The minimal spec is:

    `{:provider :openai-compatible
      :model    \"text-embedding-3-small\"
      :base-url \"https://api.openai.com/v1\"}`

  `:endpoint` may be used instead of `:base-url`. Authentication is optional
  and may be supplied via `:api-key` or `:api-key-env`. `:request-dimensions`
  requests a specific output size when the remote provider supports it and also
  lets Datalevin resolve the embedding space without a network probe during
  store open.

  Providers expose stable embedding-space metadata via `embedding-metadata`;
  built-in local providers derive it from the model artifact, an optional
  adjacent `model.gguf.edn` manifest, and an optional `:embedding-metadata`
  override in `provider-spec`. Optional llama.cpp tuning keys are
  `:gpu-layers`, `:ctx-size`, `:batch-size`, and `:threads`. When omitted,
  they default to `0` and defer to native defaults."
  ([provider-spec]
   (init-embedding-provider provider-spec nil))
  ([provider-spec opts]
   (let [provider-spec (ensure-provider-spec provider-spec)]
     (if (inl/implements-protocol? IEmbeddingProvider provider-spec)
       provider-spec
       (let [spec     (merge provider-spec opts)
             provider (or (:provider spec) :default)]
         (when-not (built-in-provider-ids provider)
           (raise "Unknown embedding provider"
                  {:provider provider
                   :known-providers built-in-provider-ids}))
         (case provider
           (:default :llama.cpp)
           (lazy-provider spec *llama-provider-factory*)

           :openai-compatible
           (lazy-provider spec *openai-compatible-provider-factory*)))))))

(defn embed-text
  "Embed a single text string and return a float array."
  ([provider text]
   (embed-text provider text nil))
  ([provider text opts]
   (ensure-provider provider)
   (first (embedding provider [text] opts))))

(defn embed-texts
  "Embed a batch of text strings and return one float array per input."
  ([provider texts]
   (embed-texts provider texts nil))
  ([provider texts opts]
   (ensure-provider provider)
   (let [texts (cond
                 (nil? texts) []
                 (string? texts) [texts]
                 (or (sequential? texts)
                     (instance? java.util.List texts)) texts
                 :else
                 (raise "Texts must be a string or a sequential collection"
                        {:texts texts}))]
     (embedding provider texts opts))))

(defn token-count
  "Return the token count for a single input item."
  ([provider item]
   (token-count provider item nil))
  ([provider item opts]
   (ensure-token-counter provider)
   (token-count* provider item opts)))

(defn token-counts
  "Return one token count per input item, in order."
  ([provider items]
   (token-counts provider items nil))
  ([provider items opts]
   (ensure-token-counter provider)
   (let [items (cond
                 (nil? items)                          []
                 (string? items)                       [items]
                 (or (sequential? items)
                     (instance? java.util.List items)) items
                 :else
                 (raise
                   "Items must be a string or a sequential collection"
                   {:items items}))]
     (mapv #(token-count* provider % opts) items))))

(defn truncate-item
  "Truncate a single embedding input item so it fits within `max-tokens`."
  ([provider item max-tokens]
   (truncate-item provider item max-tokens nil))
  ([provider item max-tokens opts]
   (ensure-token-counter provider)
   (truncate-item* provider item (ensure-max-tokens max-tokens) opts)))

(defn truncate-text
  "Truncate a single text string so it fits within `max-tokens`."
  ([provider text max-tokens]
   (truncate-text provider text max-tokens nil))
  ([provider text max-tokens opts]
   (when-not (string? text)
     (raise "Text must be a string"
            {:text text}))
   (truncate-item provider text max-tokens opts)))

;;
;; Copyright (c) Huahai Yang. All rights reserved.
;; The use and distribution terms for this software are covered by the
;; Eclipse Public License 2.0 (https://opensource.org/license/epl-2-0)
;; which can be found in the file LICENSE at the root of this distribution.
;; By using this software in any fashion, you are agreeing to be bound by
;; the terms of this license.
;; You must not remove this notice, or any other, from this software.
;;
(ns ^:no-doc datalevin.mcp
  "Minimal MCP stdio server for Datalevin."
  (:require
   [clojure.string :as str]
   [datalevin.constants :as c]
   [datalevin.json-api.shared :as shared]
   [datalevin.json-convert :as jc]
   [datalevin.mcp.arguments :as arg]
   [datalevin.mcp.catalog :as catalog]
   [datalevin.mcp.data :as data]
   [datalevin.mcp.resources :as resources]
   [datalevin.mcp.response :as response]
   [datalevin.mcp.search :as search]
   [datalevin.util :refer [raise]])
  (:import
   [java.io BufferedReader BufferedWriter InputStreamReader OutputStreamWriter
    Reader Writer]))

(def ^:const protocol-version
  "2025-06-18")

(def default-mcp-limits
  {:max-result-items    200
   :max-response-bytes  524288
   :preview-items       5
   :preview-map-entries 20
   :preview-chars       1024})

(def ^:dynamic *mcp-limits*
  default-mcp-limits)

(def ^:private mcp-limit-keys
  (keys default-mcp-limits))

(defn- effective-mcp-limits
  [opts]
  (merge default-mcp-limits
         (select-keys opts mcp-limit-keys)))

(defn- jsonrpc-error
  ([id code message]
   (jsonrpc-error id code message nil))
  ([id code message data]
   (cond-> {"jsonrpc" "2.0"
            "id"      id
            "error"   {"code"    code
                        "message" message}}
     (some? data) (assoc-in ["error" "data"] (jc/json-ready data)))))

(defn- jsonrpc-result
  [id result]
  {"jsonrpc" "2.0"
   "id"      id
   "result"  result})

(defn- valid-request-id?
  [id]
  (or (string? id)
      (number? id)))

(defn- require-request-id
  [request]
  (cond
    (not (contains? request "id"))
    (raise "id is required for requests."
           {:code  :invalid-request
            :field "id"})

    (not (valid-request-id? (get request "id")))
    (raise "id must be a string or number."
           {:code  :invalid-request
            :field "id"})

    :else
    (get request "id")))

(defn- require-initialize-params
  [params]
  (let [protocol-version (arg/require-string
                           (arg/require-present params "protocolVersion")
                           "protocolVersion")
        capabilities     (arg/require-map
                           (arg/require-present params "capabilities")
                           "capabilities")
        client-info      (arg/require-map
                           (arg/require-present params "clientInfo")
                           "clientInfo")
        client-name      (arg/require-string
                           (arg/require-present client-info "name")
                           "clientInfo.name")
        client-version   (arg/require-string
                           (arg/require-present client-info "version")
                           "clientInfo.version")]
    {"protocolVersion" protocol-version
     "capabilities"    capabilities
     "clientInfo"      (cond-> {"name"    client-name
                                "version" client-version}
                         (contains? client-info "title")
                         (assoc "title" (arg/require-string
                                          (get client-info "title")
                                          "clientInfo.title")))}))

(defn- initialize-result
  []
  {"protocolVersion" protocol-version
   "capabilities"    {"tools" {}}
   "serverInfo"      {"name"    "datalevin"
                       "version" c/version}})

(defn- state-phase
  [state-map]
  (or (:phase state-map)
      (if (:initialized? state-map)
        :ready
        :new)))

(defn- session-phase
  [state]
  (state-phase @state))

(defn- require-request-phase!
  [state method]
  (let [phase (session-phase state)]
    (case phase
      :new
      (when-not (= method "initialize")
        (raise "Requests are not allowed before initialize."
                        {:code   :invalid-request
                         :method method
                         :phase  "uninitialized"}))

      :initializing
      (cond
        (= method "initialize")
        (raise "Initialize may only be sent once per session."
                        {:code   :invalid-request
                         :method method
                         :phase  "initializing"})

        (= method "ping")
        nil

        :else
        (raise "Requests are not allowed before initialized."
                        {:code   :invalid-request
                         :method method
                         :phase  "initializing"}))

      :ready
      (when (= method "initialize")
        (raise "Initialize may only be sent once per session."
                        {:code   :invalid-request
                         :method method
                         :phase  "ready"}))

      nil)))

(defn- api-info
  [state _arguments]
  (let [result (get (shared/exec-request (:session-state @state)
                                         {"op"   "api-info"
                                          "args" {}})
                    "result")]
    {"mcp"       {"protocolVersion" protocol-version
                  "transport"       "stdio"
                  "allowWrites"     (:allow-writes? @state)}
     "datalevin" result}))

(def ^:private tool-handlers
  (merge resources/handlers data/handlers search/handlers
         {"datalevin_api_info" api-info}))

(def ^:private tool-specs
  (reduce-kv
   (fn [m name spec]
     (if-let [handler (get tool-handlers name)]
       (assoc m name {:spec spec :handler handler})
       (raise "No handler registered for tool" {:tool name})))
   {}
   catalog/specs))

(defn- call-tool
  [state name arguments wrap-fn]
  (if-let [{:keys [handler]} (get tool-specs name)]
    (response/tool-response (handler state arguments) false wrap-fn
                            *mcp-limits*)
    (throw (ex-info (str "Unknown tool: " name)
                    {:code :unknown-tool
                     :tool name}))))

(defn ^:no-doc handle-request
  [state request]
  (let [id     (require-request-id request)
        method (get request "method")
        params (arg/require-map (get request "params") "params")]
    (when-not (= "2.0" (get request "jsonrpc"))
      (raise "jsonrpc must be \"2.0\"."
             {:code :invalid-request}))
    (when-not (string? method)
      (raise "method must be a string."
             {:code :invalid-request}))
    (require-request-phase! state method)
    (case method
      "initialize"
      (let [params (require-initialize-params params)]
        (swap! state assoc
               :phase :initializing
               :initialized? false
               :client-info (get params "clientInfo")
               :client-capabilities (get params "capabilities")
               :client-protocol-version (get params "protocolVersion"))
        (jsonrpc-result id (initialize-result)))

      "ping"
      (jsonrpc-result id {})

      "tools/list"
      (jsonrpc-result id {"tools" (->> tool-specs
                                       vals
                                       (map :spec)
                                       (sort-by #(get % "name"))
                                       vec)})

      "tools/call"
      (let [name      (arg/require-string (get params "name") "name")
            arguments (arg/require-map (get params "arguments") "arguments")
            wrap-fn   #(jsonrpc-result id %)]
        (try
          (jsonrpc-result id (call-tool state name arguments wrap-fn))
          (catch clojure.lang.ExceptionInfo e
            (jsonrpc-result
              id
              (response/tool-response
                (response/tool-error-structured e)
                true
                wrap-fn
                *mcp-limits*)))))

      (throw (ex-info (str "Unsupported method: " method)
                      {:code   :method-not-found
                       :method method})))))

(defn ^:no-doc handle-message
  [state message]
  (let [message     (arg/require-map message "request")
        method      (get message "method")
        id          (get message "id")
        response-id (when (valid-request-id? id) id)]
    (try
      (cond
        (= method "notifications/initialized")
        (do
          (swap! state
                 (fn [current]
                   (if (= :initializing (state-phase current))
                     (assoc current
                            :phase :ready
                            :initialized? true)
                     current)))
          nil)

        (and (string? method)
             (str/starts-with? method "notifications/")
             (nil? id))
        nil

        :else
        (handle-request state message))
      (catch clojure.lang.ExceptionInfo e
        (let [{:keys [code] :as data} (ex-data e)
              rpc-code                (case code
                                        :invalid-request -32600
                                        :invalid-params -32602
                                        :method-not-found -32601
                                        :parse-error -32700
                                        -32000)]
          (jsonrpc-error response-id
                         rpc-code
                         (or (.getMessage e) (str (class e)))
                         data)))
      (catch Throwable t
        (jsonrpc-error response-id -32603
                       (or (.getMessage t) (str (class t))))))))

(defn ^:no-doc handle-input
  [state input]
  (if (vector? input)
    (jsonrpc-error nil -32600 "JSON-RPC batch requests are not supported."
                   {:code :invalid-request})
    (handle-message state input)))

(defn- read-message
  [^BufferedReader reader]
  (loop []
    (when-let [line (.readLine reader)]
      (if (str/blank? line)
        (recur)
        (jc/read-json-string line)))))

(defn- write-message!
  [^BufferedWriter writer message]
  (let [^String payload (jc/write-json-ready-string message)]
    (.write writer payload))
  (.write writer "\n")
  (.flush writer))

(defn serve
  ([^Reader reader ^Writer writer]
   (serve reader writer {}))
  ([^Reader reader ^Writer writer _opts]
   (let [reader (BufferedReader. reader)
         writer (BufferedWriter. writer)
         state  (atom {:phase         :new
                       :initialized?  false
                       :allow-writes? (true? (:allow-writes _opts))
                       :session-state (shared/new-session-state)})]
     (binding [*mcp-limits* (effective-mcp-limits _opts)]
       (try
         (loop []
           (when-let [message (read-message reader)]
             (when-let [response (handle-input state message)]
               (write-message! writer response))
             (recur)))
         (finally
           (shared/clear-handles! (:session-state @state))))))))

(defn run
  ([]
   (run {}))
  ([opts]
   (serve (InputStreamReader. System/in "UTF-8")
          (OutputStreamWriter. System/out "UTF-8")
          opts)))

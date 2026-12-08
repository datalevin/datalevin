;;
;; Copyright (c) Huahai Yang. All rights reserved.
;; The use and distribution terms for this software are covered by the
;; Eclipse Public License 2.0 (https://opensource.org/license/epl-2-0)
;; which can be found in the file LICENSE at the root of this distribution.
;; By using this software in any fashion, you are agreeing to be bound by
;; the terms of this license.
;; You must not remove this notice, or any other, from this software.
;;
(ns ^:no-doc datalevin.json-api.shared
  "Dispatch JSON API requests and format their results for JSON and MCP."
  (:require
   [datalevin.constants :as c]
   [datalevin.core :as d]
   [datalevin.json-api.admin :as admin]
   [datalevin.json-api.datalog :as datalog]
   [datalevin.json-api.handles :as handles]
   [datalevin.json-api.request :as request]
   [datalevin.json-api.search :as search]
   [datalevin.json-api.store :as store]
   [datalevin.json-convert :as jc]
   [datalevin.util :refer [raise]]))

(def ^:const json-api-version 1)

(def default-limits
  {:max-result-items   10000
  :max-response-bytes 8388608})

(def ^:const default-page-limit request/default-page-limit)

(def ^:dynamic *json-api-limits*
  default-limits)

(def ^:private features
  ["api-info"
   "conn-lifecycle"
   "handle-registry"
   "tagged-i64"
   "datalog-core"
   "kv-core"
   "compound-transactions"
   "utility-ops"
   "admin"
   "search"
   "vector"])

(defn ^:no-doc new-session-state
  []
  (handles/new-session-state))

(defonce ^:private default-session-state
  (new-session-state))

(def ^:dynamic *session-state*
  nil)

(defn- current-session-state
  []
  (or *session-state* default-session-state))

(defn ^:no-doc register!
  ([prefix type obj]
   (register! (current-session-state) prefix type obj))
  ([session prefix type obj]
   (handles/register! session prefix type obj)))

(defn ^:no-doc rebind!
  ([h type new-obj]
   (rebind! (current-session-state) h type new-obj))
  ([session h type new-obj]
   (handles/rebind! session h type new-obj)))

(defn ^:no-doc resolve-entry
  ([h]
   (resolve-entry (current-session-state) h))
  ([session h]
   (handles/resolve-entry session h)))

(defn ^:no-doc resolve-handle
  ([h]
   (resolve-handle (current-session-state) h))
  ([session h]
   (handles/resolve-handle session h)))

(defn ^:no-doc release!
  ([h]
   (release! (current-session-state) h))
  ([session h]
   (handles/release! session h)))

(defn ^:no-doc unregister!
  ([h]
   (unregister! (current-session-state) h))
  ([session h]
   (handles/unregister! session h)))

(defn ^:no-doc clear-handles!
  ([]
   (clear-handles! (current-session-state)))
  ([session]
   (handles/clear-handles! session)))

(defn- count-direct-items
  [x]
  (cond
    (map? x) (count x)
    (instance? java.util.Map x) (.size ^java.util.Map x)
    (or (vector? x) (list? x) (set? x) (seq? x)) (count x)
    (instance? java.util.Collection x) (.size ^java.util.Collection x)
    :else 0))

(defn- nested-items
  [x]
  (cond
    (map? x) (mapcat identity x)
    (instance? java.util.Map x) (mapcat identity (into {} x))
    (or (vector? x) (list? x) (set? x) (seq? x)) x
    (instance? java.util.Collection x) x
    :else nil))

(defn- enforce-result-item-limit!
  [json-result]
  (let [limit (:max-result-items *json-api-limits*)]
    (when limit
      (let [limit (long limit)]
        (loop [stack (list json-result)
               seen  (long 0)]
          (when-let [x (first stack)]
            (let [seen' (unchecked-add (long seen)
                                       (long (count-direct-items x)))]
              (when (> seen' limit)
                (raise "Result exceeds max-result-items limit."
                       {:code  :result-too-large
                        :kind  :items
                        :limit limit}))
              (recur (concat (nested-items x) (rest stack)) seen'))))))
    json-result))

(defn- api-info
  []
  {"json-api-version"  json-api-version
   "datalevin-version" c/version
   "features"          features
   "limits"
   {"max-result-items"   (:max-result-items *json-api-limits*)
    "max-response-bytes" (:max-response-bytes
                          *json-api-limits*)}})

(defn- handle-squuid
  [_args _context]
  (str (d/squuid)))

(defn- handle-squuid-time-millis
  [args _context]
  (d/squuid-time-millis (request/require-uuid (get args "uuid") "uuid")))

(defn- handle-hexify-string
  [args _context]
  (d/hexify-string (request/require-string (get args "s") "s")))

(defn- handle-unhexify-string
  [args _context]
  (d/unhexify-string (request/require-string (get args "s") "s")))

(def ^:private aborted-transaction-key
  ::aborted-transaction)

(declare raw-result-for-request)

(defn- aborted-transaction?
  [t]
  (true? (get (ex-data t) aborted-transaction-key)))

(defn- handle-abort-transact
  [_args context]
  (when-not (:in-transaction? context)
    (raise "abort-transact is only valid inside with-transaction."
                    {:code :invalid-op-context
                     :op   "abort-transact"}))
  (d/abort-transact (:transaction-conn context))
  (raise "Transaction aborted."
                  {:code                    :transaction-aborted
                   :op                      "abort-transact"
                   aborted-transaction-key  true}))

(defn- handle-abort-transact-kv
  [_args context]
  (when-not (:in-kv-transaction? context)
    (raise "abort-transact-kv is only valid inside with-transaction-kv."
                    {:code :invalid-op-context
                     :op   "abort-transact-kv"}))
  (d/abort-transact-kv (:transaction-kv context))
  (raise "Transaction aborted."
                  {:code                    :transaction-aborted
                   :op                      "abort-transact-kv"
                   aborted-transaction-key  true}))

(defn- handle-with-transaction
  [args context]
  (when (:in-transaction? context)
    (raise "Nested with-transaction is not supported."
                    {:code :invalid-op-context
                     :op   "with-transaction"}))
  (let [h   (get args "conn")
        ops (request/require-vector (get args "ops") "ops")
        c   (handles/resolve-conn context h)]
    (try
      (d/with-transaction [tx-conn c]
        (loop [pending ops
               result  nil]
          (if-let [op-request (first pending)]
            (recur (next pending)
                   (raw-result-for-request
                     op-request
                     {:in-transaction? true
                      :conn-handle     h
                      :transaction-conn tx-conn}))
            result)))
      (catch clojure.lang.ExceptionInfo e
        (if (aborted-transaction? e)
          nil
          (throw e))))))

(defn- handle-with-transaction-kv
  [args context]
  (let [h   (get args "kv")
        ops (request/require-vector (get args "ops") "ops")]
    (when (and (:in-kv-transaction? context)
               (not= (:kv-handle context) h))
      (raise
               "Nested with-transaction-kv is only supported on the active k"
               "v handle."
               {:code :invalid-op-context
                :op   "with-transaction-kv"}))
    (let [kv (handles/resolve-kv context h)]
      (try
        (d/with-transaction-kv [tx-kv kv]
          (loop [pending ops
                 result  nil]
            (if-let [op-request (first pending)]
              (recur (next pending)
                     (raw-result-for-request
                       op-request
                       (assoc context
                              :in-kv-transaction? true
                              :kv-handle          h
                              :transaction-kv     tx-kv)))
              result)))
        (catch clojure.lang.ExceptionInfo e
          (if (aborted-transaction? e)
            nil
            (throw e)))))))

(def ^:private op-registry
  (merge datalog/ops store/ops search/ops admin/ops handles/ops
         {"api-info"             (fn [_args _context] (api-info))
          "squuid"               handle-squuid
          "squuid-time-millis"   handle-squuid-time-millis
          "hexify-string"        handle-hexify-string
          "unhexify-string"      handle-unhexify-string
          "abort-transact"       handle-abort-transact
          "with-transaction"     handle-with-transaction
          "abort-transact-kv"    handle-abort-transact-kv
          "with-transaction-kv"  handle-with-transaction-kv}))

(defn- unsupported-op
  [op]
  (raise (str "Unsupported JSON API op: " op)
         {:code :unsupported-op
          :op   op}))

(defn- raw-result-for-request
  [request context]
  (let [request (request/require-map request)
        op      (get request "op")
        args    (request/require-map (get request "args"))]
    (when-not (string? op)
      (raise "Request op must be a string."
                      {:code :invalid-request}))
    (let [handler (or (get op-registry op) (unsupported-op op))]
      (handler args (assoc context :session (current-session-state))))))

(defn ^:no-doc exec-request
  ([request]
   (exec-request (current-session-state) request))
  ([session request]
   (binding [*session-state* session]
     (let [raw-result  (raw-result-for-request request nil)
           json-result (-> raw-result
                           jc/json-ready
                           enforce-result-item-limit!)]
       {"ok" true
        "result" json-result}))))

(defn- error-data->json
  [data]
  (letfn [(sanitize [x]
            (try
              (jc/json-ready x)
              x
              (catch clojure.lang.ExceptionInfo e
                (if (= :json-unsupported-type (:code (ex-data e)))
                  (cond
                    (map? x)
                    (into {}
                          (map (fn [[k v]]
                                 [(sanitize k) (sanitize v)]))
                          x)

                    (instance? java.util.Map x)
                    (sanitize (into {} x))

                    (vector? x)
                    (mapv sanitize x)

                    (set? x)
                    (into #{} (map sanitize x))

                    (sequential? x)
                    (mapv sanitize x)

                    (instance? java.util.Collection x)
                    (mapv sanitize x)

                    :else
                    (pr-str x))
                  (throw e)))))]
    (some-> data sanitize jc/json-ready)))

(defn- error-response
  [^Throwable t]
  (let [data (error-data->json (ex-data t))]
    (cond-> {"ok"    false
             "error" (or (.getMessage t)
                         (str (class t)))
             "type"  (.getName (class t))}
      (some? data) (assoc "data" data))))

(defn- write-response
  [response]
  (jc/write-json-ready-string response *json-api-limits*))

(defn- fallback-error-response
  [^Throwable t]
  (let [code (or (:code (ex-data t)) :result-too-large)]
    {"ok"    false
     "error" "Result too large."
     "data"  {":code" (str code)}}))

(defn- write-error-response
  [^Throwable t]
  (try
    (write-response (error-response t))
    (catch clojure.lang.ExceptionInfo e
      (if (= :result-too-large (:code (ex-data e)))
        (write-response (fallback-error-response t))
        (throw e)))))

(defn exec
  [^String json]
  (try
    (let [request  (jc/read-json-string json)
          response (exec-request request)]
      (try
        (write-response response)
        (catch clojure.lang.ExceptionInfo e
          (if (= :result-too-large (:code (ex-data e)))
            (write-error-response e)
            (throw e)))))
    (catch Throwable t
      (write-error-response t))))

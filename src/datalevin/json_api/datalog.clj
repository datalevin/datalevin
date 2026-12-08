;;
;; Copyright (c) Huahai Yang. All rights reserved.
;; The use and distribution terms for this software are covered by the
;; Eclipse Public License 2.0 (https://opensource.org/license/epl-2-0)
;; which can be found in the file LICENSE at the root of this distribution.
;; By using this software in any fashion, you are agreeing to be bound by
;; the terms of this license.
;; You must not remove this notice, or any other, from this software.
;;
(ns ^:no-doc datalevin.json-api.datalog
  "JSON API operations for Datalog connections, transactions, and queries."
  (:require
   [datalevin.core :as d]
   [datalevin.json-api.handles :as handles]
   [datalevin.json-api.request :as request]
   [datalevin.json-convert :as jc]
   [datalevin.util :refer [raise]]))

(defn- invoke-conn-fn
  [f args]
  (let [has-dir?    (contains? args "dir")
        has-schema? (contains? args "schema")
        has-opts?   (contains? args "opts")
        dir         (get args "dir")
        schema      (get args "schema")
        opts        (get args "opts")]
    (cond
      has-opts?   (f dir schema opts)
      has-schema? (f dir schema)
      has-dir?    (f dir)
      :else       (f))))

(def ^:private tx-pull-option-order
  [:as :limit :default :xform])

(defn- normalize-attr-set
  [x field]
  (cond
    (nil? x)        nil
    (set? x)        (into #{} (map #(request/require-keyword % field)) x)
    (sequential? x) (into #{} (map #(request/require-keyword % field)) x)
    (instance? java.util.Collection x)
    (into #{} (map #(request/require-keyword % field)) x)
    :else
    (raise (str field " must be a collection of attributes.")
           {:code  :invalid-request
            :field field})))

(defn- normalize-rename-map
  [x field]
  (cond
    (nil? x) nil
    (map? x)
    (into {}
          (map (fn [[old new]]
                 [(request/require-keyword old field)
                  (request/require-keyword new field)]))
          x)
    (instance? java.util.Map x)
    (normalize-rename-map (into {} x) field)
    :else
    (raise (str field " must be an object.")
           {:code  :invalid-request
            :field field})))

(declare normalize-pull-selector)

(defn- normalize-pull-attr-map
  [m]
  (let [attr (or (get m :attr)
                 (get m "attr"))]
    (when-not attr
      (raise "Tagged pull attr must include :attr."
                      {:code :invalid-request}))
    (reduce (fn [expr k]
              (if (contains? m k)
                (conj expr k (normalize-pull-selector (get m k)))
                expr))
            [attr]
            tx-pull-option-order)))

(defn- normalize-pull-selector
  [x]
  (cond
    (jc/pull-form? x)
    (let [value   (request/require-map (jc/pull-form-value x))
          attr    (normalize-pull-attr-map
                    (request/require-map (get value :attr (get value "attr"))))
          pattern (normalize-pull-selector
                    (get value :pattern (get value "pattern")))]
      {attr pattern})

    (map? x)
    (into {}
          (map (fn [[k v]]
                 [(normalize-pull-selector k)
                  (normalize-pull-selector v)]))
          x)

    (vector? x)
    (mapv normalize-pull-selector x)

    (and (string? x)
         (= "*" x))
    '*

    :else
    x))

(defn- normalize-query-input
  [context x]
  (cond
    (jc/handle-ref? x)
    (handles/resolve-db context (jc/handle-ref-value x))

    (map? x)
    (into {}
          (map (fn [[k v]]
                 [(normalize-query-input context k)
                  (normalize-query-input context v)]))
          x)

    (vector? x)
    (mapv #(normalize-query-input context %) x)

    (set? x)
    (into #{} (map #(normalize-query-input context %)) x)

    (seq? x)
    (map #(normalize-query-input context %) x)

    :else
    x))

(defn- tx-report->json
  [report]
  (let [tx-data (:tx-data report)]
    {"tx-data" (or tx-data [])
     "tempids" (or (:tempids report) {})
     "tx-id"   (get-in report [:tempids :db/current-tx])
     "tx-meta" (:tx-meta report)}))

(defn- handle-create-conn
  [args {:keys [session]}]
  (handles/register! session "conn" :conn (invoke-conn-fn d/create-conn args)))

(defn- handle-get-conn
  [args {:keys [session]}]
  (handles/register! session "conn" :conn (invoke-conn-fn d/get-conn args)))

(defn- handle-close
  [args {:keys [session] :as context}]
  (let [h (get args "conn")]
    (handles/reject-active-transaction-handle! context h "close")
    (handles/resolve-conn context h)
    (handles/release! session h)))

(defn- handle-closed?
  [args context]
  (d/closed? (handles/resolve-conn context (get args "conn"))))

(defn- handle-schema
  [args context]
  (d/schema (handles/resolve-conn context (get args "conn"))))

(defn- handle-update-schema
  [args context]
  (d/update-schema (handles/resolve-conn context (get args "conn"))
                   (get args "schema-update")
                   (normalize-attr-set (get args "del-attrs") "del-attrs")
                   (normalize-rename-map (get args "rename-map")
                                         "rename-map")))

(defn- handle-opts
  [args context]
  (d/opts (handles/resolve-conn context (get args "conn"))))

(defn- handle-clear
  [args context]
  (let [h (get args "conn")]
    (handles/reject-active-transaction-handle! context h "clear")
    (d/clear (handles/resolve-conn context h))
    true))

(defn- handle-max-eid
  [args context]
  (d/max-eid (handles/resolve-db context (get args "conn"))))

(defn- handle-datalog-index-cache-limit
  [args context]
  (let [db (handles/resolve-db context (get args "conn"))]
    (if (contains? args "limit")
      (do
        (d/datalog-index-cache-limit db (long (get args "limit")))
        (d/datalog-index-cache-limit db))
      (d/datalog-index-cache-limit db))))

(defn- handle-entid
  [args context]
  (d/entid (handles/resolve-db context (get args "conn"))
           (get args "eid")))

(defn- handle-entity
  [args context]
  (when-let [entity (d/entity (handles/resolve-db context (get args "conn"))
                              (get args "eid"))]
    (d/touch entity)))

(defn- handle-pull
  [args context]
  (d/pull (handles/resolve-db context (get args "conn"))
          (normalize-pull-selector (get args "selector"))
          (get args "eid")))

(defn- handle-pull-many
  [args context]
  (d/pull-many (handles/resolve-db context (get args "conn"))
               (normalize-pull-selector (get args "selector"))
               (request/require-vector (get args "eids") "eids")))

(defn- query-inputs
  [context args]
  (mapv #(normalize-query-input context %)
        (request/require-vector (get args "inputs" []) "inputs")))

(defn- handle-q
  [args context]
  (apply d/q
         (request/read-edn-string "query" (get args "query"))
         (handles/resolve-db context (get args "conn"))
         (query-inputs context args)))

(defn- handle-explain
  [args context]
  (apply d/explain
         (if (contains? args "opts")
           (request/read-edn-string "opts" (get args "opts"))
           {})
         (request/read-edn-string "query" (get args "query"))
         (handles/resolve-db context (get args "conn"))
         (query-inputs context args)))

(defn- handle-datoms
  [args context]
  (request/paged-results
    (d/datoms (handles/resolve-db context (get args "conn"))
              (request/normalize-index (get args "index"))
              (get args "c1")
              (get args "c2")
              (get args "c3"))
    args))

(defn- handle-search-datoms
  [args context]
  (request/paged-results
    (d/search-datoms (handles/resolve-db context (get args "conn"))
                     (get args "e")
                     (get args "a")
                     (get args "v"))
    args))

(defn- handle-count-datoms
  [args context]
  (d/count-datoms (handles/resolve-db context (get args "conn"))
                  (get args "e")
                  (get args "a")
                  (get args "v")))

(defn- handle-seek-datoms
  [args context]
  (request/paged-results
    (d/seek-datoms (handles/resolve-db context (get args "conn"))
                   (request/normalize-index (get args "index"))
                   (get args "c1")
                   (get args "c2")
                   (get args "c3"))
    args))

(defn- handle-rseek-datoms
  [args context]
  (request/paged-results
    (d/rseek-datoms (handles/resolve-db context (get args "conn"))
                    (request/normalize-index (get args "index"))
                    (get args "c1")
                    (get args "c2")
                    (get args "c3"))
    args))

(defn- handle-fulltext-datoms
  [args context]
  (if (contains? args "opts")
    (d/fulltext-datoms (handles/resolve-db context (get args "conn"))
                       (get args "query")
                       (get args "opts"))
    (d/fulltext-datoms (handles/resolve-db context (get args "conn"))
                       (get args "query"))))

(defn- handle-index-range
  [args context]
  (request/paged-results
    (d/index-range (handles/resolve-db context (get args "conn"))
                   (get args "attr")
                   (get args "start")
                   (get args "end"))
    args))

(defn- handle-cardinality
  [args context]
  (d/cardinality (handles/resolve-db context (get args "conn"))
                 (get args "attr")))

(defn- handle-analyze
  [args context]
  (if (contains? args "attr")
    (d/analyze (handles/resolve-db context (get args "conn"))
               (get args "attr"))
    (d/analyze (handles/resolve-db context (get args "conn")))))

(defn- handle-transact!
  [args context]
  (tx-report->json
    (if (contains? args "tx-meta")
      (d/transact! (handles/resolve-conn context (get args "conn"))
                   (get args "tx-data")
                   (get args "tx-meta"))
      (d/transact! (handles/resolve-conn context (get args "conn"))
                   (get args "tx-data")))))

(defn- handle-tx-data->simulated-report
  [args context]
  (tx-report->json
    (d/tx-data->simulated-report (handles/resolve-db context (get args "conn"))
                                 (get args "tx-data"))))

(def ops
  {"create-conn"                handle-create-conn
   "get-conn"                   handle-get-conn
   "close"                      handle-close
   "closed?"                    handle-closed?
   "schema"                     handle-schema
   "update-schema"              handle-update-schema
   "opts"                       handle-opts
   "clear"                      handle-clear
   "max-eid"                    handle-max-eid
   "datalog-index-cache-limit"  handle-datalog-index-cache-limit
   "entid"                      handle-entid
   "entity"                     handle-entity
   "pull"                       handle-pull
   "pull-many"                  handle-pull-many
   "q"                          handle-q
   "explain"                    handle-explain
   "datoms"                     handle-datoms
   "search-datoms"              handle-search-datoms
   "count-datoms"               handle-count-datoms
   "seek-datoms"                handle-seek-datoms
   "rseek-datoms"               handle-rseek-datoms
   "fulltext-datoms"            handle-fulltext-datoms
   "index-range"                handle-index-range
   "cardinality"                handle-cardinality
   "analyze"                    handle-analyze
   "transact!"                  handle-transact!
   "tx-data->simulated-report"  handle-tx-data->simulated-report})

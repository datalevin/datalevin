;;
;; Copyright (c) Huahai Yang. All rights reserved.
;; The use and distribution terms for this software are covered by the
;; Eclipse Public License 2.0 (https://opensource.org/license/epl-2-0)
;; which can be found in the file LICENSE at the root of this distribution.
;; By using this software in any fashion, you are agreeing to be bound by
;; the terms of this license.
;; You must not remove this notice, or any other, from this software.
;;
(ns ^:no-doc datalevin.json-api.search
  "JSON API operations for text and vector indexes."
  (:require
   [datalevin.core :as d]
   [datalevin.interface :as i]
   [datalevin.json-api.handles :as handles]
   [datalevin.json-api.request :as request]))

(defn- resolve-search-writer
  [{:keys [session]} h]
  (handles/resolve-typed-handle session h :search-writer))

(defn- resolve-search
  [{:keys [session]} h]
  (handles/resolve-typed-handle session h :search))

(defn- resolve-vec
  [{:keys [session]} h]
  (handles/resolve-typed-handle session h :vec))

(defn- handle-new-search-engine
  [args {:keys [session]}]
  (let [kv (handles/resolve-typed-handle session (get args "kv") :kv)]
    (handles/register! session "search" :search
      (if (contains? args "opts")
        (d/new-search-engine kv (get args "opts"))
        (d/new-search-engine kv)))))

(defn- handle-add-doc
  [args context]
  (if (contains? args "check-exist?")
    (d/add-doc (resolve-search context (get args "search"))
               (get args "doc-ref")
               (request/require-string (get args "doc-text") "doc-text")
               (get args "check-exist?"))
    (d/add-doc (resolve-search context (get args "search"))
               (get args "doc-ref")
               (request/require-string (get args "doc-text") "doc-text")))
  true)

(defn- handle-remove-doc
  [args context]
  (d/remove-doc (resolve-search context (get args "search"))
                (get args "doc-ref"))
  true)

(defn- handle-clear-docs
  [args context]
  (d/clear-docs (resolve-search context (get args "search")))
  true)

(defn- handle-doc-indexed?
  [args context]
  (boolean
    (d/doc-indexed? (resolve-search context (get args "search"))
                    (get args "doc-ref"))))

(defn- handle-doc-count
  [args context]
  (d/doc-count (resolve-search context (get args "search"))))

(defn- handle-search
  [args context]
  (vec
    (if (contains? args "opts")
      (d/search (resolve-search context (get args "search"))
                (get args "query")
                (get args "opts"))
      (d/search (resolve-search context (get args "search"))
                (get args "query")))))

(defn- handle-search-re-index
  [args {:keys [session] :as context}]
  (let [h (get args "search")]
    (handles/rebind! session h :search
      (d/re-index (resolve-search context h) (get args "opts" {})))
    h))

(defn- handle-search-index-writer
  [args {:keys [session] :as context}]
  (let [kv (handles/resolve-kv context (get args "kv"))]
    (handles/register! session "search-writer" :search-writer
      (if (contains? args "opts")
        (d/search-index-writer kv (get args "opts"))
        (d/search-index-writer kv)))))

(defn- handle-search-write
  [args context]
  (d/write (resolve-search-writer context (get args "search-writer"))
           (get args "doc-ref")
           (request/require-string (get args "doc-text") "doc-text")))

(defn- handle-search-commit
  [args {:keys [session] :as context}]
  (let [h      (get args "search-writer")
        writer (resolve-search-writer context h)
        result (d/commit writer)]
    (handles/release! session h)
    result))

(defn- handle-new-vector-index
  [args {:keys [session]}]
  (let [kv   (handles/resolve-typed-handle session (get args "kv") :kv)
        opts (request/require-map (get args "opts"))]
    (handles/register! session "vec" :vec (d/new-vector-index kv opts))))

(defn- handle-close-vector-index
  [args {:keys [session] :as context}]
  (let [h (get args "vec")]
    (resolve-vec context h)
    (handles/release! session h)))

(defn- handle-clear-vector-index
  [args {:keys [session] :as context}]
  (let [h     (get args "vec")
        index (resolve-vec context h)]
    (d/clear-vector-index index)
    (handles/unregister! session h)))

(defn- handle-force-vec-checkpoint!
  [args context]
  (d/force-vec-checkpoint! (resolve-vec context (get args "vec")))
  true)

(defn- handle-vector-checkpoint-state
  [args context]
  (d/vector-checkpoint-state (resolve-vec context (get args "vec"))))

(defn- handle-vector-index-info
  [args context]
  (d/vector-index-info (resolve-vec context (get args "vec"))))

(defn- handle-add-vec
  [args context]
  (d/add-vec (resolve-vec context (get args "vec"))
             (get args "vec-ref")
             (get args "vec-data"))
  true)

(defn- handle-remove-vec
  [args context]
  (d/remove-vec (resolve-vec context (get args "vec"))
                (get args "vec-ref"))
  true)

(defn- handle-vec-indexed?
  [args context]
  (boolean
    (i/vec-indexed? (resolve-vec context (get args "vec"))
                    (get args "vec-ref"))))

(defn- handle-search-vec
  [args context]
  (vec
    (if (contains? args "opts")
      (d/search-vec (resolve-vec context (get args "vec"))
                    (get args "query-vec")
                    (get args "opts"))
      (d/search-vec (resolve-vec context (get args "vec"))
                    (get args "query-vec")))))

(defn- handle-vec-re-index
  [args {:keys [session] :as context}]
  (let [h (get args "vec")]
    (handles/rebind! session h :vec
      (d/re-index (resolve-vec context h) (get args "opts" {})))
    h))

(def ops
  {"new-search-engine"        handle-new-search-engine
   "add-doc"                  handle-add-doc
   "remove-doc"               handle-remove-doc
   "clear-docs"               handle-clear-docs
   "doc-indexed?"             handle-doc-indexed?
   "doc-count"                handle-doc-count
   "search"                   handle-search
   "search-index-writer"      handle-search-index-writer
   "search-write"             handle-search-write
   "search-commit"            handle-search-commit
   "search-re-index"          handle-search-re-index
   "new-vector-index"         handle-new-vector-index
   "close-vector-index"       handle-close-vector-index
   "close-vecs"               handle-close-vector-index
   "clear-vector-index"       handle-clear-vector-index
   "clear-vecs"               handle-clear-vector-index
   "force-vec-checkpoint!"    handle-force-vec-checkpoint!
   "persist-vecs"             handle-force-vec-checkpoint!
   "vector-checkpoint-state"  handle-vector-checkpoint-state
   "vector-index-info"        handle-vector-index-info
   "vecs-info"                handle-vector-index-info
   "add-vec"                  handle-add-vec
   "remove-vec"               handle-remove-vec
   "vec-indexed?"             handle-vec-indexed?
   "search-vec"               handle-search-vec
   "vec-re-index"             handle-vec-re-index})

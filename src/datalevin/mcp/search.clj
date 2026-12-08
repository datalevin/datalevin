;;
;; Copyright (c) Huahai Yang. All rights reserved.
;; The use and distribution terms for this software are covered by the
;; Eclipse Public License 2.0 (https://opensource.org/license/epl-2-0)
;; which can be found in the file LICENSE at the root of this distribution.
;; By using this software in any fashion, you are agreeing to be bound by
;; the terms of this license.
;; You must not remove this notice, or any other, from this software.
;;
(ns ^:no-doc datalevin.mcp.search
  "Query and update text and vector indexes through the shared JSON API."
  (:require
   [datalevin.json-api.shared :as shared]
   [datalevin.mcp.arguments :as arg]
   [datalevin.mcp.resources :as resources]))

(defn- add-document
  [state arguments]
  (resources/require-write-enabled! state)
  (let [search-index-id (arg/require-string (get arguments "searchIndex")
                                        "searchIndex")
        args            (cond-> {"search"   (resources/search-index-handle
                                              state
                                              search-index-id)
                                 "doc-ref"  (arg/decode-datavalue
                                              (get arguments "docRef"))
                                 "doc-text" (arg/require-string
                                              (get arguments "docText")
                                              "docText")}
                          (contains? arguments "checkExist")
                          (assoc "check-exist?" (arg/require-boolean
                                                  (get arguments "checkExist")
                                                  "checkExist")))]
    (shared/exec-request (:session-state @state)
                         {"op"   "add-doc"
                          "args" args})
    {"searchIndex" search-index-id
     "added"       true}))

(defn- remove-document
  [state arguments]
  (resources/require-write-enabled! state)
  (let [search-index-id (arg/require-string (get arguments "searchIndex")
                                        "searchIndex")]
    (shared/exec-request (:session-state @state)
                         {"op"   "remove-doc"
                          "args" {"search"  (resources/search-index-handle
                                              state
                                              search-index-id)
                                  "doc-ref" (arg/decode-datavalue
                                              (get arguments "docRef"))}})
    {"searchIndex" search-index-id
     "removed"     true}))

(defn- clear-documents
  [state arguments]
  (resources/require-write-enabled! state)
  (let [search-index-id (arg/require-string (get arguments "searchIndex")
                                        "searchIndex")]
    (shared/exec-request (:session-state @state)
                         {"op"   "clear-docs"
                          "args" {"search" (resources/search-index-handle
                                             state
                                             search-index-id)}})
    {"searchIndex" search-index-id
     "cleared"     true}))

(defn- document-indexed
  [state arguments]
  (let [search-index-id (arg/require-string (get arguments "searchIndex")
                                        "searchIndex")
        result          (get (shared/exec-request
                               (:session-state @state)
                               {"op"   "doc-indexed?"
                                "args" {"search"  (resources/search-index-handle
                                                    state
                                                    search-index-id)
                                        "doc-ref" (arg/decode-datavalue
                                                    (get arguments "docRef"))}})
                             "result")]
    {"searchIndex" search-index-id
     "result"      result}))

(defn- document-count
  [state arguments]
  (let [search-index-id (arg/require-string (get arguments "searchIndex")
                                        "searchIndex")
        result          (get (shared/exec-request
                               (:session-state @state)
                               {"op"   "doc-count"
                                "args" {"search" (resources/search-index-handle
                                                   state
                                                   search-index-id)}})
                             "result")]
    {"searchIndex" search-index-id
     "result"      result}))

(defn- search-documents
  [state arguments]
  (let [search-index-id (arg/require-string (get arguments "searchIndex")
                                        "searchIndex")
        args            (cond-> {"search" (resources/search-index-handle
                                            state
                                            search-index-id)
                                 "query"  (arg/require-string
                                            (get arguments "query")
                                            "query")}
                          (contains? arguments "opts")
                          (assoc "opts" (arg/decode-datavalue
                                          (arg/require-map
                                            (get arguments "opts")
                                                       "opts"))))
        result          (get (shared/exec-request (:session-state @state)
                                                  {"op"   "search"
                                                   "args" args})
                             "result")]
    {"searchIndex" search-index-id
     "result"      result}))

(defn- vector-index-info
  [state arguments]
  (let [vector-index-id (arg/require-string (get arguments "vectorIndex")
                                        "vectorIndex")
        result          (get (shared/exec-request
                               (:session-state @state)
                               {"op"   "vector-index-info"
                                "args" {"vec" (resources/vector-index-handle
                                                state
                                                vector-index-id)}})
                             "result")]
    {"vectorIndex" vector-index-id
     "result"      result}))

(defn- add-vector
  [state arguments]
  (resources/require-write-enabled! state)
  (let [vector-index-id (arg/require-string (get arguments "vectorIndex")
                                            "vectorIndex")
        args
        {"vec"      (resources/vector-index-handle state vector-index-id)
         "vec-ref"  (arg/decode-datavalue
                      (get arguments "vectorRef"))
         "vec-data" (arg/require-vector (get arguments "vectorData")
                                        "vectorData")}]
    (shared/exec-request (:session-state @state)
                         {"op"   "add-vec"
                          "args" args})
    {"vectorIndex" vector-index-id
     "added"       true}))

(defn- remove-vector
  [state arguments]
  (resources/require-write-enabled! state)
  (let [vector-index-id (arg/require-string (get arguments "vectorIndex")
                                        "vectorIndex")]
    (shared/exec-request (:session-state @state)
                         {"op"   "remove-vec"
                          "args" {"vec"     (resources/vector-index-handle
                                              state
                                              vector-index-id)
                                  "vec-ref" (arg/decode-datavalue
                                              (get arguments "vectorRef"))}})
    {"vectorIndex" vector-index-id
     "removed"     true}))

(defn- vector-indexed
  [state arguments]
  (let [vector-index-id (arg/require-string (get arguments "vectorIndex")
                                        "vectorIndex")
        result          (get (shared/exec-request
                               (:session-state @state)
                               {"op"   "vec-indexed?"
                                "args" {"vec"     (resources/vector-index-handle
                                                    state
                                                    vector-index-id)
                                        "vec-ref" (arg/decode-datavalue
                                                    (get arguments
                                                         "vectorRef"))}})
                             "result")]
    {"vectorIndex" vector-index-id
     "result"      result}))

(defn- search-vector-index
  [state arguments]
  (let [vector-index-id (arg/require-string (get arguments "vectorIndex")
                                        "vectorIndex")
        args            (cond-> {"vec"       (resources/vector-index-handle
                                               state
                                               vector-index-id)
                                 "query-vec" (arg/require-vector
                                               (get arguments "queryVector")
                                               "queryVector")}
                          (contains? arguments "opts")
                          (assoc "opts" (arg/decode-datavalue
                                          (arg/require-map
                                            (get arguments "opts")
                                                       "opts"))))
        result          (get (shared/exec-request (:session-state @state)
                                                  {"op"   "search-vec"
                                                   "args" args})
                             "result")]
    {"vectorIndex" vector-index-id
     "result"      result}))

(def handlers
  {"datalevin_add_document"       add-document
   "datalevin_remove_document"    remove-document
   "datalevin_clear_documents"    clear-documents
   "datalevin_document_indexed"   document-indexed
   "datalevin_document_count"     document-count
   "datalevin_search_documents"   search-documents
   "datalevin_vector_index_info"  vector-index-info
   "datalevin_add_vector"         add-vector
   "datalevin_remove_vector"      remove-vector
   "datalevin_vector_indexed"     vector-indexed
   "datalevin_vector_search"      search-vector-index})

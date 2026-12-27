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
   [datalevin.mcp.arguments :as arg]
   [datalevin.mcp.resources :as resources :refer [exec!]]))

(defn- add-document
  [state arguments]
  (resources/require-write-enabled! state)
  (let [[id handle] (resources/search-index state arguments)
        args
        (cond-> {"search"   handle
                 "doc-ref"  (arg/decode-datavalue (get arguments "docRef"))
                 "doc-text" (arg/require-string (get arguments "docText")
                                                "docText")}
          (contains? arguments "checkExist")
          (assoc "check-exist?" (arg/require-boolean
                                  (get arguments "checkExist") "checkExist")))]
    (exec! state "add-doc" args)
    {"searchIndex" id "added" true}))

(defn- remove-document
  [state arguments]
  (resources/require-write-enabled! state)
  (let [[id handle] (resources/search-index state arguments)
        ref         (arg/decode-datavalue (get arguments "docRef"))]
    (exec! state "remove-doc" {"search" handle "doc-ref" ref})
    {"searchIndex" id "removed" true}))

(defn- clear-documents
  [state arguments]
  (resources/require-write-enabled! state)
  (let [[id handle] (resources/search-index state arguments)]
    (exec! state "clear-docs" {"search" handle})
    {"searchIndex" id "cleared" true}))

(defn- document-indexed
  [state arguments]
  (let [[id handle] (resources/search-index state arguments)
        ref         (arg/decode-datavalue (get arguments "docRef"))
        args        {"search" handle "doc-ref" ref}]
    {"searchIndex" id
     "result"      (exec! state "doc-indexed?" args)}))

(defn- document-count
  [state arguments]
  (let [[id handle] (resources/search-index state arguments)]
    {"searchIndex" id
     "result"      (exec! state "doc-count" {"search" handle})}))

(defn- search-documents
  [state arguments]
  (let [[id handle] (resources/search-index state arguments)
        query       (arg/require-string (get arguments "query") "query")
        args        (arg/with-opts {"search" handle "query" query} arguments)]
    {"searchIndex" id
     "result"      (exec! state "search" args)}))

(defn- vector-index-info
  [state arguments]
  (let [[id handle] (resources/vector-index state arguments)]
    {"vectorIndex" id
     "result"      (exec! state "vector-index-info" {"vec" handle})}))

(defn- add-vector
  [state arguments]
  (resources/require-write-enabled! state)
  (let [[id handle] (resources/vector-index state arguments)
        ref         (arg/decode-datavalue (get arguments "vectorRef"))
        data        (arg/require-vector (get arguments "vectorData")
                                        "vectorData")]
    (exec! state "add-vec" {"vec" handle "vec-ref" ref "vec-data" data})
    {"vectorIndex" id "added" true}))

(defn- remove-vector
  [state arguments]
  (resources/require-write-enabled! state)
  (let [[id handle] (resources/vector-index state arguments)
        ref         (arg/decode-datavalue (get arguments "vectorRef"))]
    (exec! state "remove-vec" {"vec" handle "vec-ref" ref})
    {"vectorIndex" id "removed" true}))

(defn- vector-indexed
  [state arguments]
  (let [[id handle] (resources/vector-index state arguments)
        ref         (arg/decode-datavalue (get arguments "vectorRef"))
        args        {"vec" handle "vec-ref" ref}]
    {"vectorIndex" id
     "result"      (exec! state "vec-indexed?" args)}))

(defn- search-vector-index
  [state arguments]
  (let [[id handle] (resources/vector-index state arguments)
        query       (arg/require-vector (get arguments "queryVector")
                                         "queryVector")
        args        (arg/with-opts {"vec" handle "query-vec" query} arguments)]
    {"vectorIndex" id
     "result"      (exec! state "search-vec" args)}))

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

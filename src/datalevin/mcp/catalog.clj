;;
;; Copyright (c) Huahai Yang. All rights reserved.
;; The use and distribution terms for this software are covered by the
;; Eclipse Public License 2.0 (https://opensource.org/license/epl-2-0)
;; which can be found in the file LICENSE at the root of this distribution.
;; By using this software in any fashion, you are agreeing to be bound by
;; the terms of this license.
;; You must not remove this notice, or any other, from this software.
;;
(ns ^:no-doc datalevin.mcp.catalog
  "Input schemas and descriptions for the MCP tools.")

(def ^:private empty-object-schema
  {"type"                 "object"
   "properties"           {}
   "additionalProperties" false})

(defn- object-schema
  [properties required]
  (cond-> {"type"                 "object"
           "properties"           properties
           "additionalProperties" false}
    (seq required) (assoc "required" required)))

(def ^:private json-value-schema
  {})

(def specs
  {"datalevin_api_info"
   {"name"        "datalevin_api_info"
    "description" "Return Datalevin JSON API and MCP server capability info."
    "inputSchema" empty-object-schema}

   "datalevin_open_database"
   {"name"        "datalevin_open_database"
    "description" (clojure.core/str
                    "Open a local path or remote dtlv:// Datalog database "
                    "for this MCP session.")
    "inputSchema" (object-schema
                    {"dir"        {"type" "string"}
                     "uri"        {"type" "string"}
                     "create"     {"type" "boolean"}
                     "schema"     json-value-schema
                     "opts"       json-value-schema
                     "clientOpts" json-value-schema}
                    [])}

   "datalevin_close_database"
   {"name"        "datalevin_close_database"
    "description" "Close a previously opened Datalevin database."
    "inputSchema" (object-schema
                    {"database" {"type" "string"}}
                    ["database"])}

   "datalevin_open_kv"
   {"name"        "datalevin_open_kv"
    "description" (clojure.core/str
                    "Open a local path or remote dtlv:// Datalevin KV store "
                    "for this MCP session.")
    "inputSchema" (object-schema
                    {"dir"        {"type" "string"}
                     "uri"        {"type" "string"}
                     "opts"       json-value-schema
                     "clientOpts" json-value-schema}
                    [])}

   "datalevin_close_kv"
   {"name"        "datalevin_close_kv"
    "description" "Close a previously opened Datalevin KV store."
    "inputSchema" (object-schema
                    {"kv" {"type" "string"}}
                    ["kv"])}

   "datalevin_open_search_index"
   {"name"        "datalevin_open_search_index"
    "description" (clojure.core/str
                    "Open a text search index backed by an opened Datalevin "
                    "KV store for this MCP session.")
    "inputSchema" (object-schema
                    {"kv"   {"type" "string"}
                     "opts" json-value-schema}
                    ["kv"])}

   "datalevin_close_search_index"
   {"name"        "datalevin_close_search_index"
    "description" "Close a previously opened Datalevin search index."
    "inputSchema" (object-schema
                    {"searchIndex" {"type" "string"}}
                    ["searchIndex"])}

   "datalevin_add_document"
   {"name"        "datalevin_add_document"
    "description" (clojure.core/str
                    "Add one document to an opened Datalevin search index. D"
                    "isabled unless writes are enabled at startup.")
    "inputSchema" (object-schema
                    {"searchIndex" {"type" "string"}
                     "docRef"      json-value-schema
                     "docText"     {"type" "string"}
                     "checkExist"  {"type" "boolean"}}
                    ["searchIndex" "docRef" "docText"])}

   "datalevin_remove_document"
   {"name"        "datalevin_remove_document"
    "description" (clojure.core/str
                    "Remove one document from an opened Datalevin search "
                    "index. Disabled unless writes are enabled at startup.")
    "inputSchema" (object-schema
                    {"searchIndex" {"type" "string"}
                     "docRef"      json-value-schema}
                    ["searchIndex" "docRef"])}

   "datalevin_clear_documents"
   {"name"        "datalevin_clear_documents"
    "description" (clojure.core/str
                    "Remove all documents from an opened Datalevin search "
                    "index. Disabled unless writes are enabled at startup.")
    "inputSchema" (object-schema
                    {"searchIndex" {"type" "string"}}
                    ["searchIndex"])}

   "datalevin_document_indexed"
   {"name"        "datalevin_document_indexed"
    "description" (clojure.core/str
                    "Check whether a document reference is present in an "
                    "opened Datalevin search index.")
    "inputSchema" (object-schema
                    {"searchIndex" {"type" "string"}
                     "docRef"      json-value-schema}
                    ["searchIndex" "docRef"])}

   "datalevin_document_count"
   {"name"        "datalevin_document_count"
    "description" (clojure.core/str
                    "Return the number of indexed documents in an opened "
                    "Datalevin search index.")
    "inputSchema" (object-schema
                    {"searchIndex" {"type" "string"}}
                    ["searchIndex"])}

   "datalevin_search_documents"
   {"name"        "datalevin_search_documents"
    "description" "Search an opened Datalevin search index."
    "inputSchema" (object-schema
                    {"searchIndex" {"type" "string"}
                     "query"       {"type" "string"}
                     "opts"        json-value-schema}
                    ["searchIndex" "query"])}

   "datalevin_open_vector_index"
   {"name"        "datalevin_open_vector_index"
    "description" (clojure.core/str
                    "Open a vector index backed by an opened Datalevin KV "
                    "store for this MCP session.")
    "inputSchema" (object-schema
                    {"kv"   {"type" "string"}
                     "opts" json-value-schema}
                    ["kv" "opts"])}

   "datalevin_close_vector_index"
   {"name"        "datalevin_close_vector_index"
    "description" "Close a previously opened Datalevin vector index."
    "inputSchema" (object-schema
                    {"vectorIndex" {"type" "string"}}
                    ["vectorIndex"])}

   "datalevin_vector_index_info"
   {"name"        "datalevin_vector_index_info"
    "description" "Return info about an opened Datalevin vector index."
    "inputSchema" (object-schema
                    {"vectorIndex" {"type" "string"}}
                    ["vectorIndex"])}

   "datalevin_add_vector"
   {"name"        "datalevin_add_vector"
    "description" (clojure.core/str
                    "Add one vector to an opened Datalevin vector index. "
                    "Disabled unless writes are enabled at startup.")
    "inputSchema" (object-schema
                    {"vectorIndex" {"type" "string"}
                     "vectorRef"   json-value-schema
                     "vectorData"  {"type" "array"}}
                    ["vectorIndex" "vectorRef" "vectorData"])}

   "datalevin_remove_vector"
   {"name"        "datalevin_remove_vector"
    "description" (clojure.core/str
                    "Remove one vector from an opened Datalevin vector "
                    "index. Disabled unless writes are enabled at startup.")
    "inputSchema" (object-schema
                    {"vectorIndex" {"type" "string"}
                     "vectorRef"   json-value-schema}
                    ["vectorIndex" "vectorRef"])}

   "datalevin_vector_indexed"
   {"name"        "datalevin_vector_indexed"
    "description" (clojure.core/str
                    "Check whether a vector reference is present in an "
                    "opened Datalevin vector index.")
    "inputSchema" (object-schema
                    {"vectorIndex" {"type" "string"}
                     "vectorRef"   json-value-schema}
                    ["vectorIndex" "vectorRef"])}

   "datalevin_vector_search"
   {"name"        "datalevin_vector_search"
    "description" "Search an opened Datalevin vector index."
    "inputSchema" (object-schema
                    {"vectorIndex" {"type" "string"}
                     "queryVector" {"type" "array"}
                     "opts"        json-value-schema}
                    ["vectorIndex" "queryVector"])}

   "datalevin_kv_get"
   {"name"        "datalevin_kv_get"
    "description"
      "Get one value from a named DBI in an opened Datalevin KV store."
    "inputSchema" (object-schema
                    {"kv"        {"type" "string"}
                     "dbi"       {"type" "string"}
                     "key"       json-value-schema
                     "keyType"   {"type" "string"}
                     "valueType" {"type" "string"}
                     "returnPair" {"type" "boolean"}}
                    ["kv" "dbi" "key"])}

   "datalevin_kv_range"
   {"name"        "datalevin_kv_range"
    "description"
      "Read a paged key range from a named DBI in an opened Datalevin KV store."
    "inputSchema" (object-schema
                    {"kv"        {"type" "string"}
                     "dbi"       {"type" "string"}
                     "keyRange"  {"type" "array"}
                     "keyType"   {"type" "string"}
                     "valueType" {"type" "string"}
                     "limit"     {"type" "integer"}
                     "offset"    {"type" "integer"}}
                    ["kv" "dbi" "keyRange"])}

   "datalevin_kv_transact"
   {"name"        "datalevin_kv_transact"
    "description" (clojure.core/str
                    "Execute KV write operations against an opened "
                    "Datalevin KV store. Disabled unless writes are enabled "
                    "at startup.")
    "inputSchema" (object-schema
                    {"kv"        {"type" "string"}
                     "dbi"       {"type" "string"}
                     "txs"       {"type" "array"}
                     "keyType"   {"type" "string"}
                     "valueType" {"type" "string"}}
                    ["kv" "txs"])}

   "datalevin_query"
   {"name"        "datalevin_query"
    "description" "Run a Datalog query against an opened Datalevin database."
    "inputSchema" (object-schema
                    {"database" {"type" "string"}
                     "query"    {"type" "string"}
                     "inputs"   {"type" "array"}}
                    ["database" "query"])}

   "datalevin_datoms"
   {"name"        "datalevin_datoms"
    "description"
      "Read a paged Datalevin datom index range from an opened database."
    "inputSchema" (object-schema
                    {"database" {"type" "string"}
                     "index"    {"type" "string"}
                     "c1"       json-value-schema
                     "c2"       json-value-schema
                     "c3"       json-value-schema
                     "limit"    {"type" "integer"}
                     "offset"   {"type" "integer"}}
                    ["database" "index"])}

   "datalevin_search_datoms"
   {"name"        "datalevin_search_datoms"
    "description"
      "Search datoms by entity, attribute, and/or value in an opened database."
    "inputSchema" (object-schema
                    {"database" {"type" "string"}
                     "e"        json-value-schema
                     "a"        json-value-schema
                     "v"        json-value-schema
                     "limit"    {"type" "integer"}
                     "offset"   {"type" "integer"}}
                    ["database"])}

   "datalevin_count_datoms"
   {"name"        "datalevin_count_datoms"
    "description"
      "Count datoms by entity, attribute, and/or value in an opened database."
    "inputSchema" (object-schema
                    {"database" {"type" "string"}
                     "e"        json-value-schema
                     "a"        json-value-schema
                     "v"        json-value-schema}
                    ["database"])}

   "datalevin_pull"
   {"name"        "datalevin_pull"
    "description" "Pull one entity from an opened Datalevin database."
    "inputSchema" (object-schema
                    {"database" {"type" "string"}
                     "selector" json-value-schema
                     "eid"      json-value-schema}
                    ["database" "selector" "eid"])}

   "datalevin_entity"
   {"name"        "datalevin_entity"
    "description" "Load one entity from an opened Datalevin database."
    "inputSchema" (object-schema
                    {"database" {"type" "string"}
                     "eid"      json-value-schema}
                    ["database" "eid"])}

   "datalevin_pull_many"
   {"name"        "datalevin_pull_many"
    "description" "Pull multiple entities from an opened Datalevin database."
    "inputSchema" (object-schema
                    {"database" {"type" "string"}
                     "selector" json-value-schema
                     "eids"     {"type" "array"}}
                    ["database" "selector" "eids"])}

   "datalevin_transact"
   {"name"        "datalevin_transact"
    "description" (clojure.core/str
                    "Execute Datalog transaction data against an opened "
                    "Datalevin database. Disabled unless writes are enabled "
                    "at startup.")
    "inputSchema" (object-schema
                    {"database" {"type" "string"}
                     "txData"   {"type" "array"}
                     "txMeta"   json-value-schema}
                    ["database" "txData"])}

   "datalevin_fulltext_datoms"
   {"name"        "datalevin_fulltext_datoms"
    "description" "Run a fulltext query against an opened database."
    "inputSchema" (object-schema
                    {"database" {"type" "string"}
                     "query"    {"type" "string"}
                     "opts"     json-value-schema}
                    ["database" "query"])}})

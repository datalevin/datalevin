;;
;; Copyright (c) Huahai Yang. All rights reserved.
;; The use and distribution terms for this software are covered by the
;; Eclipse Public License 2.0 (https://opensource.org/license/epl-2-0)
;; which can be found in the file LICENSE at the root of this distribution.
;; By using this software in any fashion, you are agreeing to be bound by
;; the terms of this license.
;; You must not remove this notice, or any other, from this software.
;;
(ns ^:no-doc datalevin.mcp.data
  "Read and write Datalog and KV data through the shared JSON API."
  (:require
   [datalevin.json-api.shared :as shared]
   [datalevin.mcp.arguments :as arg]
   [datalevin.mcp.resources :as resources]))

(defn- normalize-kv-tx
  [tx]
  (let [tx (arg/decode-datavalue tx)
        op (first tx)
        op (cond
             (keyword? op) op
             (string? op)  (keyword op)
             :else         op)]
    (assoc tx 0 op)))

(defn- normalize-kv-txs
  [txs]
  (mapv normalize-kv-tx (arg/require-vector txs "txs")))

(defn- ensure-kv-dbi-open!
  [state kv-handle dbi]
  (shared/exec-request (:session-state @state)
                       {"op"   "open-dbi"
                        "args" {"kv" kv-handle
                                "dbi-name" dbi}})
  nil)

(defn- kv-typed-args
  [base arguments]
  (cond-> base
    (contains? arguments "keyType")
    (assoc "k-type" (arg/require-string (get arguments "keyType") "keyType"))

    (contains? arguments "valueType")
    (assoc "v-type" (arg/require-string (get arguments "valueType")
                                        "valueType"))))

(defn- kv-get
  [state arguments]
  (let [kv-id      (arg/require-string (get arguments "kv") "kv")
        dbi        (arg/require-string (get arguments "dbi") "dbi")
        kv-handle* (resources/kv-handle state kv-id)
        _          (ensure-kv-dbi-open! state kv-handle* dbi)
        args       (cond-> (kv-typed-args {"kv"  kv-handle*
                                           "dbi" dbi
                                           "k"   (get arguments "key")}
                                          arguments)
                     (contains? arguments "returnPair")
                     (assoc "ignore-key?" (not (arg/require-boolean
                                                 (get arguments "returnPair")
                                                 "returnPair"))))
        result     (get (shared/exec-request (:session-state @state)
                                             {"op"   "get-value"
                                              "args" args})
                        "result")]
    {"kv"     kv-id
     "dbi"    dbi
     "result" result}))

(defn- kv-range
  [state arguments]
  (let [kv-id      (arg/require-string (get arguments "kv") "kv")
        dbi        (arg/require-string (get arguments "dbi") "dbi")
        key-range  (arg/decode-datavalue
                     (arg/require-vector (get arguments "keyRange") "keyRange"))
        kv-handle* (resources/kv-handle state kv-id)
        _          (ensure-kv-dbi-open! state kv-handle* dbi)
        args       (cond-> (kv-typed-args {"kv"      kv-handle*
                                           "dbi"     dbi
                                           "k-range" key-range}
                                          arguments)
                     (contains? arguments "limit")
                     (assoc "limit" (get arguments "limit"))

                     (contains? arguments "offset")
                     (assoc "offset" (get arguments "offset")))
        result     (get (shared/exec-request (:session-state @state)
                                             {"op"   "get-range"
                                              "args" args})
                        "result")]
    {"kv"     kv-id
     "dbi"    dbi
     "result" result}))

(defn- transact-kv-store
  [state arguments]
  (resources/require-write-enabled! state)
  (let [kv-id      (arg/require-string (get arguments "kv") "kv")
        kv-handle* (resources/kv-handle state kv-id)
        dbi        (when (contains? arguments "dbi")
                     (arg/require-string (get arguments "dbi") "dbi"))
        _          (when dbi
                     (ensure-kv-dbi-open! state kv-handle* dbi))
        args
        (cond-> {"kv"  kv-handle*
                 "txs" (normalize-kv-txs (get arguments "txs"))}
          dbi
          (assoc "dbi-name" dbi)

          (contains? arguments "keyType")
          (assoc "k-type" (arg/require-string (get arguments "keyType")
                                              "keyType"))

          (contains? arguments "valueType")
          (assoc "v-type" (arg/require-string (get arguments "valueType")
                                              "valueType")))
        result     (get (shared/exec-request (:session-state @state)
                                             {"op"   "transact-kv"
                                              "args" args})
                        "result")]
    {"kv"     kv-id
     "result" (or result ":transacted")}))

(defn- query-database
  [state arguments]
  (let [database-id (arg/require-string (get arguments "database") "database")
        query       (arg/require-string (get arguments "query") "query")
        inputs      (if (contains? arguments "inputs")
                      (arg/decode-datavalue
                        (arg/require-vector (get arguments "inputs") "inputs"))
                      [])
        conn-handle (resources/database-handle state database-id)
        result      (get (shared/exec-request (:session-state @state)
                                              {"op"   "q"
                                               "args" {"conn"   conn-handle
                                                       "query"  query
                                                       "inputs" inputs}})
                         "result")]
    {"database" database-id
     "result"   result}))

(defn- read-datoms
  [state arguments op]
  (let [database-id (arg/require-string (get arguments "database") "database")
        index       (when (= op "datoms")
                      (arg/require-string (get arguments "index") "index"))
        handle      (resources/database-handle state database-id)
        components  (if index ["c1" "c2" "c3"] ["e" "a" "v"])
        args        (reduce (fn [args k]
                              (if (contains? arguments k)
                                (assoc args k (arg/decode-datavalue
                                                (get arguments k)))
                                args))
                            (cond-> {"conn" handle} index (assoc "index" index))
                            components)
        args        (if (= op "count-datoms")
                      args
                      (merge args (select-keys arguments ["limit" "offset"])))
        response    (shared/exec-request (:session-state @state)
                                         {"op" op "args" args})]
    {"database" database-id
     "result"   (get response "result")}))

(defn- pull-database
  [state arguments]
  (let [database-id (arg/require-string (get arguments "database") "database")
        conn-handle (resources/database-handle state database-id)
        result      (get (shared/exec-request
                           (:session-state @state)
                           {"op"   "pull"
                            "args" {"conn"     conn-handle
                                    "selector" (arg/decode-datavalue
                                                 (get arguments "selector"))
                                    "eid"      (arg/decode-datavalue
                                                 (get arguments "eid"))}})
                         "result")]
    {"database" database-id
     "result"   result}))

(defn- entity-database
  [state arguments]
  (let [database-id (arg/require-string (get arguments "database") "database")
        conn-handle (resources/database-handle state database-id)
        result      (get (shared/exec-request
                           (:session-state @state)
                           {"op"   "entity"
                            "args" {"conn" conn-handle
                                    "eid"  (arg/decode-datavalue
                                             (get arguments "eid"))}})
                         "result")]
    {"database" database-id
     "result"   result}))

(defn- pull-many-database
  [state arguments]
  (let [database-id (arg/require-string (get arguments "database") "database")
        conn-handle (resources/database-handle state database-id)
        result      (get (shared/exec-request
                           (:session-state @state)
                           {"op"   "pull-many"
                            "args" {"conn"     conn-handle
                                    "selector" (arg/decode-datavalue
                                                 (get arguments "selector"))
                                    "eids"     (arg/decode-datavalue
                                                 (arg/require-vector
                                                   (get arguments "eids")
                                                   "eids"))}})
                         "result")]
    {"database" database-id
     "result"   result}))

(defn- transact-database
  [state arguments]
  (resources/require-write-enabled! state)
  (let [database-id (arg/require-string (get arguments "database") "database")
        conn-handle (resources/database-handle state database-id)
        tx-data     (arg/require-vector (get arguments "txData") "txData")
        args        (cond-> {"conn"    conn-handle
                             "tx-data" (arg/decode-datavalue tx-data)}
                      (contains? arguments "txMeta")
                      (assoc "tx-meta" (arg/decode-datavalue
                                         (get arguments "txMeta"))))
        result      (get (shared/exec-request (:session-state @state)
                                              {"op"   "transact!"
                                               "args" args})
                         "result")]
    {"database" database-id
     "result"   result}))

(defn- fulltext-datoms-database
  [state arguments]
  (let [database-id (arg/require-string (get arguments "database") "database")
        conn-handle (resources/database-handle state database-id)
        args        (cond-> {"conn"  conn-handle
                             "query" (arg/require-string (get arguments "query")
                                                     "query")}
                      (contains? arguments "opts")
                      (assoc "opts" (arg/decode-datavalue
                                      (arg/require-map (get arguments "opts")
                                                   "opts"))))
        result      (get (shared/exec-request (:session-state @state)
                                              {"op"   "fulltext-datoms"
                                               "args" args})
                         "result")]
    {"database" database-id
     "result"   result}))

(def handlers
  {"datalevin_kv_get"           kv-get
   "datalevin_kv_range"         kv-range
   "datalevin_kv_transact"      transact-kv-store
   "datalevin_query"            query-database
   "datalevin_datoms"           #(read-datoms %1 %2 "datoms")
   "datalevin_search_datoms"    #(read-datoms %1 %2 "search-datoms")
   "datalevin_count_datoms"     #(read-datoms %1 %2 "count-datoms")
   "datalevin_pull"             pull-database
   "datalevin_entity"           entity-database
   "datalevin_pull_many"        pull-many-database
   "datalevin_transact"         transact-database
   "datalevin_fulltext_datoms"  fulltext-datoms-database})

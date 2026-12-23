;;
;; Copyright (c) Huahai Yang. All rights reserved.
;; The use and distribution terms for this software are covered by the
;; Eclipse Public License 2.0 (https://opensource.org/license/epl-2-0)
;; which can be found in the file LICENSE at the root of this distribution.
;; By using this software in any fashion, you are agreeing to be bound by
;; the terms of this license.
;; You must not remove this notice, or any other, from this software.
;;
(ns ^:no-doc datalevin.json-api.store
  "JSON API operations for KV stores, DBIs, WAL, and store maintenance."
  (:require
   [datalevin.core :as d]
   [datalevin.json-api.handles :as handles]
   [datalevin.json-api.request :as request]
   [datalevin.util :refer [raise]]))

(defn- resolve-kv
  [args context]
  (handles/resolve-kv context (get args "kv")))

(defn- handle-open-kv
  [args {:keys [session]}]
  (handles/register! session "kv" :kv
    (if (contains? args "opts")
      (d/open-kv (get args "dir") (get args "opts"))
      (d/open-kv (get args "dir")))))

(defn- handle-close-kv
  [args {:keys [session] :as context}]
  (let [h (get args "kv")]
    (handles/reject-active-kv-transaction-handle! context h "close-kv")
    (handles/resolve-kv context h)
    (handles/release! session h)))

(defn- handle-closed-kv?
  [args {:keys [session]}]
  (d/closed-kv? (handles/resolve-typed-handle session (get args "kv") :kv)))

(defn- resolve-store
  ([args context]
   (resolve-store args context "Operation"))
  ([args context operation]
   (cond
     (contains? args "kv") (resolve-kv args context)
     (contains? args "conn") (:store (handles/resolve-db context
                                                        (get args "conn")))
     :else
     (raise (str operation " requires kv or conn.") {:code :invalid-request}))))

(defn- handle-dir
  [args context]
  (d/dir (resolve-store args context "dir")))

(defn- handle-open-dbi
  [args context]
  (let [kv       (resolve-kv args context)
        dbi-name (get args "dbi-name")]
    (if (contains? args "opts")
      (d/open-dbi kv dbi-name (get args "opts"))
      (d/open-dbi kv dbi-name))
    true))

(defn- handle-clear-dbi
  [args context]
  (d/clear-dbi (resolve-kv args context) (get args "dbi-name"))
  true)

(defn- handle-drop-dbi
  [args context]
  (d/drop-dbi (resolve-kv args context) (get args "dbi-name"))
  true)

(defn- handle-list-dbis
  [args context]
  (vec (d/list-dbis (resolve-kv args context))))

(defn- handle-stat
  [args context]
  (if (contains? args "dbi-name")
    (d/stat (resolve-kv args context) (get args "dbi-name"))
    (d/stat (resolve-kv args context))))

(defn- handle-entries
  [args context]
  (d/entries (resolve-kv args context) (get args "dbi-name")))

(defn- handle-copy
  [args context]
  (let [kv   (resolve-kv args context)
        dest (get args "dest")]
    (if (contains? args "compact?")
      (d/copy kv dest (get args "compact?"))
      (d/copy kv dest)))
  true)

(defn- handle-set-env-flags
  [args context]
  (d/set-env-flags (resolve-kv args context)
                   (set (get args "flags"))
                   (get args "on-off"))
  true)

(defn- handle-get-env-flags
  [args context]
  (d/get-env-flags (resolve-kv args context)))

(defn- handle-sync
  [args context]
  (if (contains? args "force")
    (d/sync (resolve-kv args context) (long (get args "force")))
    (d/sync (resolve-kv args context)))
  true)

(defn- typed-read
  "Supply any missing intermediate type, leaving trailing defaults to ILMDB."
  [f kv args & params]
  (let [fixed (into [(get args "dbi")] params)
        kt    (get args "k-type" :data)
        vt    (get args "v-type" :data)]
    (apply f kv
           (cond
             (contains? args "ignore-key?")
             (conj fixed kt vt (get args "ignore-key?"))

             (contains? args "v-type") (conj fixed kt vt)
             (contains? args "k-type") (conj fixed kt)
             :else fixed))))

(defn- handle-transact-kv
  [args context]
  (let [kv  (resolve-kv args context)
        dbi (get args "dbi-name")
        txs (get args "txs")
        kt  (get args "k-type")
        vt  (get args "v-type")]
    (cond
      (contains? args "v-type") (d/transact-kv kv dbi txs kt vt)
      (contains? args "k-type") (d/transact-kv kv dbi txs kt)
      (contains? args "dbi-name") (d/transact-kv kv dbi txs)
      :else (d/transact-kv kv txs))))

(defn- handle-get-value
  [args context]
  (typed-read d/get-value (resolve-kv args context) args (get args "k")))

(defn- handle-get-rank
  [args context]
  (d/get-rank (resolve-kv args context) (get args "dbi") (get args "k")
              (get args "k-type" :data)))

(defn- handle-get-by-rank
  [args context]
  ;; The JSON API defaults to returning both the key and the value.
  (d/get-by-rank (resolve-kv args context) (get args "dbi")
                 (request/require-nonnegative-long (get args "rank") "rank")
                 (get args "k-type" :data) (get args "v-type" :data)
                 (get args "ignore-key?" false)))

(defn- handle-sample-kv
  [args context]
  (typed-read d/sample-kv (resolve-kv args context) args
              (request/require-nonnegative-long (get args "n") "n")))

(defn- handle-get-first
  [args context]
  (typed-read d/get-first (resolve-kv args context) args (get args "k-range")))

(defn- handle-get-first-n
  [args context]
  (vec (typed-read d/get-first-n (resolve-kv args context) args
                   (request/require-nonnegative-long (get args "n") "n")
                   (get args "k-range"))))

(defn- handle-get-range
  [args context]
  (request/paged-results
    (typed-read d/get-range (resolve-kv args context) args (get args "k-range"))
    args))

(defn- key-range-op
  [f args context]
  (f (resolve-kv args context) (get args "dbi") (get args "k-range")
     (get args "k-type" :data)))

(defn- handle-key-range
  [args context]
  (request/paged-results (key-range-op d/key-range args context) args))

(defn- handle-open-list-dbi
  [args context]
  (let [kv        (resolve-kv args context)
        list-name (get args "list-name")]
    (if (contains? args "opts")
      (d/open-list-dbi kv list-name (get args "opts"))
      (d/open-list-dbi kv list-name))
    true))

(defn- handle-put-list-items
  [args context]
  (d/put-list-items (resolve-kv args context)
                    (get args "list-name")
                    (get args "k")
                    (get args "vs")
                    (get args "k-type")
                    (get args "v-type")))

(defn- handle-del-list-items
  [args context]
  (if (contains? args "vs")
    (d/del-list-items (resolve-kv args context)
                      (get args "list-name")
                      (get args "k")
                      (get args "vs")
                      (get args "k-type")
                      (get args "v-type"))
    (d/del-list-items (resolve-kv args context)
                      (get args "list-name")
                      (get args "k")
                      (get args "k-type"))))

(defn- handle-get-list
  [args context]
  (request/paged-results
    (d/get-list (resolve-kv args context)
                (get args "list-name")
                (get args "k")
                (get args "k-type")
                (get args "v-type"))
    args))

(defn- handle-list-count
  [args context]
  (d/list-count (resolve-kv args context)
                (get args "list-name")
                (get args "k")
                (get args "k-type")))

(defn- handle-in-list?
  [args context]
  (boolean
    (d/in-list? (resolve-kv args context)
                (get args "list-name")
                (get args "k")
                (get args "v")
                (get args "k-type")
                (get args "v-type"))))

(defn- handle-list-range
  [args context]
  (request/paged-results
    (d/list-range (resolve-kv args context)
                  (get args "list-name")
                  (get args "k-range")
                  (get args "k-type")
                  (get args "v-range")
                  (get args "v-type"))
    args))

(defn- handle-list-range-count
  [args context]
  (d/list-range-count (resolve-kv args context)
                      (get args "list-name")
                      (get args "k-range")
                      (get args "k-type")))

(defn- handle-list-range-first
  [args context]
  (d/list-range-first (resolve-kv args context)
                      (get args "list-name")
                      (get args "k-range")
                      (get args "k-type")
                      (get args "v-range")
                      (get args "v-type")))

(defn- handle-list-range-first-n
  [args context]
  (vec
    (d/list-range-first-n (resolve-kv args context)
                          (get args "list-name")
                          (request/require-nonnegative-long (get args "n") "n")
                          (get args "k-range")
                          (get args "k-type")
                          (get args "v-range")
                          (get args "v-type"))))

(defn- handle-key-range-list-count
  [args context]
  (d/key-range-list-count (resolve-kv args context)
                          (or (get args "list-name")
                              (get args "dbi"))
                          (get args "k-range")
                          (get args "k-type")))

(defn- reject-open-tx-log-offset
  [args]
  (when (contains? args "offset")
    (raise "open-tx-log does not support offset."
           {:code :invalid-request :field "offset"})))

(defn- handle-txlog-watermarks
  [args context]
  (d/txlog-watermarks (resolve-store args context)))

(defn- handle-open-tx-log
  [args context]
  (reject-open-tx-log-offset args)
  (let [target (resolve-store args context)
        from
        (request/require-nonnegative-long (get args "from-lsn") "from-lsn")
        rows
        (if (contains? args "upto-lsn")
          (d/open-tx-log target
                         from
                         (request/require-nonnegative-long (get args "upto-lsn")
                                                           "upto-lsn"))
          (d/open-tx-log target from))]
    (->> rows
         (take (request/page-limit args))
         vec)))

(defn- handle-create-snapshot!
  [args context]
  (d/create-snapshot! (resolve-store args context)))

(defn- handle-list-snapshots
  [args context]
  (vec (d/list-snapshots (resolve-store args context))))

(defn- handle-gc-txlog-segments!
  [args context]
  (if (contains? args "retain-floor-lsn")
    (d/gc-txlog-segments! (resolve-store args context)
                          (request/require-nonnegative-long
                            (get args "retain-floor-lsn")
                            "retain-floor-lsn"))
    (d/gc-txlog-segments! (resolve-store args context))))

(defn- handle-re-index
  [args {:keys [session] :as context}]
  (cond
    (contains? args "kv")
    (let [h (get args "kv")]
      (handles/reject-active-kv-transaction-handle! context h "re-index")
      (handles/rebind! session h :kv
        (d/re-index (handles/resolve-kv context h) (get args "opts" {}))))

    (contains? args "conn")
    (let [h (get args "conn")]
      (handles/reject-active-transaction-handle! context h "re-index")
      (handles/rebind! session h :conn
        (if (contains? args "schema")
          (d/re-index (handles/resolve-conn context h)
                      (get args "schema")
                      (get args "opts" {}))
          (d/re-index (handles/resolve-conn context h)
                      (get args "opts" {})))))

    :else
    (raise "re-index requires kv or conn." {:code :invalid-request})))

(def ops
  {"open-kv"               handle-open-kv
   "close-kv"              handle-close-kv
   "closed-kv?"            handle-closed-kv?
   "dir"                   handle-dir
   "open-dbi"              handle-open-dbi
   "clear-dbi"             handle-clear-dbi
   "drop-dbi"              handle-drop-dbi
   "list-dbis"             handle-list-dbis
   "stat"                  handle-stat
   "entries"               handle-entries
   "copy"                  handle-copy
   "re-index"              handle-re-index
   "set-env-flags"         handle-set-env-flags
   "get-env-flags"         handle-get-env-flags
   "sync"                  handle-sync
   "txlog-watermarks"      handle-txlog-watermarks
   "open-tx-log"           handle-open-tx-log
   "create-snapshot!"      handle-create-snapshot!
   "list-snapshots"        handle-list-snapshots
   "gc-txlog-segments!"    handle-gc-txlog-segments!
   "transact-kv"           handle-transact-kv
   "get-value"             handle-get-value
   "get-rank"              handle-get-rank
   "get-by-rank"           handle-get-by-rank
   "sample-kv"             handle-sample-kv
   "get-first"             handle-get-first
   "get-first-n"           handle-get-first-n
   "get-range"             handle-get-range
   "key-range"             handle-key-range
   "key-range-count"       (partial key-range-op d/key-range-count)
   "range-count"           (partial key-range-op d/range-count)
   "open-list-dbi"         handle-open-list-dbi
   "put-list-items"        handle-put-list-items
   "del-list-items"        handle-del-list-items
   "get-list"              handle-get-list
   "list-count"            handle-list-count
   "in-list?"              handle-in-list?
   "list-range"            handle-list-range
   "list-range-count"      handle-list-range-count
   "list-range-first"      handle-list-range-first
   "list-range-first-n"    handle-list-range-first-n
   "key-range-list-count"  handle-key-range-list-count})

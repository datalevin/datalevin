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

(defn- handle-dir
  [args context]
  (cond
    (contains? args "kv")
    (d/dir (handles/resolve-kv context (get args "kv")))

    (contains? args "conn")
    (d/dir (:store (handles/resolve-db context (get args "conn"))))

    :else
    (raise "dir requires kv or conn."
                    {:code :invalid-request})))

(defn- handle-open-dbi
  [args context]
  (let [kv       (handles/resolve-kv context (get args "kv"))
        dbi-name (get args "dbi-name")]
    (if (contains? args "opts")
      (d/open-dbi kv dbi-name (get args "opts"))
      (d/open-dbi kv dbi-name))
    true))

(defn- handle-clear-dbi
  [args context]
  (d/clear-dbi (handles/resolve-kv context (get args "kv"))
               (get args "dbi-name"))
  true)

(defn- handle-drop-dbi
  [args context]
  (d/drop-dbi (handles/resolve-kv context (get args "kv"))
              (get args "dbi-name"))
  true)

(defn- handle-list-dbis
  [args context]
  (vec (d/list-dbis (handles/resolve-kv context (get args "kv")))))

(defn- handle-stat
  [args context]
  (if (contains? args "dbi-name")
    (d/stat (handles/resolve-kv context (get args "kv"))
            (get args "dbi-name"))
    (d/stat (handles/resolve-kv context (get args "kv")))))

(defn- handle-entries
  [args context]
  (d/entries (handles/resolve-kv context (get args "kv"))
             (get args "dbi-name")))

(defn- handle-copy
  [args context]
  (if (contains? args "compact?")
    (d/copy (handles/resolve-kv context (get args "kv"))
            (get args "dest")
            (get args "compact?"))
    (d/copy (handles/resolve-kv context (get args "kv"))
            (get args "dest")))
  true)

(defn- handle-set-env-flags
  [args context]
  (d/set-env-flags (handles/resolve-kv context (get args "kv"))
                   (set (get args "flags"))
                   (get args "on-off"))
  true)

(defn- handle-get-env-flags
  [args context]
  (d/get-env-flags (handles/resolve-kv context (get args "kv"))))

(defn- handle-sync
  [args context]
  (if (contains? args "force")
    (d/sync (handles/resolve-kv context (get args "kv"))
            (long (get args "force")))
    (d/sync (handles/resolve-kv context (get args "kv"))))
  true)

(defn- invoke-kv-k-type-op
  [f kv fixed-args args]
  (if (contains? args "k-type")
    (apply f kv (concat fixed-args [(get args "k-type")]))
    (apply f kv fixed-args)))

(defn- invoke-kv-typed-op
  [f kv fixed-args args]
  (cond
    (contains? args "ignore-key?")
    (apply f kv (concat fixed-args [(get args "k-type" :data)
                                    (get args "v-type" :data)
                                    (get args "ignore-key?")]))

    (contains? args "v-type")
    (apply f kv (concat fixed-args [(get args "k-type" :data)
                                    (get args "v-type")]))

    (contains? args "k-type")
    (apply f kv (concat fixed-args [(get args "k-type")]))

    :else
    (apply f kv fixed-args)))

(defn- handle-transact-kv
  [args context]
  (let [kv  (handles/resolve-kv context (get args "kv"))
        txs (get args "txs")]
    (cond
      (contains? args "v-type")
      (d/transact-kv kv
                     (get args "dbi-name")
                     txs
                     (get args "k-type")
                     (get args "v-type"))

      (contains? args "k-type")
      (d/transact-kv kv
                     (get args "dbi-name")
                     txs
                     (get args "k-type"))

      (contains? args "dbi-name")
      (d/transact-kv kv
                     (get args "dbi-name")
                     txs)

      :else
      (d/transact-kv kv txs))))

(defn- handle-get-value
  [args context]
  (invoke-kv-typed-op d/get-value
                      (handles/resolve-kv context (get args "kv"))
                      [(get args "dbi") (get args "k")]
                      args))

(defn- handle-get-rank
  [args context]
  (invoke-kv-k-type-op d/get-rank
                       (handles/resolve-kv context (get args "kv"))
                       [(get args "dbi") (get args "k")]
                       args))

(defn- handle-get-by-rank
  [args context]
  (invoke-kv-typed-op d/get-by-rank
                      (handles/resolve-kv context (get args "kv"))
                      [(get args "dbi")
                       (request/require-nonnegative-long (get args "rank")
                                                         "rank")]
                      (if (contains? args "ignore-key?")
                        args
                        (assoc args "ignore-key?" false))))

(defn- handle-sample-kv
  [args context]
  (invoke-kv-typed-op d/sample-kv
                      (handles/resolve-kv context (get args "kv"))
                      [(get args "dbi")
                       (request/require-nonnegative-long (get args "n") "n")]
                      args))

(defn- handle-get-first
  [args context]
  (invoke-kv-typed-op d/get-first
                      (handles/resolve-kv context (get args "kv"))
                      [(get args "dbi") (get args "k-range")]
                      args))

(defn- handle-get-first-n
  [args context]
  (vec
    (invoke-kv-typed-op d/get-first-n
                        (handles/resolve-kv context (get args "kv"))
                        [(get args "dbi")
                         (request/require-nonnegative-long (get args "n") "n")
                         (get args "k-range")]
                        args)))

(defn- handle-get-range
  [args context]
  (request/paged-results
    (invoke-kv-typed-op d/get-range
                        (handles/resolve-kv context (get args "kv"))
                        [(get args "dbi") (get args "k-range")]
                        args)
    args))

(defn- handle-key-range
  [args context]
  (request/paged-results
    (invoke-kv-k-type-op d/key-range
                         (handles/resolve-kv context (get args "kv"))
                         [(get args "dbi") (get args "k-range")]
                         args)
    args))

(defn- handle-key-range-count
  [args context]
  (invoke-kv-k-type-op d/key-range-count
                       (handles/resolve-kv context (get args "kv"))
                       [(get args "dbi") (get args "k-range")]
                       args))

(defn- handle-range-count
  [args context]
  (invoke-kv-k-type-op d/range-count
                       (handles/resolve-kv context (get args "kv"))
                       [(get args "dbi") (get args "k-range")]
                       args))

(defn- handle-open-list-dbi
  [args context]
  (let [kv        (handles/resolve-kv context (get args "kv"))
        list-name (get args "list-name")]
    (if (contains? args "opts")
      (d/open-list-dbi kv list-name (get args "opts"))
      (d/open-list-dbi kv list-name))
    true))

(defn- handle-put-list-items
  [args context]
  (d/put-list-items (handles/resolve-kv context (get args "kv"))
                    (get args "list-name")
                    (get args "k")
                    (get args "vs")
                    (get args "k-type")
                    (get args "v-type")))

(defn- handle-del-list-items
  [args context]
  (if (contains? args "vs")
    (d/del-list-items (handles/resolve-kv context (get args "kv"))
                      (get args "list-name")
                      (get args "k")
                      (get args "vs")
                      (get args "k-type")
                      (get args "v-type"))
    (d/del-list-items (handles/resolve-kv context (get args "kv"))
                      (get args "list-name")
                      (get args "k")
                      (get args "k-type"))))

(defn- handle-get-list
  [args context]
  (request/paged-results
    (d/get-list (handles/resolve-kv context (get args "kv"))
                (get args "list-name")
                (get args "k")
                (get args "k-type")
                (get args "v-type"))
    args))

(defn- handle-list-count
  [args context]
  (d/list-count (handles/resolve-kv context (get args "kv"))
                (get args "list-name")
                (get args "k")
                (get args "k-type")))

(defn- handle-in-list?
  [args context]
  (boolean
    (d/in-list? (handles/resolve-kv context (get args "kv"))
                (get args "list-name")
                (get args "k")
                (get args "v")
                (get args "k-type")
                (get args "v-type"))))

(defn- handle-list-range
  [args context]
  (request/paged-results
    (d/list-range (handles/resolve-kv context (get args "kv"))
                  (get args "list-name")
                  (get args "k-range")
                  (get args "k-type")
                  (get args "v-range")
                  (get args "v-type"))
    args))

(defn- handle-list-range-count
  [args context]
  (d/list-range-count (handles/resolve-kv context (get args "kv"))
                      (get args "list-name")
                      (get args "k-range")
                      (get args "k-type")))

(defn- handle-list-range-first
  [args context]
  (d/list-range-first (handles/resolve-kv context (get args "kv"))
                      (get args "list-name")
                      (get args "k-range")
                      (get args "k-type")
                      (get args "v-range")
                      (get args "v-type")))

(defn- handle-list-range-first-n
  [args context]
  (vec
    (d/list-range-first-n (handles/resolve-kv context (get args "kv"))
                          (get args "list-name")
                          (request/require-nonnegative-long (get args "n") "n")
                          (get args "k-range")
                          (get args "k-type")
                          (get args "v-range")
                          (get args "v-type"))))

(defn- handle-key-range-list-count
  [args context]
  (d/key-range-list-count (handles/resolve-kv context (get args "kv"))
                          (or (get args "list-name")
                              (get args "dbi"))
                          (get args "k-range")
                          (get args "k-type")))

(defn- resolve-txlog-target
  [args context]
  (cond
    (contains? args "kv")
    (handles/resolve-kv context (get args "kv"))

    (contains? args "conn")
    (:store (handles/resolve-db context (get args "conn")))

    :else
    (raise "Operation requires kv or conn."
                    {:code :invalid-request})))

(defn- reject-open-tx-log-offset
  [args]
  (when (contains? args "offset")
    (raise "open-tx-log does not support offset."
                    {:code  :invalid-request
                     :field "offset"})))

(defn- handle-txlog-watermarks
  [args context]
  (d/txlog-watermarks (resolve-txlog-target args context)))

(defn- handle-open-tx-log
  [args context]
  (reject-open-tx-log-offset args)
  (let [target (resolve-txlog-target args context)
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
  (d/create-snapshot! (resolve-txlog-target args context)))

(defn- handle-list-snapshots
  [args context]
  (vec (d/list-snapshots (resolve-txlog-target args context))))

(defn- handle-gc-txlog-segments!
  [args context]
  (if (contains? args "retain-floor-lsn")
    (d/gc-txlog-segments! (resolve-txlog-target args context)
                          (request/require-nonnegative-long
                            (get args "retain-floor-lsn")
                            "retain-floor-lsn"))
    (d/gc-txlog-segments! (resolve-txlog-target args context))))

(defn- handle-re-index
  [args {:keys [session] :as context}]
  (cond
    (contains? args "kv")
    (let [h (get args "kv")]
      (handles/reject-active-kv-transaction-handle! context h "re-index")
      (handles/rebind! session h :kv
        (d/re-index (handles/resolve-kv context h)
                   (get args "opts" {})))
      h)

    (contains? args "conn")
    (let [h (get args "conn")]
      (handles/reject-active-transaction-handle! context h "re-index")
      (handles/rebind! session h :conn
        (if (contains? args "schema")
          (d/re-index (handles/resolve-conn context h)
                      (get args "schema")
                      (get args "opts" {}))
          (d/re-index (handles/resolve-conn context h)
                      (get args "opts" {}))))
      h)

    :else
    (raise "re-index requires kv or conn."
                    {:code :invalid-request})))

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
   "key-range-count"       handle-key-range-count
   "range-count"           handle-range-count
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

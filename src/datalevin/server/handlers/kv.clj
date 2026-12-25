;;
;; Copyright (c) Huahai Yang. All rights reserved.
;; The use and distribution terms for this software are covered by the
;; Eclipse Public License 2.0 (https://opensource.org/license/epl-2.0)
;; which can be found in the file LICENSE at the root of this distribution.
;; By using this software in any fashion, you are agreeing to be bound by
;; the terms of this license.
;; You must not remove this notice, or any other, from this software.
;;
(ns ^:no-doc datalevin.server.handlers.kv
  "Key-value operations, DBI management, and database copies."
  (:refer-clojure :exclude [sync])
  (:require
   [datalevin.binding.cpp :as cpp]
   [datalevin.bits :as b]
   [datalevin.client-op :as cop]
   [datalevin.command :as cmd]
   [datalevin.constants :as c]
   [datalevin.core :as d]
   [datalevin.interface :as i]
   [datalevin.kv :as kv]
   [datalevin.lmdb :as l]
   [datalevin.query.snapshot :as snapshot]
   [datalevin.read-encode :as enc]
   [datalevin.server.api :refer [write-or-copy-result! write-result!]]
   [datalevin.server.auth :as auth :refer [alter-act database-obj view-act]]
   [datalevin.server.capture :as capture]
   [datalevin.server.copy :as scopy]
   [datalevin.server.handlers.common
    :refer [database-changed! db-alter-permission! db-state kv-store
            skey-state sys-conn visible-stat with-client-permissions!
            with-direct-db-transaction-slot with-permission! write-complete!]]
   [datalevin.server.handlers.write
    :refer [server-write-control server-write-group with-idempotent-client-op]]
   [datalevin.server.prepared :as prepared]
   [datalevin.tx-group.compat :as group]
   [datalevin.util :refer [raise]]
   [taoensso.timbre :as log])
  (:import
   [java.nio.channels SelectionKey]
   [java.nio.file Files Paths]
   [java.nio.file.attribute FileAttribute PosixFilePermissions]
   [java.util Collections Map UUID WeakHashMap]))

(defn- internal-kv-dbi?
  [dbi-name]
  (= c/ha-client-ops dbi-name))

(defn kv-handler [op & {:keys [copy? direct-write?]}]
  (let [respond! (if copy? write-or-copy-result! write-result!)]
    (fn [deps server skey {:keys [args writing?]}]
      (let [db-name (nth args 0)
            run     #(apply op (kv-store deps server skey db-name writing?)
                            (rest args))]
        (respond! deps skey
                  (if direct-write?
                    (with-direct-db-transaction-slot
                      deps server db-name writing? run)
                    (run)))))))

(defn open-kv
  [deps server skey message]
  ((:open-server-store deps) server skey message c/kv-type))

(defn register-type
  [deps server skey {:keys [args writing?]}]
  (let [[db-name type-name definition] args]
    (db-alter-permission!
      deps server skey db-name
      "Don't have permission to register a custom type in the database"
      (fn []
        (write-result!
          deps skey
          (with-direct-db-transaction-slot
            deps server db-name writing?
            (fn []
              (d/register-type
                (kv-store deps server skey db-name writing?)
                type-name (b/deserialize definition)))))))))

(defn open-dbi
  [deps server ^SelectionKey skey {:keys [args writing?]}]
  (let [{:keys [client-id]}     @(skey-state skey)
        [db-name dbi-name opts] args
        target                  (auth/db-eid (sys-conn deps server) db-name)]
    (with-client-permissions!
      deps server skey
      (fn [permissions]
        (when-not (auth/has-permission? view-act database-obj target
                                        permissions)
          (raise "Don't have permission to open the database" {}))
        ;; An owner can omit :writing? and wait on its own slot. Reply
        ;; directly because throwing from the runner aborts the transaction.
        (if (or writing?
                (identical? skey (:runner-skey (db-state deps server db-name))))
          ((:write-message deps) skey cmd/dbi-open-in-transaction)
          (let [kv (kv-store deps server skey db-name false)]
            (with-direct-db-transaction-slot
              deps server db-name false
              (fn []
                (if (auth/has-permission? alter-act database-obj target
                                          permissions)
                  (i/open-dbi kv dbi-name opts)
                  (let [installed (i/dbi-opts kv dbi-name)]
                    (when-not (and installed
                                   (= installed (merge installed opts)))
                      (raise "Don't have permission to alter the database" {}))
                    (i/get-dbi kv dbi-name false)))))
            ((:update-client deps) server client-id
             (fn [m] (update-in m [:stores db-name :dbis] conj dbi-name)))
            (write-complete! deps skey)))))))

(defn list-dbis
  [deps server skey {:keys [args writing?]}]
  (let [kv      (kv-store deps server skey (nth args 0) writing?)
        visible (into [] (remove internal-kv-dbi?) (i/list-dbis kv))]
    (write-result! deps skey visible)))

(defn stat
  [deps server skey {:keys [args writing?]}]
  (let [[db-name dbi-name] args]
    (write-result! deps skey
                   (visible-stat (kv-store deps server skey db-name writing?)
                                 dbi-name))))

(defonce ^:private ^Map read-cache-store-ids
  (Collections/synchronizedMap (WeakHashMap.)))

(defn kv-read-cache-token
  [deps server skey {:keys [args]}]
  (let [kv       (kv/raw-lmdb (kv-store deps server skey (first args) false))
        store-id (locking read-cache-store-ids
                   (or (.get read-cache-store-ids kv)
                       (let [id (UUID/randomUUID)]
                         (.put read-cache-store-ids kv id)
                         id)))]
    (write-result! deps skey
                   [store-id (or (snapshot/revision kv)
                                 (cpp/committed-txn-id kv))
                    {:custom-dbis (or (:custom-dbis @(i/kv-info kv)) #{})}])))

(defn drop-dbi
  [deps server ^SelectionKey skey {:keys [args writing?]}]
  (let [{:keys [client-id]} @(skey-state skey)
        db-name             (nth args 0)
        kv                  (kv-store deps server skey db-name writing?)
        args                (rest args)
        dbi-name            (first args)]
    (with-direct-db-transaction-slot
      deps server db-name writing?
      (fn []
        (i/drop-dbi kv dbi-name)))
    ((:update-client deps) server client-id
     (fn [m]
       (update-in m [:stores db-name :dbis] disj dbi-name)))
    (write-complete! deps skey)))

(defn- copy-temp-directory
  []
  (str (try
         (Files/createTempDirectory
           "copy-" (into-array FileAttribute
                              [(PosixFilePermissions/asFileAttribute
                                 (PosixFilePermissions/fromString
                                   "rwx------"))]))
         (catch UnsupportedOperationException _
           (Files/createTempDirectory "copy-" (make-array FileAttribute 0))))))

(defn copy
  [deps server skey {:keys [args standalone? writing?] :as message}]
  (when writing?
    (raise "Cannot capture an open write transaction"
           {:error :copy/write-transaction-open}))
  (let [[db-name compact?]
        args
        options    (when-let [options (:copy-options deps)] (options server))
        timeout-ms (long (or (:copy-timeout-ms options) 60000))
        deadline   (+ (System/nanoTime) (* timeout-ms 1000000))
        started-ms (System/currentTimeMillis)
        catalog-id (volatile! nil)
        tf         (copy-temp-directory)]
    (try
      (let [capture-meta
            (loop []
              (when (>= (System/nanoTime) deadline)
                (raise "Copy capture timed out waiting for indexes"
                       {:error :copy/capture-timeout :timeout-ms timeout-ms}))
              (let [result
                    ((:with-maintenance-source deps)
                     server db-name message
                     (fn [catalog]
                       (vreset! catalog-id (:db/id catalog))
                       (with-permission! deps server skey view-act database-obj
                                         (:db/id catalog)
                         "Don't have permission to copy the database"
                                         (constantly true)))
                     (fn [source]
                       (capture/attempt!
                         source tf compact?
                         {:standalone? standalone?
                          :observer (or (:copy-phase-observer options)
                                        (fn [_ _]))
                          :with-writer #(with-direct-db-transaction-slot
                                         deps server db-name false %)
                          :authorize-write!
                          (fn []
                            (let [{:keys [client-id]} @(skey-state skey)
                                  permissions
                                  (:permissions
                                    ((:get-client deps) server client-id))]
                              (when-not (auth/has-permission?
                                          alter-act database-obj @catalog-id
                                          permissions)
                                (raise "Index capture requires database "
                                       "alter permission"
                                       {:error :copy/alter-required
                                        :db-name db-name}))))
                          :admit-write
                          (fn [f]
                            (try ((:with-index-write-admission deps)
                                   server message f)
                                 (catch Exception e
                                   (if (= :replica/read-only
                                          (:error (ex-data e)))
                                     (throw
                                       (ex-info (clojure.core/str
                                                  "Capture requires writes o"
                                                  "n a read-only source")
                                                {:error :copy/read-only-source}
                                                e))
                                     (throw e)))))})))]
                (if (= :retry result)
                  (do (Thread/sleep 10) (recur))
                  result)))
            completed-ms (System/currentTimeMillis)
            copy-meta    (scopy/finalize-copy!
                           tf db-name
                           (merge capture-meta
                                  {:started-ms started-ms
                                   :completed-ms completed-ms
                                   :duration-ms (- completed-ms started-ms)}))
            path         (Paths/get tf (into-array String [c/data-file-name]))]
        ((:copy-server-file-out! deps scopy/copy-file-out)
          skey path copy-meta))
      (finally
        (try (scopy/cleanup-copy-tmp-dir! tf)
             (catch Throwable e
               (log/warn e "Unable to delete temporary copy directory"
                         {:path tf})))))))

(def kv-ops
  "KV interface ops shared by direct wire dispatch and batch-kv calls."
  {:get-value            i/get-value
   :get-rank             i/get-rank
   :get-by-rank          i/get-by-rank
   :sample-kv            i/sample-kv
   :get-first            i/get-first
   :get-first-n          i/get-first-n
   :get-range            i/get-range
   :key-range            i/key-range
   :key-range-count      i/key-range-count
   :key-range-list-count i/key-range-list-count
   :range-count          i/range-count
   :get-list             i/get-list
   :list-count           i/list-count
   :in-list?             i/in-list?
   :list-range           i/list-range
   :list-range-count     i/list-range-count
   :list-range-first     i/list-range-first
   :list-range-first-n   i/list-range-first-n
   :custom-range-page    kv/read-custom-range-page})

(defn kv-read-handler [op op-fn]
  (cond
    (= op :get-range)
    (fn [deps server ^SelectionKey skey {:keys [args writing?]}]
      (let [store (kv-store deps server skey (nth args 0) writing?)]
        (if (and (= 6 (count args))
                 (get-in @(.attachment skey) [:wire-opts :storage-read?]))
          (try
            (write-or-copy-result!
              deps skey (apply kv/read-range-result store (rest args)))
            (catch clojure.lang.ExceptionInfo e
              (if (enc/copy-required? e)
                ;; The frame is rolled back and its snapshot released before
                ;; this fallback. Preserve the ordinary large-result protocol.
                (write-or-copy-result! deps skey
                                       (apply op-fn store (rest args)))
                (throw e))))
          (write-or-copy-result! deps skey (apply op-fn store (rest args))))))
    (#{:key-range :get-list :list-range} op)
    (kv-handler op-fn :copy? true)
    (= op :get-value)
    (fn [deps server ^SelectionKey skey {:keys [args writing?] :as message}]
      (let [store    (kv-store deps server skey (nth args 0) writing?)
            reader   (prepared/reader! skey message)
            encoded? (get-in @(.attachment skey) [:wire-opts :storage-read?])]
        (write-result!
          deps skey
          (cond
            reader (reader store (nth args 2) encoded?)
            (and (= 6 (count args))
                 encoded?)
            (kv/read-value-result store (nth args 1) (nth args 2)
                                  (nth args 3) (nth args 4) (nth args 5))
            :else (apply op-fn store (rest args))))))
    :else (kv-handler op-fn)))

(defn- run-batch-kv-call
  [kv-store call]
  (let [[op & op-args] call]
    (if-let [op-fn (get kv-ops op)]
      (apply op-fn kv-store op-args)
      (raise "Unsupported batch-kv call"
               {:call op :call-args op-args}))))

(defn batch-kv
  [deps server skey {:keys [args writing?]}]
  (let [[db-name calls] args
        kv-store        (kv-store deps server skey db-name writing?)]
    (when-not (sequential? calls)
      (raise "batch-kv calls must be a sequential collection"
               {:calls calls}))
    (write-result!
      deps
      skey
      (mapv
        (fn [call]
          (when-not (sequential? call)
            (raise "Each batch-kv call must be a vector [op & args]"
                     {:call call}))
          (run-batch-kv-call kv-store call))
        calls))))

(defn sync
  [deps server skey {:keys [args]}]
  (let [db-name  (nth args 0)
        force    (nth args 1)
        kv-store ((:get-kv-store deps) server db-name)]
    (db-alter-permission!
      deps server skey db-name
      "Don't have permission to alter the database"
      (fn []
        (with-direct-db-transaction-slot
          deps server db-name false
          (fn []
            (i/sync kv-store force)))
        (write-complete! deps skey)))))

(defn- client-op-row
  [{:keys [client-op-id request-type request-hash response-kind]} response]
  (cop/committed-record-tx
    client-op-id
    (cop/committed-record request-type request-hash response-kind response)))

(defn- submit-kv-group! [deps server db-name store g op]
  (group/submit!
    g
    (fn [execute]
      (with-direct-db-transaction-slot
        deps server db-name false
        #(l/with-transaction-kv [tx store] (execute tx))))
    op))

(defn- kv-write-op [rows dbi kt vt client-op result]
  (if client-op
    ;; A replay record targets a separate DBI. Name each user row before
    ;; appending the record to the same batch.
    (let [named (if dbi (mapv #(l/->kv-tx-data % dbi kt vt) rows) rows)
          txs   (conj named (client-op-row client-op result))]
      #(i/transact-kv % txs))
    #(i/transact-kv % dbi rows kt vt)))

(defn- transact-kv-rows!
  [deps server db-name store writing? inline? op]
  (let [standalone? (and inline?
                         (not writing?))]
    (if (and standalone?
             (server-write-control deps server db-name store))
      ;; The local write entry point handles custom types after admission.
      (op store)
      (if-let [g (when standalone?
                   (server-write-group deps server db-name store :server-kv))]
        (submit-kv-group! deps server db-name store g op)
        (with-direct-db-transaction-slot deps server db-name writing?
          #(op store))))))

(defn transact-kv
  [deps server skey {:keys [mode args writing?] :as message}]
  (let [db-name (nth args 0)
        store   (kv-store deps server skey db-name writing?)
        inline? (= :request mode)]
    (db-alter-permission!
      deps server skey db-name
      "Don't have permission to alter the database"
      (fn []
        (let [{:keys [response]}
              (with-idempotent-client-op
                deps server skey db-name writing? message
                (fn [client-op]
                  (let [rows
                        (case mode
                          :copy-in (scopy/copy-in skey)
                          :request (nth args 2)
                          (raise "Missing :mode when transacting kv" {}))
                        dbi    (nth args 1)
                        kt     (nth args 3 nil)
                        vt     (nth args 4 nil)
                        result (when inline? :transacted)
                        op     (kv-write-op rows dbi kt vt client-op result)]
                    (transact-kv-rows! deps server db-name store writing?
                                       inline? op)
                    (when (seq rows)
                      (database-changed! deps server db-name writing?))
                    result)))]
          (if inline?
            (write-result! deps skey response)
            (write-complete! deps skey)))))))

(defn clear-dbi
  [deps server skey {:keys [args writing?]}]
  (let [[db-name dbi-name] args
        store              (kv-store deps server skey db-name writing?)]
    ;; Attach before taking the server slot; the admin path uses that slot
    ;; directly and serializes with the collector through the native lock.
    (when-not writing? (server-write-control deps server db-name store))
    (write-result! deps skey
                   (with-direct-db-transaction-slot
                     deps server db-name writing?
                     #(i/clear-dbi store dbi-name)))))

(defn- apply-kv-update!
  [deps server skey {:keys [args writing?] :as message} client-op]
  (let [[db-name dbi k _ kt vt f-args] args
        store (kv-store deps server skey db-name writing?)
        f     (prepared/update-function! skey message)
        op    (fn [tx]
                (apply kv/update-kv tx dbi k f kt vt f-args)
                (when client-op
                  (i/transact-kv tx [(client-op-row client-op :transacted)]))
                :transacted)]
    (if-let [control (when-not writing?
                       (server-write-control deps server db-name store))]
      (if-let [update-op
               (when (:update! control)
                 (kv/update-request
                   store dbi k f kt vt f-args
                   (when client-op [(client-op-row client-op :transacted)])))]
        ((:update! control) update-op)
        ((:body! control) op nil))
      (if-let [g (when-not writing?
                   (server-write-group deps server db-name store :server-kv))]
        (submit-kv-group! deps server db-name store g op)
        (with-direct-db-transaction-slot
          deps server db-name writing?
          #(l/with-transaction-kv [tx store] (op tx)))))
    (database-changed! deps server db-name writing?)
    :transacted))

(defn update-kv
  [deps server skey {:keys [args writing?] :as message}]
  (let [db-name (first args)]
    (db-alter-permission!
      deps server skey db-name
      "Don't have permission to alter the database"
      (fn []
        (let [{:keys [response]}
              (with-idempotent-client-op
                deps server skey db-name writing? message
                #(apply-kv-update! deps server skey message %))]
          (write-result! deps skey response))))))

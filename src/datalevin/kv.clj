;;
;; Copyright (c) Huahai Yang. All rights reserved.
;; The use and distribution terms for this software are covered by the
;; Eclipse Public License 2.0 (https://opensource.org/license/epl-2-0)
;; which can be found in the file LICENSE at the root of this distribution.
;; By using this software in any fashion, you are agreeing to be bound by
;; the terms of this license.
;; You must not remove this notice, or any other, from this software.
;;
(ns ^:no-doc datalevin.kv
  "KV-layer helpers for txn-log APIs and floor-provider bookkeeping."
  (:require
   [datalevin.inline :as inl]
   [datalevin.bits :as b]
   [datalevin.binding.cpp :as cpp]
   [datalevin.constants :as c]
   [datalevin.custom-kv :as custom-kv]
   [datalevin.interface :as i]
   [datalevin.prepared :as prepared]
   [datalevin.read-encode :as enc]
   [datalevin.scan :as scan]
   [datalevin.kv.admin :as admin
    :refer [check-writable! independent-control]]
   [datalevin.kv.recovery :as recovery
    :refer [recover-from-snapshot-open! txlog-runtime-state]]
   [datalevin.kv.retention :as retention
    :refer [gc-txlog-segments-local! txlog-retention-state-local
            txlog-retention-state-map txlog-clear-replica-floor-state!
            txlog-clear-snapshot-floor-state! txlog-pin-backup-floor-state!
            txlog-unpin-backup-floor-state! txlog-update-replica-floor-state!
            txlog-update-snapshot-floor-state!]]
   [datalevin.kv.scheduler :as scheduler]
   [datalevin.kv.snapshot :as snap]
   [datalevin.kv.txlog :as kvtx
    :refer [close-failed-open! close-txlog-state! close-with-txlog!
            transact-with-txlog! txlog-config-enabled? txlog-reset-pending!
            txlog-write-path-enabled?
            with-write-txn-lock-before-runtime-txlog-state]]
   [datalevin.kv.txlog.records :as records
    :refer [committed-txlog-records]]
   [datalevin.kv.txlog.watermarks :as wm]
   [datalevin.lmdb :as l]
   [datalevin.txlog :as txlog]
   [datalevin.txlog.config :as tcfg]
   [datalevin.txlog.recovery :as trec]
   [datalevin.txlog.transfer :as transfer]
   [datalevin.tx-group.compat :as group]
   [datalevin.tx-group.failure :as failure]
   [datalevin.util :refer [deftype+ raise]])
  (:import
   [java.util.concurrent.atomic AtomicReference AtomicBoolean]
   [java.util.concurrent ConcurrentHashMap]
   [java.util.function Function]))

(declare ->KVLMDB)

(declare raw-lmdb)

(def ^:dynamic ^:no-doc *server-write-slot-held?*
  "Standalone server administration already owns its transaction semaphore."
  false)

(defn- write-control
  [db]
  (l/assert-writable! db)
  (let [control (independent-control db)]
    (when-not (and (:server? control)
                   *server-write-slot-held?*)
      control)))

(defn write-batch-delay-nanos
  "Optional idle collection window, shared by embedded KV and Datalog writes."
  ^long [db]
  (* 1000 (long (or (:write-batch-delay-us (l/read-env-opts db)) 0))))

(defn write-group
  "Return the admission queue for eligible standalone writes.
  The server may opt HA stores in when it retains both HA guards around the
  physical commit. Embedded HA and explicit transactions stay out."
  ([db kind] (write-group db kind false))
  ([db kind ha-guarded?]
   (when (and group/*enabled?*
              (not (l/writing? db))
              (not *server-write-slot-held?*)
              (nil? cpp/*before-write-commit-fn*)
              (nil? kvtx/*after-txlog-append-fn*)
              (not (Thread/holdsLock (l/write-txn db))))
     (let [info @(i/kv-info db)]
       (when (and (or (nil? (:ha-mode info)) ha-guarded?)
                  (and (#{:kv :datalog} (if (vector? kind) (first kind) kind))
                       (not (:wal? info))
                       (not (:temp? info))
                       (not-any? #{:nosync :nometasync :mapasync :inmemory}
                                 (:flags info))))
         (let [^ConcurrentHashMap groups (:write-groups info)]
           (.computeIfAbsent groups kind
                             (reify Function
                               (apply [_ _]
                                 (group/create
                                  (or (:write-batch-size info)
                                      (tcfg/group-commit info))))))))))))

(defn grouped-write!
  "Execute a standalone KV operation in a group under its durability policy."
  [db op]
  (if-let [control (write-control db)]
    (do (i/check-ready db)
        (if (l/writing? db) (op db) ((:body! control) op nil)))
    (if-let [g (write-group db :kv)]
    (group/submit! g
                   (fn [execute]
                     (l/with-transaction-kv [tx db]
                       (execute tx)))
                   op
                   (write-batch-delay-nanos db))
      (l/with-transaction-kv [tx db] (op tx)))))

(def ensure-txlog-ready! recovery/ensure-txlog-ready!)

(defn transact-kv-without-txlog!
  "Apply local rows directly, without entering the public WAL collector."
  [db tx-data]
  (i/check-ready db)
  (kvtx/transact-kv-without-txlog! (raw-lmdb db) tx-data))

(defn mirror-replayed-txlog-record!
  ([db record]
   (mirror-replayed-txlog-record! db record nil))
  ([db record preapply-rows]
   (mirror-replayed-txlog-record! db record preapply-rows nil))
  ([db record preapply-rows opts]
   (i/check-ready db)
   (recovery/mirror-replayed-txlog-record!
     (raw-lmdb db) record preapply-rows opts)))

(defn mirror-replayed-txlog-records!
  [db records preapply-fn]
  (i/check-ready db)
  (recovery/mirror-replayed-txlog-records! (raw-lmdb db) records preapply-fn))

(def batchable-replay-record? recovery/batchable-replay-record?)

(defn replay-txlog-rows!
  "Materialize existing WAL rows directly without appending a new record."
  [db rows lsn]
  (i/check-ready db)
  (recovery/replay-txlog-rows! (raw-lmdb db) rows lsn))

(defn open-tx-log
  ([db from-lsn]
   (i/open-tx-log db from-lsn))
  ([db from-lsn upto-lsn]
   (i/open-tx-log db from-lsn upto-lsn)))

(defn- select-log-records [db from-lsn upto-lsn select-records]
  (if-let [state (or (recovery/txlog-read-state db)
                     (when-not (txlog-config-enabled? db)
                       (txlog/enabled-state db)))]
    (select-records (committed-txlog-records state from-lsn upto-lsn)
                    from-lsn upto-lsn)
    []))

(defn open-tx-log-rows
  ([db from-lsn]
   (open-tx-log-rows db from-lsn nil))
  ([db from-lsn upto-lsn]
   (select-log-records db from-lsn upto-lsn trec/select-open-record-rows)))

(defn ^:no-doc open-tx-log-batch
  "Serve encoded records for internal replication without materializing rows."
  [db from-lsn upto-lsn]
  (if-let [state (recovery/txlog-read-state db)]
    (records/txlog-record-batch state from-lsn upto-lsn)
    (if (txlog-config-enabled? db)
      (transfer/encode-batch [])
      (records/txlog-record-batch (txlog/enabled-state db) from-lsn upto-lsn))))

(defn force-txlog-sync!
  [db]
  (i/force-txlog-sync! db))

(defn txlog-watermarks
  [db]
  (if-let [control (independent-control db)]
    ((:watermarks control))
    (wm/txlog-watermarks db)))

(defn ^:no-doc txlog-last-applied-lsn
  "Read the applied LSN without collecting local WAL diagnostics."
  [db]
  (if-let [control (independent-control db)]
    (if-let [applied-lsn (:last-applied-lsn control)]
      (applied-lsn)
      (:last-applied-lsn ((:watermarks control))))
    (let [raw (raw-lmdb db)]
      (if (inl/implements-protocol? i/ITxLog raw)
        (:last-applied-lsn (i/txlog-watermarks raw))
        (wm/local-applied-lsn raw)))))

(defn force-lmdb-sync!
  [db]
  (i/force-lmdb-sync! db))

(defn create-snapshot!
  [db]
  (i/create-snapshot! db))

(defn list-snapshots
  [db]
  (i/list-snapshots db))

(defn snapshot-scheduler-state
  [db]
  (i/snapshot-scheduler-state db))

(defn read-commit-marker
  [db]
  (i/read-commit-marker db))

(defn verify-commit-marker!
  [db]
  (i/verify-commit-marker! db))

(defn txlog-retention-state
  [db]
  (if-let [state (txlog-retention-state-map db nil false)]
    (dissoc state :gc-target-segments)
    (i/txlog-retention-state db)))

(defn gc-txlog-segments!
  ([db]
   (gc-txlog-segments! db nil))
  ([db retain-floor-lsn]
   (if (some? (i/kv-info db))
     (retention/gc-txlog-segments-local! db retain-floor-lsn)
     (i/gc-txlog-segments! db retain-floor-lsn)))
  ([db retain-floor-lsn opts]
   (gc-txlog-segments! db (assoc opts :retain-floor-lsn retain-floor-lsn))))

(defn txlog-update-snapshot-floor!
  ([db snapshot-lsn]
   (txlog-update-snapshot-floor-state! db snapshot-lsn nil))
  ([db snapshot-lsn previous-snapshot-lsn]
   (txlog-update-snapshot-floor-state! db snapshot-lsn previous-snapshot-lsn)))

(defn txlog-clear-snapshot-floor!
  [db]
  (txlog-clear-snapshot-floor-state! db))

(defn txlog-update-replica-floor!
  [db replica-id applied-lsn]
  (i/check-ready db)
  (txlog-update-replica-floor-state! (raw-lmdb db) replica-id applied-lsn))

(defn txlog-clear-replica-floor!
  [db replica-id]
  (i/check-ready db)
  (txlog-clear-replica-floor-state! (raw-lmdb db) replica-id))

(defn txlog-pin-backup-floor!
  ([db pin-id floor-lsn]
   (txlog-pin-backup-floor! db pin-id floor-lsn nil))
  ([db pin-id floor-lsn expires-ms]
   (i/check-ready db)
   (txlog-pin-backup-floor-state! (raw-lmdb db) pin-id floor-lsn expires-ms)))

(defn txlog-unpin-backup-floor!
  [db pin-id]
  (i/check-ready db)
  (txlog-unpin-backup-floor-state! (raw-lmdb db) pin-id))

(declare wrap-lmdb)

(defmacro def-read-kv-forwarders
  "List each full signature once. Forward the arguments supplied at each
  protocol arity to custom-kv/read-kv without inserting optional arguments."
  [store lmdb & specs]
  (cons 'do
        (for [[method params] specs
              :let [op      (keyword method)
                    arities (i/kv-read-arities op)
                    _       (assert (= (inc (count params))
                                       (count (last arities))) (str op))]
              signature arities
              :let [args (subvec params 0 (dec (count signature)))]]
          (list method (into [store] args)
                (concat ['custom-kv/read-kv op store lmdb] args)))))

(defn- handle-closed? [handle]
  (and handle
       (.get ^AtomicBoolean (:closed? handle))))

(defn- open-transaction!
  [db]
  (check-writable! db)
  (when-let [control (independent-control db)]
    (when-let [check! (:check! control)] (check!))
    (when-not (:embedded? control)
      ((:unsupported! control) :manual-transaction)))
  (->KVLMDB (recovery/open-transact-with-txlog! db) nil))

(defn- abort-transaction!
  [db]
  (l/assert-writable! db)
  (when (txlog-config-enabled? db)
    (txlog-reset-pending! (i/kv-info db)))
  (i/abort-transact-kv db))

(defn- check-handle!
  [db handle]
  (when (handle-closed? handle)
    (raise "LMDB handle is closed." {:type :lmdb/closed}))
  (i/check-ready db))

(defn- close-handle!
  [db handle]
  (l/assert-writable! db)
  (when-let [control (independent-control db)]
    (when (l/writing? db)
      (if (:embedded? control)
        (throw (ex-info "Close KV outside its transaction" {}))
        ((:unsupported! control) :close-inside-transaction)))
    (when (:embedded? control) ((:close! control))))
  (if handle
    ((:close! handle))
    (try
      (i/close-kv db)
      (finally
        ;; A fenced native call can outlive a close deadline. Its WAL channels
        ;; and runtime must stay registered until native teardown succeeds.
        (when (i/closed-kv? db) (close-txlog-state! db))))))

(defn- close-transaction!
  [db]
  (l/assert-writable! db)
  (try
    (with-write-txn-lock-before-runtime-txlog-state
      db
      (fn []
        (if-let [state (txlog-runtime-state db)]
          (close-with-txlog! db state)
          (i/close-transact-kv db))))
    (finally (kvtx/release-manual-writer! db))))

(defn- transact!
  [this db dbi-name txs k-type v-type]
  (if-let [control (write-control db)]
    (do (i/check-ready this)
        (cond
          (and (:embedded? control)
               (custom-kv/custom-txs? db dbi-name txs))
          (custom-kv/transact! this db dbi-name txs k-type v-type raw-lmdb)
          (l/writing? db)
          (if (and (:embedded? control)
                   (not (l/row-capture db)))
            (transact-with-txlog!
              db (txlog/state db) dbi-name txs k-type v-type)
            (i/transact-kv db dbi-name txs k-type v-type))
          (and (:embedded? control)
               (Thread/holdsLock (l/write-txn db)))
          (transact-with-txlog!
            db (txlog/state db) dbi-name txs k-type v-type)
          :else ((:transact! control) dbi-name txs k-type v-type)))
    (do
      (check-writable! db)
      (if-let [g (write-group db :kv)]
        (group/submit! g
                       (fn [execute]
                         (l/with-transaction-kv [tx this]
                           (execute tx)))
                       #(i/transact-kv % dbi-name txs k-type v-type)
                       (write-batch-delay-nanos db))
        (if (custom-kv/custom-txs? db dbi-name txs)
          (custom-kv/transact! this db dbi-name txs k-type v-type raw-lmdb)
          (with-write-txn-lock-before-runtime-txlog-state
            db
            (fn []
              (if-let [state (when (txlog-write-path-enabled? db)
                               (txlog-runtime-state db))]
                (transact-with-txlog! db state dbi-name txs k-type v-type)
                (i/transact-kv db dbi-name txs k-type v-type)))))))))

(deftype+ KVLMDB [db handle]
  l/IWriterContext
  (writer-context [_] (l/writer-context db))

  l/IWriting
  (writing? [_] (l/writing? db))
  (write-txn [_] (l/write-txn db))
  (mark-write [_] (wrap-lmdb (l/mark-write db)))
  (reset-write [_] (wrap-lmdb (l/reset-write db)))

  i/IList
  (del-list-items
    [this list-name k k-type]
    (i/transact-kv this [(l/kv-tx :del list-name k k-type)]))
  (del-list-items
    [this list-name k vs k-type v-type]
    (i/transact-kv this [(l/kv-tx :del-list list-name k vs k-type v-type)]))
  (list-dbi? [_ dbi-name] (i/list-dbi? db dbi-name))
  (put-list-items
    [this list-name k vs k-type v-type]
    (i/transact-kv this [(l/kv-tx :put-list list-name k vs k-type v-type)]))

  (def-read-kv-forwarders this db
    (get-list [list-name k k-type v-type])
    (in-list? [list-name k v k-type v-type])
    (list-count [list-name k k-type])
    (list-range [list-name k-range k-type v-range v-type])
    (list-range-count [list-name k-range k-type])
    (list-range-filter [list-name pred k-range k-type v-range v-type raw-pred?])
    (list-range-filter-count
      [list-name pred k-range k-type v-range v-type raw-pred?])
    (list-range-first [list-name k-range k-type v-range v-type])
    (list-range-first-n [list-name n k-range k-type v-range v-type])
    (list-range-keep [list-name pred k-range k-type v-range v-type raw-pred?])
    (list-range-some [list-name pred k-range k-type v-range v-type raw-pred?])
    (near-list [list-name k v k-type v-type])
    (visit-list [list-name visitor k k-type v-type raw-pred?])
    (visit-list-key-range [list-name visitor k-range k-type v-type raw-pred?])
    (visit-list-range [list-name visitor k-range k-type v-range v-type
                       raw-pred?])
    (visit-list-sample
      [list-name indices visitor k-range k-type v-type raw-pred?]))

  i/IAdmin
  (re-index [_ opts] (i/re-index db opts))
  (re-index [_ schema opts] (i/re-index db schema opts))

  i/ITxLog
  (txlog-watermarks [_] (admin/txlog-watermarks db))

  (open-tx-log
    [this from-lsn]
    (.open-tx-log this from-lsn nil))
  (open-tx-log [_ from-lsn upto-lsn]
    (select-log-records db from-lsn upto-lsn trec/select-open-records))

  (force-txlog-sync! [_] (admin/force-txlog-sync! db))

  (force-lmdb-sync! [_] (admin/force-lmdb-sync! db))

  (create-snapshot! [_] (admin/create-snapshot! db))

  (list-snapshots [_] (admin/list-snapshots db))

  (snapshot-scheduler-state [_] (admin/snapshot-scheduler-state db))

  (read-commit-marker [_] (admin/read-commit-marker db))

  (verify-commit-marker! [_] (admin/verify-commit-marker! db))

  (txlog-retention-state [_] (txlog-retention-state-local db))

  (gc-txlog-segments! [this] (.gc-txlog-segments! this nil))
  (gc-txlog-segments!
    [_ retain-floor-lsn]
    (gc-txlog-segments-local! db retain-floor-lsn))

  (txlog-update-snapshot-floor!
    [this snapshot-lsn]
    (.txlog-update-snapshot-floor! this snapshot-lsn nil))
  (txlog-update-snapshot-floor!
    [_ snapshot-lsn previous-snapshot-lsn]
    (txlog-update-snapshot-floor! db snapshot-lsn previous-snapshot-lsn))

  (txlog-clear-snapshot-floor! [_] (txlog-clear-snapshot-floor! db))

  (txlog-update-replica-floor!
    [_ replica-id applied-lsn]
    (txlog-update-replica-floor! db replica-id applied-lsn))

  (txlog-clear-replica-floor!
    [_ replica-id]
    (txlog-clear-replica-floor! db replica-id))

  (txlog-pin-backup-floor!
    [this pin-id floor-lsn]
    (.txlog-pin-backup-floor! this pin-id floor-lsn nil))
  (txlog-pin-backup-floor!
    [_ pin-id floor-lsn expires-ms]
    (txlog-pin-backup-floor! db pin-id floor-lsn expires-ms))

  (txlog-unpin-backup-floor!
    [_ pin-id]
    (txlog-unpin-backup-floor! db pin-id))

  i/ILMDB
  (open-transact-kv [_] (open-transaction! db))
  (abort-transact-kv [_] (abort-transaction! db))
  (check-ready [_] (check-handle! db handle))
  (clear-dbi [this dbi-name] (admin/clear-dbi! this db dbi-name))

  (close-kv [_] (close-handle! db handle))
  (close-transact-kv [_] (close-transaction! db))
  (closed-kv? [_] (or (handle-closed? handle) (i/closed-kv? db)))
  (copy [this dest] (.copy this dest false))
  (copy
    [this dest compact?]
    (cpp/assert-copyable! db)
    (snap/txlog-copy-with-backup-pin! this db dest compact?))

  (dbi-opts [_ dbi-name] (i/dbi-opts db dbi-name))
  (drop-dbi [this dbi-name] (admin/drop-dbi! this db dbi-name))

  (entries [_ dbi-name] (i/entries db dbi-name))
  (env-dir [_] (i/env-dir db))
  (kv-info [_] (i/kv-info db))
  (env-opts [_] (merge (i/env-opts db) (:options (independent-control db))))
  (get-dbi [_ dbi-name] (i/get-dbi db dbi-name))
  (get-dbi [_ dbi-name create?] (i/get-dbi db dbi-name create?))
  (get-env-flags [_] (i/get-env-flags db))
  (get-rtx [_] (i/get-rtx db))
  (key-compressor [_] (i/key-compressor db))
  (list-dbis [_] (i/list-dbis db))
  (max-val-size [_] (i/max-val-size db))
  (open-dbi [this dbi-name] (.open-dbi this dbi-name nil))
  (open-dbi [this dbi-name opts] (admin/open-dbi! this db dbi-name opts false))

  (open-list-dbi [this list-name] (.open-list-dbi this list-name nil))
  (open-list-dbi [this list-name opts]
    (admin/open-dbi! this db list-name opts true))

  (return-rtx [_ rtx] (i/return-rtx db rtx))
  (set-env-flags [_ ks on-off]
    (l/assert-writable! db)
    (i/set-env-flags db ks on-off))
  (set-key-compressor [_ c] (i/set-key-compressor db c))
  (set-max-val-size [_ size] (i/set-max-val-size db size))
  (set-val-compressor [_ c] (i/set-val-compressor db c))
  (stat [_] (i/stat db))
  (stat [_ dbi-name] (i/stat db dbi-name))
  (sync [_] (i/sync db))
  (sync [_ force] (i/sync db force))
  (transact-kv [this txs] (.transact-kv this nil txs))
  (transact-kv
    [this dbi-name txs]
    (.transact-kv this dbi-name txs :data :data))
  (transact-kv
    [this dbi-name txs k-type]
    (.transact-kv this dbi-name txs k-type :data))
  (transact-kv [this dbi-name txs k-type v-type]
    (transact! this db dbi-name txs k-type v-type))
  (val-compressor [_] (i/val-compressor db))

  (def-read-kv-forwarders this db
    (get-by-rank [dbi-name rank k-type v-type ignore-key?])
    (get-first [dbi-name k-range k-type v-type ignore-key?])
    (get-first-n [dbi-name n k-range k-type v-type ignore-key?])
    (get-range [dbi-name k-range k-type v-type ignore-key?])
    (get-rank [dbi-name k k-type])
    (get-some [dbi-name pred k-range k-type v-type ignore-key? raw-pred?])
    (get-value [dbi-name k k-type v-type ignore-key?])
    (key-range [dbi-name k-range k-type])
    (key-range-count [dbi-name k-range k-type])
    (key-range-list-count [dbi-name k-range k-type])
    (range-count [dbi-name k-range k-type])
    (range-filter [dbi-name pred k-range k-type v-type ignore-key? raw-pred?])
    (range-filter-count [dbi-name pred k-range k-type v-type raw-pred?])
    (range-keep [dbi-name pred k-range k-type v-type raw-pred?])
    (range-seq [dbi-name k-range k-type v-type ignore-key? opts])
    (range-some [dbi-name pred k-range k-type v-type raw-pred?])
    (sample-kv [dbi-name n k-type v-type ignore-key?])
    (visit [dbi-name visitor k-range k-type v-type raw-pred?])
    (visit-key-range [dbi-name visitor k-range k-type raw-pred?])
    (visit-key-sample [dbi-name indices visitor k-range k-type raw-pred?])))

(defn raw-lmdb
  [db]
  (if (instance? KVLMDB db)
    (.-db ^KVLMDB db)
    db))

(defn with-metadata-reader
  "Keep grouped native metadata lookups on one LMDB revision. Nested reads
  borrow the same thread reader. Staged copies have no query resources."
  [store f]
  (let [raw (raw-lmdb store)]
    (if (instance? datalevin.binding.cpp.CppLMDB raw)
      (l/with-read-txn [_ raw :snapshot] (f))
      (f))))

(defn ^:no-doc environment-view
  "Borrow the environment for shared indexes. Its lifetime extends past
  any individual transaction or client handle."
  [db]
  (let [raw  (raw-lmdb db)
        base (if (l/writing? raw) (cpp/committed-view raw) raw)]
    (if (instance? KVLMDB db) (->KVLMDB base nil) base)))

(defn read-value-result
  "A synchronous encoded point-read result for negotiated remote reads.
  Declared custom DBIs retain their logical codec and native receiver behavior."
  [db dbi-name k k-type v-type ignore-key?]
  (let [raw (raw-lmdb db)]
    (if (custom-kv/custom-dbi? raw dbi-name)
      (i/get-value db dbi-name k k-type v-type ignore-key?)
      (enc/read-result
        #(scan/write-value! raw dbi-name k k-type v-type ignore-key? %)))))

(defn read-range-result
  "An encoded range for negotiated remote reads below the copy-out threshold.
  Declared custom DBIs retain their logical codecs and ordinary result path."
  [db dbi-name k-range k-type v-type ignore-key?]
  (let [raw (raw-lmdb db)]
    (if (custom-kv/custom-dbi? raw dbi-name)
      (i/get-range db dbi-name k-range k-type v-type ignore-key?)
      (enc/read-result
        #(scan/write-range! raw dbi-name k-range k-type v-type ignore-key?
                            c/+wire-datom-batch-size+ %)))))

(defn read-custom-range-page
  "Resume a custom DBI range using a position from its previous page."
  [db dbi-name n k-range k-type v-type position]
  (let [raw (raw-lmdb db)]
    (when-not (custom-kv/custom-dbi? raw dbi-name)
      (raise "Custom range pagination requires a custom DBI"
             {:error :range/not-custom :dbi dbi-name}))
    (custom-kv/range-page db raw dbi-name n k-range k-type v-type position)))

(deftype ^:no-doc ValueReaderState [raw dbis dbi custom?])

(defn value-reader
  "Compile fixed point-read arguments for local and server execution. A DBI
  handle is retained only while its environment and DBI metadata are current."
  [dbi-name k-type v-type ignore-key?]
  (let [state  (AtomicReference.)
        decode (b/buffer-reader v-type)
        encode (enc/buffer-writer v-type)]
    (fn [db k encoded?]
      (let [raw                        (raw-lmdb db)
            _                          (i/check-ready raw)
            info                       @(i/kv-info raw)
            dbis                       (:dbis info)
            ^ValueReaderState previous (.get state)
            ^ValueReaderState current
            (if (and previous
                     (identical? raw (.-raw previous))
                     (identical? dbis (.-dbis previous)))
              previous
              (let [dbi (i/get-dbi raw dbi-name false)
                    current
                    (ValueReaderState.
                      raw (:dbis @(i/kv-info raw)) dbi
                      (contains? (:custom-dbis @(i/kv-info raw)) dbi-name))]
                (.set state current)
                current))]
        (if (and (.-custom? current)
                 (not l/*raw-kv?*))
          (i/get-value db dbi-name k k-type v-type ignore-key?)
          (if encoded?
            (enc/read-result
              #(scan/read-prepared-value raw (.-dbi current) k k-type
                                         decode encode ignore-key? %))
            (scan/read-prepared-value raw (.-dbi current) k k-type
                                      decode encode ignore-key? nil)))))))

(defn ^:no-doc update-request
  "Build an ordinary update resolver with optional atomic bookkeeping rows.
  Custom DBIs retain the public transaction path."
  [db dbi-name k f k-type v-type args extra-rows]
  (when-not (custom-kv/custom-dbi? (raw-lmdb db) dbi-name)
    (let [submitter (Thread/currentThread)
          bindings  (get-thread-bindings)]
      (fn [tx]
        (when (i/list-dbi? tx dbi-name)
          (raise "update-kv requires a single-value DBI" {:dbi-name dbi-name}))
        (let [old   (i/get-value tx dbi-name k k-type v-type)
              value (failure/with-user-body
                      (l/transaction-failed (raw-lmdb tx))
                      (if (identical? submitter (Thread/currentThread))
                        (apply f old args)
                        (with-bindings bindings (apply f old args))))]
          (if (seq extra-rows)
            [nil (into [(l/kv-tx :put dbi-name k value k-type v-type)]
                       extra-rows)
             :data :data]
            [dbi-name [[:put k value]] k-type v-type]))))))

(defn update-kv
  "Atomically replace the value at `k` with `(apply f old-value args)`.
  Missing keys pass nil to `f`. Returns :transacted. Only ordinary, single-value
  DBIs are supported. Remote functions must be serializable inter-fn functions.
  Concurrent standalone writes preserve Clojure dynamic bindings. WAL bodies
  run once in the native transaction; a resize may replay their frozen writes."
  ([db dbi-name k f] (update-kv db dbi-name k f :data :data))
  ([db dbi-name k f k-type] (update-kv db dbi-name k f k-type :data))
  ([db dbi-name k f k-type v-type & args]
   (if (inl/implements-protocol? i/IRemoteKV db)
     (i/remote-update-kv db dbi-name k f k-type v-type args)
     (if-let [update!
              (when-not (or (l/writing? db)
                            (custom-kv/custom-dbi? (raw-lmdb db) dbi-name))
                (:update! (write-control db)))]
       (let [op (update-request db dbi-name k f k-type v-type args nil)]
         (i/check-ready db)
         (update! op))
       (grouped-write!
         db
         (fn [tx]
           (when (i/list-dbi? tx dbi-name)
             (raise "update-kv requires a single-value DBI"
                    {:dbi-name dbi-name}))
           (let [old   (i/get-value tx dbi-name k k-type v-type)
                 value (failure/with-user-body
                         (l/transaction-failed (raw-lmdb tx))
                         (apply f old args))]
             (i/transact-kv tx dbi-name [[:put k value]] k-type v-type)
             :transacted)))))))

(defn prepare-update-kv
  "Prepare an atomic update with a fixed function, types and extra arguments.
  Invoke the result with a key, or use execute-prepared. Remote functions must
  be inter-fn functions. Remote handles are registered lazily per connection."
  ([db dbi-name f] (prepare-update-kv db dbi-name f :data :data))
  ([db dbi-name f k-type] (prepare-update-kv db dbi-name f k-type :data))
  ([db dbi-name f k-type v-type & args]
   (if (inl/implements-protocol? i/IRemotePreparedUpdate db)
     (i/prepare-remote-update db dbi-name f k-type v-type args)
     (prepared/prepared-read
       #(apply update-kv db dbi-name % f k-type v-type args)
       #(apply update-kv %1 dbi-name %2 f k-type v-type args)))))

(defn prepare-get-value
  "Prepare a reusable KV point read. Execute it with a key using
  `execute-prepared` or by invoking the returned object. DBI changes refresh
  its metadata; transactions and buffers are acquired separately on each call."
  ([db dbi-name] (prepare-get-value db dbi-name :data :data true))
  ([db dbi-name k-type] (prepare-get-value db dbi-name k-type :data true))
  ([db dbi-name k-type v-type]
   (prepare-get-value db dbi-name k-type v-type true))
  ([db dbi-name k-type v-type ignore-key?]
   (if (inl/implements-protocol? i/IRemotePrepared db)
     (i/prepare-remote-read
       db :get-value [dbi-name nil k-type v-type ignore-key?])
     (let [reader (value-reader dbi-name k-type v-type ignore-key?)]
       (i/check-ready (raw-lmdb db))
       (i/get-dbi (raw-lmdb db) dbi-name false)
       (prepared/prepared-read #(reader db % false)
                               #(reader %1 %2 false))))))

(defn wrap-lmdb
  [db]
  (if (instance? KVLMDB db)
    db
    (let [fallback-attempted?
          (true? (:txlog-recovery-fallback-attempted?
                  (i/env-opts db)))]
      (try
        (ensure-txlog-ready! db)
        (let [wrapped (->KVLMDB db nil)]
          (when-not (l/writing? db) (custom-kv/initialize! wrapped db))
          wrapped)
        (catch Exception e
          (if fallback-attempted?
            (do
              (close-failed-open! db)
              (throw e))
            (if-let [recovered (recover-from-snapshot-open! db e)]
              recovered
              (do
                (close-failed-open! db)
                (throw e)))))))))

(l/set-open-kv-wrapper! wrap-lmdb)

(kvtx/set-snapshot-scheduler-hooks! scheduler/start-snapshot-scheduler!
                                    scheduler/stop-snapshot-scheduler!)

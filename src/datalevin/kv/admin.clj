;;
;; Copyright (c) Huahai Yang. All rights reserved.
;; The use and distribution terms for this software are covered by the
;; Eclipse Public License 2.0 (https://opensource.org/license/epl-2-0)
;; which can be found in the file LICENSE at the root of this distribution.
;; By using this software in any fashion, you are agreeing to be bound by
;; the terms of this license.
;; You must not remove this notice, or any other, from this software.
;;
(ns ^:no-doc datalevin.kv.admin
  "Local and independent-writer administration for WAL and DBI operations."
  (:require
   [datalevin.constants :as c]
   [datalevin.custom-kv :as custom-kv]
   [datalevin.interface :as i]
   [datalevin.kv.recovery :refer [verify-commit-marker-state]]
   [datalevin.kv.retention
    :refer [txlog-log-dbi-drop! txlog-log-dbi-registration!]]
   [datalevin.kv.scheduler :as scheduler]
   [datalevin.kv.snapshot :refer [create-snapshot-now! list-snapshot-entries]]
   [datalevin.kv.txlog :as kvtx
    :refer [force-lmdb-sync-now! read-commit-marker-state
            refresh-runtime-marker-revision! txlog-config-enabled?
            txlog-force-sync! txlog-rollout-mode txlog-write-path-enabled?
            with-runtime-txlog-state-guard
            with-write-txn-lock-before-runtime-txlog-state]]
   [datalevin.kv.txlog.watermarks :as wm
    :refer [txlog-rollout-watermarks txlog-watermarks-map]]
   [datalevin.lmdb :as l]
   [datalevin.txlog :as txlog]
   [datalevin.util :refer [raise]]))

(defn independent-control
  [db]
  (when-let [info (i/kv-info db)]
    (:independent-control @info)))

(defn check-writable! [db]
  (l/assert-writable! db)
  (when-let [reason (:wal-read-only-reason @(i/kv-info db))]
    (raise "WAL database is open read-only"
           {:error reason :dir (i/env-dir db)})))

(defn- rollback-status [db flag]
  {flag        false
   :skipped?   true
   :reason     :rollback
   :watermarks (txlog-rollout-watermarks db (txlog-rollout-mode db))})

(defn txlog-watermarks
  [db]
  (if-let [control (independent-control db)]
    ((:watermarks control))
    (wm/local-txlog-watermarks db)))

(defn force-txlog-sync!
  [db]
  (if-let [control (independent-control db)]
    ((:force! control))
    (with-write-txn-lock-before-runtime-txlog-state
      db
      (fn []
        (cond
          (not (txlog-config-enabled? db))
          (txlog/enabled-state db)

          (not (txlog-write-path-enabled? db))
          (rollback-status db :synced?)

          :else
          (let [state (txlog/enabled-state db)]
            (assoc (txlog-force-sync! state)
                   :watermarks (txlog-watermarks-map db state))))))))

(defn force-lmdb-sync!
  [db]
  (if (txlog-config-enabled? db)
    (do
      (force-lmdb-sync-now! db)
      {:synced?    true
       :watermarks (if-let [state (txlog/state db)]
                     (txlog-watermarks-map db state)
                     (txlog-rollout-watermarks db (txlog-rollout-mode db)))})
    (txlog/enabled-state db)))

(defn create-snapshot!
  [db]
  (l/assert-writable! db)
  ;; Snapshot creation updates backup-pin floor metadata before copying the
  ;; environment, so it participates in the same write-capable lock ordering
  ;; as replica-floor bookkeeping and transaction close.
  (if-let [control (independent-control db)]
    ((:snapshot! control))
    (with-write-txn-lock-before-runtime-txlog-state
      db
      (fn []
        (if (txlog-write-path-enabled? db)
          (create-snapshot-now! db)
          (if (txlog-config-enabled? db)
            (rollback-status db :ok?)
            (txlog/enabled-state db)))))))

(defn list-snapshots
  [db]
  (if-let [control (independent-control db)]
    ((:snapshots control))
    (list-snapshot-entries db)))

(defn snapshot-scheduler-state
  [db]
  (if-let [control (independent-control db)]
    ((:scheduler-state control))
    (scheduler/snapshot-scheduler-state-map db)))

(defn read-commit-marker
  [db]
  (if-let [state (txlog/state db)]
    (do
      (refresh-runtime-marker-revision! db state)
      (assoc (read-commit-marker-state db)
             :commit-marker? (boolean (:commit-marker? state))
             :marker-revision (long @(:marker-revision state))))
    {:commit-marker? false
     :slot-a         nil
     :slot-b         nil
     :current        nil}))

(defn verify-commit-marker!
  [db]
  (with-runtime-txlog-state-guard
    db
    (fn []
      (if-let [state (txlog/state db)]
        (verify-commit-marker-state db state)
        (if (txlog-config-enabled? db)
          (rollback-status db :ok?)
          (verify-commit-marker-state db (txlog/enabled-state db)))))))

(defn- refresh-dbi-options! [db dbi-name]
  (when-not (= dbi-name c/kv-info)
    (let [info   (i/kv-info db)
          stored (i/get-value db c/kv-info [:dbis dbi-name] [:keyword :string]
                              :data)]
      (when-not (= stored (get-in @info [:dbis dbi-name]))
        (vswap! info
                (fn [m]
                  (-> (if stored
                        (assoc-in m [:dbis dbi-name] stored)
                        (update m :dbis dissoc dbi-name))
                      (update :custom-dbis
                              (if (or (:key-type stored) (:value-type stored))
                                conj disj)
                              dbi-name))))))))

(defmacro ^:private with-catalog-writer [db dbi-name & body]
  `(let [run# (fn [] ~@body)]
     (if (:wal-writer-lock @(i/kv-info ~db))
       (locking (l/write-txn ~db)
         (kvtx/with-writer! ~db (fn []
                                  (refresh-dbi-options! ~db ~dbi-name)
                                  (run#))))
       (locking (l/write-txn ~db) (run#)))))

(defn- prior-options [db dbi-name]
  (try
    (i/dbi-opts db dbi-name)
    (catch Exception _ nil)))

(defn- list-options [opts before]
  (let [flags (or (:flags opts) (:flags before) c/default-dbi-flags)]
    (assoc opts :flags (conj (set flags) :dupsort))))

(defn open-dbi!
  [store db dbi-name opts list?]
  (l/assert-writable! db)
  (with-catalog-writer db dbi-name
    (let [control (independent-control db)]
      (when-let [check! (:check! control)] (check!))
      (when (and (:embedded? control)
                 (l/writing? db))
        ((:unsupported! control) :open-dbi))
      (if-let [open! (:open-dbi! control)]
        (do
          (i/check-ready store)
          (when (and list?
                     (not (some #{:dupsort} (:flags (i/dbi-opts db dbi-name)))))
            ((:unsupported! control) :catalog-mutation))
          (open! dbi-name opts))
        (let [before   (prior-options db dbi-name)
              supplied (if list? (list-options opts before) opts)
              prepared (if l/*raw-kv?*
                         supplied
                         (custom-kv/prepare-dbi! store db dbi-name supplied))
              result   (if list?
                         (i/open-list-dbi db dbi-name prepared)
                         (i/open-dbi db dbi-name prepared))
              after    (i/dbi-opts db dbi-name)]
          (txlog-log-dbi-registration! store db dbi-name before after)
          result)))))

(defn clear-dbi!
  [this db dbi-name]
  (check-writable! db)
  (with-catalog-writer db dbi-name
    (custom-kv/guard-internal! db dbi-name)
    (if-let [control (independent-control db)]
      (do (i/check-ready this)
          (when-let [check! (:check! control)] (check!))
          (when (and (:embedded? control)
                     (l/writing? db))
            ((:unsupported! control) :admin-inside-transaction))
          (if (and (:embedded? control)
                   (custom-kv/custom-dbi? db dbi-name))
            (custom-kv/clear! this db dbi-name)
            ((:clear-dbi! control) dbi-name)))
      (if (custom-kv/custom-dbi? db dbi-name)
        (custom-kv/clear! this db dbi-name)
        (i/clear-dbi db dbi-name)))))

(defn drop-dbi!
  [this db dbi-name]
  (check-writable! db)
  (with-catalog-writer db dbi-name
    (l/with-dbi-drop db dbi-name
      (fn []
        (when-let [control (independent-control db)]
          (when-let [check! (:check! control)] (check!))
          (when (or (not (:embedded? control)) (l/writing? db))
            ((:unsupported! control) :drop-dbi)))
        (custom-kv/guard-internal! db dbi-name)
        (when (and (custom-kv/custom-dbi? db dbi-name)
                   (some? @(l/write-txn db)))
          (raise "Drop a custom DBI outside an explicit transaction"
                 {:error :custom-type/drop-transaction :dbi dbi-name}))
        (when (custom-kv/custom-dbi? db dbi-name)
          (custom-kv/clear! this db dbi-name))
        (let [before (prior-options db dbi-name)
              res    (i/drop-dbi db dbi-name)]
          (txlog-log-dbi-drop! this db dbi-name before)
          res)))))

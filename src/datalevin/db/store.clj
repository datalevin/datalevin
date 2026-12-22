;;
;; Copyright (c) Nikita Prokopov, Huahai Yang. All rights reserved.
;; The use and distribution terms for this software are covered by the
;; Eclipse Public License 2.0 (https://opensource.org/license/epl-2-0)
;; which can be found in the file LICENSE at the root of this distribution.
;; By using this software in any fashion, you are agreeing to be bound by
;; the terms of this license.
;; You must not remove this notice, or any other, from this software.
;;
(ns ^:no-doc datalevin.db.store
  "Open Datalog stores and load datoms using the local or remote writer."
  (:refer-clojure :exclude [sync])
  (:require
   [datalevin.inline :as inl]
   [datalevin.constants :as c]
   [datalevin.interface :as i
    :refer [get-env-flags load-datoms opts schema set-env-flags sync]]
   [datalevin.kv.txlog :as kvtx]
   [datalevin.lmdb :as l]
   [datalevin.prepare :as prepare]
   [datalevin.storage :as s]
   [datalevin.util :as u :refer [raise]]
   [datalevin.validate :as vld])
  (:import
   [datalevin.datom Datom]
   [datalevin.storage Store]
   [org.eclipse.collections.impl.list.mutable FastList]))

(defn remote-store?
  "Fast Datalog routing for built-in stores. Keep protocol extensions available
  to other store implementations without paying their lookup cost locally."
  [store]
  (if (instance? Store store)
    false
    (inl/implements-protocol? i/IRemoteDB store)))

(defn remote-prepared-store?
  "Whether a Datalog store provides remote prepared reads."
  [store]
  (if (instance? Store store)
    false
    (inl/implements-protocol? i/IRemotePrepared store)))

(defn open-store
  [dir schema opts]
  (if (u/dtlv-uri? dir)
    (i/open-remote-store dir schema opts)
    (s/open dir schema opts)))

(defn- correct-datom
  [store ^Datom datom]
  (prepare/correct-datom store datom))

(defn pour
  [store datoms]
  (let [batch-size (long c/*fill-db-batch-size*)]
    (when-not (<= 1 batch-size Integer/MAX_VALUE)
      (raise "Invalid fill-db batch size" {:batch-size batch-size}))
    (let [;; Remote schema/options are RPCs: fetch them once per load, not
          ;; twice for every datom.
          correct         (if (remote-store? store)
                            (let [store-opts (opts store)
                                  schema     (schema store)]
                              (fn [^Datom datom]
                                (prepare/correct-datom*
                                  datom
                                  (prepare/correct-value-with-props
                                    store-opts (schema (.-a datom))
                                    (.-a datom) (.-v datom)))))
                            #(correct-datom store %))
          ;; Allocate backing storage only as datoms arrive.
          ^FastList batch (FastList.)]
      (doseq [datom datoms]
        ;; Check each element here so lazy input is not walked before loading.
        (vld/validate-datom datom)
        (.add batch (correct datom))
        (when (= batch-size (.size batch))
          (load-datoms store batch)
          (.clear batch)))
      (when-not (.isEmpty batch)
        (load-datoms store batch)))))

(defn- quick-fill-local
  [^Store store datoms]
  (let [lmdb (.-lmdb store)]
    (l/assert-writable! lmdb)
    ;; Own the shared writer before taking either settings snapshot. Another
    ;; load must not save temporary WAL/:nosync values as its restore target.
    ;; The existing guard also keeps runtime administration in lock order.
    (kvtx/with-runtime-txlog-rollback
      lmdb
      (fn []
        (let [flags   (get-env-flags lmdb)
              nosync? (:nosync flags)
              loaded  (volatile! nil)]
          (set-env-flags lmdb #{:nosync} true)
          (try
            (binding [c/*ordered-datom-writes?* true]
              (l/with-transaction-kv [writer lmdb]
                (let [tx-store (s/transfer store writer)]
                  (pour tx-store datoms)
                  (vreset! loaded tx-store))))
            (finally
              (when-not nosync? (set-env-flags lmdb #{:nosync} false))))
          (sync lmdb)
          (s/transfer @loaded lmdb))))))

(defn quick-fill
  [store datoms]
  (if (remote-store? store)
    ;; Each bounded batch uses the server's regular write path, preserving
    ;; its WAL/HA settings. Large batches use the copy-in wire protocol.
    (do (pour store datoms) store)
    (quick-fill-local store datoms)))

(defn load-initial-datoms!
  [store datoms]
  (if (remote-store? store)
    (do
      (locking (l/write-txn store)
        ;; Map growth discards earlier batches in the native
        ;; transaction. Abort and replay the entire import.
        (u/repeat-try-catch c/+in-tx-overflow-times+ l/resized?
          (let [tx-store (i/open-transact store)]
            (try
              (pour tx-store datoms)
              (i/close-transact store)
              (catch Throwable failure
                (try
                  (i/abort-transact store)
                  (catch Throwable abort-error
                    (when-not (identical? failure abort-error)
                      (.addSuppressed failure abort-error))))
                (throw failure))))))
      store)
    (quick-fill store datoms)))

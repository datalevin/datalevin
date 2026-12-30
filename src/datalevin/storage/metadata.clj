;;
;; Copyright (c) Huahai Yang. All rights reserved.
;; The use and distribution terms for this software are covered by the
;; Eclipse Public License 2.0 (https://opensource.org/license/epl-2-0)
;; which can be found in the file LICENSE at the root of this distribution.
;; By using this software in any fashion, you are agreeing to be bound by
;; the terms of this license.
;; You must not remove this notice, or any other, from this software.
;;
(ns ^:no-doc datalevin.storage.metadata
  "Version timestamps for persisted store metadata."
  (:require
   [datalevin.constants :as c]
   [datalevin.interface :as i]
   [datalevin.lmdb :as lmdb]
   [datalevin.storage.access :as access]))

(defn schema-revision
  "Read the schema concurrency token, including schemas predating revisions."
  ^long [lmdb]
  (long (or (i/get-value lmdb c/meta :schema-revision :attr :long) 0)))

(defn store-counters [store max-eid max-tx]
  {:max-eid max-eid
   :max-tx max-tx
   :last-modified (i/last-modified store)
   :schema-revision (schema-revision (access/store-lmdb store))})

(defn schema-revision-tx
  "Advance the schema token in the caller's serialized metadata transaction."
  [lmdb]
  (lmdb/kv-tx :put c/meta :schema-revision (inc (schema-revision lmdb)) :attr
              :long))

(defn next-last-modified
  "Advance the metadata version even within one millisecond or after clock
  rollback. Call while serializing the mutation with the LMDB write lock."
  ^long [lmdb]
  (max (inc (long (or (i/get-value lmdb c/meta :last-modified :attr :long) 0)))
       (System/currentTimeMillis)))

(defn commit-time
  "Auto-created attributes can advance the schema version during preparation.
  A supplied commit time must respect that newer timestamp."
  ^long [store supplied-ms]
  (max (long (or supplied-ms (System/currentTimeMillis)))
       (long (access/observed-state-sync-ms store))))

(defn reserve-group-tx!
  "Reserve a logical transaction without flushing a group's pending rows."
  [store ^longs metadata]
  (let [modified-ms (commit-time store nil)]
    (aset metadata 0 (long (i/advance-max-tx store)))
    (aset metadata 1 modified-ms)
    modified-ms))

(defn transaction-rows
  [tx-id modified-ms]
  [(lmdb/kv-tx :put c/meta :max-tx tx-id :attr :long)
   (lmdb/kv-tx :put c/meta :last-modified modified-ms :attr :long)])

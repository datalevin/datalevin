;;
;; Copyright (c) Huahai Yang. All rights reserved.
;; The use and distribution terms for this software are covered by the
;; Eclipse Public License 2.0 (https://opensource.org/license/epl-2-0)
;; which can be found in the file LICENSE at the root of this distribution.
;; By using this software in any fashion, you are agreeing to be bound by
;; the terms of this license.
;; You must not remove this notice, or any other, from this software.
;;
(ns ^:no-doc datalevin.storage.access
  "Local store operations needed outside the concrete Store type.")

(defprotocol LocalStore
  (store-lmdb [store])
  (store-read-lock [store])
  (store-current-tx [store])
  (store-dir-key [store])
  (store-refs [store]))

(defprotocol SecondaryIndexes
  (search-engine-lookup [store])
  (vector-index-lookup [store])
  (embedding-index-lookup [store])
  (idoc-index-lookup [store])
  (embedding-provider [store domain])
  (has-embedding-indices? [store]))

(defprotocol IStateSync
  (mark-state-current! [this last-modified-ms])
  (observed-state-sync-ms [this])
  (ensure-current! [this])
  (sync-giant-id! [this]
    "Refresh the giant ID floor while holding the shared LMDB write lock.")
  (giant-id-for-write! [this]
    "Return the next giant ID, refreshing the floor on first use of a writer."))

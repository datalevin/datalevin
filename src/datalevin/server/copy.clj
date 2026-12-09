;;
;; Copyright (c) Huahai Yang. All rights reserved.
;; The use and distribution terms for this software are covered by the
;; Eclipse Public License 2.0 (https://opensource.org/license/epl-2.0)
;; which can be found in the file LICENSE at the root of this distribution.
;; By using this software in any fashion, you are agreeing to be bound by
;; the terms of this license.
;; You must not remove this notice, or any other, from this software.
;;
(ns ^:no-doc datalevin.server.copy
  "Copy helpers for large client/server data transfer."
  (:require
   [datalevin.constants :as c]
   [datalevin.binding.cpp :as cpp]
   [datalevin.interface :as i]
   [datalevin.kv :as kv]
   [datalevin.native-value :as nv]
   [datalevin.protocol :as p]
   [datalevin.server.connection :as connection]
   [datalevin.storage]
   [datalevin.util :as u :refer [raise]]
   [taoensso.timbre :as log])
  (:import
   [java.nio.channels SelectionKey SocketChannel]
   [java.nio.file Files OpenOption]
   [java.security MessageDigest]
   [java.util UUID]
   [datalevin.storage Store]
   [datalevin.interface ILMDB IStore]))

(def copy-deps-contract
  "Callbacks `datalevin.server` must inject for client/server copy."
  {:callbacks #{:write-message-fn}})

(defn cleanup-copy-tmp-dir*
  [tf]
  (u/delete-files tf))

(def ^:redef cleanup-copy-tmp-dir-fn*
  (atom cleanup-copy-tmp-dir*))

(defn cleanup-copy-tmp-dir!
  [tf]
  (@cleanup-copy-tmp-dir-fn* tf))

(defn copy-in
  "Continuously read batched data from the client"
  [_deps _server ^SelectionKey skey]
  (let [state                                (.attachment skey)
        {:keys [read-bf write-bf wire-opts]} @state
        ^SocketChannel ch                    (.channel skey)
        buffer-v                             (volatile! read-bf)
        data                                 (transient [])
        decode-error                         (volatile! nil)
        reader                               nv/*wire-reader*
        read-native                          (fn [type-name payload]
                                               (if @decode-error
                                                 (UUID/randomUUID)
                                                 (try
                                                   (reader type-name payload)
                                                   (catch Exception e
                                                     (vreset! decode-error e)
                                                     (UUID/randomUUID)))))]
    (connection/write-message skey write-bf {:type :copy-in-response} wire-opts)
    ;; The connection owner has compacted the opening request.
    ;; Any coalesced copy batches already in read-bf belong to this transfer.
    (loop []
      (connection/begin-read! skey)
      (let [msg (try
                  (binding [nv/*wire-reader* read-native]
                    (p/receive-ch! ch buffer-v wire-opts nil nil))
                  (finally
                     (vswap! state assoc :read-bf @buffer-v)
                     (connection/end-read! skey)))]
        (if (map? msg)
          (let [{:keys [type]} msg]
            (case type
              :copy-done :break
              :copy-fail (raise "Client error while loading data" {})
              (raise "Receive unexpected message while loading data"
                       {:msg msg})))
          (do
            (when-not @decode-error
              (doseq [d msg] (conj! data d)))
            (recur)))))
    ;; Drain through :copy-done before reporting a decode failure so the next
    ;; request starts at a message boundary and no partial transaction runs.
    (when-let [e @decode-error] (throw e))
    (let [txs (persistent! data)]
      (log/debug "Copied in" (count txs) "data items")
      txs)))

(defn copy-out
  "Continiously write data out to client in batches"
  ([deps ^SelectionKey skey data batch-size]
   (copy-out deps skey data batch-size nil nil))
  ([deps ^SelectionKey skey data batch-size copy-meta]
   (copy-out deps skey data batch-size copy-meta nil))
  ([deps ^SelectionKey skey data batch-size copy-meta response-meta]
   (let [state    (.attachment skey)
         response (cond-> {:type :copy-out-response}
                    (map? data)
                    (assoc :copy-result-type :map)
                    (set? data)
                    (assoc :copy-result-type :set)
                    copy-meta
                    (assoc :copy-meta copy-meta)
                    (seq response-meta)
                    (merge response-meta))]
     (connection/with-write skey
       (locking state
         ((:write-message-fn deps) skey response)
         (doseq [batch (partition batch-size batch-size nil data)]
           ((:write-message-fn deps) skey batch))
         ((:write-message-fn deps) skey {:type :copy-done})))
     (log/debug "Copied out" (count data) "data items"))))

(defn copy-file-out
  "Stream a copied LMDB file to client as raw binary chunks with checksum."
  [deps ^SelectionKey skey path copy-meta]
  (let [chunk-bytes       ^long c/+buffer-size+
        response          (cond-> {:type          :copy-out-response
                                   :copy-format   :binary-chunks
                                   :checksum-algo :sha-256
                                   :chunk-bytes   chunk-bytes}
                            copy-meta
                            (assoc :copy-meta copy-meta))
        ^MessageDigest md (MessageDigest/getInstance "SHA-256")
        chunk             (byte-array chunk-bytes)]
    (connection/with-write skey
      ((:write-message-fn deps) skey response)
      (with-open [in (Files/newInputStream path
                                           (into-array OpenOption []))]
        (loop [written-bytes 0
               chunk-count   0]
          (let [n (.read in chunk)]
            (if (neg? n)
              (let [checksum (u/hexify (.digest md))]
                ((:write-message-fn deps)
                 skey
                 {:type          :copy-done
                  :copy-format   :binary-chunks
                  :checksum-algo :sha-256
                  :checksum      checksum
                  :bytes         written-bytes
                  :chunks        chunk-count})
                (log/debug "Copied out" written-bytes "bytes in" chunk-count
                           "chunks"))
              (let [^bytes out-chunk (if (= n chunk-bytes)
                                       chunk
                                       (let [tail (byte-array n)]
                                         (System/arraycopy chunk 0 tail 0 n)
                                         tail))]
                (.update md out-chunk 0 n)
                ((:write-message-fn deps) skey [out-chunk])
                (recur (+ written-bytes n) (inc chunk-count))))))))))

(defn copy-source-kv-store
  [store]
  (cond
    (instance? Store store) (.-lmdb ^Store store)
    (instance? ILMDB store) store
    :else nil))

(defn- copy-response-watermark-lsn
  [kv-store]
  (when kv-store
    (try
      (some-> (kv/txlog-watermarks kv-store) :last-applied-lsn long)
      (catch Exception _
        nil))))

(defn copy-response-meta
  [db-name store base-meta]
  (let [store-opts        (when (instance? IStore store)
                            (i/opts store))
        kv-store          (copy-source-kv-store store)
        kv-opts           (when kv-store
                            (try
                              (i/env-opts kv-store)
                              (catch Exception _
                                nil)))
        stored-db-identity
        (when kv-store
          (try
            (i/get-value kv-store c/opts :db-identity :attr :data)
            (catch Exception _
              nil)))
        snapshot-lsn
        (when kv-store
          (try
            (long (or (i/get-value kv-store c/kv-info
                                   c/wal-snapshot-current-lsn
                                   :keyword :data)
                      0))
            (catch Exception _
              0)))
        payload-lsn
        (when kv-store
          (try
            (long (or (i/get-value kv-store c/kv-info
                                   c/wal-local-payload-lsn
                                   :keyword :data)
                      0))
            (catch Exception _
              0)))
        watermark-lsn     (copy-response-watermark-lsn kv-store)
        ;; Snapshot markers are retention floors. Only the payload marker
        ;; proves how far the copied LMDB is queryable without replay.
        payload-floor-lsn (when (some? payload-lsn)
                            (long payload-lsn))
        db-identity       (or (:db-identity store-opts)
                              (:db-identity kv-opts)
                              stored-db-identity)]
    (cond-> (assoc base-meta :db-name db-name :storage-version
                   (if (:wal-writer-protocol kv-opts)
                     c/wal-writer-storage-version c/version))
      (some? db-identity)
      (assoc :db-identity db-identity)

      (some? snapshot-lsn)
      (assoc :snapshot-last-applied-lsn (long snapshot-lsn))

      (some? payload-floor-lsn)
      (assoc :payload-last-applied-lsn payload-floor-lsn)

      (some? watermark-lsn)
      (assoc :txlog-last-applied-lsn (long watermark-lsn)))))

(defn sync-copy-response-store!
  [store]
  (when-let [kv-store (copy-source-kv-store store)]
    (i/sync kv-store 1))
  store)

(def ^:private source-local-keys
  #{c/wal-marker-a c/wal-marker-b c/wal-backup-pins c/wal-replica-floors
    c/wal-snapshot-current-lsn c/wal-snapshot-previous-lsn
    :wal-backup-pins :wal-replica-floors :wal-backup-pin-floor-lsn
    :wal-replica-floor-lsn :wal-snapshot-current-lsn :wal-snapshot-previous-lsn
    :wal-snapshot-floor-lsn :wal-dir :snapshot-dir :wal-writer-protocol})

(defn- without-source-directories
  [opts]
  (cond-> (dissoc opts :wal-dir :snapshot-dir)
    (map? (:kv-opts opts)) (update :kv-opts dissoc :wal-dir :snapshot-dir)))

(defn finalize-copy!
  "Reconcile captured bytes before any normal store open. Uses existing DBIs
  without recovery, background work, index initialization, or source paths."
  [dir db-name base-meta]
  (let [raw (cpp/open-existing-raw dir)]
    (try
      (let [meta        (copy-response-meta db-name raw base-meta)
            payload     (:payload-last-applied-lsn meta)
            types       [:keyword :data]
            deletes     (for [key source-local-keys kt types]
                          [:del c/kv-info key kt])
            option-dbis (cond-> [c/kv-info]
                          (contains? (set (i/list-dbis raw)) c/opts)
                          (conj c/opts))
            option-txs
            (mapcat
              (fn [dbi]
                (mapcat
                  (fn [kt]
                    (concat
                      (for [key [:wal-dir :snapshot-dir]] [:del dbi key kt])
                      (for [key [:kv-opts :opts]
                            :let [value (i/get-value raw dbi key kt :data)]
                            :when (map? value)]
                        [:put dbi key (without-source-directories value)
                         kt :data])))
                  (distinct (if (= dbi c/opts) [:attr :keyword :data] types))))
              option-dbis)
            txs
            (cond-> (vec (concat deletes option-txs))
              (some? payload) (conj [:put c/kv-info c/wal-local-payload-lsn
                                     payload :keyword :data]))]
        (i/transact-kv raw txs)
        (i/sync raw 1)
        meta)
      (finally (i/close-kv raw)))))

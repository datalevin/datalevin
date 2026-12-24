;;
;; Copyright (c) Huahai Yang. All rights reserved.
;; The use and distribution terms for this software are covered by the
;; Eclipse Public License 2.0 (https://opensource.org/license/epl-2-0)
;; which can be found in the file LICENSE at the root of this distribution.
;; By using this software in any fashion, you are agreeing to be bound by
;; the terms of this license.
;; You must not remove this notice, or any other, from this software.
;;
(ns ^:no-doc datalevin.conn.lifecycle
  "Shared local stores and connection-owned cache references."
  (:require
   [datalevin.db :as db]
   [datalevin.db.read-cache :as cache]
   [datalevin.interface :as i]
   [datalevin.lmdb :as l]
   [datalevin.storage :as s]
   [datalevin.validate :as vld])
  (:import
   [datalevin.db DB]
   [datalevin.storage Store]))

(defonce ^:private shared-local-stores (atom {}))

(defn- update-cache-owner!
  [state owner]
  (locking owner
    ;; Watches can run out of order after concurrent atom updates. Re-read the
    ;; current value while serializing ownership so a late watch cannot restore
    ;; an earlier database's reference.
    (let [current   @state
          store     (when (instance? DB current) (.-store ^DB current))
          cache-dir (when store (i/dir store))
          previous  @owner]
      (when (not= cache-dir (:dir previous))
        (let [next-owner (when store
                           {:dir      cache-dir
                            :release! (cache/retain-cache! store)})]
          ;; Acquire the new reference before releasing the old one. Updates
          ;; within the same database keep their cache and ownership unchanged.
          (reset! owner next-owner)
          (when-let [release! (:release! previous)]
            (release!)))))))

(defn track-cache-owner!
  [state watch-key]
  (let [owner (atom nil)]
    (update-cache-owner! state owner)
    (add-watch state watch-key
               (fn [_ _ _ _] (update-cache-owner! state owner)))))

(defn- acquire-shared-local-store
  [dir-key dir schema store-opts]
  (locking shared-local-stores
    (loop []
      (if-let [{:keys [store]} (get @shared-local-stores dir-key)]
        (if (i/closed? store)
          (do
            (swap! shared-local-stores dissoc dir-key)
            (recur))
          (do
            (when schema
              (l/assert-writable! (.-lmdb ^Store store))
              (i/set-schema store schema))
            ;; A rejected schema update never acquires a reference.
            (swap! shared-local-stores update-in [dir-key :refs] inc)
            store))
        (let [store (s/open dir schema store-opts)]
          (swap! shared-local-stores assoc dir-key {:store store :refs 1})
          store)))))

(defn release-shared-local-store!
  [store]
  (if-let [dir-key (s/shared-local-store-key (i/dir store))]
    (locking shared-local-stores
      (if-let [{shared-store :store refs :refs}
               (get @shared-local-stores dir-key)]
        (if (i/closed? shared-store)
          (do
            (swap! shared-local-stores dissoc dir-key)
            :close)
          ;; Explicit transactions can publish a transferred Store wrapper.
          ;; Its original shared KV still owns this connection's reference.
          (if (or (identical? shared-store store)
                  (identical? (.-lmdb ^Store shared-store)
                              (.-lmdb ^Store store)))
            (if (> ^long refs 1)
              (do
                (swap! shared-local-stores update-in [dir-key :refs] dec)
                :detached)
              (do
                (swap! shared-local-stores dissoc dir-key)
                :close))
            :close))
        :close))
    :close))

(defn open-db
  [dir schema opts]
  {:pre [(or (nil? schema) (map? schema))]}
  (vld/validate-schema-update schema)
  (if-let [dir-key (s/shared-local-store-key dir)]
    (db/initial-db (acquire-shared-local-store dir-key dir schema opts) opts)
    (db/empty-db dir schema opts)))

;;
;; Copyright (c) Huahai Yang. All rights reserved.
;; The use and distribution terms for this software are covered by the
;; Eclipse Public License 2.0 (https://opensource.org/license/epl-2-0)
;; which can be found in the file LICENSE at the root of this distribution.
;; By using this software in any fashion, you are agreeing to be bound by
;; the terms of this license.
;; You must not remove this notice, or any other, from this software.
;;
(ns ^:no-doc datalevin.storage.registry
  "Ownership of local Store handles shared by canonical directory."
  (:require
   [datalevin.interface :as i :refer [closed?]]
   [datalevin.lmdb :as lmdb]
   [datalevin.storage.access :refer [store-dir-key store-lmdb store-refs]]))

;; Each independent open owns one handle. Connections reuse a handle, and
;; transaction transfers carry its reference count into the new Store.
(defonce ^:private shared-local-stores (atom {}))
(defonce ^:private connection-open-lock (Object.))

(defn current
  [dir-key]
  (when dir-key
    (locking shared-local-stores
      (when-let [store (get-in @shared-local-stores [dir-key :store])]
        (if (closed? store)
          (do
            (swap! shared-local-stores dissoc dir-key)
            nil)
          store)))))

(defn register!
  [store]
  (when-let [key (store-dir-key store)]
    (locking shared-local-stores
      (let [entry (get @shared-local-stores key)]
        (swap! shared-local-stores assoc key
               (-> entry
                   (assoc :store store)
                   (assoc-in [:handles (store-refs store)] store)))))))

(defn- retain-connection-store!
  [key]
  (locking shared-local-stores
    (when-let [store (get-in @shared-local-stores
                             [key :connection-store])]
      (when-not (closed? store)
        (vswap! (store-refs store) #(inc (long %)))
        store))))

(defn acquire!
  "Share the exact Store across local connections. Independent opens retain
  their own options and close independently, even for the same environment."
  [key schema open!]
  ;; Serialize first opens without holding the registry lock during I/O.
  (locking connection-open-lock
    (if-let [store (retain-connection-store! key)]
      (try
        (when schema
          (lmdb/assert-writable! (store-lmdb store))
          (i/set-schema store schema))
        store
        (catch Throwable t
          (i/close store)
          (throw t)))
      (let [store (open!)]
        (locking shared-local-stores
          (swap! shared-local-stores assoc-in [key :connection-store] store))
        store))))

(defn release!
  "Return true only when the last handle releases the environment."
  [store]
  (locking shared-local-stores
    (let [refs (store-refs store)
          key  (store-dir-key store)]
      (when (and (pos? (long @refs))
                 (zero? (long (vswap! refs #(dec (long %))))))
        (let [{:keys [handles connection-store] :as entry}
              (get @shared-local-stores key)
              owner     (get handles refs)
              remaining (dissoc handles refs)]
          (cond
            ;; An unregistered or retired handle cannot release a new open.
            (nil? owner) true
            (empty? remaining)
            (do (swap! shared-local-stores dissoc key) true)

            :else
            (do
              (swap! shared-local-stores assoc key
                     (cond-> (assoc entry :handles remaining)
                       (identical? owner connection-store)
                       (dissoc :connection-store)
                       (identical? owner (:store entry))
                       (assoc :store (first (vals remaining)))))
              false)))))))

(defn retire!
  "Remove a whole environment so its resources can be closed outside the lock."
  [key]
  (when key
    (locking shared-local-stores
      (let [store (get-in @shared-local-stores [key :store])]
        (swap! shared-local-stores dissoc key)
        store))))

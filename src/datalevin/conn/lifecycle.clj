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
   [datalevin.storage :as s]
   [datalevin.validate :as vld])
  (:import
   [datalevin.db DB]))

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

(defn open-db
  [dir schema opts]
  {:pre [(or (nil? schema) (map? schema))]}
  (vld/validate-schema-update schema)
  (if-let [dir-key (s/shared-local-store-key dir)]
    (db/initial-db (s/open-connection-store dir-key dir schema opts) opts)
    (db/empty-db dir schema opts)))

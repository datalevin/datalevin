;; Copyright (c) Huahai Yang. All rights reserved.
;; Distributed under the Eclipse Public License 2.0.
(ns ^:no-doc datalevin.query.view
  "Capture the parts of a local read view on which a plan depends.
  Stamps never retain a native reader."
  (:require
   [datalevin.db :as db]
   [datalevin.db.read-cache :as cache]
   [datalevin.interface :as i]
   [datalevin.query.snapshot :as snapshot]
   [datalevin.storage.metadata :as metadata]
   [datalevin.storage.schema :as schema])
  (:import
   [datalevin.db DB]
   [datalevin.storage Store]
   [java.lang.ref WeakReference]))

(defrecord ViewStamp [kind owner revision schema-revision cache-token])

(defn revision
  "Numeric revision for evidence requests. Pending writes have no stable ID."
  [^DB database]
  (let [store (.-store database)]
    (when (and (instance? Store store)
               (not (db/pending-tx-cache? database)))
      (snapshot/revision (.-lmdb ^Store store)))))

(defn environment
  "The shared info holder survives Store transfer. Cached plans must not
  retain an environment after close."
  [lmdb]
  (WeakReference. (i/kv-info lmdb)))

(defn same-environment? [^WeakReference owner lmdb]
  (identical? (.get owner) (i/kv-info lmdb)))

(defn schema-snapshot
  "Read schema and its stamp together for a data-independent plan."
  [^Store store]
  (let [{:keys [schema revision]} (i/schema-snapshot store)
        owner (environment (.-lmdb store))]
    {:schema schema :stamp (->ViewStamp :schema owner nil revision nil)}))

(defn bind-schema
  "Stamp a plan only if its schema matches the one read with the revision."
  [store expected]
  (let [{:keys [schema stamp]} (schema-snapshot store)]
    (when (= expected schema) stamp)))

(defn pinned
  "Bind existing measurements to the store and revision that supplied them."
  [store id]
  (when (and store
             (some? id))
    (->ViewStamp :pinned store id nil nil)))

(defn capture
  "Bind evidence to the pinned store, or an exact plan to an open reader
  and its schema. An unpinned invocation cannot share evidence."
  ([^DB database]
   (pinned (.-store database) (revision database)))
  ([lmdb rtx]
   (->ViewStamp :reader (environment lmdb) (snapshot/snapshot-id rtx)
                (schema/schema-revision-at lmdb rtx) nil)))

(defn publication
  "A scan using shared cached tuples also depends on the live cache
  generation and the latest committed transaction."
  [^Store store rtx]
  (->ViewStamp :publication store (snapshot/snapshot-id rtx) nil
               (cache/cache-token store)))

(defn schema-current?
  "Check just the schema proof for a plan that can reprice stale bounds."
  [stamp lmdb]
  (and (some? (:schema-revision stamp))
       (same-environment? (:owner stamp) lmdb)
       (= (:schema-revision stamp) (metadata/schema-revision lmdb))))

(defn current?
  "Validate evidence against a DB, a publication against a Store, or a
  schema against the LMDB handle with its execution reader pinned. Exact
  plans also require the reader that will execute them."
  ([stamp source]
   (case (:kind stamp)
     :pinned
     (and (identical? (:owner stamp) (:store source))
          (= (:revision stamp) (revision source)))
     :publication
     (and (identical? (:owner stamp) source)
          (= (:revision stamp)
             (snapshot/committed-revision (.-lmdb ^Store source)))
          (= (:cache-token stamp) (cache/cache-token source)))
     :schema (schema-current? stamp source)
     false))
  ([stamp lmdb rtx]
   (and (= :reader (:kind stamp))
        (snapshot/matches? rtx (:revision stamp))
        (schema-current? stamp lmdb))))

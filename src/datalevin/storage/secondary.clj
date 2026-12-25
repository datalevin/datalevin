;;
;; Copyright (c) Huahai Yang. All rights reserved.
;; The use and distribution terms for this software are covered by the
;; Eclipse Public License 2.0 (https://opensource.org/license/epl-2-0)
;; which can be found in the file LICENSE at the root of this distribution.
;; By using this software in any fashion, you are agreeing to be bound by
;; the terms of this license.
;; You must not remove this notice, or any other, from this software.
;;
(ns ^:no-doc datalevin.storage.secondary
  "Secondary index modes, writer views and embedding preparation."
  (:require
   [datalevin.constants :as c]
   [datalevin.datom :as d]
   [datalevin.embedding :as emb]
   [datalevin.interface :refer [rschema opts schema]]
   [datalevin.secondary-index :as si]
   [datalevin.storage.access
    :refer [embedding-index-lookup embedding-provider has-embedding-indices?]]
   [datalevin.storage.domains
    :refer [attr-index-domains ensure-embedding-vector!]]
   [datalevin.util :refer [raise]])
  (:import
   [java.util HashMap IdentityHashMap]
   [java.util.concurrent ConcurrentHashMap]
   [org.eclipse.collections.impl.list.mutable FastList]
   [datalevin.datom Datom]))

(defn search-domain-config
  [store domain]
  (let [store-opts (opts store)]
    (or (get-in store-opts [:search-domains domain])
        (when (= c/default-domain domain) (:search-opts store-opts))
        {})))

(defn embedding-domain-config
  [store domain]
  (get-in (opts store) [:embedding-domains domain]))

(defn async-embedding-domain?
  [store domain]
  (si/async-indexing? (embedding-domain-config store domain)))

(defn vector-domain-config
  [store domain]
  (or (get-in (opts store) [:vector-domains domain])
      (:vector-opts (opts store))
      {}))

(defn async-vector-domain?
  [store domain]
  (si/async-indexing? (vector-domain-config store domain)))

(defn idoc-domain-indexing-opts
  [store domain]
  (let [store-opts  (opts store)
        domain-opts (get-in store-opts [:idoc-domains domain])]
    ;; Idoc domain options merge over the defaults, including when a domain
    ;; overrides only its indexed paths and inherits the indexing mode.
    (if (contains? domain-opts :indexing-mode)
      domain-opts
      (:idoc-opts store-opts))))

(defn ^:no-doc async-idoc-domain?
  [store domain]
  (si/async-indexing? (idoc-domain-indexing-opts store domain)))

(defn- bound-index-view
  [^ConcurrentHashMap views index lmdb]
  (when-let [^objects entry (.get views index)]
    (when (identical? (aget entry 0) lmdb)
      (aget entry 1))))

(defn index-lookup
  "Use the committed domain map for reads and bind requested domains to a
  scoped writer on demand. Index operators group work by handle identity."
  [lmdb writer-indexes indices transfer]
  (if writer-indexes
    (fn [domain]
      (when-let [index (indices domain)]
        (let [^ConcurrentHashMap views
              (or @writer-indexes
                  (locking writer-indexes
                    (or @writer-indexes
                        (vreset! writer-indexes (ConcurrentHashMap.)))))]
          (or (bound-index-view views index lmdb)
              (locking views
                (or (bound-index-view views index lmdb)
                    (let [view (transfer index lmdb)]
                      (.put views index (object-array [lmdb view]))
                      view)))))))
    indices))

(defn embedding-index-by-domain
  [store domain]
  ((embedding-index-lookup store) domain))

(declare prepare-secondary-index-plan)

(defn- first-embedding-addition!
  ^Datom [embedding-attrs ^java.util.Iterator datoms]
  (loop []
    (when (.hasNext datoms)
      (let [^Datom datom (.next datoms)]
        (if (and (d/datom-added datom)
                 (string? (.-v datom))
                 (contains? embedding-attrs (.-a datom)))
          datom
          (recur))))))

(defn- collect-embedding-candidate
  ^objects [state ^Datom datom added?]
  (let [attr                (.-a datom)
        value               (.-v datom)
        ^objects state      (or state (object-array [(FastList.) nil nil]))
        ^FastList additions (aget state 0)
        ^HashMap pending    (aget state 1)]
    (if added?
      (do
        (.add additions datom)
        (when pending
          (let [key [(.-e datom) attr value]]
            (.put pending key (cons datom (.get pending key))))))
      ;; Most commits have no retractions after an addition.
      ;; Build cancellation state only at that first boundary.
      (let [key [(.-e datom) attr value]
            ^HashMap pending
            (or pending
                (let [pending (HashMap.)]
                  (doseq [^Datom addition additions]
                    (let [key [(.-e addition) (.-a addition) (.-v addition)]]
                      (.put pending key
                            (cons addition (.get pending key)))))
                  (aset state 1 pending)
                  pending))]
        (when-let [cancelled (.remove pending key)]
          (let [^IdentityHashMap skipped
                (or (aget state 2)
                    (let [skipped (IdentityHashMap.)]
                      (aset state 2 skipped)
                      skipped))]
            (doseq [addition cancelled] (.put skipped addition true))
            (.put skipped datom true)))))
    state))

(defn- embedding-candidate-state
  ^objects [embedding-attrs state ^Datom datom]
  (let [added? (d/datom-added datom)]
    (if (or state added?)
      (let [attr  (.-a datom)
            value (.-v datom)]
        (if (and (string? value)
                 (contains? embedding-attrs attr))
          (collect-embedding-candidate state datom added?)
          state))
      state)))

(defn- embedding-candidates
  "Find text additions and cancellations within one storage commit segment."
  [store datoms]
  (when-let [embedding-attrs (when (has-embedding-indices? store)
                              (:db/embedding (rschema store)))]
    (let [state
          (if (instance? java.util.Collection datoms)
            (when-not (.isEmpty ^java.util.Collection datoms)
              (let [^java.util.Iterator rows (.iterator ^java.util.Collection
                                                        datoms)]
                ;; Guard and collection share the cursor: a late first addition
                ;; must not cause a second traversal of the retraction prefix.
                (when-let [first-added (first-embedding-addition!
                                         embedding-attrs rows)]
                  (loop [state (collect-embedding-candidate nil first-added
                                                            true)]
                    (if (.hasNext rows)
                      (recur (embedding-candidate-state embedding-attrs state
                                                        (.next rows)))
                      state)))))
            ;; Streaming inputs retain their reduction protocol. An empty
            ;; state gives the same addition guard in that single traversal.
            (reduce (fn [state datom]
                      (embedding-candidate-state embedding-attrs state datom))
                    nil datoms))]
      (when state
        (let [^objects state           state
              ^IdentityHashMap skipped (aget state 2)
              ;; A bulk loader may reuse the same Datom at distinct positions.
              ;; Only cancel work when identity distinguishes its occurrences.
              repeated?
              (when skipped
                (let [seen (IdentityHashMap.)]
                  (reduce (fn [_ datom]
                            (when (and (.containsKey skipped datom)
                                       (.put seen datom true))
                              (reduced true)))
                          nil datoms)))]
          {:additions (aget state 0)
           :embedding-skips (when-not repeated? skipped)})))))

(defn prepare-embedding-plan
  ([store datoms]
   (:embedding-plan (prepare-secondary-index-plan store datoms)))
  ([store datoms ^IdentityHashMap skipped]
   ;; Ordinary commits need only attribute membership checks, even when this
   ;; store has embedding domains. Keep provider work before KV preparation.
   (when-let [embedding-attrs (when (has-embedding-indices? store)
                               (:db/embedding (rschema store)))]
     (let [schema  (schema store)
           batches (reduce
                     (fn [m ^Datom datom]
                       (let [attr  (.-a datom)
                             props (when (and (d/datom-added datom)
                                              (string? (.-v datom))
                                              (contains? embedding-attrs attr)
                                              (not (and skipped
                                                        (.containsKey
                                                          skipped datom))))
                                     (schema attr))]
                         (if-let [domains (when props
                                            (attr-index-domains
                                              attr props :embedding))]
                           (let [v (.-v datom)]
                             (reduce
                               (fn [m domain]
                                 (update m domain conj
                                         {:datom datom
                                          :text  v
                                          :attr  attr
                                          :ref   [(.-e datom) attr v]
                                          :kind  :document
                                          :domain domain}))
                               m
                               (remove #(async-embedding-domain? store %)
                                       domains)))
                           m)))
                     {}
                     datoms)]
       (when (seq batches)
         (let [plan (IdentityHashMap.)]
           (doseq [[domain items] batches
                   :let [provider (or (embedding-provider store domain)
                                      (raise "Embedding provider is not i"
                                             "nitialized"
                                               {:domain domain}))
                         dimensions
                         (get-in (embedding-domain-config store domain)
                                 [:dimensions])
                         vectors  (emb/embedding provider
                                                 (mapv #(dissoc % :datom)
                                                       items)
                                                 nil)]]
             (when-not (= (count items) (count vectors))
               (raise "Embedding provider returned the wrong number of vectors"
                        {:domain  domain
                         :items   (count items)
                         :vectors (count vectors)}))
             (doseq [[item vec-data] (map vector items vectors)]
               (let [datom      (:datom item)
                     domain-map (or (.get plan datom)
                                    (let [m (HashMap.)]
                                      (.put plan datom m)
                                      m))]
                 (.put ^HashMap domain-map domain
                       (ensure-embedding-vector! domain dimensions vec-data)))))
           plan))))))

(defn ^:no-doc prepare-secondary-index-plan
  "Plan embedding and associated fulltext work for one commit segment.
   Reports, primary writes and their validation retain every original datom."
  [store datoms]
  (when-let [{:keys [additions embedding-skips]} (embedding-candidates
                                                   store datoms)]
    {:embedding-plan (prepare-embedding-plan store additions embedding-skips)
     :embedding-skips embedding-skips}))

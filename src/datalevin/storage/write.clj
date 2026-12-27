;;
;; Copyright (c) Huahai Yang. All rights reserved.
;; The use and distribution terms for this software are covered by the
;; Eclipse Public License 2.0 (https://opensource.org/license/epl-2-0)
;; which can be found in the file LICENSE at the root of this distribution.
;; By using this software in any fashion, you are agreeing to be bound by
;; the terms of this license.
;; You must not remove this notice, or any other, from this software.
;;
(ns ^:no-doc datalevin.storage.write
  "Prepare physical datom writes, giant values and secondary-index work."
  (:require
   [clojure.string :as str]
   [datalevin.bits :as b]
   [datalevin.buffer :as bf]
   [datalevin.constants :as c]
   [datalevin.custom-datalog :as cd]
   [datalevin.datom :as d]
   [datalevin.index :as idx :refer [retrieved->v encode-giant-datom]]
   [datalevin.interface :as i
    :refer [list-range rschema max-tx opts swap-attr schema]]
   [datalevin.lmdb :as lmdb]
   [datalevin.secondary-index :as si]
   [datalevin.storage.access
    :refer [store-lmdb has-embedding-indices? giant-id-for-write!]]
   [datalevin.storage.domains :refer [attr-index-domains]]
   [datalevin.storage.indexing :as indexing]
   [datalevin.storage.metadata :as metadata]
   [datalevin.storage.secondary
    :refer [search-domain-config async-vector-domain? async-embedding-domain?
            async-idoc-domain? prepare-secondary-index-plan]]
   [datalevin.util :as u :refer [raise]]
   [datalevin.validate :as vld])
  (:import
   [java.util HashMap IdentityHashMap Objects Arrays]
   [java.nio ByteBuffer]
   [org.eclipse.collections.impl.list.mutable FastList]
   [datalevin.datom Datom]
   [datalevin.bits Retrieved Indexable EncodedGiant]))

(defn value-equal?
  [expected actual]
  ;; Decoding a giant produces new arrays, including quantized vector values.
  ;; Their identity cannot determine whether a stored datom matches a retract.
  (if (u/array? expected)
    (Objects/deepEquals expected actual)
    (d/value-equal? expected actual)))

(def ^:private ^:const ft-ds-slot 0)
(def ^:private ^:const vi-ds-slot 1)
(def ^:private ^:const em-ds-slot 2)
(def ^:private ^:const id-ds-slot 3)
;; Keep asynchronous jobs grouped by index type when assigning ordinals.
(def ^:private ^:const ft-jobs-slot 4)
(def ^:private ^:const vi-jobs-slot 5)
(def ^:private ^:const em-jobs-slot 6)
(def ^:private ^:const id-jobs-slot 7)
(def ^:private ^:const em-candidates-slot 8)
(def ^:private ^:const ft-deletes-slot 9)
(def ^:private ^:const vi-deletes-slot 10)

(deftype ^:private PendingTextOp [^Datom datom op])
(deftype ^:private GiantWrites [^HashMap ids threshold level])

(def ^:private ^:const recent-attr-slot 0)
(def ^:private ^:const recent-info-slot 1)
(def ^:const attr-infos-slot 2)
(def ^:private ^:const work-slot 3)
(def ^:private ^:const giant-writes-slot 4)

(defn- index-work! ^objects [^objects state]
  (or (aget state work-slot)
      (let [work (object-array (inc vi-deletes-slot))]
        (aset state work-slot work)
        work)))

(defn- add-index-work!
  "Allocate a transaction's secondary-index list only on its first item."
  [^objects work ^long slot item]
  (let [^FastList items (or (aget work slot)
                          (let [items (FastList.)]
                            (aset work slot items)
                            items))]
    (.add items item)))

(defn- collect-fulltext
  [store state domains text ref job-op op candidate]
  (when-not (str/blank? text)
    (doseq [domain domains]
      (let [^objects work (index-work! state)]
        (if (si/async-indexing? (search-domain-config store domain))
          (let [job {:type :fulltext :domain domain :op job-op :ref ref
                     :value text}]
            (add-index-work! work ft-jobs-slot
                             (if candidate (PendingTextOp. candidate job) job)))
          (let [op [[domain] op]]
            (add-index-work! work ft-ds-slot
                             (if candidate (PendingTextOp. candidate op) op))
            (when (identical? :delete job-op)
              (aset work ft-deletes-slot true))))))))

(defn- collect-embedding-work
  [store state domains ^Datom datom ref added? ^IdentityHashMap embedding-plan
   candidate]
  (let [^HashMap vectors (when embedding-plan (.get embedding-plan datom))]
    (doseq [domain domains]
      (if (async-embedding-domain? store domain)
        (let [job {:type :embedding :domain domain
                   :op (if added? :add :delete) :ref ref :value (.-v datom)}]
          (add-index-work! (index-work! state) em-jobs-slot
                           (if candidate (PendingTextOp. candidate job) job)))
        (let [vec-data (when vectors (.get vectors domain))]
          ;; Pending synchronous additions receive their vectors after the KV
          ;; loop has established cancellations and physical document refs.
          (when (or candidate vec-data (not added?))
            (let [op [domain (if added? [:a [ref vec-data]] [:d ref])]]
              (add-index-work! (index-work! state) em-ds-slot
                               (if candidate (PendingTextOp. candidate op)
                                 op)))))))))

(defn- collect-idoc
  [store state domain op]
  (add-index-work! (index-work! state)
                   (if (async-idoc-domain? store domain)
                     id-jobs-slot id-ds-slot)
                   [domain op]))

(defn- resolve-pending-text-op
  [^PendingTextOp pending ^IdentityHashMap plan ^IdentityHashMap skips
   embedding?]
  (let [datom (.-datom pending)
        op    (.-op pending)]
    (when-not (and skips
                   (.containsKey skips datom))
      (if (and embedding?
               (d/datom-added datom))
        (let [[domain [_ [ref]]] op
              ^HashMap vectors   (when plan (.get plan datom))]
          (when-let [vec-data (when vectors (.get vectors domain))]
            [domain [:a [ref vec-data]]]))
        op))))

(defn- finish-embedding-work!
  [store ^objects work]
  (when-let [candidates (aget work em-candidates-slot)]
    (let [{:keys [embedding-plan embedding-skips]}
          (prepare-secondary-index-plan store candidates)]
      ;; Pending entries occupy their eventual positions among other index
      ;; work, including fulltext work for unrelated attributes.
      (doseq [slot [ft-ds-slot ft-jobs-slot em-ds-slot em-jobs-slot]]
        (when-let [^FastList pending (aget work (int slot))]
          (let [resolved         (FastList. (.size pending))
                embedding?       (= slot em-ds-slot)
                recheck-deletes? (and (= slot ft-ds-slot)
                                      embedding-skips
                                      (aget work ft-deletes-slot))]
            (when recheck-deletes?
              (aset work ft-deletes-slot nil))
            (doseq [op pending]
              (when-let [op (if (instance? PendingTextOp op)
                              (resolve-pending-text-op
                                op embedding-plan embedding-skips embedding?)
                              op)]
                (when (and recheck-deletes?
                           (not (indexing/index-add? (peek op))))
                  (aset work ft-deletes-slot true))
                (.add resolved op)))
            (aset work (int slot) (when-not (.isEmpty resolved) resolved))))))))

(defn- make-write-attr-info
  [store attr value insert?]
  (let [schema (schema store)
        props  (schema attr)
        _      (when insert?
                 (vld/validate-closed-schema
                   schema (opts store) attr value))
        props  (if insert?
                 (or props (swap-attr store attr identity))
                 props)
        vt     (idx/storage-type (store-lmdb store) props)
        info   (object-array 7)]
    ;; Nonempty domain lists also serve as the enabled flags. They
    ;; share this cache's schema epoch; indexing modes remain live.
    (aset info 0 props)
    (aset info 1 vt)
    (aset info 2 (:db/aid props))
    (aset info 3 (attr-index-domains attr props :embedding))
    (aset info 4 (attr-index-domains attr props :fulltext))
    (aset info 5 (:db/noindex props))
    ;; Vector and document domains are mutually exclusive by value type.
    (case vt
      :db.type/vec  (aset info 6 (attr-index-domains attr props :vector))
      :db.type/idoc (aset info 6 (attr-index-domains attr props :idoc))
      nil)
    info))

(defn write-attr-info
  [store ^objects cache attr value insert?]
  (if-let [^HashMap infos (aget cache attr-infos-slot)]
    (or (.get infos attr)
        (let [^objects info (make-write-attr-info store attr value insert?)]
          (when (aget info 0) (.put infos attr info))
          info))
    (let [recent (aget cache recent-info-slot)]
      (if (and recent
               (= attr (aget cache recent-attr-slot)))
        recent
        (let [^objects info (make-write-attr-info store attr value insert?)]
          (when (aget info 0)
            (if recent
              (let [infos (HashMap.)]
                (.put infos (aget cache recent-attr-slot) recent)
                (.put infos attr info)
                (aset cache attr-infos-slot infos))
              (do (aset cache recent-attr-slot attr)
                  (aset cache recent-info-slot info))))
          info)))))

(defn- giant-datom-key
  [^long e a v]
  (if (bytes? v)
    [e a :datalevin.storage/bytes (ByteBuffer/wrap ^bytes v)]
    [e a v]))

(defn- insert-datom
  "Append a datom's writes and return the next giant ID."
  [store ^Datom d ^FastList txs ^objects state
   ^objects ai enforce-unique? embedding-plan embedding-work? candidate
   ^ByteBuffer avg-bf max-gt utf8-context]
  (let [attr              (.-a d)
        e                 (.-e d)
        v                 (.-v d)
        props             (aget ai 0)
        vt                (aget ai 1)
        aid               (aget ai 2)
        embedding-domains (when embedding-work? (aget ai 3))
        fulltext-domains  (when embedding-work? (aget ai 4))
        noindex?          (aget ai 5)
        encoded           (b/encode-storage-value aid v vt avg-bf utf8-context)
        giant?            (instance? EncodedGiant encoded)
        ;; Inline writes leave allocation untouched. The first giant asks
        ;; for the next ID under the shared writer lock.
        max-gt            (if (and giant?
                                   (nil? max-gt))
                            (giant-id-for-write! store)
                            max-gt)
        key               (when giant? (giant-datom-key e attr v))
        ^GiantWrites giant-writes
        (when giant? (aget state giant-writes-slot))
        ^HashMap giants   (when giant-writes (.-ids giant-writes))]
    ;; Reports can retain repeated adds after a retraction. Reuse their
    ;; logical identity instead of allocating another physical giant key.
    (if (and giants
             (not (.isEmpty giants))
             (.containsKey giants key))
      max-gt
      (let [vb           (when giant? (.-bytes ^EncodedGiant encoded))
            ^Indexable i (when giant? (b/indexable nil aid v vt max-gt vb))
            avg          (if giant? (b/indexable-bytes i avg-bf) encoded)]
        (.add txs (lmdb/datom-kv-tx
                    e avg true
                    (boolean (and enforce-unique?
                                  (:db/unique props)))
                    noindex?))
        (let [next-gt (if giant? (i/advance-max-gt store) max-gt)]
          (when giant?
            (let [^GiantWrites writes
                  (or giant-writes
                      ;; Capture the policy only when this plan emits a giant.
                      (let [writes (GiantWrites. (HashMap.)
                                                 c/*giants-zstd-threshold*
                                                 c/*giants-zstd-level*)]
                        (aset state giant-writes-slot writes)
                        writes))
                  {:keys [value vtype]}
                  (encode-giant-datom (d/datom e attr v)
                                      (when (zero? (.-f i)) vb)
                                      (.-threshold writes) (.-level writes))]
              (.put ^HashMap (.-ids writes) key max-gt)
              (.add txs (lmdb/kv-tx :put c/giants max-gt value
                                    :id vtype (when-not noindex?
                                                [:append])))))
          (when (identical? vt :db.type/vec)
            (let [ref (if giant? [:g max-gt e aid] [e aid v])
                  op  (if giant? [:g [e aid max-gt v]] [:a [e aid v]])]
              (doseq [domain (aget ai 6)]
                (if (async-vector-domain? store domain)
                  (add-index-work! (index-work! state) vi-jobs-slot
                                   {:type :vector
                                                    :domain domain
                                                    :op :add
                                                    :ref ref
                                                    :value v})
                  (add-index-work! (index-work! state) vi-ds-slot
                                   [[domain] op])))))
          (when embedding-domains
            (collect-embedding-work
              store state embedding-domains d
              (if giant? [:g max-gt e aid] [e aid v]) true embedding-plan
              candidate))
          (when (identical? vt :db.type/idoc)
            (let [domain (first (aget ai 6))
                  op     (if giant?
                           [:g [e aid max-gt v]]
                           [:a [e aid v]])
                  patch  (some-> (meta d) :idoc/patch)
                  op     (if patch (with-meta op {:idoc/patch patch}) op)]
              (collect-idoc store state domain op)))
          (when fulltext-domains
            (let [text (str v)
                  ref  (if giant? [:g max-gt e aid] [e aid text])]
              (collect-fulltext store
                                state
                                fulltext-domains
                                text
                                ref
                                :add
                                (if giant? [:g [e aid max-gt text]] [:a ref])
                                candidate)))
          next-gt)))))

(defn- delete-datom
  [store ^Datom d ^FastList txs ^objects state
   ^objects ai embedding-work? candidate
   ^ByteBuffer avg-bf utf8-context]
  (let [e                 (.-e d)
        attr              (.-a d)
        v                 (.-v d)
        vt                (aget ai 1)
        aid               (aget ai 2)
        embedding-domains (when embedding-work? (aget ai 3))
        fulltext-domains  (when embedding-work? (aget ai 4))
        noindex?          (aget ai 5)
        ^GiantWrites giant-writes
        (aget state giant-writes-slot)
        ^HashMap giants   (when giant-writes (.-ids giant-writes))
        planned?          (and giants
                               (not (.isEmpty giants)))
        candidate-key     (when (d/storage-reference d)
                            (idx/take-giant-key! (store-lmdb store) d aid))
        plan-key          (when (and candidate-key
                                     planned?)
                            (giant-datom-key e attr v))
        plan-gt           (when plan-key (.get giants plan-key))
        ;; A same-plan addition owns a newer ID even while the old row is
        ;; still visible natively. Otherwise verify the retained physical row.
        retained-key      (when (and candidate-key
                                     (not plan-gt)
                                     (i/in-list? (store-lmdb store) c/eav e
                                                 candidate-key :id :raw))
                            candidate-key)
        prefix-key        (when-not retained-key
                            (b/retraction-indexable aid v vt avg-bf))
        encoded
        (when-not (or retained-key prefix-key)
          (b/encode-storage-value aid v vt avg-bf utf8-context))
        inline-avg        (when (bytes? encoded) encoded)
        ^Indexable i
        (or prefix-key
            (when (instance? EncodedGiant encoded)
              (b/indexable nil aid v vt c/g0 (.-bytes ^EncodedGiant encoded))))
        giant?            (or retained-key (and i
                                                (b/giant? i)))
        d-eav             (or plan-key
                              (when (and giant?
                                         planned?)
                                (giant-datom-key e attr v)))
        gt-cur            (if plan-key plan-gt (when d-eav (.get giants d-eav)))
        gt-read           (when (and giant?
                                     (not retained-key))
                            (idx/take-giant-reference! (store-lmdb store) d))
        gt
        (when giant?
          (or gt-cur
              (when retained-key
                (b/avg->giant-id (ByteBuffer/wrap retained-key)))
              (when (and gt-read
                         (i/in-list?
                           (store-lmdb store) c/eav e
                           (Indexable. nil aid v (.-f i) (.-b i)
                                       gt-read)
                           :id :avg))
                gt-read)
              ;; A truncated prefix can name several different
              ;; values on the same entity. Resolve the full value.
              (some
                (fn [[_ ^Retrieved r]]
                  (let [value (retrieved->v (store-lmdb store) r)]
                    (when (value-equal? v value)
                      (.-g r))))
                (list-range
                  (store-lmdb store) c/eav [:closed e e] :id
                  [:closed i (Indexable. nil aid v (.-f i) (.-b i)
                                         c/gmax)]
                  :avg))
              (raise "Cannot retract missing giant value"
                     {:e e :a attr})))]
    (when fulltext-domains
      (let [text (str v)
            ref  (if gt [:g gt e aid] [e aid text])]
        (collect-fulltext store
                          state
                          fulltext-domains
                          text
                          ref
                          :delete
                          (if gt [:r [e aid gt]] [:d ref])
                          candidate)))
    (when embedding-domains
      (collect-embedding-work
        store state embedding-domains d (if gt [:g gt e aid] [e aid v])
        false nil candidate))
    (when (identical? vt :db.type/idoc)
      (collect-idoc store state (first (aget ai 6))
                    (if gt [:r [e aid gt v]] [:d [e aid v]])))
    (let [avg (or retained-key inline-avg
                  (b/indexable-bytes
                    (if gt (Indexable. nil aid v (.-f i) (.-b i) gt) i)
                    avg-bf))]
      (.add txs (lmdb/datom-kv-tx e avg
                                 false false noindex?))
      (when gt
        (when gt-cur (.remove giants d-eav))
        (.add txs (lmdb/kv-tx :del c/giants gt :id)))
      (when (identical? vt :db.type/vec)
        (let [ref (if gt [:g gt e aid] [e aid v])
              op  (if gt [:r [e aid gt]] [:d [e aid v]])]
          (doseq [domain (aget ai 6)]
            (let [^objects work (index-work! state)]
              (if (async-vector-domain? store domain)
                (add-index-work! work vi-jobs-slot {:type :vector
                                                   :domain domain
                                                   :op :delete
                                                   :ref ref
                                                   :value v})
                (do
                  (add-index-work! work vi-ds-slot [[domain] op])
                  (aset work vi-deletes-slot true))))))))))

(defn prepare
  "Encode datoms and secondary work for one commit. A group supplies its
  reusable attribute table and deferred metadata pair. Standalone writes
  append metadata to the same list as their index updates."
  [store datoms encoded embedding-plan enforce-unique? group-cache
   ^longs metadata
   {:keys [extra-kv-txs extra-kv-txs-fn last-modified-ms
           ^IdentityHashMap embedding-skips coalesce-fulltext?]}]
  ;; Datom operations lead the batch so LMDB can select the primitive-EID
  ;; executor once; generic giant, job, and metadata operations follow.
  (let [store-schema    (schema store)
        ;; Custom descriptors depend on the current UDF registry and writer.
        ^objects attr-cache
        (when (and group-cache
                   (not (cd/custom-schema? store-schema)))
          group-cache)
        ;; Encoding metadata is stable until preparation changes the schema.
        ;; Reuse it across the owned group instead of resolving each attribute
        ;; and allocating its cache again for every request.
        state           (object-array (inc giant-writes-slot))
        ^objects attr-infos
        (if attr-cache
          (if (identical? (aget attr-cache 0) store-schema)
            (aget attr-cache 1)
            (let [infos (object-array (inc attr-infos-slot))]
              (aset attr-cache 0 store-schema)
              (aset attr-cache 1 infos)
              infos))
          state)
        native-write    (when (cd/custom-schema? store-schema)
                          (lmdb/write-txn (store-lmdb store)))
        descriptor-txn  (when native-write (volatile! @native-write))
        n               (count datoms)
        ^FastList txs   (or encoded (FastList. (+ 2 n (count extra-kv-txs))))
        unindexed-txs   (when (seq (:db/noindex (rschema store))) (FastList.))
        discover?       (and (identical? ::discover-embedding embedding-plan)
                             (has-embedding-indices? store))
        embedding-plan  (when-not (identical? ::discover-embedding
                                              embedding-plan)
                          embedding-plan)
        ;; Bulk rows amortize a JDK encoder and its bounded character scratch.
        ;; The encoder itself is allocated only for a short typed text value.
        utf8-context    (when (>= n 32) (object-array 1))
        avg-bf          (when-not encoded (bf/get-array-buffer))]
    (try
      ;; Carry the next ID through the plan; only new giant rows advance it.
      (reduce
        (fn [max-gt ^Datom datom]
          ;; A custom payload can grow the map and replace the writer while
          ;; this plan is being prepared. Resolve its callbacks again before
          ;; encoding another datom against that new native transaction.
          (when (and native-write
                     (not (identical? @descriptor-txn @native-write)))
            (Arrays/fill attr-infos (int recent-attr-slot)
                         (int (inc attr-infos-slot)) nil)
            (vreset! descriptor-txn @native-write))
          (let [added?          (d/datom-added datom)
                ^objects ai     (write-attr-info store attr-infos (.-a datom)
                                                 (.-v datom)
                                                added?)
                vt              (aget ai 1)
                noindex?        (aget ai 5)
                datom-txs       (if noindex? unindexed-txs txs)
                candidate
                (when (and discover?
                           (aget ai 3)
                           (string? (.-v datom)))
                  datom)
                embedding-work? (not (and embedding-skips
                                          (.containsKey embedding-skips
                                                        datom)))]
            (when candidate (add-index-work! (index-work! state)
                                             em-candidates-slot candidate))
            (if-let [type (when (map? vt) (:custom/type vt))]
              (let [lmdb   (store-lmdb store)
                    ;; Serializer callbacks can grow the map. The collector
                    ;; refreshes this scoped writer, so retain it for the reads
                    ;; and writes that follow the callback.
                    writer (if (lmdb/writing? lmdb) lmdb
                             (lmdb/mark-write lmdb))]
                ((if added? cd/put-datom! cd/delete-datom!)
                 writer (.-e datom) (aget ai 2) type (.-v datom) noindex?)
                max-gt)
              (if added?
                (insert-datom store datom datom-txs state ai enforce-unique?
                              embedding-plan embedding-work? candidate avg-bf
                              max-gt utf8-context)
                (do (delete-datom store datom datom-txs state ai
                                  embedding-work? candidate avg-bf
                                  utf8-context)
                    max-gt)))))
        nil datoms)
      (finally
        (when avg-bf (bf/return-array-buffer avg-bf))))
    (let [^objects work
          (aget state work-slot)
          _       (when work (finish-embedding-work! store work))
          ;; Keep primitive datom operations first for native executor
          ;; selection.
          ;; Attribute IDs are disjoint, so the EAV-only writes can follow
          ;; them.
          _       (when unindexed-txs (.addAll txs ^FastList unindexed-txs))
          ft-ds   (when work (aget work ft-ds-slot))
          vi-ds   (when work (aget work vi-ds-slot))
          ft-jobs (when-let [jobs (when work (aget work ft-jobs-slot))]
                    (if coalesce-fulltext?
                      (indexing/coalesce-fulltext-operations
                        jobs :op (juxt :domain :ref))
                      jobs))
          vi-jobs (when work (aget work vi-jobs-slot))
          em-jobs (when work (aget work em-jobs-slot))
          id-jobs (when-let [ops (when work (aget work id-jobs-slot))]
                    (mapv (fn [[domain changes]]
                            {:type :idoc :domain domain :op :transact
                             ;; Carry old/new documents, including giants, and
                             ;; preserve patch hints without relying on Nippy
                             ;; metadata settings. No source lookup on replay.
                             :value (mapv (fn [[_ op]]
                                            [(with-meta op nil)
                                             (:idoc/patch (meta op))])
                                          changes)})
                          (group-by first ops)))
          ;; A commit without datoms, such as an idempotent client record,
          ;; is not a transaction and spends no ID.
          spent?  (or (pos? n) (some? encoded))
          tx-id   (cond
                    (not spent?)    (long (max-tx store))
                    enforce-unique? (inc (long (max-tx store)))
                    :else           (long (i/advance-max-tx store)))
          modified-ms
          (metadata/commit-time store last-modified-ms)]
      (when (or ft-jobs vi-jobs em-jobs id-jobs)
        (doseq [[ordinal job] (map-indexed vector
                                           (concat ft-jobs vi-jobs em-jobs
                                                   id-jobs))]
          (.add txs (si/job-tx (assoc job
                                      :tx tx-id
                                      :ordinal ordinal
                                      :created-ms modified-ms
                                      :updated-ms modified-ms)))))
      (if metadata
        (when (and spent?
                   (not enforce-unique?))
          (aset metadata 0 (long tx-id))
          (aset metadata 1 modified-ms))
        (do
          (when spent?
            (.add txs (lmdb/kv-tx :put c/meta :max-tx tx-id :attr :long)))
          (.add txs (lmdb/kv-tx :put c/meta :last-modified
                                 modified-ms
                                 :attr :long))))
      (doseq [tx extra-kv-txs]
        (.add txs tx))
      (when extra-kv-txs-fn
        (doseq [tx (extra-kv-txs-fn modified-ms)]
          (.add txs tx)))
      (cond-> {:txs txs
               :tx-id tx-id
               :spent? spent?
               :modified-ms modified-ms
               :ft-ds ft-ds
               :vi-ds vi-ds
               :em-ds (when work (aget work em-ds-slot))
               :id-ds (when work (aget work id-ds-slot))
               :secondary-index-job-count (+ (count ft-jobs) (count vi-jobs)
                                             (count em-jobs) (count id-jobs))}
        ft-ds (assoc :ft-add-only? (not (aget work ft-deletes-slot)))
        vi-ds (assoc :vi-add-only? (not (aget work vi-deletes-slot)))))))

;;
;; Copyright (c) Huahai Yang. All rights reserved.
;; The use and distribution terms for this software are covered by the
;; Eclipse Public License 2.0 (https://opensource.org/license/epl-2-0)
;; which can be found in the file LICENSE at the root of this distribution.
;; By using this software in any fashion, you are agreeing to be bound by
;; the terms of this license.
;; You must not remove this notice, or any other, from this software.
;;
(ns ^:no-doc datalevin.storage.staging
  "Stage, compact and encode ordinary datoms in a native write group."
  (:require
   [datalevin.bits :as b]
   [datalevin.buffer :as bf]
   [datalevin.constants :as c]
   [datalevin.custom-datalog :as cd]
   [datalevin.datom :as d]
   [datalevin.db.tx.plan]
   [datalevin.index :as idx]
   [datalevin.interface :refer [schema]]
   [datalevin.kv :as kv]
   [datalevin.kv.encoding]
   [datalevin.lmdb :as lmdb]
   [datalevin.storage.access :refer [store-lmdb]]
   [datalevin.storage.metadata :as metadata]
   [datalevin.util :refer [raise]])
  (:import
   [java.util HashMap LinkedHashMap HashSet Objects]
   [java.nio ByteBuffer]
   [org.eclipse.collections.impl.list.mutable FastList]
   [org.eclipse.collections.impl.set.mutable.primitive LongHashSet]
   [datalevin.datom Datom]
   [datalevin.db.tx.plan AttrInfo]
   [datalevin.kv.encoding FrozenEAV]))

(def ^:private ^:const region-store-slot 0)
(def ^:private ^:const region-datoms-slot 1)
(def ^:private ^:const region-bounds-slot 2)
(def ^:private ^:const region-kinds-slot 3)
(def ^:private ^:const region-attrs-slot 4)
(def ^:private ^:const region-schema-slot 5)
(def ^:private ^:const frozen-attrs-slot 6)

(defn new-context
  "Allocate the scratch state owned by one native writing group."
  []
  (let [context (object-array (inc frozen-attrs-slot))]
    (aset context region-datoms-slot (FastList.))
    context))

(defn- buffered-datom-value?
  [value]
  ;; Mutable values and giants retain their eager encoding/native lookup scope.
  ;; A bounded string also bounds its UTF-8 encoding below the native key limit.
  (or (instance? Long value) (instance? Integer value)
      (instance? Double value) (instance? Float value)
      (instance? Boolean value) (instance? java.util.UUID value)
      (and (string? value)
           (<= (count value) 100))
      (and (keyword? value)
           (<= (count (str value)) 100))))

(defn- buffered-tuple-value?
  [value types]
  ;; Attribute preflight has checked the component types. Bound the components
  ;; and the complete tuple before deferring native encoding.
  (and (vector? types)
       (vector? value)
       (<= 1 (count value) 8)
       (loop [idx  0
              size 3]
         (if (< idx (count value))
           (let [v     (nth value idx)
                 bytes (cond
                         (nil? v) 0
                         (string? v) (when (<= (count v) 48) (* 4 (count v)))
                         (keyword? v) (let [n (count (str v))]
                                        (when (<= n 48) (* 4 n)))
                         (buffered-datom-value? v) 16)]
             (and bytes
                  (<= (+ size 3 (long bytes)) c/+val-bytes-wo-hdr+)
                  (recur (inc idx) (+ size 3 (long bytes)))))
           true))
       (b/valid-data? value types)))

(defn- group-storage-attr-info
  [store-schema attr]
  (let [props (store-schema attr)]
    ;; The physical table belongs to the group, not to any compiler request.
    (object-array [(:db/aid props) (idx/value-type props) (:db/noindex props)
                   props])))

(defn seed-storage-attributes!
  [^HashMap attrs store-schema captured-schema ^HashMap bindings]
  (when (identical? store-schema captured-schema)
    (doseq [^java.util.Map$Entry entry (.entrySet bindings)]
      (let [attr (.getKey entry)
            info (.getValue entry)]
        (when (and (instance? AttrInfo info)
                   (.-ordinary? ^AttrInfo info)
                   (not (.containsKey attrs attr)))
          (let [^AttrInfo info info
                props          (.-props info)]
            (.put attrs attr
                  (object-array [(:db/aid props) (.-storage-type info)
                                 (:db/noindex props) props]))))))))

(defn group-storage-attr-info!
  [^HashMap attrs store-schema attr]
  (or (.get attrs attr)
      (let [info (group-storage-attr-info store-schema attr)]
        (.put attrs attr info)
        info)))

(defn group-storage-attrs!
  "Give each region a mutable table. Reuse read-only entries until schema
  identity changes, then resolve the known attributes against the new schema."
  ^HashMap [^objects context store-schema]
  (let [attrs        (aget context region-attrs-slot)
        previous     (aget context region-schema-slot)
        same-schema? (identical? store-schema previous)]
    (if (and attrs
             same-schema?)
      attrs
      (let [^HashMap seed (or attrs (aget context frozen-attrs-slot))
            updated       (HashMap.)]
        (when seed
          (if same-schema?
            (.putAll updated seed)
            (doseq [attr (.keySet seed)]
              (.put updated attr (group-storage-attr-info store-schema attr)))))
        (aset context region-attrs-slot updated)
        (aset context region-schema-slot store-schema)
        (aset context frozen-attrs-slot nil)
        updated))))

(defn seed!
  [^objects context store-schema captured-schema bindings]
  (when (or (nil? (aget context region-attrs-slot))
            (not (identical? store-schema (aget context region-schema-slot))))
    (seed-storage-attributes! (group-storage-attrs! context store-schema)
                              store-schema captured-schema bindings)))

(defn- stageable-attr?
  [^objects info]
  (let [props (aget info 3)
        vt    (aget info 1)]
    (and (aget info 0)
         (not (:db/fulltext props))
         (not (:db/embedding props))
         (if (identical? :db.type/tuple (:db/valueType props))
           (and (vector? vt)
                (<= 1 (count vt) 8)
                (every? #{:db.type/long :db.type/ref :db.type/double
                          :db.type/float
                          :db.type/boolean :db.type/uuid :db.type/string
                          :db.type/keyword}
                        vt))
           (not (#{:db.type/vec :db.type/idoc :db.type/bytes :db.type/instant
                   :db.type/bigint :db.type/bigdec :db.type/symbol} vt))))))

(defn- storage-layout
  "Precheck the distinct attributes of a report before touching its values.
  Ordered E/A runs need no membership set; disjoint EIDs need no pair checks."
  [datoms ^HashMap attrs store-schema independent?]
  (let [checked (HashSet.)]
    (loop [i          (dec (count datoms))
           next-datom nil
           kinds      0
           low        Long/MAX_VALUE
           high       Long/MIN_VALUE
           order      :distinct]
      (if (neg? i)
        [(cond (or independent? (identical? order :distinct)) :independent
               (not (== kinds 3)) :single-kind
               :else order)
         (long-array [low high kinds])]
        (let [^Datom datom (nth datoms i)
              a            (.-a datom)
              e            (.-e datom)
              ^Datom later next-datom
              same-attr?   (and later
                                (= a (.-a later)))]
          (when (or same-attr? (not (.add checked a))
                    (stageable-attr? (group-storage-attr-info!
                                       attrs store-schema a)))
            (recur (dec i) datom
                   (bit-or kinds (if (d/datom-added datom) 1 2))
                   (min low e) (max high e)
                   (cond (or independent? (identical? order :unordered))
                     :unordered
                         (or (nil? later) (< e (.-e later))) order
                         (and (== e (.-e later))
                              same-attr?) :ordered
                         :else :unordered))))))))

(defn- independent-storage-run?
  "An E/A may occur once or as an adjacent retract/add of different physical
  values. Unordered runs also have to be distinct from every previous run."
  [^LongHashSet seen ^Datom previous ^Datom datom]
  (let [e (.-e datom)
        a (.-a datom)]
    (if (and previous
             (== e (.-e previous))
             (= a (.-a previous)))
      (and (not (d/datom-added previous))
           (d/datom-added datom)
           (not (Objects/equals (.-v previous) (.-v datom))))
      (or (nil? seen)
          (.add seen (bit-xor e (bit-shift-left (long (hash a)) 32)))))))

(defn- stageable-datom?
  [^Datom datom ^HashMap attrs store-schema ^HashSet stream-attrs]
  (let [a (.-a datom)
        v (.-v datom)]
    (and (or (nil? stream-attrs) (not (.add stream-attrs a))
             (stageable-attr? (group-storage-attr-info! attrs store-schema a)))
         (or (buffered-datom-value? v)
             (and (vector? v)
                  (let [^objects info (.get attrs a)]
                    (buffered-tuple-value? v (aget info 1))))))))

(defn stage-storage-request
  [datoms ^HashMap attrs store-schema independent?]
  (let [t             (class datoms)
        materialized? (or (identical? t clojure.lang.PersistentVector)
                          (and (identical?
                                 t clojure.lang.APersistentVector$SubVector)
                               (identical?
                                 clojure.lang.PersistentVector
                                 (class
                                   (.-v
                                     ^clojure.lang.APersistentVector$SubVector
                                     datoms)))))]
    (when-let [[mode ^longs summary]
               (if materialized?
                 (storage-layout datoms attrs store-schema independent?)
                 [(if independent? :independent :unordered)
                  (long-array [Long/MAX_VALUE Long/MIN_VALUE 0])])]
      (let [n            (int (if materialized? (count datoms) 0))
            staged       (FastList. n)
            stream-attrs (when-not materialized? (HashSet.))
            seen         (when (identical? mode :unordered) (LongHashSet. n))
            proven?      (identical? mode :independent)
            safe?
            (reduce
              (fn [safe? ^Datom datom]
                (if (stageable-datom? datom attrs store-schema
                                      stream-attrs)
                  (let [safe? (and safe?
                                   (or proven?
                                       (independent-storage-run?
                                         seen (.getLast staged) datom)))]
                    ;; One-shot sources have no layout preflight. Read
                    ;; their metadata and values at the same demand point.
                    (when-not materialized?
                      (let [e (.-e datom)]
                        (aset summary 0 (min (aget summary 0) e))
                        (aset summary 1 (max (aget summary 1) e))
                        (aset summary 2 (bit-or (aget summary 2)
                                                (if (d/datom-added datom)
                                                  1 2)))))
                    (.add staged datom)
                    safe?)
                  (reduced nil)))
              (not (identical? mode :single-kind)) datoms)]
        (when (some? safe?)
          [staged (aget summary 2) (when safe? summary)])))))

(defn- merge-storage-bounds
  "Two local independence proofs compose when their entity ranges are disjoint."
  [^longs prefix ^longs request]
  (when (and prefix
             request
             (or (< (aget prefix 1) (aget request 0))
                 (< (aget request 1) (aget prefix 0))))
    (aset request 0 (min (aget prefix 0) (aget request 0)))
    (aset request 1 (max (aget prefix 1) (aget request 1)))
    request))

(defn stage!
  "Reserve metadata only after the full request passes staging checks."
  [store datoms independent? ^objects context metadata]
  (let [native       (kv/raw-lmdb (store-lmdb store))
        store-schema (schema store)]
    (when (and (:datalog-prepare? (lmdb/request-context native))
               (not lmdb/*raw-kv?*)
               (not c/*ordered-datom-writes?*)
               (not (cd/custom-schema? store-schema)))
      (when-let [[^FastList request kinds bounds]
                 (stage-storage-request datoms
                                        (group-storage-attrs! context
                                                              store-schema)
                                        store-schema independent?)]
        ;; Consuming a one-shot source can invoke caller code under the writer.
        (when (identical? store-schema (schema store))
          (let [modified-ms (metadata/reserve-group-tx! store metadata)]
            (when-not (.isEmpty request)
              (let [^FastList pending (aget context region-datoms-slot)
                    first?            (.isEmpty pending)
                    prior             (aget context region-kinds-slot)
                    prefix            (aget context region-bounds-slot)]
                (.addAll pending request)
                (aset context region-store-slot store)
                (aset context region-kinds-slot
                      (Long/valueOf (bit-or (long (or prior 0))
                                            (long kinds))))
                (aset context region-bounds-slot
                      (if first?
                        bounds
                        (merge-storage-bounds prefix bounds))))
              ((lmdb/storage-staged native)))
            modified-ms))))))

(deftype ^:private StorageDatomKey [^Datom datom]
  Object
  (hashCode [_] (.hashCode datom))
  (equals [_ other]
    (and (instance? StorageDatomKey other)
         (let [^Datom that (.-datom ^StorageDatomKey other)]
           (and (== (.-e datom) (.-e that))
                (= (.-a datom) (.-a that))
                ;; Datom equality uses numeric equivalence. Storage must also
                ;; distinguish signed zero and serialized numeric classes.
                (Objects/equals (.-v datom) (.-v that)))))))

(defn compact-group-storage-datoms
  "Apply exact E/A/V compaction when staging could not rule out cancellation."
  [^FastList datoms ^long kinds independent-bounds]
  (if (or (not (== kinds 3)) independent-bounds)
    datoms
    (let [changes   (LinkedHashMap.)
          compacted (FastList.)]
      (doseq [^Datom datom datoms]
        ;; LinkedHashMap retains the first key and the last value. Resolved
        ;; changes establish the initial presence from their first operation.
        (.put changes (StorageDatomKey. datom) datom))
      (doseq [^java.util.Map$Entry entry (.entrySet changes)]
        (let [^StorageDatomKey key (.getKey entry)
              ^Datom last-datom    (.getValue entry)]
          (when (= (d/datom-added (.-datom key)) (d/datom-added last-datom))
            (.add compacted last-datom))))
      compacted)))

(defn- group-storage-byte-estimate
  "Decide the >4096 scheduling threshold with at most 128 datoms inspected."
  ^long [^FastList datoms]
  (if (> (.size datoms) 128)
    ;; Every row contributes at least 32 bytes to the scheduling estimate.
    4097
    (long
      (reduce (fn [total ^Datom datom]
                (let [v     (.-v datom)
                      total (+ (long total) 32
                               (long (cond
                                       (string? v) (* 4 (count v))
                                       (vector? v) (* 2 c/+val-bytes-wo-hdr+)
                                       :else 0)))]
                  (if (> total 4096) (reduced 4097) total)))
              0 datoms))))

(defn ^:no-doc encode-group-storage-datoms
  "Encode ordinary frozen datoms using immutable schema metadata only.
  The caller has checked grouping eligibility. Only the embedded writer
  can consume compact EAV rows directly in both WAL and native passes."
  ([store-schema datoms] (encode-group-storage-datoms store-schema datoms nil))
  ([store-schema datoms attrs]
   (encode-group-storage-datoms store-schema datoms attrs false))
  ([store-schema datoms ^HashMap attrs compact-eav?]
   (let [n                  (count datoms)
         it                 (clojure.lang.RT/iter datoms)
         txs                (FastList. n)
         unindexed          (FastList.)
         utf8-context       (when (>= n 32) (object-array 1))
         ^ByteBuffer buffer (bf/get-array-buffer)]
     (try
       (while (.hasNext it)
         (let [^Datom datom (.next it)
               ^objects info
               (when attrs (.get attrs (.-a datom)))
               props   (when-not info (store-schema (.-a datom)))
               aid     (if info (aget info 0) (:db/aid props))
               vt      (if info (aget info 1) (idx/value-type props))
               noindex?
               (if info (aget info 2) (:db/noindex props))
               avg     (b/encode-storage-value aid (.-v datom) vt buffer
                                               utf8-context)]
           ;; Staging excludes giants. A detached encoder cannot allocate
           ;; an ID for an add or look up the stored ID for a retraction.
           (when-not (bytes? avg)
             (raise "Giant value reached grouped storage encoding"
                    {:error :storage/group-giant :e (.-e datom) :aid aid}))
           (let [added? (d/datom-added datom)
                 row    (if (and noindex?
                                 compact-eav?)
                          (FrozenEAV. (.-e datom) avg added?)
                          (lmdb/datom-kv-tx (.-e datom) avg added? false
                                            noindex?))]
             (.add ^FastList (if noindex? unindexed txs) row))))
       (.addAll txs ^FastList unindexed)
       txs
       (finally (bf/return-array-buffer buffer))))))

(defn- frozen-storage-plan
  [store-schema ^FastList compacted attrs compact-eav?]
  {:row-count (.size compacted)
   ;; The byte estimate only determines scheduling.
   :native-tail-bytes (group-storage-byte-estimate compacted)
   :encode (fn []
             (encode-group-storage-datoms store-schema compacted attrs
                                          compact-eav?))})

(defn detach!
  "Reset the pending region only after encoding or freezing succeeds."
  [^objects context lmdb mode compact-eav? store-schema-fn]
  (let [^FastList datoms (aget context region-datoms-slot)]
    (when-not (.isEmpty datoms)
      (let [store-schema (store-schema-fn (aget context region-store-slot) lmdb)
            attrs        (group-storage-attrs! context store-schema)
            kinds        (long (aget context region-kinds-slot))
            bounds       (aget context region-bounds-slot)
            compacted    (compact-group-storage-datoms datoms kinds bounds)
            result
            (case mode
              :eager
              (let [rows (encode-group-storage-datoms
                           store-schema compacted attrs)]
                (.clear datoms)
                rows)

              :freeze
              (let [plan (frozen-storage-plan
                           store-schema compacted attrs compact-eav?)]
                ;; Only a frozen plan can still read the list and table.
                (aset context region-datoms-slot (FastList. 0))
                (aset context region-attrs-slot nil)
                (aset context frozen-attrs-slot attrs)
                plan))]
        (aset context region-store-slot nil)
        (aset context region-bounds-slot nil)
        (aset context region-kinds-slot nil)
        result))))

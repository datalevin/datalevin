;;
;; Copyright (c) Huahai Yang. All rights reserved.
;; The use and distribution terms for this software are covered by the
;; Eclipse Public License 2.0 (https://opensource.org/license/epl-2-0)
;; which can be found in the file LICENSE at the root of this distribution.
;; By using this software in any fashion, you are agreeing to be bound by
;; the terms of this license.
;; You must not remove this notice, or any other, from this software.
;;
(ns ^:no-doc datalevin.storage.read
  "Scalar readers, adjacency maps and tuple projections over local indexes."
  (:require
   [datalevin.binding.cpp :as cpp]
   [datalevin.bits :as b]
   [datalevin.constants :as c]
   [datalevin.custom-datalog :as cd]
   [datalevin.datom :as d]
   [datalevin.index :as idx :refer [index->k index->v retrieved->v]]
   [datalevin.interface :as i
    :refer [list-range get-list list-range-keep attrs schema]]
   [datalevin.kv :as kv]
   [datalevin.lmdb :as lmdb]
   [datalevin.storage.access :refer [store-lmdb]]
   [datalevin.storage.scan :as scans
    :refer [av-entities ave-tuples-scan* retrieved->attr]]
   [datalevin.timeout :as timeout])
  (:import
   [java.util Collection]
   [datalevin.utl QueryKey]
   [java.nio ByteBuffer]
   [org.eclipse.collections.impl.list.mutable FastList]
   [org.eclipse.collections.impl.list.mutable.primitive LongArrayList]
   [org.eclipse.collections.impl.map.mutable.primitive LongObjectHashMap]
   [datalevin.bits Retrieved]))

(defn eav-range
  "Build inclusive entity and attribute-value bounds for an EAV scan."
  ([lmdb schema]
   (eav-range lmdb schema (d/datom c/e0 nil nil) (d/datom c/emax nil nil)))
  ([lmdb schema low high]
   [[:closed (index->k :eav lmdb schema low false)
     (index->k :eav lmdb schema high true)]
    [:closed (index->v :eav lmdb schema low false)
     (index->v :eav lmdb schema high true)]]))

(defn ^:no-doc ea-first-v-reader
  "Prepare repeated scalar reads inside the currently owned native writer.
  Return nil outside an owned writer. Callers must establish that attributes
  use built-in scalar types. The reader must not escape or cross a callback."
  ([store] (ea-first-v-reader store idx/avg-buffer->v))
  ([store decode]
   (let [lmdb   (store-lmdb store)
         native (kv/raw-lmdb lmdb)
         schema (schema store)]
     (when (and (lmdb/writing? native)
                (Thread/holdsLock (lmdb/write-txn native)))
       (let [read (cpp/resolution-value-reader native lmdb decode)]
         (fn [e a] (read e (:db/aid (schema a)))))))))

(defn ^:no-doc ref-attr-adjacency
  "Scan a ref-valued AVE attribute directly into a primitive adjacency map.
   `bound-side` selects whether entity IDs or ref values are map keys."
  [store attr bound-side]
  (let [props       ((schema store) attr)
        capacity    (int (min (long Integer/MAX_VALUE)
                              (max 16 (long (i/cardinality store attr)))))
        adjacency   (LongObjectHashMap. capacity)
        entity-key? (= bound-side :e)]
    (when props
      (let [lmdb (store-lmdb store)
            aid  (:db/aid props)
            vt   (idx/storage-type lmdb props)]
        (ave-tuples-scan*
          lmdb aid vt [[[:closed c/v0] [:closed c/vmax]]] nil
          (fn [kv]
            (let [entity (long (.getLong ^ByteBuffer (lmdb/v kv) 0))
                  value  (long (idx/avg-buffer->v lmdb (lmdb/k kv)))
                  k      (if entity-key? entity value)
                  v      (if entity-key? value entity)
                  values ^LongArrayList (.get adjacency k)]
              (if values
                (.add values v)
                (let [values (LongArrayList.)]
                  (.add values v)
                  (.put adjacency k values))))))))
    adjacency))

(defn ea-tuples
  [store e a]
  (cd/with-snapshot (store-lmdb store)
    (let [lmdb    (store-lmdb store)
          [kr vr] (eav-range lmdb (schema store)
                             (d/datom e a c/v0) (d/datom e a c/vmax))
          coll    (list-range lmdb c/eav kr :id vr :avg)
          size    (.size ^Collection coll)
          res     (FastList. size)]
      (doseq [[_ r] coll]
        (.add res (object-array [(retrieved->v lmdb r)])))
      res)))

(defn ev-tuples
  [store e v]
  (let [lmdb    (store-lmdb store)
        attrs   (attrs store)
        bound   (d/datom e nil nil)
        [kr vr] (eav-range lmdb (schema store) bound bound)
        pred    (fn [kv]
                  (let [^ByteBuffer vb (lmdb/v kv)
                        ^Retrieved r   (b/read-buffer vb :avg)
                        rv             (retrieved->v lmdb r)]
                    (when ((scans/vpred rv) v) (attrs (.-a r)))))
        coll    (list-range-keep lmdb c/eav pred kr :id vr :avg)
        size    (.size ^Collection coll)
        res     (FastList. size)]
    (doseq [attr coll] (.add res (object-array [attr])))
    res))

(defn e-tuples
  [store e]
  (cd/with-snapshot (store-lmdb store)
    (let [lmdb  (store-lmdb store)
          attrs (attrs store)
          coll  (get-list lmdb c/eav e :id :avg)
          size  (.size ^Collection coll)
          res   (FastList. size)]
      (doseq [^Retrieved r coll]
        (.add res (object-array [(attrs (.-a r)) (retrieved->v lmdb r)])))
      res)))

(defn av-tuples
  [store a v]
  (let [lmdb   (store-lmdb store)
        schema (schema store)
        vt     (idx/storage-type lmdb (schema a))
        coll   (if (scans/content-scan? vt v)
                 (scans/content-entities lmdb (:db/aid (schema a)) v
                                          #(QueryKey/equiv %1 %2))
                 (av-entities lmdb schema a v))
        size   (.size ^Collection coll)
        res    (FastList. size)]
    (doseq [e coll] (.add res (object-array [e])))
    res))

(defn a-tuples
  [store a]
  (i/ave-tuples-list store a [[[:closed c/v0] [:closed c/vmax]]] nil true))

(defn v-tuples
  [store v]
  (let [lmdb     (store-lmdb store)
        attrs    (attrs store)
        [kr vr]  (eav-range lmdb (schema store))
        deadline timeout/*deadline*
        seen     (long-array 1)
        res      (FastList.)]
    ;; Count visited rows, including misses. Stop the cursor before raising
    ;; a query timeout so the KV layer does not wrap it as a read failure.
    (i/visit-list-range
      lmdb c/eav
      (fn [kv]
        (when deadline (aset seen 0 (inc (aget seen 0))))
        (if (and deadline
                 (timeout/check-every! (aget seen 0)
                   (zero? (long (timeout/time-left deadline)))))
          :datalevin/terminate-visit
          (let [^Retrieved r (b/read-buffer (lmdb/v kv) :avg)]
            (when ((scans/vpred (retrieved->v lmdb r)) v)
              (.add res (object-array [(b/read-buffer (lmdb/k kv) :id)
                                       (attrs (.-a r))]))))))
      kr :id vr :avg true)
    (timeout/assert-time-left deadline)
    res))

(defn all-tuples
  [store]
  (cd/with-snapshot (store-lmdb store)
    (let [lmdb    (store-lmdb store)
          attrs   (attrs store)
          [kr vr] (eav-range lmdb (schema store))
          coll    (list-range lmdb c/eav kr :id vr :avg)
          size    (.size ^Collection coll)
          res     (FastList. size)]
      (doseq [[e r] coll]
        (.add res (object-array [e
                                 (retrieved->attr attrs r)
                                 (retrieved->v lmdb r)])))
      res)))

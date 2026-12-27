;;
;; Copyright (c) Huahai Yang. All rights reserved.
;; The use and distribution terms for this software are covered by the
;; Eclipse Public License 2.0 (https://opensource.org/license/epl-2-0)
;; which can be found in the file LICENSE at the root of this distribution.
;; By using this software in any fashion, you are agreeing to be bound by
;; the terms of this license.
;; You must not remove this notice, or any other, from this software.
;;
(ns ^:no-doc datalevin.storage.projection
  "Encode entity and tuple projections directly from EAV buffers."
  (:require
   [datalevin.bits :as b]
   [datalevin.constants :as c]
   [datalevin.custom-datalog :as cd]
   [datalevin.datom :as d]
   [datalevin.index :as idx :refer [value-type]]
   [datalevin.interface :as i]
   [datalevin.lmdb :as lmdb]
   [datalevin.pull-wire :as wire]
   [datalevin.read-encode :as enc]
   [datalevin.scan :as scan]
   [datalevin.storage.access :refer [store-lmdb]]
   [datalevin.storage.entity :as entity]
   [datalevin.util :refer [raise]])
  (:import
   [java.nio ByteBuffer]
   [java.lang AutoCloseable]))

(defn- write-giant-value!
  [lmdb rtx giant-id out]
  (let [dbi (i/get-dbi lmdb c/giants false)]
    (lmdb/put-read-key dbi rtx giant-id :id)
    (if-let [buffer (lmdb/get-kv dbi rtx)]
      (enc/write-value!
        out (d/datom-v (idx/decode-giant-datom (b/get-bytes buffer))))
      (raise "Missing giant value" {:giant-id giant-id}))))

(defn write-entity!
  "Write a plain scalar projection from EAV into Nippy under one read snapshot.
  Attribute keys are pre-encoded Nippy keywords. No borrowed values escape;
  giant values use their existing decoder in the same snapshot."
  ([store out eid keys aids id?]
   (write-entity! store out eid keys aids id? nil))
  ([store ^ByteBuffer out eid ^objects keys ^longs aids id? writer]
   (let [lmdb  (store-lmdb store)
         n     (alength aids)
         start (if writer (wire/start! writer out) (enc/start-map! out))]
     (when id?
       (when-not writer (enc/write-value! out :db/id))
       (enc/write-value! out eid))
     (if (zero? n)
       (if writer (wire/finish! writer out start (if id? 1 0))
           (enc/finish-map! out start (if id? 1 0)))
       (scan/scan lmdb c/eav
         (with-open [^AutoCloseable iter
                     (lmdb/val-iterator (lmdb/iterate-list-val-full
                                          dbi rtx cur))]
           (loop [index 0
                  next? (lmdb/seek-key iter eid :id)
                  count (long (if id? 1 0))]
             (if (and next?
                      (< index n))
               (let [^ByteBuffer value (lmdb/next-val iter)
                     aid               (b/avg->aid value)
                     index
                     (entity/advance-aid-index aids index n aid)
                     match?            (and (< index n)
                                            (= aid (aget aids index)))]
                 (when match?
                   (when-not writer (.put out ^bytes (aget keys index)))
                   (let [giant-id (b/avg->giant-id value)]
                     (if (= giant-id c/normal)
                       (enc/write-avg! out value)
                       (write-giant-value! lmdb rtx giant-id out))))
                 (recur (if match? (inc index) index)
                        (lmdb/has-next-val iter)
                        (long (if match?
                                (if writer
                                  (bit-set count (+ index (if id? 1 0)))
                                    (inc count))
                                count))))
               (if writer (wire/finish! writer out start count)
                   (enc/finish-map! out start count)))))
         ;; Preserve Nippy's overflow exception for transport growth/retry.
         #_{:clj-kondo/ignore [:type-mismatch]}
         ; scan's lint hook binds e to nil
         (throw e))))))

(defn tuple-field-buffers
  [iter eid ^longs aids]
  (let [n      (alength aids)
        values (object-array n)]
    (loop [index 0
           next? (lmdb/seek-key iter eid :id)]
      (cond
        (= index n) values
        (not next?) nil
        :else
        (let [^ByteBuffer value (lmdb/next-val iter)
              aid               (b/avg->aid value)
              target            (aget aids index)]
          (cond
            (> aid target) nil
            (= aid target)
            (do
              ;; Cursor and decompression buffers can be reused on the next
              ;; move. Own the bytes until all required fields are present.
              (aset values index (ByteBuffer/wrap (b/get-bytes value)))
              (recur (inc index) (and (< (inc index) n)
                                      (lmdb/has-next-val iter))))
            :else (recur index (lmdb/has-next-val iter))))))))

(defn- write-tuple!
  [store ^ByteBuffer out eid ^longs aids ^ints field-indexes]
  (let [lmdb (store-lmdb store)
        n    (alength field-indexes)]
    (scan/scan lmdb c/eav
      (with-open [^AutoCloseable iter
                  (lmdb/val-iterator (lmdb/iterate-list-val-full dbi rtx cur))]
        ;; Gather required fields in one forward EAV pass, then encode in find
        ;; order. Emit nothing until the row is complete: discarding a partial
        ;; tuple could invalidate the enclosing Nippy cache's references.
        (if-let [^objects values (tuple-field-buffers iter eid aids)]
          (do
            (enc/start-tuple! out n)
            (dotimes [index n]
              (let [value    (aget values (aget field-indexes index))
                    giant-id (b/avg->giant-id value)]
                (if (= giant-id c/normal)
                  (enc/write-avg! out value)
                  (write-giant-value! lmdb rtx giant-id out)))))
          (enc/write-value! out nil)))
      #_{:clj-kondo/ignore [:type-mismatch]}
      (throw e))))

(defn- encodable-fields?
  [schema attributes]
  (and (< (count attributes) (long c/+wire-datom-batch-size+))
       (every? #(let [props (schema %)]
                  (and (:db/aid props)
                       (not= :db.cardinality/many (:db/cardinality props))
                       (not (cd/custom-type? (value-type props)))))
               attributes)))

(defn prepare-tuple-writer
  "Prepare direct encoding of required scalar attributes in find order. The
  writer opens its own snapshot on every invocation, including buffer retries."
  [schema attributes]
  (when (encodable-fields? schema attributes)
    (let [find-aids     (mapv #(:db/aid (schema %)) attributes)
          aids          (long-array (sort (distinct find-aids)))
          indexes       (zipmap (seq aids) (range))
          field-indexes (int-array (map indexes find-aids))]
      (fn [store out eid] (write-tuple! store out eid aids field-indexes)))))

(defn prepare-encoded-field-reader
  "Compile a reader that returns, for each entity id in order, the required
  scalar fields as owned storage buffers in `attributes` order under one EAV
  snapshot. Returns nil when an entity lacks a field or holds a giant value, so
  the caller can fall back to the general executor. Buffers are owned copies
  and may be written after the snapshot closes."
  [schema attributes]
  (when (and (seq attributes)
             (encodable-fields? schema attributes))
    (let [aids (long-array (map #(:db/aid (schema %)) attributes))]
      (fn [store eids]
        (let [lmdb (store-lmdb store)]
          (scan/scan lmdb c/eav
            (with-open [^AutoCloseable iter
                        (lmdb/val-iterator (lmdb/iterate-list-val-full
                                             dbi rtx cur))]
              (loop [es  (seq eids)
                     out (transient [])]
                (if es
                  (when-let [^objects values
                             (tuple-field-buffers iter (long (first es)) aids)]
                    (if (some (fn [^ByteBuffer v]
                                (not= c/normal (b/avg->giant-id v)))
                              values)
                      nil
                      (recur (next es) (conj! out values))))
                  (persistent! out))))
            (throw e)))))))

;;
;; Copyright (c) Huahai Yang. All rights reserved.
;; The use and distribution terms for this software are covered by the
;; Eclipse Public License 2.0 (https://opensource.org/license/epl-2-0)
;; which can be found in the file LICENSE at the root of this distribution.
;; By using this software in any fashion, you are agreeing to be bound by
;; the terms of this license.
;; You must not remove this notice, or any other, from this software.
;;
(ns ^:no-doc datalevin.query.plan.count-bitmap
  "Count postings restricted by qualifying keys and a scalar presence bitmap."
  (:require
   [datalevin.binding.cpp :as cpp]
   [datalevin.constants :as c]
   [datalevin.db :as db]
   [datalevin.index :as idx]
   [datalevin.interface :as i]
   [datalevin.kv :as kv]
   [datalevin.lmdb :as lmdb]
   [datalevin.query.optimizer.count-bitmap :as optimizer]
   [datalevin.query.parallel :as parallel]
   [datalevin.storage.metadata :as metadata]
   [datalevin.storage.scan :as scan])
  (:import
   [datalevin.db DB]
   [datalevin.storage Store]
   [java.util List]
   [org.eclipse.collections.impl.set.mutable.primitive LongHashSet]
   [org.roaringbitmap.longlong Roaring64Bitmap]))

(def ^:private full-range [[:closed c/v0] [:closed c/vmax]])

(defn- ranges
  [lmdb {:keys [db/aid db/valueType]} ^long rows ^long partitions]
  (let [ranks (long-array
                (map #(quot (* (long %) rows) partitions) (range 1 partitions)))
        cuts  (volatile! [])]
    (scan/ave-tuples-scan*
      lmdb aid valueType [full-range] ranks
      (fn [entry]
        (vswap! cuts conj (idx/avg-buffer->v lmdb (lmdb/k entry)))))
    ;; Half-open interiors keep all duplicates of a key in one partition.
    (mapv
      (fn [[lo hi]]
        [[[:closed lo] [(if (= hi c/vmax) :closed :open) hi]]])
      (partition 2 1 (conj (into [c/v0] (distinct @cuts)) c/vmax)))))

(defn- presence-bitmap
  ^Roaring64Bitmap [^List rows]
  (let [bitmap (Roaring64Bitmap.)
        n      (long (if rows (.size rows) 0))]
    (dotimes [i n]
      (when (zero? (bit-and i 4095)) (parallel/check!))
      (.addLong bitmap (long (aget ^objects (.get rows i) 0))))
    bitmap))

(defn- qualifying-keys
  ^LongHashSet [^List roots ^List dimensions root-index dimension]
  (let [qualifying      (LongHashSet.)
        lookup          (LongHashSet.)
        root-index      (long root-index)
        dimension-index (long (:anchor-index dimension))
        key-index       (long (:index dimension))
        dn              (long (if dimensions (.size dimensions) 0))
        rn              (long (if roots (.size roots) 0))]
    (dotimes [i dn]
      (when (zero? (bit-and i 4095)) (parallel/check!))
      (.add lookup (long (aget ^objects (.get dimensions i) key-index))))
    (dotimes [i rn]
      (when (zero? (bit-and i 4095)) (parallel/check!))
      (let [^objects row (.get roots i)]
        (when (.contains lookup (long (aget row dimension-index)))
          (.add qualifying (long (aget row root-index))))))
    qualifying))

(defn- count-matches
  ^long [^LongHashSet keys ^Roaring64Bitmap presence ^List rows]
  (let [n (long (if rows (.size rows) 0))]
    (loop [i     0
           total 0]
      (if (< i n)
        (let [^objects row (.get rows i)]
          (when (zero? (bit-and i 4095)) (parallel/check!))
          (recur (inc i) (if (and (.contains keys (long (aget row 1)))
                                  (.contains presence (long (aget row 0))))
                          (inc total) total)))
        total))))

(defn- run-scans
  [lmdb snapshot workers jobs]
  ;; Distribute ranges across the admitted readers. Keep positional results
  ;; so the caller can separate the entity scans from the posting partitions.
  (let [batches (mapv #(range % (count jobs) workers) (range workers))
        results (parallel/map-read lmdb snapshot
                  (fn [indexes] (mapv (fn [i] [i ((jobs i))]) indexes))
                  batches)]
    (when (every? some? results)
      (into [] (map second) (sort-by first (mapcat identity results))))))

(defn execute
  "Return nil on partition refusal or concurrent publication."
  [^DB database
   {:keys [steps root-index dimension attr rows postings presence-attr
           presence-rows presence workers schema-revision] :as plan}
   step-execute]
  (let [store (.-store database)
        lmdb  (.-lmdb ^Store store)
        raw   (kv/raw-lmdb lmdb)
        token (db/cache-token store)
        rtx   (i/get-rtx lmdb)]
    (try
      (let [snapshot (parallel/snapshot-id rtx)]
        (when (and (= (long schema-revision) (metadata/schema-revision lmdb))
                   (= snapshot (cpp/committed-txn-id raw))
                   (optimizer/admit-partitions? database plan))
          (let [scan      (fn [steps]
                            (reduce #(step-execute %2 database %1) nil steps))
                id-ranges (ranges
                            lmdb presence (long presence-rows) (long workers))
                jobs
                (into [#(scan steps) #(scan (:steps dimension))]
                      (concat
                        (map
                          (fn [r]
                            #(presence-bitmap
                               (db/-init-tuples-list
                                 database presence-attr r nil false)))
                          id-ranges)
                        (map
                          (fn [r]
                            #(db/-init-tuples-list database attr r nil true))
                          (ranges
                            lmdb postings (long rows) (* 2 (long workers))))))
                results   (run-scans lmdb snapshot workers jobs)]
            ;; Cached tuple reads also have to belong to this publication.
            ;; A newer commit can replace them even while readers are pinned.
            (when (and results
                       (= snapshot (cpp/committed-txn-id raw))
                       (= token (db/cache-token store)))
              (let [[roots dimensions & scans] results
                    keys
                    (qualifying-keys roots dimensions root-index dimension)]
                (if (.isEmpty keys)
                  0
                  (let [[^Roaring64Bitmap presence & more]
                        (take (count id-ranges) scans)]
                    (doseq [^Roaring64Bitmap bitmap more]
                      (.or presence bitmap))
                    (reduce
                      (fn [^long total rows]
                        (Math/addExact total
                                       (count-matches keys presence rows)))
                      0 (drop (count id-ranges) scans)))))))))
      (finally
        (i/return-rtx lmdb rtx)))))

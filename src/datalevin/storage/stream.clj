;;
;; Copyright (c) Huahai Yang. All rights reserved.
;; The use and distribution terms for this software are covered by the
;; Eclipse Public License 2.0 (https://opensource.org/license/epl-2-0)
;; which can be found in the file LICENSE at the root of this distribution.
;; By using this software in any fashion, you are agreeing to be bound by
;; the terms of this license.
;; You must not remove this notice, or any other, from this software.
;;
(ns ^:no-doc datalevin.storage.stream
  "EAV and AVE tuple operators over a captured schema."
  (:require
   [datalevin.constants :as c]
   [datalevin.index :as idx]
   [datalevin.lmdb :as lmdb]
   [datalevin.pipe :as p]
   [datalevin.query.predicate :as qpred]
   [datalevin.scan :as scan]
   [datalevin.storage.columns :as columns]
   [datalevin.storage.scan :as scans
    :refer [ave-filter-bound-id-chunk ave-filter-tuple-id-chunk
            eav-filter-presence-chunk eav-scan-v-list-chunk
            sort-tuples-by-eid sort-tuples-by-val sorted-distinct-tuple-values
            ave-tuples-parallel ave-tuples-scan-need-v
            ave-tuples-scan-need-v-vpred ave-tuples-scan-no-v
            ave-tuples-scan-no-v-vpred eav-scan-v-multi* eav-scan-v-single*
            group-counts group-starts single-attrs? val-eq-filter-e*
            val-eq-scan-e* val-eq-scan-e-bound*]]
   [datalevin.util :refer [raise]])
  (:import
   [datalevin.storage.scan EavScanDimensions]
   [datalevin.utl QueryKey$KeyMap]
   [java.lang AutoCloseable]
   [java.util List]
   [org.eclipse.collections.impl.list.mutable FastList]
   [org.eclipse.collections.impl.map.mutable.primitive LongObjectHashMap]))

(defn- drain! [in]
  ;; Missing attributes still require draining the pipe to release its producer.
  (loop []
    (when (p/produce in)
      (recur))))

(defn- scan-attrs-known? [schema attrs-v]
  (every? #(some? (:db/aid (schema (first %)))) attrs-v))

(defn ave-tuples
  [lmdb schema out attr val-ranges vpred get-v? indices parallel?]
  (when-let [props (schema attr)]
    (let [aid      (:db/aid props)
          vt       (idx/storage-type lmdb props)
          posting? (and vpred
                        (nil? indices)
                        (= vt :db.type/string)
                        (::qpred/value-scan (meta vpred))
                        (= val-ranges [[[:closed c/v0] [:closed c/vmax]]]))]
      (cond
        posting? (scans/string-posting-scan lmdb out aid vpred get-v?)
        (and (nil? indices)
             parallel?
             (not (lmdb/writing? lmdb))
             (ave-tuples-parallel lmdb aid vt val-ranges vpred get-v?
                                  #(p/add-batch out %)))
        true
        (and get-v?
             vpred)
        (ave-tuples-scan-need-v-vpred lmdb out vpred aid vt val-ranges indices)
        vpred (ave-tuples-scan-no-v-vpred lmdb out vpred aid vt val-ranges
                                          indices)
        get-v? (ave-tuples-scan-need-v lmdb out aid vt val-ranges indices)
        :else (ave-tuples-scan-no-v lmdb out aid vt val-ranges indices)))))

(defn- eav-layout
  "Sort attributes by aid and prepare the parallel arrays for both readers."
  [schema attrs-v predicate]
  (let [get-aid #(:db/aid (schema (first %)))
        attrs-v (sort-by get-aid attrs-v)
        maps    (mapv peek attrs-v)]
    {:attrs-v     attrs-v
     :aids        (int-array (map get-aid attrs-v))
     :nvs         (count (remove :skip? maps))
     :skips       (boolean-array (map :skip? maps))
     :preds       (object-array (map predicate maps))
     :fidxs       (object-array (map :fidx maps))
     :cache-eids? (and (not-any? :fidx maps)
                       (not-any? #(false? (:cache-eids? %)) maps))}))

(defn eav-scan-v
  [lmdb schema in out eid-idx attrs-v]
  (if (and (seq attrs-v)
           (scan-attrs-known? schema attrs-v))
    (let [{:keys [attrs-v aids nvs skips preds fidxs cache-eids?]}
          ;; Concurrent streams need their own predicate instances.
          (eav-layout schema attrs-v (comp qpred/fork-predicate :pred))
          dimensions (EavScanDimensions. (count attrs-v) (int nvs)
                                         (int eid-idx))
          seen       (when cache-eids? (LongObjectHashMap.))
          dbi-name   c/eav]
      (scan/scan lmdb dbi-name
        (with-open [^AutoCloseable iter
                    (lmdb/val-iterator
                      (lmdb/iterate-list-val-full dbi rtx cur))]
          (if (single-attrs? schema attrs-v)
            (loop [tuple (p/produce in)]
              (when tuple
                (eav-scan-v-single* lmdb iter dimensions out tuple
                                    seen aids preds fidxs skips)
                (recur (p/produce in))))
            (let [gcounts (group-counts aids)
                  gstarts ^ints (group-starts gcounts)
                  gcounts (int-array gcounts)]
              (loop [tuple (p/produce in)]
                (when tuple
                  (eav-scan-v-multi* lmdb iter dimensions out tuple
                                     seen aids preds fidxs skips gstarts
                                     gcounts)
                  (recur (p/produce in)))))))
        (raise "Fail to eav-scan-v: " e
                 {:eid-idx eid-idx :attrs-v attrs-v})))
    (drain! in)))

(defn val-eq-scan-e
  [lmdb schema in out v-idx attr]
  (if attr
    (when-let [props (schema attr)]
      (let [vt       (idx/storage-type lmdb props)
            aid      (props :db/aid)
            seen     (QueryKey$KeyMap.)
            dbi-name c/ave]
        (scan/scan lmdb dbi-name
          (with-open [^AutoCloseable iter
                      (lmdb/val-iterator
                        (lmdb/iterate-list-val-full dbi rtx cur))]
            (loop [^objects tuple (p/produce in)]
              (when tuple
                (let [v (aget tuple v-idx)]
                  (val-eq-scan-e* lmdb iter out tuple seen aid v vt)
                  (recur (p/produce in))))))
          (raise "Fail to val-eq-scan-e: " e {:v-idx v-idx :attr attr}))))
    (drain! in)))

(defn val-eq-scan-bound
  [lmdb schema in out v-idx attr bound]
  (if attr
    (when-let [props (schema attr)]
      (let [vt       (idx/storage-type lmdb props)
            aid      (props :db/aid)
            dbi-name c/ave]
        (scan/scan lmdb dbi-name
          (loop [^objects tuple (p/produce in)]
            (when tuple
              (let [v (aget tuple v-idx)]
                (val-eq-scan-e-bound*
                  lmdb rtx cur out tuple aid v vt bound)
                (recur (p/produce in)))))
          (raise "Fail to val-eq-scan-e-bound: " e
                   {:v-idx v-idx :attr attr}))))
    (drain! in)))

(defn val-eq-filter-e
  [lmdb schema in out v-idx attr f-idx]
  (if attr
    (when-let [props (schema attr)]
      (let [vt       (idx/storage-type lmdb props)
            dbi-name c/ave
            aid      (props :db/aid)]
        (scan/scan lmdb dbi-name
          (loop [^objects tuple (p/produce in)]
            (when tuple
              (let [old-e (aget tuple f-idx)
                    v     (aget tuple v-idx)]
                (val-eq-filter-e*
                  lmdb rtx cur out tuple aid v vt old-e)
                (recur (p/produce in)))))
          (raise "Fail to val-eq-filter-e: " e
                   {:v-idx v-idx :attr attr}))))
    (drain! in)))

(defn prepare-eav-reader
  "Build a reader once. Decide how to split work when it runs so a caller's
  dynamic scan policy and native writer ownership are current."
  [schema attrs-v pool scan-chunks]
  (cond
    (empty? attrs-v) nil
    ;; Every requested attribute is required by this scan's conjunction. A
    ;; missing schema entry proves it empty, before compiling numeric aid
    ;; arrays.
    (not (scan-attrs-known? schema attrs-v))
    (fn [_ _ _] (FastList.))
    :else
    (let [{:keys [attrs-v aids nvs skips preds fidxs cache-eids?]}
          (eav-layout schema attrs-v :pred)
          na          (count attrs-v)
          parallel?   (every? qpred/forkable-predicate? preds)
          presence-only?
          (and (== 1 na)
               (zero? (long nvs))
               (aget ^booleans skips 0)
               (nil? (aget ^objects preds 0))
               (nil? (aget ^objects fidxs 0)))
          single?     (and (not presence-only?)
                           (single-attrs? schema attrs-v))
          lookup      (when (and pool
                                 single?
                                 parallel?)
                        (mapv first attrs-v))
          gcounts     (when (and (not presence-only?)
                                 (not single?))
                        (int-array (group-counts aids)))
          gstarts     (when gcounts (group-starts gcounts))]
      (fn [lmdb in eid-idx]
        (let [in (sort-tuples-by-eid in eid-idx)]
          (if presence-only?
            (let [aid (long (aget ^ints aids 0))]
              (scan-chunks lmdb in
                           #(eav-filter-presence-chunk lmdb % eid-idx aid)))
            (let [dimensions (EavScanDimensions. (int na) (int nvs)
                                                 (int eid-idx))
                  read? (and lookup
                             (not (lmdb/writing? lmdb)))
                  hit?  (and read?
                             (seq (:entries @pool)))
                  watch (when read? (:observe columns/*lookup-policy*))
                  scan-chunk
                  (fn [^List chunk]
                    (or (when hit?
                          (columns/lookup pool lmdb chunk eid-idx lookup
                                          preds fidxs skips nvs))
                        (let [record! (when (and watch
                                                 (>= (.size chunk) 128))
                                        (watch pool))
                              start   (when record! (System/nanoTime))
                              rows    (eav-scan-v-list-chunk
                                        lmdb chunk dimensions attrs-v single?
                                        aids preds fidxs skips cache-eids?
                                        gstarts gcounts)]
                          (when record!
                            (record! lookup chunk eid-idx
                                     (- (System/nanoTime) (long start))))
                          rows)))]
              ;; Generated predicates create independent chunk-local instances.
              ;; Opaque predicates stay serial.
              (if parallel?
                (scan-chunks lmdb in scan-chunk)
                (scan-chunk in)))))))))

(defn filter-by-id
  "Filter sorted AVE lookups by a bound ID or an input entity column."
  [lmdb schema in v-idx attr mode id scan-chunks]
  (when attr
    (when-let [props (schema attr)]
      (let [vt  (idx/storage-type lmdb props)
            in  (sort-tuples-by-val in v-idx vt)
            aid (:db/aid props)]
        (case mode
          :bound
          (scan-chunks lmdb in (sorted-distinct-tuple-values in v-idx)
                       #(ave-filter-bound-id-chunk lmdb % v-idx aid vt id))
          :column
          (scan-chunks lmdb in
                       #(ave-filter-tuple-id-chunk lmdb % v-idx id aid vt)))))))

(defn lookup-postings [lmdb schema in v-idx attr]
  (when attr
    (when-let [props (schema attr)]
      (scans/scan-postings lmdb in v-idx attr (:db/aid props)
                           (idx/storage-type lmdb props) nil))))

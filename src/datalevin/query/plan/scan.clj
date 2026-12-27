;;
;; Copyright (c) Huahai Yang. All rights reserved.
;; The use and distribution terms for this software are covered by the
;; Eclipse Public License 2.0 (https://opensource.org/license/epl-2-0)
;; which can be found in the file LICENSE at the root of this distribution.
;; By using this software in any fashion, you are agreeing to be bound by
;; the terms of this license.
;; You must not remove this notice, or any other, from this software.
;;
(ns ^:no-doc datalevin.query.plan.scan
  "Read access cursors and run native scans in a pipeline."
  (:refer-clojure :exclude [assoc])
  (:require
   [clojure.set :as set]
   [datalevin.bits :as b]
   [datalevin.constants :as c]
   [datalevin.db :as db]
   [datalevin.inline :as inl :refer [assoc]]
   [datalevin.interface :as i]
   [datalevin.lmdb :as lmdb]
   [datalevin.pipe :as p]
   [datalevin.query.access :as qaccess]
   [datalevin.query.optimizer.admission :as admission]
   [datalevin.query.parallel :as parallel]
   [datalevin.query.plan.index-ir :as index]
   [datalevin.query.plan.partition :as partition]
   [datalevin.query.view :as view]
   [datalevin.relation :as r]
   [datalevin.storage.scan :as storage-scan]
   [datalevin.util :as u :refer [raise]])
  (:import
   [datalevin.storage Store]
   [java.nio ByteBuffer]
   [java.util Collection List]
   [org.eclipse.collections.impl.set.mutable.primitive LongHashSet]
   [org.eclipse.collections.impl.list.mutable FastList]))

(defn read-access-prefix
  ([path demand bounds work source]
   (read-access-prefix path demand bounds work source nil))
  ([path demand bounds work source bindings]
   (when-not (qaccess/planning-sample? path)
     (raise "Access path does not permit planning reads"
            {:error :query-source/unsupported :phase :planning}))
   (let [cursor (qaccess/open-access
                  path demand bounds work source bindings)]
     (try
       (qaccess/next-batch cursor)
       (finally
         (qaccess/close-cursor cursor))))))

(defn- read-access-all
  ([path demand bounds work source observe-batch]
   (read-access-all path demand bounds work source nil observe-batch))
  ([path demand bounds work source bindings observe-batch]
   (let [cursor (qaccess/open-access
                  path demand bounds (assoc work :max-candidates nil)
                  source bindings)
         tuples (FastList.)]
    (try
      (loop []
        (let [{batch-tuples :tuples
               :keys        [exhausted?]
               :as          batch} (qaccess/next-batch cursor)]
          (when observe-batch
            (observe-batch batch))
          (.addAll tuples ^Collection batch-tuples)
          (if exhausted?
            tuples
            (recur))))
      (finally
        (qaccess/close-cursor cursor))))))

(defn- tuple-bindings
  [cols tuple]
  (let [get-value (if (u/array? tuple)
                    #(aget ^objects tuple (long %))
                    #(nth tuple %))]
    (persistent!
      (reduce-kv
        (fn [bindings i col]
          (assoc! bindings col (get-value i)))
        (transient {}) cols))))

(defn- merge-access-tuple
  [input-cols access-cols output-cols input-tuple access-tuple]
  (let [input-bindings  (tuple-bindings input-cols input-tuple)
        access-bindings (tuple-bindings access-cols access-tuple)
        shared          (set/intersection (set input-cols)
                                          (set access-cols))]
    (when (every? #(= (get input-bindings %)
                      (get access-bindings %))
                  shared)
      (let [bindings (merge input-bindings access-bindings)]
        (object-array (map bindings output-cols))))))

(defn- read-correlated-all
  [path demand bounds work db input-cols access-cols output-cols source
   observe-batch]
  (let [tuples (FastList.)]
    (doseq [input-tuple source]
      (let [bindings   (tuple-bindings input-cols input-tuple)
            candidates (read-access-all
                         path demand bounds work db bindings observe-batch)]
        (doseq [access-tuple candidates]
          (when-let [tuple
                     (merge-access-tuple input-cols access-cols output-cols
                                         input-tuple access-tuple)]
            (.add tuples tuple)))))
    tuples))

(defn read-step-access
  [path demand bounds work db input-cols access-cols cols source observe-batch]
  (if (and (= :query-source (:method path))
           (inl/implements-protocol? qaccess/IBatchedAccessMethod
                                     (:implementation path)))
    (qaccess/-execute-batched-access
      (:implementation path) path demand bounds work
      db input-cols cols source)
    (if (seq input-cols)
      (read-correlated-all
        path demand bounds work db input-cols access-cols cols source
        observe-batch)
      (read-access-all path demand bounds work db observe-batch))))

(defn init-execute
  "Use the same bound access instruction for materialized and piped scans."
  [db {:keys [vars val pred result] :as step} sink counting? inst]
  (if result
    (if sink (p/add-batch sink result) result)
    (let [{:keys [op attribute predicate? value? mode]} inst
          test (when predicate? pred)]
      (case op
        :ave-scan
        (let [ranges (index/scan-ranges inst step)]
          (if sink
            (db/-init-tuples db sink attribute ranges test value?)
            (db/-init-tuples-list db attribute ranges test value?)))
        :eav-point
        (let [e   (first vars)
              row (object-array [e])]
          (if (= :value mode)
            (let [fields [[attribute {:skip? false :pred test}]]]
              (if sink
                (let [pipe (if counting?
                             (p/counted-tuple-pipe)
                             (p/tuple-pipe))]
                  (.add ^Collection pipe row)
                  (p/finish pipe)
                  (db/-eav-scan-v db pipe sink 0 fields))
                (db/-eav-scan-v-list db (doto (FastList.) (.add row))
                                    0 fields)))
            (let [present? (case mode
                             :match (db/-populated? db :eav e attribute val)
                             :exists (db/-ea-populated? db e attribute))]
              (if sink
                (when present? (.add ^Collection sink row))
                (cond-> (FastList.) present? (doto (.add row)))))))))))

(defn init-sample
  [db attr pred val range vars mcount]
  (let [get-v? (< 1 (count vars))]
    (cond
      (some? val)
      (db/-sample-init-tuples-list
        db attr mcount [[[:closed val] [:closed val]]] nil false)
      ;; An AVE rank already names one datom. Looking up all values of
      ;; its entity again would weight a degree-d entity d squared times.
      (or range (db/multival? db attr))
      (db/-sample-init-tuples-list
        db attr mcount (or range [[[:closed c/v0] [:closed c/vmax]]])
        pred get-v?)
      :else (cond-> (db/-e-sample db attr)
              get-v?
              (#(db/-eav-scan-v-list db % 0
                                     [[attr {:skip? false :pred pred}]]))
              (not get-v?)
              (#(db/-eav-scan-v-list db % 0
                                     [[attr {:skip? true :pred pred}]]))))))

(defn reference-membership
  "Build the reference domain and project candidates under one read snapshot.
  Return nil when the conventional joins should run."
  [db ^List input {:keys [key attr aids index stamp]} make-predicate]
  (let [n            (.size input)
        ^Store store (:store db)
        lmdb         (.-lmdb store)]
    (when (and (<= (long c/hash-join-min-input-size) n)
               (not (lmdb/writing? lmdb))
               (not (db/pending-tx-cache? db)))
      (lmdb/with-read-txn [rtx lmdb :reader]
        (when (and (view/current? stamp lmdb)
                   (admission/positions? db :reference-membership attr 1)
                   (< (long (i/list-count lmdb c/ave key :avg)) n))
          (let [domain  (b/bitmap64)
                visited (long-array 1)

                _
                (i/visit-list-key-range
                  lmdb c/ave
                  (fn [entry]
                    (let [n (aget visited 0)]
                      (when (zero? (bit-and n 4095)) (parallel/check!))
                      (aset visited 0 (unchecked-inc n)))
                    (b/bitmap64-add
                      domain (.getLong ^ByteBuffer (lmdb/v entry) 0)))
                  [:closed key key] :avg :id true)

                member? #(b/bitmap64-contains? domain (long %))
                run
                #(storage-scan/filter-projected-reference
                   lmdb % index aids member? (make-predicate) parallel/check!)
                workers (partition/partition-participant-count n)
                ranges  (min n (* 8 workers))
                results
                (when (< 1 workers)
                  (parallel/map-read
                    lmdb (parallel/snapshot-id rtx) run
                    (mapv
                      (fn [i]
                        (.subList input
                                  (int (quot (* (long i) n) ranges))
                                  (int (quot (* (inc (long i)) n) ranges))))
                      (range ranges))))]
            (if (and (seq results)
                     (every? some? results))
              (let [out (FastList.)]
                (doseq [^List rows results] (.addAll out rows))
                out)
              (run input))))))))

(defn- posting-predicate
  "Only publish a complete domain from the current reader. Without a
  planner estimate and build bound, keep the original EAV lookup."
  [db {:keys [entity fields]} {:keys [posting-filter result]}]
  (let [{:keys [attr values entries max-entries]} posting-filter
        [field opts] (get fields (:field posting-filter 0))
        limit        (min (long c/posting-membership-limit)
                          (long (or max-entries 0)))]
    (when (and (nil? result)
               (= attr field)
               (:skip? opts)
               (or (:disjoint-range-pred? opts)
                   (and (:constant-pred? opts)
                        (= values [(:constant-value opts)])))
               (nil? (:fidx opts))
               (<= 1 (long (or entries 0)) limit)
               (view/revision db)
               (not (db/writing? db))
               (admission/positions? db :posting-membership attr
                                     (count values)))
      (let [lmdb  (.-lmdb ^Store (:store db))
            props (get (db/-schema db) attr)]
        (when (or (and (= 1 (count fields))
                       (db/indexed-scalar-string? props)
                       (every? string? values))
                  (and (= :db.type/ref (:db/valueType props))
                       (= :db.cardinality/many (:db/cardinality props))
                       (not (:db/noindex props))
                       (:constant-pred? opts)
                       (pos-int? (:constant-value opts))))
          (let [ids   (LongHashSet. (int entries))
                index (int entity)
                visit (fn [^ByteBuffer row]
                        (when (zero? (bit-and (.size ids) 4095))
                          (parallel/check!))
                        (.add ids (.getLong row 0)))]
            (loop [xs (seq values)]
              (if xs
                (let [key (b/indexable nil (:db/aid props) (first xs)
                                       (:db/valueType props) c/g0)]
                  (when (and (not (b/giant? key))
                             (<= (long (i/list-count lmdb c/ave key :avg))
                                 (- limit (.size ids))))
                    (i/visit-list lmdb c/ave visit key :avg :id true)
                    (recur (next xs))))
                (fn [^objects row]
                  (.contains ids (long (aget row index))))))))))))

(defn bind-postings
  "Share a lazy build across the partitions of this execution only."
  [db inst step explain]
  (assoc step :posting-test
         (delay
           (when-let [test (posting-predicate db inst step)]
             (when explain
               (locking explain
                 (vswap! explain update :posting-memberships (fnil conj [])
                         (get-in step [:posting-filter :attr]))))
             [test (:field (:posting-filter step) 0)]))))

(defn- lookup-rows [db ^List rows index attrs-v posting-test]
  (if-let [[test field] (when (and posting-test
                                   (not (.isEmpty rows)))
                          @posting-test)]
    (let [matches (r/select-tuples test rows)]
      (if (next attrs-v)
        (db/-eav-scan-v-list db matches index (u/vec-remove attrs-v field))
        matches))
    (db/-eav-scan-v-list db rows index attrs-v)))

(defn merge-execute
  [db source sink {:keys [result] :as step} inst]
  (cond
    (and result (nil? sink)) result
    result
    (do (when source
          (loop []
            (when (p/produce source)
              (recur))))
        (p/add-batch sink result))
    :else
    (let [index        (:entity inst)
          attrs-v      (index/bind-fields inst step)
          posting-test (:posting-test step)
          batch-size   (long c/query-pipe-batch-size)]
      (cond
        (nil? sink) (lookup-rows db source index attrs-v posting-test)
        (zero? batch-size) (db/-eav-scan-v db source sink index attrs-v)
        :else
        (let [buffer (p/batch-buffer)]
          (loop []
            (if-let [tuple (p/produce source)]
              (do (.add buffer tuple)
                  (when (>= (.size buffer) batch-size)
                    (p/add-batch
                      sink (lookup-rows db buffer index attrs-v posting-test))
                    (.clear buffer))
                  (recur))
              (when (pos? (.size buffer))
                (p/add-batch
                  sink
                  (lookup-rows db buffer index attrs-v posting-test))))))))))

(defn- expand-link
  "Use a shared AVE cursor only for native reference keys in this read view."
  [db rows {index :value attr :attribute guard :guard}]
  (let [store         (:store db)
        posting-guard (:attribute guard)]
    (or (when (and posting-guard
                   (instance? Store store)
                   (not (db/pending-tx-cache? db)))
          (let [schema (db/-schema db)
                target (schema attr)
                check  (schema posting-guard)]
            (when (and (= :db.type/ref (:db/valueType target))
                       (= :db.type/ref (:db/valueType check)))
              (storage-scan/scan-postings
                (.-lmdb ^Store store) rows index attr (:db/aid target)
                :db.type/ref
                [(:db/aid check) (:value guard)]))))
        (db/-val-eq-scan-e-list db rows index attr))))

(defn- link-batch
  [db rows {:keys [attribute value entity] :as inst} bound]
  (case entity
    :bound (db/-val-eq-scan-e-list db rows value attribute bound)
    :append (expand-link db rows inst)
    (db/-val-eq-filter-e-list db rows value attribute entity)))

(defn link-execute
  [db src sink step inst]
  (let [{:keys [attribute value entity]} inst
        bound      (:var step)
        batch-size (long c/query-pipe-batch-size)]
    (cond
      (nil? sink) (link-batch db src inst bound)
      (zero? batch-size)
      (case entity
        :bound (db/-val-eq-scan-e db src sink value attribute bound)
        :append (db/-val-eq-scan-e db src sink value attribute)
        (db/-val-eq-filter-e db src sink value attribute entity))
      :else
      (let [buffer (p/batch-buffer)
            flush! #(p/add-batch sink (link-batch db buffer inst bound))]
        (loop []
          (if-let [tuple (p/produce src)]
            (do (.add buffer tuple)
                (when (>= (.size buffer) batch-size)
                  (flush!)
                  (.clear buffer))
                (recur))
            (when (pos? (.size buffer)) (flush!))))))))

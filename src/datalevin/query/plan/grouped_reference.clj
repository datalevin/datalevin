;;
;; Copyright (c) Huahai Yang. All rights reserved.
;; The use and distribution terms for this software are covered by the
;; Eclipse Public License 2.0 (https://opensource.org/license/epl-2.0)
;; which can be found in the file LICENSE at the root of this distribution.
;; By using this software in any fashion, you are agreeing to be bound by
;; the terms of this license.
;; You must not remove this notice, or any other, from this software.
;;
(ns ^:no-doc datalevin.query.plan.grouped-reference
  "Reduce references on a shared scalar range before owner enrichment."
  (:require
   [datalevin.bits :as bits]
   [datalevin.constants :as c]
   [datalevin.db :as db]
   [datalevin.interface :as i]
   [datalevin.lmdb :as lmdb]
   [datalevin.query.execute.pipeline :as pipeline]
   [datalevin.query.optimizer.grouped-reference :as optimizer]
   [datalevin.query.parallel :as parallel]
   [datalevin.query.plan.index-ir :as index]
   [datalevin.scan :as scan]
   [datalevin.storage :as storage]
   [datalevin.storage.columns :as columns]
   [datalevin.storage.metadata :as metadata]
   [datalevin.storage.scan :as index-scan])
  (:import
   [datalevin.db DB]
   [datalevin.storage Store]
   [java.lang AutoCloseable]
   [java.math BigInteger]
   [java.nio ByteBuffer]
   [java.util Date Iterator List]
   [java.util.concurrent.atomic AtomicInteger]
   [org.eclipse.collections.api.block.procedure.primitive LongLongProcedure]
   [org.eclipse.collections.impl.list.mutable FastList]
   [org.eclipse.collections.impl.list.mutable.primitive LongArrayList]
   [org.eclipse.collections.impl.map.mutable.primitive LongLongHashMap]
   [org.roaringbitmap.longlong Roaring64Bitmap]))

(def ^:private ^:const batch-size 16384)
(def ^:private ^:const ranges-per-reader 16)
(def ^:private ^:const sample-size 128)
(def ^:private all-values [[:closed c/v0] [:closed c/vmax]])

(defn- date-ids ^Roaring64Bitmap [lmdb {:keys [db/aid db/valueType]} window]
  (let [ids     (Roaring64Bitmap.)
        visited (long-array 1)]
    (index-scan/ave-tuples-scan*
      lmdb aid valueType [window] nil
      (fn [entry]
        (let [pos (aget visited 0)]
          (when (zero? (bit-and pos 4095)) (parallel/check!))
          (.addLong ids (.getLong ^ByteBuffer (lmdb/v entry) 0))
          (aset-long visited 0 (inc pos)))))
    ids))

(defn- half-open-ranges [[[_ start] _ :as window] cuts]
  (let [cuts (distinct (remove #{start} cuts))]
    (mapv (fn [lo high] [[:closed lo] high])
          (cons start cuts)
          (concat (map #(vector :open %) cuts) [(peek window)]))))

(defn- range-cut
  "Interpolate a date or rank exactly. The span or its scaled numerator
   can exceed a long even though the cut lies between the endpoints."
  ^long [^long lo ^long hi ^long part ^long parts]
  (try
    (+ lo (quot (Math/multiplyExact part (Math/subtractExact hi lo)) parts))
    (catch ArithmeticException _
      (let [base (BigInteger/valueOf lo)
            span (.subtract (BigInteger/valueOf hi) base)
            step (.divide (.multiply span (BigInteger/valueOf part))
                          (BigInteger/valueOf parts))]
        (.longValueExact (.add base step))))))

(defn- date-ranges [window ^long workers]
  (let [[[_ start] [_ end]] window
        instant? (instance? Date start)
        lo       (if instant? (.getTime ^Date start) (long start))
        hi       (if instant? (.getTime ^Date end) (long end))
        cuts     (into []
                       (comp (map #(range-cut lo hi (long %) workers))
                             (filter #(< lo (long %) hi))
                             (map #(if instant? (Date. (long %)) (long %))))
                       (range 1 workers))]
    (half-open-ranges window cuts)))

(defn- scan-parts [lmdb snapshot f ranges full-range]
  (if (next ranges)
    (let [parts (parallel/map-read lmdb snapshot f ranges)]
      (if (every? some? parts) parts [(f full-range)]))
    [(f full-range)]))

(defn- window-ids
  ^Roaring64Bitmap [{:keys [lmdb date window date-workers]} snapshot]
  (let [[^Roaring64Bitmap ids & more]
        (scan-parts lmdb snapshot #(date-ids lmdb date %)
                    (date-ranges window date-workers) window)]
    (doseq [^Roaring64Bitmap part more] (.or ids part))
    ids))

(defn- sample-refs [lmdb {:keys [db/aid]} window ^longs ranks]
  (let [keys (FastList.)]
    (when (pos? (alength ranks))
      (index-scan/ave-tuples-scan*
        lmdb aid :db.type/ref [window] ranks
        (fn [entry] (.add keys (bits/avg->inline-value (lmdb/k entry))))))
    keys))

(defn- bounded-scan-range
  "Constrain a reference scan to the endpoints of its exact key domain."
  [{:keys [lmdb reference root-keys]} ^Roaring64Bitmap ids]
  (when (and optimizer/*range-pruning?*
             (not (.isEmpty ids)))
    (let [window [[:closed (.first ids)] [:closed (.last ids)]]
          bounds (index-scan/ave-key-range (:db/aid reference)
                                           :db.type/ref window)
          keys   (long (i/key-range-count lmdb c/ave bounds :avg))]
      (when (< keys (long root-keys))
        {:window window :root-keys keys
         :reference-rows (i/key-range-list-count lmdb c/ave bounds :avg)}))))

(defn- posting-work
  [{:keys [database lmdb reference ref-attr]} ^Roaring64Bitmap ids
   {:keys [window root-keys reference-rows]}]
  (let [rows  (long reference-rows)
        n     (min rows sample-size)
        ranks (long-array
                (map #(range-cut 0 rows (inc (* 2 (long %))) (* 2 n))
                     (range n)))
        keys  (sample-refs lmdb reference window ranks)
        store (.-store ^DB database)
        sizes (into {}
                    (map (fn [root]
                           (let [size (long (i/av-size store ref-attr root))]
                             [root (max 1 size)])))
                    (distinct keys))
        hits  (FastList.)
        [total-weight live-weight]
        (reduce (fn [[total-weight live-weight] root]
                  (let [weight (/ 1.0 (double (sizes root)))
                        hit?   (.contains ids (long root))]
                    (when hit? (.add hits root))
                    [(+ (double total-weight) weight)
                     (if hit? (+ (double live-weight) weight) live-weight)]))
                [0.0 0.0] keys)]
    ;; Ranks sample postings. Inverse list length weights each observation
    ;; for the distinct-key estimate. Use plain weights for posting work.
    (if (pos? (count keys))
      [(* (long root-keys) (/ (double live-weight) (double total-weight)))
       (* rows (/ (double (.size hits)) (count keys)))
       {:roots hits :sizes sizes}]
      [0.0 0.0])))

(defn- choose-access [plan ^Roaring64Bitmap ids]
  (let [n           (.getLongCardinality ids)
        full        {:window all-values :root-keys (:root-keys plan)
                     :reference-rows (:reference-rows plan)}
        bounded     (bounded-scan-range plan ids)
        optimistic  (optimizer/scan-costs full bounded n 0.0 0.0)]
    (if (or (zero? n)
            (zero? (long (:reference-rows plan)))
            (<= (double (:lookup-upper-bound optimistic))
                (double (:scan optimistic))))
      [(assoc optimistic :access :lookup :scan-lower-bound? true)]
      (let [sampled (or bounded full)
            [keys postings samples]
            (posting-work plan ids sampled)
            costs   (optimizer/scan-costs full bounded n keys postings)]
        [(assoc costs :estimated-live-keys keys :estimated-postings postings
                :access (if (< (double (:scan costs)) (double (:lookup costs)))
                          :scan :lookup))
         (when (= sampled (:scan-range costs)) samples)]))))

(defn- read-batches [database schema attr more? next-row consume!]
  (let [attrs  [[attr {:skip? false :cache-eids? false}]]
        reader (storage/prepare-eav-scan-v-list schema attrs)]
    (while (more?)
      (parallel/check!)
      (let [batch (FastList. (int batch-size))]
        (loop [n 0]
          (when (and (< n batch-size) (more?))
            (.add batch (next-row))
            (recur (inc n))))
        (let [^List rows (db/-eav-scan-v-list database batch 0 attrs reader)]
          (dotimes [n (.size rows)]
            (consume! (.get rows n))))))))

(defn- lookup-part
  ^LongLongHashMap [{:keys [database schema ref-attr]} ^Roaring64Bitmap ids
                    [lower upper]]
  (let [counts (LongLongHashMap.)
        input  (if lower (.getLongIteratorFrom ids (long lower))
                         (.getLongIterator ids))
        more?  (if upper
                 #(and (.hasNext input) (< (.peekNext input) (long upper)))
                 #(.hasNext input))]
    (read-batches database schema ref-attr more?
                  #(object-array [(.next input)])
                  (fn [^objects row]
                    (let [id (long (aget row 1))]
                      (when (.contains ids id) (.addToValue counts id 1)))))
    counts))

(defn- merge-counts ^LongLongHashMap [[^LongLongHashMap counts & more]]
  (let [seen (long-array 1)]
    (doseq [^LongLongHashMap part more]
      (.forEachKeyValue part
        (reify LongLongProcedure
          (value [_ key n]
            (let [pos (aget seen 0)]
              (when (zero? (bit-and pos 4095)) (parallel/check!))
              (.addToValue counts key n)
              (aset-long seen 0 (inc pos))))))))
  counts)

(defn- lookup-counts [plan snapshot ^Roaring64Bitmap ids ^long workers]
  (let [n    (.getLongCardinality ids)
        cuts (into [nil]
                   (map #(.select ids (range-cut 0 n (long %) workers)))
                   (range 1 workers))
        parts
        (scan-parts (:lmdb plan) snapshot #(lookup-part plan ids %)
                    (partition 2 1 (conj cuts nil)) [nil nil])]
    ;; A root can receive facts from several entity partitions. Merge it
    ;; exactly once before counting that root toward its owner's threads.
    [(merge-counts parts) (count parts)]))

(defn- count-posting ^long [postings ^ByteBuffer key ^Roaring64Bitmap ids]
  (.position key 0)
  (loop [found? (lmdb/seek-key postings key :raw)
         seen   0
         hits   0]
    (if found?
      (let [^ByteBuffer value (lmdb/next-val postings)
            eid               (.getLong value 0)]
        (when (zero? (bit-and seen 4095)) (parallel/check!))
        (recur (lmdb/has-next-val postings) (inc seen)
               (if (.contains ids eid) (inc hits) hits)))
      hits)))

(defn- visit-root-counts
  [lmdb {:keys [db/aid]} ^Roaring64Bitmap ids window ^LongLongProcedure emit!]
  (let [bounds (index-scan/ave-key-range aid :db.type/ref window)]
    (scan/scan lmdb c/ave
      (let [post-cursor (lmdb/get-cursor dbi rtx)]
        (try
          (with-open [^AutoCloseable keys
                      (.iterator ^Iterable
                                 (lmdb/iterate-key dbi rtx cur bounds :avg))
                      ^AutoCloseable postings
                      (lmdb/val-iterator
                        (lmdb/iterate-list-val-full dbi rtx post-cursor))]
            (loop [n 0]
              (when (.hasNext ^Iterator keys)
                (when (zero? (bit-and n 4095)) (parallel/check!))
                (let [^ByteBuffer key (lmdb/k (.next ^Iterator keys))
                      root            (long (bits/avg->inline-value key))]
                  (when (.contains ids root)
                    (let [hits (count-posting postings key ids)]
                      (when (pos? hits) (.value emit! root hits)))))
                (recur (inc n)))))
          (finally (lmdb/return-cursor dbi post-cursor))))
      (throw e))))

(defn- scan-counts [lmdb reference ids window]
  (let [counts (LongLongHashMap.)]
    (visit-root-counts lmdb reference ids window
      (reify LongLongProcedure
        (value [_ root hits] (.put counts root hits))))
    counts))

(defn- owner-counts []
  {:threads (LongLongHashMap.) :messages (LongLongHashMap.)})

(defn- aggregate-owners
  [{:keys [database schema owner-attr]}
   {:keys [^LongLongHashMap threads ^LongLongHashMap messages] :as counts}
   more? next-row owner-idx facts]
  (let [owner-idx (int owner-idx)]
    (read-batches database schema owner-attr more? next-row
                  (fn [^objects row]
                    (let [owner (long (aget row owner-idx))]
                      (.addToValue threads owner 1)
                      (.addToValue messages owner (long (facts row))))))
    counts))

(defn- count-owners [plan ^LongLongHashMap counts]
  (let [keys (.longIterator (.keySet counts))]
    (aggregate-owners plan (owner-counts)
                      #(.hasNext keys) #(object-array [(.next keys)]) 1
                      (fn [^objects row] (.get counts (long (aget row 0)))))))

(defn- scan-ordered-owners
  [{:keys [lmdb reference] :as plan} ids windows batched?]
  (let [counts   (owner-counts)
        limit    (if batched? (* 2 batch-size) Long/MAX_VALUE)
        pairs    (if batched? (LongArrayList. (int limit)) (LongArrayList.))
        pos      (int-array 1)
        more?    #(< (aget pos 0) (.size pairs))
        next-row (fn []
                   (let [i (aget pos 0)]
                     (aset-int pos 0 (+ i 2))
                     (object-array [(.get pairs i) (.get pairs (inc i))])))
        flush!   (fn []
                   (aggregate-owners plan counts more? next-row 2
                                     (fn [^objects row] (aget row 1)))
                   (.clear pairs)
                   (aset-int pos 0 0))
        emit!    (reify LongLongProcedure
                   (value [_ root hits]
                     (.add pairs root)
                     (.add pairs hits)
                     (when (= limit (.size pairs)) (flush!))))]
    (doseq [window windows]
      (parallel/check!)
      (visit-root-counts lmdb reference ids window emit!))
    (when (more?) (flush!))
    counts))

(defn- reader-ranges [^long workers ranges dynamic?]
  (let [n (min workers (count ranges))]
    (if dynamic?
      ;; Each lazy sequence claims one whole range at a time. A snapshot
      ;; retry uses the original window independently of this counter.
      (let [index (AtomicInteger.)
            claim #(get ranges (.getAndIncrement index))]
        (vec (repeatedly n #(take-while some? (repeatedly claim)))))
      (mapv #(take-nth workers (drop % ranges)) (range n)))))

(defn- scan-owners
  [{:keys [lmdb reference ordered?] window :scan-window :as plan}
   snapshot ids choice samples]
  (let [rows    (long (get-in choice [:scan-range :reference-rows]))
        workers (long (:scan-workers choice))
        split?  (and ordered?
                     (< 1 workers))
        n       (if split?
                  (min rows (* workers ranges-per-reader))
                  workers)
        ranks   (long-array (map #(range-cut 0 rows (long %) n) (range 1 n)))
        cuts    (sample-refs lmdb reference window ranks)
        ranges  (half-open-ranges window cuts)]
    (if ordered?
      (let [dynamic? (optimizer/dynamic-ranges? workers ranges samples)
            parts    (reader-ranges workers ranges dynamic?)]
        [(scan-parts lmdb snapshot #(scan-ordered-owners plan ids % split?)
                     parts [window])
         dynamic?])
      [(scan-parts lmdb snapshot
                   #(count-owners plan (scan-counts lmdb reference ids %))
                   ranges window)
       false])))

(defn- owner-result [parts]
  (let [threads  (merge-counts (map :threads parts))
        messages (merge-counts (map :messages parts))
        keys     (.longIterator (.keySet threads))]
    (loop [out (transient []) root-count 0 input-tuples 0]
      (if (.hasNext keys)
        (let [owner   (.next keys)
              roots   (.get threads owner)
              facts   (.get messages owner)]
          (when (zero? (bit-and (count out) 4095)) (parallel/check!))
          (recur (conj! out [owner roots facts])
                 (+ root-count roots) (+ input-tuples facts)))
        {:rows (persistent! out) :root-count root-count
         :input-tuples input-tuples :group-count (.size threads)}))))

(defn- reduce-index
  [{:keys [summary physical-ir kernel ordered?] :as plan}
   snapshot ^Roaring64Bitmap ids choice samples]
  (let [[parts readers dynamic?]
        (if (= :reference-scan kernel)
          (let [[parts dynamic?]
                (scan-owners plan snapshot ids choice samples)]
            [parts (count parts) dynamic?])
          (let [[counts readers]
                (lookup-counts plan snapshot ids (:lookup-workers choice))]
            [[(count-owners plan counts)] readers false]))
        grouped (owner-result parts)]
    {:grouped grouped
     :summary (merge summary choice (dissoc grouped :rows)
                     {:physical-ir physical-ir
                      :window-size (.getLongCardinality ids)
                      :ordered-owner-lookup? ordered?
                      :dynamic-ranges? (and dynamic? (< 1 (long readers)))
                      :readers readers})}))

(defn- execute-grouping
  [{:keys [schema] :as plan} snapshot]
  (let [source (index/domain plan)]
    (when-let [scan (pipeline/prepare-index source schema)]
      (let [ids              (window-ids (merge plan scan) snapshot)
            [choice samples] (choose-access plan ids)
            ordered?         (and (= :scan (:access choice))
                                  optimizer/*ordered-owner-lookup?*)
            physical         (index/references source plan choice ordered?)]
        (when-let [bound (pipeline/prepare-index physical schema)]
          (reduce-index (merge plan bound) snapshot ids choice samples))))))

(defn- build-input
  "Use the shared observation and admission policy. Only start a scan if
  the entire date population can fit, including explicit sparse IDs."
  [pool store {:keys [lmdb schema-revision columns]} snapshot population]
  (let [{:keys [workers aids scan-columns]} columns
        ranges (index-scan/entity-ranges lmdb workers)
        read!  (fn [projection bounds]
                 (let [row (object-array 4)]
                   (columns/fold
                     projection bounds row (constantly nil) parallel/check!
                     true
                     (fn [interval consume ids?]
                       (index-scan/fold-entity-rows
                         lmdb aids scan-columns row consume parallel/check!
                         schema-revision ids? nil interval)))))
        run    (fn [projection]
                 (when projection
                   (parallel/map-read lmdb snapshot (partial read! projection)
                                      ranges)))]
    (binding [index-scan/*selective-materialization?* true]
      (second (columns/run pool store snapshot ranges
                           (assoc columns :full-rows population) run)))))

(defn- reduce-columns
  [{:keys [columns estimated-window root-keys summary]} parts slots rows report]
  (when-let [kernel (pipeline/prepare (:physical-ir columns) slots parts)]
    (let [estimate (* (long root-keys)
                      (/ (double estimated-window) (long rows)))
          capacity (max 16.0 (min 1048576.0 estimate))
          counts   (owner-counts)
          matched  (pipeline/reference-counts kernel parts capacity counts)
          grouped  (owner-result [counts])]
      {:grouped grouped
       :summary (merge summary (dissoc grouped :rows)
                       {:access :columns :readers 1 :window-size matched
                        :columnar (merge (or report {:mode :reuse :rows rows})
                                         (:report kernel))})})))

(defn- column-grouping
  [{:keys [^DB database lmdb columns date-attr] :as plan} snapshot]
  (when (and columns
             (not (lmdb/writing? lmdb))
             (not (db/pending-tx-cache? database)))
    (let [store      ^Store (.-store database)
          pool       (.-column-pool store)
          attrs      (:attrs columns)
          population (i/a-size store date-attr)
          report     (when (and (:workers columns)
                                (not (columns/available? pool lmdb attrs 1.0)))
                       (build-input pool store plan snapshot population))]
      (or
        (columns/with-input
          pool store lmdb attrs true
          (fn [parts slots ^long rows version]
            ;; A conjunction can omit dated entities without a reference
            ;; or owner. Such entities may still participate on one side.
            (when (and (= version snapshot)
                       (= rows population)
                       (pos? rows))
              (reduce-columns plan parts slots rows report))))
        (when report {:report report})))))

(defn- group-input [plan snapshot]
  (let [{:keys [grouped report] :as result} (column-grouping plan snapshot)]
    (cond
      grouped result
      (:requires-columns? plan) nil
      :else
      (when-let [result (execute-grouping plan snapshot)]
        (cond-> result
          report (assoc-in [:summary :columnar] report))))))

(defn execute
  "Aggregate within the caller's read snapshot. A schema change invalidates
   the cardinality proof and requests the conventional replan."
  [context {:keys [lmdb schema-revision] :as plan}]
  (let [rtx (i/get-rtx lmdb)]
    (try
      (when (= (long schema-revision) (metadata/schema-revision lmdb))
        (when-let [{:keys [grouped summary]}
                   (binding [storage/*parallel-list-scan?* false]
                     (group-input plan (parallel/snapshot-id rtx)))]
          (assoc context :rels [] :late-clauses []
                 :fused-aggregation grouped
                 :fused-aggregation-plan summary)))
      (finally (i/return-rtx lmdb rtx)))))

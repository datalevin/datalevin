;;
;; Copyright (c) Huahai Yang. All rights reserved.
;; The use and distribution terms for this software are covered by the
;; Eclipse Public License 2.0 (https://opensource.org/license/epl-2-0)
;; which can be found in the file LICENSE at the root of this distribution.
;; By using this software in any fashion, you are agreeing to be bound by
;; the terms of this license.
;; You must not remove this notice, or any other, from this software.
;;
(ns ^:no-doc datalevin.query.plan.hash-join
  "Execute ordinary hash joins, batched probes, and sideways information
  passing."
  (:refer-clojure :exclude [update assoc])
  (:require
   [datalevin.bits :as b]
   [datalevin.constants :as c]
   [datalevin.db :as db]
   [datalevin.inline :refer [update assoc]]
   [datalevin.interface :as i]
   [datalevin.join :as j]
   [datalevin.pipe :as p]
   [datalevin.query.execute.pipeline :as pipeline]
   [datalevin.query.optimizer.column-access :as column]
   [datalevin.query.optimizer.hash-probe :as probe]
   [datalevin.query.optimizer.range :as qor]
   [datalevin.query.plan.columns :as cols]
   [datalevin.query.plan.physical-ir :as ir]
   [datalevin.query.predicate :as qpred]
   [datalevin.relation :as r]
   [datalevin.storage :as storage]
   [datalevin.storage.columns :as columns]
   [datalevin.storage.scan :as scan]
   [datalevin.timeout :as timeout])
  (:import
   [datalevin.storage Store]
   [java.nio ByteBuffer]
   [java.util BitSet Collection List]
   [java.util.concurrent CompletableFuture ConcurrentHashMap]
   [datalevin.db DB]
   [org.eclipse.collections.impl.list.mutable FastList]
   [org.roaringbitmap.longlong Roaring64Bitmap]))

(defn- sip-domain-future
  ^CompletableFuture [^ConcurrentHashMap domains domain-id]
  (when (and domain-id
             domains)
    (or (.get domains domain-id)
        (let [created (CompletableFuture.)]
          (or (.putIfAbsent domains domain-id created) created)))))

(defn reusable-domain-capture
  [domains domain-id]
  (when-let [future (sip-domain-future domains domain-id)]
    (let [bitmap (b/bitmap64)]
      (fn
        ([] (.complete ^CompletableFuture future bitmap))
        ([v]
         (when (integer? v)
           (b/bitmap64-add bitmap (long v))))))))

(def late-sip? probe/late-sip?)

(declare hash-join-execute-into)

(defn hash-join-execute
  [db in-cols tgt-steps ^List tuples execute-steps target]
  (let [out (FastList. (.size tuples))]
    (hash-join-execute-into db in-cols tgt-steps tuples out
                            execute-steps target)
    out))

(defrecord HashJoinCountSink [total])

(defn- join-scan
  [target scan parts slots domains input sink]
  (let [plan (ir/hash-plan scan target)]
    (when-let [kernel (pipeline/prepare plan slots parts domains)]
      (when (pipeline/hash-join kernel parts input sink)
        (pipeline/report! (:explain target) plan)
        true))))

(defn column-join-into
  "Return true only after a complete join. Never retry after a sink error."
  [{:keys [^Store store attrs] :as target} ^List tuples sink]
  (when (and store
             (instance? Collection sink))
    (columns/with-input
      (.-column-pool store) store (.-lmdb store) attrs
      (fn [parts slots rows]
        (when (or (< 1 (count attrs))
                  (<= (long rows) (.size tuples)))
          (let [scan (pipeline/leased-scan (cons nil attrs) slots parts [])]
            (join-scan target scan parts slots nil tuples sink)))))))

(defn hash-join-execute-into
  ([db in-cols tgt-steps tuples sink execute-steps target]
   (when (and tuples
              (pos? (.size ^List tuples)))
     (if (column-join-into target tuples sink)
       sink
       (let [tgt-rel (execute-steps nil db tgt-steps)]
         (hash-join-execute-into in-cols tgt-rel tuples sink)))))
  ([in-cols tgt-rel tuples sink]
   (when (and tuples
              (pos? (.size ^List tuples)))
     (let [in-rel (r/relation! (cols/cols->attrs in-cols) tuples)]
       (if (instance? HashJoinCountSink sink)
         (vreset! (:total sink)
                  (j/hash-join-row-count
                    in-rel tgt-rel timeout/assert-time-left))
         (j/hash-join-into in-rel tgt-rel sink))))))

(defn normal-hash-join-execute-pipe
  [db in-cols tgt-steps src sink execute-steps target]
  ;; Do not hold a lease while waiting on an upstream producer.
  (let [tgt-rel (when-not target (execute-steps nil db tgt-steps))
        input   (p/materialize src)]
    (if target
      (hash-join-execute-into db in-cols tgt-steps input sink execute-steps
                              target)
      (hash-join-execute-into in-cols tgt-rel input sink))))

(defn- sip-target-attr
  [link]
  (case (:type link)
    :val-eq ((:attrs link) (:tgt link))
    (:attr link)))

(defn- sip-input-var
  [link link-e]
  (if (identical? (:type link) :val-eq)
    (:var link)
    link-e))

(defn reusable-sip-bitmap
  [step domains explain]
  (when-let [future (sip-domain-future domains (:sip-domain-id step))]
    (timeout/assert-time-left)
    (let [bitmap      (.get ^CompletableFuture future)
          cardinality (b/bitmap64-cardinality bitmap)
          useful?     (probe/reuse-domain? cardinality (long (:in-size step))
                                           (long (:tgt-size step)))]
      (timeout/assert-time-left)
      (when explain
        (locking explain
          (vswap! explain update :reusable-sip-domains (fnil conj [])
                  {:var (:sip-domain-var step)
                   :primary-var (get-in step [:link :var])
                   :target-attr (:sip-target-attr step)
                   :domain-size cardinality
                   :input-size (long (:in-size step))
                   :target-size (long (:tgt-size step))
                   :used? useful?})))
      (when useful? bitmap))))

(defn- hash-probe-domain
  [^List input ^long index]
  (let [bitmap (b/bitmap64)
        limit  (long c/hash-join-max-probe-keys)]
    (loop [n 0]
      (if (< n (.size input))
        (let [_ (when (zero? (bit-and n 4095)) (timeout/assert-time-left))
              v (aget ^objects (.get input n) index)]
          ;; Do not truncate floating point, arbitrary precision or nil keys.
          ;; The full hash join retains their normal comparison semantics.
          (if (int? v)
            (do
              (b/bitmap64-add bitmap (long v))
              ;; The number of rows seen also bounds the distinct keys.
              (if (or (< n limit)
                      (<= (b/bitmap64-cardinality bitmap) limit))
                (recur (inc n))
                {:reason :domain-limit}))
            {:reason :unsupported-key}))
        {:bitmap bitmap
         :domain-size (b/bitmap64-cardinality bitmap)}))))

(defn- posting-count
  "Count a bounded slice of the distinct keys. Scalar reads cover short
  tails and stores where the packed native operation is unavailable."
  ^long [store attr ^List keys]
  (if-let [^longs degrees (storage/long-key-batch-counts store attr keys 0)]
    (areduce degrees i n 0 (+ n (aget degrees i)))
    (loop [i 0
           n 0]
      (if (< i (.size keys))
        (let [k (aget ^objects (.get keys i) 0)]
          (timeout/assert-time-left)
          (recur (inc i) (+ n (long (i/av-size store attr k)))))
        n))))

(defn- hash-probe-cost
  [^DB database target {:keys [bitmap domain-size]}]
  (let [keys     (FastList.)
        values   (.getLongIterator ^Roaring64Bitmap bitmap)
        measure  (fn [^long i ^long end]
                   (dotimes [_ (- end i)]
                     (.add keys (object-array [(.next values)])))
                   (posting-count (.-store database) (:attr target)
                                  (.subList keys i end)))
        decision (probe/decide database target (long domain-size) measure)]
    (cond-> decision
      (not= :scan (:method decision)) (assoc :keys keys))))

(defn- visit-postings
  [^DB database attr keys visit]
  (let [store ^Store (.-store database)
        props (get (db/-schema database) attr)]
    (scan/visit-ave-entities
      (.-lmdb store) (:db/aid props) (:db/valueType props) keys
      timeout/assert-time-left visit)))

(defn- posting-tuples
  "The keys are already distinct. Stream the requested columns without
  sorting or grouping the same keys again."
  [^DB database attr keys include-key?]
  (let [out (FastList.)]
    (visit-postings
      database attr keys
      (if include-key?
        (fn [k e] (.add out (object-array [e k])))
        (fn [_ e] (.add out (object-array [e])))))
    out))

(defn- bitmap-tuples
  "Keep possible entity matches in the original point scan order.
  The merge and exact hash join still check every retained candidate."
  [^DB database init attr {:keys [keys bitmap-bits]}]
  (let [lmdb (.-lmdb ^Store (.-store database))
        aid  (:db/aid (get (db/-schema database) (:attr init)))
        bits (BitSet. (int bitmap-bits))
        mask (dec (long bitmap-bits))
        out  (FastList.)]
    (visit-postings database attr keys
                    (fn [_ e] (.set bits (int (bit-and mask (long e))))))
    (doseq [[[_ v]] (:range init)]
      (timeout/assert-time-left)
      (i/visit-list
        lmdb c/ave
        (fn [^ByteBuffer row]
          (timeout/assert-time-left)
          (let [e (.getLong row 0)]
            (when (.get bits (int (bit-and mask e)))
              (.add out (object-array [e v])))))
        (b/indexable nil aid v :db.type/string c/g0) :avg :id true))
    out))

(defn- probe-hash-target
  [database tgt-steps attr keys step-execute]
  (let [tuples (posting-tuples database attr keys true)]
    (r/relation! (cols/cols->attrs (:cols (peek tgt-steps)))
                 (reduce #(step-execute %2 database %1)
                         tuples (rest tgt-steps)))))

(defn- indexed-sip-init
  "Each entity occurs in at most one posting for a scalar attribute."
  [database init attr {:keys [keys method] :as choice} lookup]
  (assoc init :result
         (if (= method :posting-bitmap)
           (bitmap-tuples database init attr choice)
           (let [entities (posting-tuples database attr keys false)]
             (db/-eav-scan-v-list database entities 0 lookup)))))

(defn- batched-target-relation
  [database steps target decision step-execute execute-steps]
  (cond
    (:reason decision)
    (execute-steps nil database steps)

    (:lookup target)
    (let [init (indexed-sip-init database (first steps) (:attr target)
                                 decision (:lookup target))]
      (execute-steps nil database (assoc steps 0 init)))

    :else
    (probe-hash-target
      database steps (:attr target) (:keys decision) step-execute)))

(defn batched-hash-join-execute-into
  "Price the available input keys before reading the target. A piped secondary
  lookup buffers only a small prefix before reverting to the original scan."
  ([database in-cols tgt-steps target input sink step-execute execute-steps
    explain]
   (batched-hash-join-execute-into
     database in-cols tgt-steps target input nil sink
     step-execute execute-steps explain))
  ([database in-cols tgt-steps target ^List input src sink
    step-execute execute-steps explain]
   (let [limit (probe/input-limit target (nil? src))]
     (when src
       (if limit
         (loop []
           (when (< (.size input) (long limit))
             (when-let [tuple (p/produce src)]
               (.add input tuple)
               (recur))))
         (p/drain-to src input)))
     (when (and input
                (pos? (.size input)))
       (let [large?   (and limit
                           (>= (.size input) (long limit)))
             domain   (if large? {:reason :input-limit}
                          (hash-probe-domain input (:index target)))
             decision (if (:reason domain)
                        (assoc domain :method :scan :degree-lookups 0)
                        (hash-probe-cost database target domain))
             tgt-rel  (batched-target-relation
                        database tgt-steps target decision
                        step-execute execute-steps)]
         ;; The rest of the input can be produced while the target scan runs.
         (when (and large?
                    src) (p/drain-to src input))
         (when explain
           (locking explain
             (vswap! explain update :batched-hash-targets (fnil conj [])
                     (assoc (dissoc decision :keys)
                            :attr (:attr target)
                            :used? (nil? (:reason decision))
                            :input-rows (.size input)
                            :initial-rows (:initial-rows target)
                            :target-rows (.size ^List (:tuples tgt-rel))))))
         (hash-join-execute-into in-cols tgt-rel input sink))))))

(defn- build-sip-bitmap
  "Build a 64-bit bitmap from the values at col-idx in input tuples"
  [^List input ^long col-idx]
  (let [bm (b/bitmap64)]
    (dotimes [i (.size input)]
      (let [tuple ^objects (.get input i)
            v     (aget tuple col-idx)]
        (when (integer? v)
          (b/bitmap64-add bm (long v)))))
    bm))

(defn- values->ranges
  "Convert a collection of values to single-value ranges"
  [values]
  (mapv (fn [v] [[:closed v] [:closed v]]) values))

(defn- compose-pred
  "Compose a new predicate with an existing one"
  [existing-pred new-pred]
  (qpred/combine-predicates existing-pred new-pred false))

(defn- find-attr-in-attrs-v
  "Find the index of attr in attrs-v and return [index opts]"
  [attrs-v attr]
  (reduce-kv
    (fn [_ i [a opts]]
      (when (= a attr)
        (reduced [i opts])))
    nil attrs-v))

(defn- restrict-ranges [existing domain]
  ;; A nil range requests the whole attribute. Preserve an empty intersection.
  (cond
    (= :empty-range existing) []
    existing (or (qor/intersect-ranges existing domain) [])
    :else domain))

(defn- modify-init-step-for-sip
  "Modify InitStep with SIP optimization - either ranges or bitmap pred"
  [init-step bm]
  (let [cardinality (b/bitmap64-cardinality bm)]
    (if (<= cardinality ^long c/sip-range-threshold)
      (let [values     (b/bitmap64->longs bm)
            new-ranges (values->ranges values)
            old-range  (:range init-step)]
        (assoc init-step :range (restrict-ranges old-range new-ranges)))
      (let [min-v     (b/bitmap64-min bm)
            max-v     (b/bitmap64-max bm)
            new-range [[[:closed min-v] [:closed max-v]]]
            old-range (:range init-step)
            bm-pred   (qpred/shareable-predicate
                        (fn [v] (b/bitmap64-contains? bm v)))
            old-pred  (:pred init-step)]
        (assoc init-step
               ;; Roaring orders keys unsigned. For mixed signs the two
               ;; extrema give no signed interval. Keep the bitmap filter.
               :range (if (> min-v max-v)
                        old-range
                        (restrict-ranges old-range new-range))
               :pred (compose-pred old-pred bm-pred))))))

(defn- modify-merge-scan-step-for-sip
  "Modify MergeScanStep attrs-v to add bitmap predicate for join attr"
  [merge-step bm join-attr]
  (let [attrs-v (:attrs-v merge-step)
        bm-pred (qpred/shareable-predicate
                  (fn [v] (b/bitmap64-contains? bm v)))
        new-attrs-v
        (mapv (fn [[a opts :as entry]]
                (if (= a join-attr)
                  [a (-> opts
                         (update :pred #(compose-pred % bm-pred))
                         (dissoc :range-pred? :disjoint-range-pred?))]
                  entry))
              attrs-v)]
    (assoc merge-step :attrs-v new-attrs-v)))

(defn- apply-sip-to-tgt-steps
  "Apply SIP optimization to the target step that scans the join attribute."
  [tgt-steps bm join-attr step-type]
  (let [tgt-steps (vec tgt-steps)
        init-step (first tgt-steps)
        init-attr (:attr init-step)]
    (if (= init-attr join-attr)
      (assoc tgt-steps 0 (modify-init-step-for-sip init-step bm))
      (if-let [merge-index
               (first
                 (keep-indexed
                   (fn [i step]
                     (when (and (= :merge (step-type step))
                                (find-attr-in-attrs-v
                                  (:attrs-v step) join-attr))
                       i))
                   tgt-steps))]
        (assoc tgt-steps merge-index
               (modify-merge-scan-step-for-sip
                 (tgt-steps merge-index) bm join-attr))
        tgt-steps))))

(def ^:dynamic *stream-sip?* true)

(defn- with-column-sip
  "A merge puts the target in entity order. Preserve narrow AVE ranges
  and small probes. Consume selected offsets under the projection lease."
  [{:keys [database ^Store store attrs right-key]} attr bitmap cardinality
   consume]
  (when (and store
             (< 1 (count attrs))
             (pos? (long right-key))
             (= attr (nth attrs (dec (long right-key))))
             (< (long c/sip-range-threshold) (long cardinality)))
    (let [lmdb (.-lmdb store)
          low  (b/bitmap64-min bitmap)
          high (b/bitmap64-max bitmap)]
      ;; Roaring orders longs unsigned. Keep signed and widely spaced
      ;; domains on the existing path. Spend at most one word per key
      ;; and one bit per target row on the temporary membership bitmap.
      (when (and (<= 0 low high)
                 (< (- high low)
                    (min Integer/MAX_VALUE (* 64 (long cardinality)))))
        (columns/with-input
          (.-column-pool store) store lmdb attrs true
          (fn [parts slots rows snapshot]
            (when (and (< (- high low) (long rows))
                       (or (not= attr (first attrs))
                           (column/broad-sip-range? database attr low high
                                                    rows)))
              (let [test {:op :membership :slot right-key :domain :sip}
                    scan (pipeline/leased-scan (cons nil attrs)
                                               slots parts [test])]
                (consume lmdb snapshot parts slots scan)))))))))

(defn column-sip-relation
  "Return the filtered target, or ::joined after streaming to a supplied
  sink. A rejected input has emitted nothing and can use ordinary tuples."
  ([target steps attr bitmap cardinality]
   (column-sip-relation target steps attr bitmap cardinality nil nil))
  ([target steps attr bitmap cardinality input sink]
   (with-column-sip
     target attr bitmap cardinality
     (fn [lmdb snapshot parts slots scan]
       (let [domains {:sip bitmap}]
         (if (and *stream-sip?*
                  (instance? Collection sink)
                  (join-scan target scan parts slots domains input sink))
           ::joined
           (let [cols (cols/cols->attrs (:cols (peek steps)))
                 sink {:op :project :format :tuples
                       :outputs (vec (range (count cols)))}
                 plan (assoc scan :sink sink)]
             (when-let [{:keys [filters projection]}
                        (pipeline/prepare plan slots parts domains)]
               (when-let [ts (columns/project lmdb snapshot parts slots
                                              filters projection)]
                 (pipeline/report! (:explain target) plan)
                 (r/relation! cols ts))))))))))

(defn- indexed-sip
  [database steps attr bitmap cardinality]
  (let [init (first steps)]
    (when (and (:sip-lookup init)
               (<= (long cardinality) (long c/hash-join-max-probe-keys))
               (not (db/pending-tx-cache? database)))
      (let [domain {:bitmap bitmap :domain-size cardinality}
            target {:attr attr :initial-rows (:mcount init)
                    :bitmap? (:bitmap? init)}
            choice (hash-probe-cost database target domain)]
        (when (:keys choice)
          (indexed-sip-init database init attr choice (:sip-lookup init)))))))

(defn- sip-join-into
  [database steps bitmap cardinality attr step-type execute-steps target
   in-cols input sink src]
  (let [indexed (indexed-sip database steps attr bitmap cardinality)
        target  (when-not indexed target)
        ;; Overlap the ordinary target scan with the upstream expansion.
        ;; Only wait first when we can probe a resident projection.
        wait?   (and src
                     target
                     *stream-sip?*
                     (instance? Collection sink)
                     (< (long c/sip-range-threshold) (long cardinality))
                     (let [store ^Store (:store target)]
                       (columns/available? (.-column-pool store) (.-lmdb store)
                                           (:attrs target) 1.0)))]
    (when wait? (p/drain-to src input))
    (let [ready? (or (nil? src) wait?)
          rel    (or (column-sip-relation target steps attr bitmap cardinality
                                          input (when ready? sink))
                     (execute-steps nil database
                       (if indexed
                         (assoc steps 0 indexed)
                         (apply-sip-to-tgt-steps
                           steps bitmap attr step-type))))]
      (when-not ready? (p/drain-to src input))
      (when-not (identical? ::joined rel)
        (hash-join-execute-into in-cols rel input sink))
      sink)))

(defn sip-execute-pipe
  "Execute hash join with SIP (Sideways Information Passing) optimization.
   Called when SIP is determined to be beneficial."
  [db link link-e in-cols tgt-steps ^FastList input sink
   step-type execute-steps & [target]]
  (let [join-attr   (sip-target-attr link)
        col-idx     (cols/find-index (sip-input-var link link-e) in-cols)
        bm          (build-sip-bitmap input col-idx)
        cardinality (b/bitmap64-cardinality bm)]
    (when (pos? cardinality)
      (sip-join-into db tgt-steps bm cardinality join-attr step-type
                     execute-steps target in-cols input sink nil))))

(defn sip-hash-join-execute
  "Execute hash join with SIP optimization (for -execute path)"
  [db link link-e in-cols tgt-steps input step-type execute-steps & [target]]
  (when (and input
             (pos? (.size ^List input)))
    (let [join-attr   (sip-target-attr link)
          col-idx     (cols/find-index (sip-input-var link link-e) in-cols)
          bm          (build-sip-bitmap input col-idx)
          cardinality (b/bitmap64-cardinality bm)]
      (if (pos? cardinality)
        (sip-join-into db tgt-steps bm cardinality join-attr step-type
                       execute-steps target in-cols input
                       (FastList. cardinality) nil)
        (FastList.)))))

(defn reusable-sip-hash-join-execute
  "Execute a hash join using a domain captured before input expansion."
  [db target-attr in-cols tgt-steps input bitmap
   step-type execute-steps & [target]]
  (if (and input
           (pos? (.size ^List input)))
    (sip-join-into db tgt-steps bitmap (b/bitmap64-cardinality bitmap)
                   target-attr step-type execute-steps target in-cols
                   input (FastList. (.size ^List input)) nil)
    (FastList.)))

(defn reusable-sip-hash-join-execute-pipe
  "Join with a captured domain while overlapping independent storage scans."
  [db target-attr in-cols tgt-steps src sink bitmap
   step-type execute-steps & [target]]
  (sip-join-into db tgt-steps bitmap (b/bitmap64-cardinality bitmap)
                 target-attr step-type execute-steps target in-cols
                 (FastList.) sink src))

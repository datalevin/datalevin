;;
;; Copyright (c) Huahai Yang. All rights reserved.
;; The use and distribution terms for this software are covered by the
;; Eclipse Public License 2.0 (https://opensource.org/license/epl-2-0)
;; which can be found in the file LICENSE at the root of this distribution.
;; By using this software in any fashion, you are agreeing to be bound by
;; the terms of this license.
;; You must not remove this notice, or any other, from this software.
;;
(ns ^:no-doc datalevin.query.optimizer.degree
  "Measure AVE posting degrees over key positions in one read view.
  A reporter is optional and runs once per acquisition, outside the loop."
  (:require
   [clojure.core.reducers :as rd]
   [datalevin.custom-datalog :as cd]
   [datalevin.db :as db]
   [datalevin.interface :refer [av-range-size av-size]]
   [datalevin.lmdb :as lmdb]
   [datalevin.pipe :as p]
   [datalevin.query.resolve :as qresolve]
   [datalevin.storage :as storage]
   [datalevin.timeout :as timeout]
   [datalevin.util :as u])
  (:import
   [datalevin.db DB]
   [datalevin.storage Store]
   [java.util ArrayList BitSet HashMap IdentityHashMap LinkedHashSet List
    Random]
   [java.util.concurrent ThreadLocalRandom]
   [org.eclipse.collections.impl.map.mutable.primitive IntIntHashMap]
   [org.eclipse.collections.impl.set.mutable.primitive LongHashSet]))

(defn- overlay-summary [db ^List rows attr index report!]
  (let [n (.size rows)]
    (when report! (report! :scalar n))
    (loop [i 0 hits 0 total 0]
      (if (< i n)
        (let [value (aget ^objects (.get rows i) index)
              d     (long (db/-count db [nil attr value]))]
          (recur (inc i) (if (pos? d) (inc hits) hits) (+ total d)))
        {:n n :hits hits :sum total}))))

(defn- stored-total
  [^DB db tuples attr index report!]
  (let [store      (.-store db)
        ^List rows (p/remove-end-scan tuples)]
    (if-let [degrees (when (instance? Store store)
                       (storage/long-key-batch-counts store attr rows index))]
      (do (when report! (report! :batch (.size rows)))
          (areduce degrees i total 0 (+ total (aget degrees i))))
      (let [counts (rd/map #(av-size store attr (aget ^objects % index)) rows)]
        (when report! (report! :scalar (.size rows)))
        ;; A write transaction belongs to the calling thread.
        (if (and (instance? Store store)
                 (lmdb/writing? (.-lmdb ^Store store)))
          (reduce + 0 counts)
          (rd/fold + counts))))))

(defn total [db tuples attr index report!]
  (if (db/pending-tx-cache? db)
    (:sum (overlay-summary db (p/remove-end-scan tuples) attr index report!))
    (stored-total db tuples attr index report!)))

(defn- repeated-probes?
  "The sample cursor already shares adjacent probes. Prefer native grouping
  only when the first 32 rows show substantial nonadjacent reuse."
  [^List rows index]
  (let [seen (LongHashSet. 32)]
    (loop [i       0
           prev    0
           repeats 0]
      (cond
        (>= repeats 6) true
        (= i 32)       false
        :else
        (let [v (aget ^objects (.get rows i) index)]
          (when (instance? Long v)
            (let [k (long v)]
              (recur (inc i) k
                     (if (or (.add seen k) (= k prev))
                       repeats
                       (inc repeats))))))))))

(defn- cursor-probes
  "The single cursor shares a probe across consecutive equal long keys."
  ^long [^List rows index]
  (loop [i 0 last-key 0 probes 0]
    (if (< i (.size rows))
      (let [k (long (aget ^objects (.get rows i) index))]
        (recur (inc i) k
               (if (and (pos? i)
                        (= k last-key)) probes (inc probes))))
      probes)))

(defn- read-summary
  [^DB db ^List rows attr index report!]
  (let [store   (.-store db)
        n       (.size rows)
        local?  (instance? Store store)
        degrees (when (and local?
                           (storage/batch-count-size? n)
                           (repeated-probes? rows index))
                  (storage/long-key-batch-counts store attr rows index))]
    (or (when (and local?
                   (>= n 32)
                   (nil? degrees))
          (when-let [result (storage/long-key-fanout-summary
                              store attr rows index)]
            (when report! (report! :cursor (cursor-probes rows index)))
            result))
        (loop [i    0
               hits 0
               sum  0.0]
          (if (< i n)
            (let [degree (if degrees
                           (aget degrees i)
                           (let [^objects row (.get rows i)]
                             (long (av-size store attr (aget row index)))))]
              (recur (u/long-inc i) (if (pos? degree) (inc hits) hits)
                     (+ sum degree)))
            (do (when report! (report! (if degrees :batch :scalar) n))
                {:n n :sum sum :hits hits}))))))

(defn sample-span
  "A single posting counts a repeated key. A rank difference counts
  consecutive integer keys once each. Reject gaps, mixed repeats and
  other orderings without sorting or retaining the producer."
  [^List rows index]
  (let [n     (.size rows)
        value (fn [i] (aget ^objects (.get rows (int i)) (int index)))
        a     (when (> n 1) (value 0))
        b     (when a (value (dec n)))]
    (when (and (instance? Long a)
               (instance? Long b))
      (let [lo   (long a)
            hi   (long b)
            same (= lo hi)]
        (when (and (or same
                       (and (< lo hi)
                            (= hi (unchecked-add lo (dec n)))))
                   (loop [i 1]
                     (or (= i (dec n))
                         (let [v (value i)]
                           (and (instance? Long v)
                                (= (long v) (if same lo (+ lo i)))
                                (recur (inc i)))))))
          {:method (if same :posting :ranks)
           :lo lo :hi hi :positions n})))))

(defn span-total
  "Return a multiplicity-weighted total over the sampled positions."
  ^double [^DB db attr {:keys [method lo hi positions]}]
  (timeout/assert-time-left)
  (if (= method :posting)
    (* (double positions) (long (av-size (.-store db) attr lo)))
    (double (av-range-size (.-store db) attr lo hi))))

(defn batch-reader
  "Draw without replacement from the producer's surviving positions.
  AVE samples can be in key order. A partial Fisher-Yates shuffle tracks
  just the positions displaced by paid draws, even on a large expansion."
  [db ^List rows attr index report!]
  (let [draw
        (delay
          (let [moved (IntIntHashMap.)
                ^Random rng
                (if-some [seed u/*reservoir-sampling-seed*]
                  (Random. (bit-xor (long seed) 0x67cf529d))
                  (ThreadLocalRandom/current))]
            (fn [^long i]
              (let [j (+ i (.nextInt rng (int (- (.size rows) i))))
                    k (.getIfAbsent moved (int j) (int j))]
                (.put moved (int j) (.getIfAbsent moved (int i) (int i)))
                (.get rows k)))))]
    (fn [start end]
      (timeout/assert-time-left)
      (let [n     (- (long end) (long start))
            batch (ArrayList. (int n))
            pick  @draw]
        (dotimes [i n]
          (.add batch (pick (+ (long start) i))))
        (read-summary db batch attr index report!)))))

(defn- stable-fanout?
  [n population sum bound floor]
  ;; Two-sided Hoeffding–Serfling interval, sharing 5% error across
  ;; the interim looks. Compare the guarded estimate at 10% tolerance.
  (let [n          (long n)
        population (long population)
        bound      (double bound)
        floor      (double floor)
        mean       (/ (double sum) n)
        radius     (* bound
                      (Math/sqrt (/ (* (- 1.0 (/ (double (dec n)) population))
                                       (if (> population 128) (Math/log 80.0)
                                         (Math/log 40.0)))
                                    (* 2.0 n))))
        ratio      (max floor mean)]
    (and (>= (max floor (- mean radius)) (* 0.90 ratio))
         (<= (max floor (min bound (+ mean radius))) (* 1.10 ratio)))))

(defn- bounded-fanout-summary
  [^DB db ^List rows attr index bound floor]
  (let [store       (.-store db)
        bound       (long bound)
        size        (.size rows)
        last-look   (if (> size 128) 128 32)
        seen        (BitSet. size)
        ;; Separate the target draws from the seeded source-row sampler.
        ^Random rng (if-some [seed u/*reservoir-sampling-seed*]
                      (Random. (bit-xor (long seed) 0x67cf529d))
                      (ThreadLocalRandom/current))]
    (loop [n   0
           sum 0.0]
      (let [rank         (loop [i (.nextInt rng size)]
                           (if (.get seen i) (recur (.nextInt rng size)) i))
            ^objects row (.get rows rank)
            d            (long (av-size store attr (aget row index)))
            count'       (inc n)
            total        (+ sum d)]
        (.set seen rank)
        (cond
          (and (<= d bound)
               (or (= count' 32) (= count' 128))
               (stable-fanout? count' size total bound floor))
          {:n count' :sum total}

          ;; Finish in source order after the last look or a contradicted bound.
          (or (> d bound) (= count' last-look))
          (loop [i   (.nextClearBit seen 0)
                 sum total]
            (if (< i size)
              (let [^objects t (.get rows i)]
                (recur (.nextClearBit seen (inc i))
                       (+ sum (double (av-size store attr (aget t index))))))
              {:n size :sum sum}))

          :else (recur count' total))))))

(defn- sampled-fanout-summary
  [^DB db ^List rows attr index floor report!]
  (cond
    (db/pending-tx-cache? db) (overlay-summary db rows attr index report!)
    (nil? floor) (read-summary db rows attr index report!)

    ;; For a unique AV, every possible mean is already at or below the floor.
    (and (>= (double floor) 1.0)
         (:db/unique ((db/-schema db) attr)))
    (do (when report! (report! :upper-bound 1))
        ^{:max-degree 1 :source :schema} {:n 0 :sum 0.0})

    :else
    (let [snapshot (db/runtime-opt db :sample-fanout-bounds)
          bound    (get (:attributes snapshot) attr)
          store    (.-store db)]
      (if (and (integer? bound)
               (<= 0 bound 4)
               (or (<= (long bound) (double floor)) (> (.size rows) 32))
               (= (:max-tx snapshot) (.-max-tx db))
               (instance? Store store)
               (not (db/pending-tx-cache? db))
               (not (lmdb/writing? (.-lmdb ^Store store))))
        (let [kv (.-lmdb ^Store store)]
          ;; A retained DB can share a live index with a newer DB. Read the
          ;; durable revision and the degree lookups in one native snapshot.
          (cd/with-snapshot kv
            (cond
              (not= (.-max-tx db) (storage/transaction-max-tx kv))
              (read-summary db rows attr index report!)
              (<= (long bound) (double floor))
              (do (when report! (report! :upper-bound bound))
                  (with-meta {:n 0 :sum 0.0}
                    {:max-degree bound :source :snapshot-bound}))
              :else
              (let [summary (bounded-fanout-summary
                              db rows attr index bound floor)]
                (when report! (report! :scalar (:n summary)))
                summary))))
        (read-summary db rows attr index report!)))))

(defn summary-cached
  "Reuse a summary only for the identical tuple list, key slot, attribute
  and stopping rule. The guarded shortcut omits hits."
  [^DB db ^IdentityHashMap cache tuples attr index floor report!]
  (let [^HashMap entries (or (.get cache tuples)
                             (let [m (HashMap.)]
                               (.put cache tuples m)
                               m))
        k                [::link-follow-summary attr index floor]]
    (if-let [summary (.get entries k)]
      (do (when report! (report! :reuse 0))
          summary)
      (let [summary (sampled-fanout-summary
                      db (p/remove-end-scan tuples) attr index floor report!)]
        (.put entries k summary)
        summary))))

(defn- or-sizes
  "Collect the same distinct free keys that the native lookup memoizes.
  Leave multiplicity to the shared counting loop."
  [{:keys [^HashMap or-by-bound free-var-idx]} supply]
  (let [keys (LinkedHashSet.)]
    (doseq [matches (.values or-by-bound)
            ^objects match matches]
      (.add keys (aget match (int free-var-idx))))
    (when-some [values (supply keys)]
      (let [sizes (HashMap.)]
        (run! (fn [[k v]] (.put sizes k v)) (map vector keys values))
        sizes))))

(defn or-total
  "Count the linked output of an or-join sample."
  ([db sources rules cache tuples link index report!]
   (or-total db sources rules cache tuples link index report! nil))
  ([db sources rules cache tuples
    {:keys [clause bound-var free-vars tgt-attr]} index report! supply]
   (let [built (qresolve/or-join-build-cached
                 cache sources rules tuples clause bound-var index free-vars
                 report!)
         sizes (when (and supply
                          built)
                 (or-sizes built supply))]
     (when (and report!
                sizes)
       (report! :provider (.size ^HashMap sizes)))
     (qresolve/or-join-count-built
       db tuples index tgt-attr built (when-not sizes report!) sizes))))

;;
;; Copyright (c) Huahai Yang. All rights reserved.
;; The use and distribution terms for this software are covered by the
;; Eclipse Public License 2.0 (https://opensource.org/license/epl-2.0)
;; which can be found in the file LICENSE at the root of this distribution.
;; By using this software in any fashion, you are agreeing to be bound by
;; the terms of this license.
;; You must not remove this notice, or any other, from this software.
;;
(ns ^:no-doc datalevin.query.execute.triangle-index
  "Intersect reference postings on one local snapshot."
  (:require
   [datalevin.bits :as bits]
   [datalevin.constants :as c]
   [datalevin.custom-data :as custom]
   [datalevin.db :as db]
   [datalevin.interface :as i]
   [datalevin.kv :as kv]
   [datalevin.lmdb :as l]
   [datalevin.query.parallel :as parallel]
   [datalevin.scan :as cursor]
   [datalevin.storage.metadata :as metadata]
   [datalevin.storage.scan :as scan])
  (:import
   [datalevin.binding.cpp CppLMDB]
   [datalevin.db DB]
   [java.lang AutoCloseable]
   [java.nio ByteBuffer]
   [org.eclipse.collections.impl.list.mutable.primitive LongArrayList]
   [org.eclipse.collections.impl.set.mutable.primitive LongHashSet]))

(def ^:dynamic *access*
  "Force :postings or :hash for comparisons within the memory budget."
  nil)

(def ^:const min-driver-rows 256)

(defn- ref-attr [lmdb rtx attr]
  (let [props (custom/metadata-value-at lmdb rtx c/schema attr :attr)]
    (when (and (= :db.type/ref (:db/valueType props))
               (integer? (:db/aid props))
               (not (:db/noindex props)))
      props)))

(defn hash-fits?
  "Allow one neighbor set per source ID. A reverse closing edge needs
  another index only if the same relation is also traversed forward."
  [sizes [ab bc ac] cycle?]
  (let [extra (if (and cycle?
                       (or (= ac ab)
                           (= ac bc)))
                (long (sizes ac)) 0)]
    (<= (* 192 (+ (long (reduce + (vals sizes))) extra))
        (quot (.maxMemory (Runtime/getRuntime)) 8))))

(defn- choose-access
  "A functional driver visits each a once. For many-valued drivers
  repeated seeks can dominate, especially on a self-join where one scan
  builds all indexes. Keep very asymmetric joins on selective probes."
  [props sizes [ab bc ac :as attrs] cycle?]
  (let [n       (long (sizes ab))
        largest (long (apply max (vals sizes)))
        many?   #(= :db.cardinality/many (:db/cardinality (props %)))
        hash?   (and (<= largest (* 8 n))
                     (hash-fits? sizes attrs cycle?))]
    (when (and (<= min-driver-rows n)
               (<= n (* 4 (long (apply min (vals sizes)))))
               (some many? attrs))
      (cond
        (and hash?
             (or (= *access* :hash)
                 (and (nil? *access*)
                      (many? ab))))
        :hash

        ;; Two reusable primitive lists, bounded by the posting populations.
        (and (not= *access* :hash)
             (<= (* 16 (+ (long (sizes bc)) (long (sizes ac))))
                 (quot (.maxMemory (Runtime/getRuntime)) 8)))
        :postings))))

(defn- plan-at [^DB database lmdb rtx attrs choose]
  (let [props (into {} (map #(vector % (ref-attr lmdb rtx %)))
                    (distinct attrs))]
    (when (every? some? (vals props))
      (let [store (.-store database)
            sizes (into {} (map #(vector % (i/a-size store %))) (keys props))]
        (when-let [choice (choose props sizes)]
          (assoc choice
                 :lmdb lmdb
                 :revision (metadata/schema-revision lmdb)
                 :aids (update-vals props :db/aid)))))))

(defn reference-plan
  "Resolve all reference indexes together. Nested cursors must share
  the outer read transaction, which requires a local platform thread."
  [database attrs choose]
  (when (and (instance? DB database)
             (not (.isVirtual (Thread/currentThread)))
             (not (db/pending-tx-cache? database)))
    (when-let [lmdb (db/standalone-local-kv database)]
      (when (instance? CppLMDB (kv/raw-lmdb lmdb))
        (let [rtx (i/get-rtx lmdb)]
          (try
            (plan-at database lmdb rtx attrs choose)
            (finally (i/return-rtx lmdb rtx))))))))

(defn plan [database attrs cycle? columns]
  (reference-plan
    database attrs
    (fn [props sizes]
      ;; Rotate a directed cycle to start with the smallest relation.
      ;; At equal sizes prefer a single-valued driver to avoid repeat seeks.
      (let [rank   (fn [i]
                     (let [attr (attrs i)]
                       [(sizes attr)
                        (= :db.cardinality/many (:db/cardinality (props attr)))
                        attr]))
            offset (if cycle? (long (first (sort-by rank (range 3)))) 0)
            attrs  (mapv #(attrs (mod (+ (long %) offset) 3)) (range 3))]
        (when-let [access (choose-access props sizes attrs cycle?)]
          {:attrs   attrs
           :columns (mapv #(mod (- (long %) offset) 3) columns)
           :access  access
           :summary {:attributes attrs :access access
                     :input-rows (mapv sizes attrs)}})))))

(defn on-snapshot
  "Retry the ordinary plan if attribute IDs changed since planning."
  [{:keys [lmdb revision]} run]
  (let [rtx (i/get-rtx lmdb)]
    (try
      (when (= (long revision) (metadata/schema-revision lmdb))
        (run))
      (finally (i/return-rtx lmdb rtx)))))

(defn visit-edges
  "Scan a reference in AVE order. Both endpoints are fixed-width IDs."
  [lmdb aid visit]
  (let [seen (long-array 1)]
    (scan/ave-tuples-scan*
      lmdb aid :db.type/ref [[[:closed c/v0] [:closed c/vmax]]] nil
      (fn [entry]
        (let [n (aget seen 0)
              a (.getLong ^ByteBuffer (l/v entry) 0)
              b (.getLong ^ByteBuffer (l/k entry) 5)]
          (when (zero? (bit-and n 1023)) (parallel/check!))
          (aset-long seen 0 (inc n))
          (visit a b))))
    (aget seen 0)))

(defn- read-posting!
  "An EAV seek returns AVG values ordered by attribute then reference.
  A reverse AVE seek returns just the ordered entity IDs."
  [^LongArrayList ids iter aid eid reverse?]
  (.clear ids)
  (loop [more? (if reverse?
                 (l/seek-key iter (bits/indexable nil aid eid :db.type/ref c/g0)
                             :avg)
                 (l/seek-key iter eid :id))
         n     0]
    (when more?
      (let [^ByteBuffer row (l/next-val iter)
            aid             (long aid)
            attr            (if reverse? aid (long (.getInt row 0)))]
        (when (== 4095 (bit-and n 4095)) (parallel/check!))
        (when (== attr aid)
          (.add ids (.getLong row (if reverse? 0 5))))
        (when (<= attr aid)
          (recur (l/has-next-val iter) (inc n)))))))

(defn- intersect
  "Merge ordered postings, probing the longer list for skewed degrees."
  ^long [^LongArrayList xs ^LongArrayList ys emit]
  (let [nx (.size xs)
        ny (.size ys)]
    (cond
      (> nx ny) (intersect ys xs emit)
      (> ny (* 8 nx))
      (loop [i 0
             n 0]
        (if (< i nx)
          (let [x   (.get xs i)
                hit (>= (.binarySearch ys x) 0)]
            (when (== 4095 (bit-and i 4095)) (parallel/check!))
            (when (and hit
                       emit)
              (emit x))
            (recur (inc i) (if hit (inc n) n)))
          n))
      :else
      (loop [i 0
             j 0
             n 0]
        (if (and (< i nx)
                 (< j ny))
          (let [x (.get xs i)
                y (.get ys j)]
            (when (== 4095 (bit-and (+ i j) 4095)) (parallel/check!))
            (cond (< x y) (recur (inc i) j n)
                  (> x y) (recur i (inc j) n)
                  :else   (do (when emit (emit x))
                              (recur (inc i) (inc j) (inc n)))))
          n)))))

(defn- with-postings [lmdb index run]
  (cursor/scan lmdb index
    (with-open [^AutoCloseable iter
                (l/val-iterator (l/iterate-list-val-full dbi rtx cur))]
      (run iter))
    (throw e)))

(defn- visit-groups
  "All edges a->b for a given b are adjacent. Read b->c once per group
  and intersect with either a->c or c->a for each a."
  [{:keys [lmdb attrs aids domain]} forward closing reverse? emit]
  (let [[ab bc ac] (mapv aids attrs)
        bs         (LongArrayList.)
        as         (LongArrayList.)
        state      (long-array [-1 0])
        edges
        (visit-edges
          lmdb ab
          (fn [a b]
            (when (not= (long b) (aget state 0))
              (aset-long state 0 (long b))
              (if (or (nil? domain) (.contains ^LongHashSet domain (long b)))
                (read-posting! bs forward bc b false)
                (.clear bs)))
            (when-not (.isEmpty bs)
              (read-posting! as closing ac a reverse?)
              (let [accept (when emit (fn [c] (emit a b c)))]
                (aset-long state 1 (+ (aget state 1)
                                      (intersect bs as accept)))))))]
    [edges (aget state 1)]))

(defn execute [{:keys [lmdb] :as plan} cycle? emit]
  (with-postings lmdb c/eav
    (fn [forward]
      (if cycle?
        (with-postings lmdb c/ave
          (fn [closing] (visit-groups plan forward closing true emit)))
        (visit-groups plan forward forward false emit)))))

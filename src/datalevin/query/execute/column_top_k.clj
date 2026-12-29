;;
;; Copyright (c) Huahai Yang. All rights reserved.
;; The use and distribution terms for this software are covered by the
;; Eclipse Public License 2.0 (https://opensource.org/license/epl-2-0)
;; which can be found in the file LICENSE at the root of this distribution.
;; By using this software in any fashion, you are agreeing to be bound by
;; the terms of this license.
;; You must not remove this notice, or any other, from this software.
;;
(ns ^:no-doc datalevin.query.execute.column-top-k
  "Rank primitive keys in complete projections and decode the final page."
  (:require
   [datalevin.db :as db]
   [datalevin.query.optimizer.options :as o]
   [datalevin.query.view :as view]
   [datalevin.query.optimizer.plan-cost :as cost]
   [datalevin.query.optimizer.direct :as direct]
   [datalevin.query.execute.column-join :as join]
   [datalevin.query.execute.column-scan :as scan]
   [datalevin.query.execute.pipeline :as pipeline]
   [datalevin.query.execute.result :as result]
   [datalevin.query.optimizer.parallel :as workers]
   [datalevin.query.parallel :as parallel]
   [datalevin.query.plan.physical-ir :as ir]
   [datalevin.storage.columns :as columns])
  (:import
   [datalevin.cpp ColumnInput ColumnInput$Batch
    ColumnLookupJoin ColumnTopKHeap]
   [datalevin.db DB]
   [datalevin.parser BindScalar SrcVar]
   [datalevin.storage Store]
   [java.util.function Predicate]))

;; At most 8 MiB of heap entries (two longs, a reference and an int),
;; including all worker heaps and the merge.
(def ^:private ^:const max-entries 262144)

(defn- shape [{:keys [qorder qoffset qlimit] :as parsed} schema]
  (when-let [{:keys [attrs entity vars types output clauses join]}
             (or (scan/scalar-input parsed schema)
                 (join/input parsed schema))]
    (let [[a dir b dir2] qorder
          key-var  #(if (integer? %) (get output %) %)
          primary  (key-var a)
          tie      (key-var (or b a))
          entity?  (boolean (some #{entity} output))
          fields   (if entity? vars (rest vars))
          slots    (zipmap fields (range))
          by-var   (zipmap (rest vars) attrs)
          kind     (assoc types entity :long)]
      ;; The projected final key proves both set uniqueness and total order.
      (when (and (every? slots output)
                 (or (nil? join) (some #{(:payload join)} output))
                 (some #{primary} output)
                 (some #{tie} output)
                 (#{:long :double} (kind primary))
                 (= :long (kind tie))
                 (or (= entity tie)
                     (:db/unique (schema (by-var tie)))))
        (let [tests (mapv #(scan/comparison slots types %) clauses)]
          (when (every? some? tests)
            {:attrs attrs :entity? entity? :filters tests
             :slot-vars (vec fields)
             :join (when join (assoc join :slot (slots (:key join))))
             :sink {:op :top-k :outputs (mapv slots output)
                    :order (cond-> [[(slots primary) (or dir :asc)]]
                             b (conj [(slots tie) (or dir2 dir :asc)]))
                    :limit qlimit :offset (or qoffset 0)}}))))))

(defn- block-ranges
  "Divide the concatenated blocks evenly, including skewed partitions.
  Keep each slice within its own partition's dictionaries."
  [parts ^long workers]
  (let [ends   (reductions + 0 (map #(.blockCount ^ColumnInput %) parts))
        blocks (long (last ends))
        spans  (mapv vector parts ends (rest ends))]
    (mapv (fn [^long n]
            (let [start (quot (* blocks n) workers)
                  stop  (quot (* blocks (inc n)) workers)]
              (for [[part ^long base ^long end] spans
                    :let [lo (- (max base start) base)
                          hi (- (min end stop) base)]
                    :when (< lo hi)]
                [part lo hi])))
          (range workers))))

(defn- finish
  [summary heaps {:keys [output offset]}]
  (let [page (ColumnTopKHeap/finish heaps output offset parallel/check!)]
    (assoc summary
           :matched (reduce + (map #(.matches ^ColumnTopKHeap %) heaps))
           :decoded (alength page)
           :result (mapv result/tuple->persistent-vector page))))

(defn- execute
  [lmdb version parts
   {:keys [primary tie desc reverse filters sources window] :as kernel}
   summary]
  (let [read! (fn [slices]
                (let [heap (ColumnTopKHeap. window)]
                  (when (every? (fn [[part lo hi]]
                                  (.scan heap part lo hi sources primary tie
                                         desc reverse filters parallel/check!))
                                slices)
                    heap)))
        tasks (block-ranges parts (:workers summary))
        heaps (parallel/map-read lmdb version read! tasks)]
    (when (every? some? heaps)
      (finish summary heaps kernel))))

(defn- execute-join
  [database version schema parts
   {:keys [join primary tie desc reverse filters key-slot sources window]
    :as kernel}
   summary]
  (join/with-hash database version schema join
    (fn [^ColumnLookupJoin lookup mode]
      (let [heap    (ColumnTopKHeap. window)
            double? (= ColumnInput/DOUBLE
                       (.kind ^ColumnInput (first parts) primary))
            sink    (reify Predicate
                      (test [_ batch]
                        (.scan heap ^ColumnInput$Batch batch primary tie
                               double? desc reverse)))]
        (when (.batches lookup parts sources key-slot filters
                        sink parallel/check!)
          (finish (assoc summary :build-source mode) [heap] kernel))))))

(defn- page-summary
  [attrs rows {:keys [join window report]}]
  (let [n   (workers/participants rows workers/*scan-rows-per-worker*)
        cap (dec (quot max-entries (long window)))]
    (cond-> (assoc report :attributes attrs :rows rows :window window
                   :workers (if join 1 (min n cap)))
      join (assoc :access :column-join :build-path (:path join)))))

(defn- run-page
  [database version parts slots schema plan memo run? accept! rows]
  (let [program (get-in memo [:selected :plan :physical-ir])]
    (when-let [kernel (pipeline/prepare program slots parts)]
      (when (or (nil? accept!) (accept! memo))
        (let [summary (page-summary (:attrs plan) rows kernel)]
          (cond
            (not run?)   summary
            (:join plan) (execute-join database version schema parts
                                       kernel summary)
            :else
            (execute (.-lmdb ^Store (:store database)) version parts
                     kernel summary)))))))

(defn- attempt-local
  [database parsed window run? accept!]
  (let [store  ^Store (:store database)
        pool   (.-column-pool store)
        lmdb   (.-lmdb store)
        schema (db/-schema database)]
    (when (seq (:entries @pool))
      (when-let [{:keys [attrs entity? join] :as plan} (shape parsed schema)]
        (columns/with-input
          pool store lmdb attrs entity?
          (fn [parts slots rows version]
            ;; Avoid decoding the full schema on a miss or selective range.
            ;; Confirm the shape before any worker reads the projection.
            (when (and (< (long window) (long rows))
                       (or (nil? join) (join/worthwhile? database join rows))
                       (cost/broad-column-scan? database plan rows)
                       (view/bind-schema store schema))
              (when-let [physical (ir/terminal-plan schema attrs entity?
                                                    (:filters plan) join
                                                    (:sink plan))]
                (let [choice (assoc plan :physical-ir physical :rows rows
                                    :limit (:qlimit parsed)
                                    :offset (:qoffset parsed)
                                    :ordering (:qorder parsed))]
                  (when-let [memo (direct/choose parsed :column-top-k choice)]
                    (run-page database version parts slots schema plan memo
                              run? accept! rows)))))))))))

(defn attempt
  "Borrow a snapshot for planning and execution. Never build on demand."
  [{:keys [qin qorder qlimit qoffset] :as parsed} inputs run? accept!]
  (let [database (first inputs)
        source   (first qin)
        limit    (long (or qlimit -1))
        offset   (long (or qoffset 0))
        maximum  (long ir/max-window)]
    (when (and (o/enabled? :column-top-k?)
               (= 1 (count inputs) (count qin))
               (instance? BindScalar source)
               (instance? SrcVar (:variable source))
               (= '$ (:symbol (:variable source)))
               (instance? DB database)
               (#{2 4} (count qorder))
               (<= 1 limit maximum)
               (<= 0 offset (- maximum limit))
               (result/adaptive-limit-query? parsed)
               (db/standalone-local-kv database)
               (not (db/pending-tx-cache? database)))
      (attempt-local database parsed (+ offset limit) run? accept!))))

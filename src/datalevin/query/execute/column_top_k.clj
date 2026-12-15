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
   [datalevin.interface :as i]
   [datalevin.query.execute.column-scan :as scan]
   [datalevin.query.execute.result :as result]
   [datalevin.query.optimizer.parallel :as workers]
   [datalevin.query.optimizer.plan-cost :as cost]
   [datalevin.query.optimizer.range :as ranges]
   [datalevin.query.parallel :as parallel]
   [datalevin.query.plan.columns :as cols]
   [datalevin.storage.columns :as columns])
  (:import
   [datalevin.cpp ColumnFilter ColumnInput ColumnTopKHeap]
   [datalevin.db DB]
   [datalevin.parser BindScalar SrcVar]
   [datalevin.storage Store]))

(def ^:dynamic *enabled?* true)

;; At most 8 MiB of heap entries (two longs, a reference and an int),
;; including all worker heaps and the merge.
(def ^:private max-entries 262144)
(def ^:private max-window 65536)

(defn- shape [{:keys [qorder] :as parsed} schema]
  (when-let [{:keys [attrs entity vars types output clauses]}
             (scan/scalar-input parsed schema)]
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
      (when (and (some #{primary} output)
                 (some #{tie} output)
                 (#{:long :double} (kind primary))
                 (= :long (kind tie))
                 (or (= entity tie)
                     (:db/unique (schema (by-var tie)))))
        (let [tests (mapv #(scan/comparison slots types %) clauses)]
          (when (every? some? tests)
            {:attrs attrs :entity? entity? :output (mapv slots output)
             :primary (slots primary) :tie (slots tie)
             :desc (= :desc dir) :reverse (= :desc (or dir2 dir))
             :filters (into-array ColumnFilter tests)}))))))

(defn- range-size
  "Combine both ends before pricing an indexed range. The counted AVE
  range includes its endpoints, so subtract any excluded values."
  [database attr tests]
  (let [interval #(ranges/constant-predicate-ranges
                    (symbol (.op ^ColumnFilter %)) '?v
                    (.bound ^ColumnFilter %) true)
        bounds   (apply ranges/intersect-ranges (map interval tests))]
    (if bounds
      (let [total (cost/fast-clause-count database nil
                                          {:attr attr :range bounds}
                                          Long/MAX_VALUE)]
        (reduce (fn [n [edge v]]
                  (if (= :open edge)
                    (- n (i/av-size (:store database) attr v))
                    n))
                total (first bounds)))
      0)))

(defn- broad? [database {:keys [entity? attrs filters]} rows]
  (let [fields (if entity? (cons nil attrs) attrs)]
    (every? (fn [[pos tests]]
              (let [visits (range-size database (nth fields pos) tests)]
                (cols/broad-scan? rows visits)))
            (group-by #(.position ^ColumnFilter %) filters))))

(defn- block-ranges
  "Divide the concatenated blocks evenly, including skewed partitions.
  Keep each slice within its own partition's dictionaries."
  [parts workers]
  (let [ends   (reductions + 0 (map #(.blockCount ^ColumnInput %) parts))
        blocks (last ends)
        spans  (mapv vector parts ends (rest ends))
        cut    #(quot (* blocks %) workers)]
    (mapv (fn [n]
            (let [start (cut n)
                  stop  (cut (inc n))]
              (for [[part base end] spans
                    :let [lo (- (max base start) base)
                          hi (- (min end stop) base)]
                    :when (< lo hi)]
                [part lo hi])))
          (range workers))))

(defn- execute
  [lmdb version parts ^ints slots
   {:keys [primary tie desc reverse filters output]} summary offset]
  (let [physical #(aget slots (int %))
        key-slot (physical primary)
        tie-slot (physical tie)
        read!    (fn [slices]
                   (let [heap (ColumnTopKHeap. (:window summary))]
                     (when (every? (fn [[part lo hi]]
                                     (.scan heap part lo hi slots key-slot
                                            tie-slot desc reverse filters
                                            parallel/check!))
                                   slices)
                       heap)))
        tasks    (block-ranges parts (:workers summary))
        heaps    (parallel/map-read lmdb version read! tasks)]
    (when (every? some? heaps)
      (let [dest (int-array (map physical output))
            page (ColumnTopKHeap/finish heaps dest offset parallel/check!)]
        (assoc summary
               :matched (reduce + (map #(.matches ^ColumnTopKHeap %) heaps))
               :decoded (alength page)
               :result (mapv result/tuple->persistent-vector page))))))

(defn- attempt-local
  [database parsed window offset run? planned!]
  (let [store  ^Store (:store database)
        pool   (.-column-pool store)
        lmdb   (.-lmdb store)
        schema (db/-schema database)]
    (when (seq (:entries @pool))
      (when-let [{:keys [attrs entity?] :as plan} (shape parsed schema)]
        (columns/with-input
          pool store lmdb attrs entity?
          (fn [parts slots rows version]
            ;; Avoid decoding the full schema on a miss or selective range.
            ;; Confirm the shape before any worker reads the projection.
            (when (and (< window rows)
                       (broad? database plan rows)
                       (= schema (:schema (i/schema-snapshot store))))
              (let [n       (workers/participants
                              rows workers/*scan-rows-per-worker*)
                    workers (min n (dec (quot max-entries window)))
                    summary {:attributes attrs :rows rows :window window
                             :workers workers}]
                (when planned! (planned!))
                (if run?
                  (execute lmdb version parts slots plan summary offset)
                  summary)))))))))

(defn attempt
  "Borrow a snapshot for planning and execution. Never build on demand."
  [{:keys [qin qorder qlimit qoffset] :as parsed} inputs run? planned!]
  (let [database (first inputs)
        source   (first qin)
        offset   (or qoffset 0)]
    (when (and *enabled?*
               (= 1 (count inputs) (count qin))
               (instance? BindScalar source)
               (instance? SrcVar (:variable source))
               (= '$ (:symbol (:variable source)))
               (instance? DB database)
               (#{2 4} (count qorder))
               (<= 1 qlimit max-window)
               (<= 0 offset (- max-window qlimit))
               (result/adaptive-limit-query? parsed)
               (db/standalone-local-kv database)
               (not (db/pending-tx-cache? database)))
      (attempt-local database parsed (+ offset qlimit) offset run? planned!))))

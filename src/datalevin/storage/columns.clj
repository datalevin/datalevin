;;
;; Copyright (c) Huahai Yang. All rights reserved.
;; The use and distribution terms for this software are covered by the
;; Eclipse Public License 2.0 (https://opensource.org/license/epl-2-0)
;; which can be found in the file LICENSE at the root of this distribution.
;; By using this software in any fashion, you are agreeing to be bound by
;; the terms of this license.
;; You must not remove this notice, or any other, from this software.
;;
(ns ^:no-doc datalevin.storage.columns
  "Store-local, snapshot-bound column groups for broad scalar scans."
  (:require
   [datalevin.interface :as i]
   [datalevin.query.parallel :as parallel]
   [datalevin.query.predicate :as pred])
  (:import
   [datalevin.cpp EavColumns EavProjection$EntityCell]
   [java.util List]
   [java.util.concurrent.atomic AtomicLong]))

(defn- budget [opts]
  (* 1048576 (long (:columnar-memory-mib opts))))

(defn pool [opts]
  (atom {:limit (budget opts) :users 0}))

(defn configure! [pool opts]
  (locking pool
    (let [{:keys [limit users]} @pool
          next-limit (budget opts)]
      (when (not= limit next-limit)
        ;; A resize never frees the allowance of a running reader early.
        (reset! pool {:limit next-limit :users users})))))

(defn close! [pool]
  (locking pool (reset! pool nil)))

(defn layout
  "Choose fixed-width values and short, bounded string dictionaries."
  [schema attrs ^ints capacities entity?]
  (let [kinds
        (map-indexed
          (fn [j attr]
            (case (:db/valueType (schema attr))
              (:db.type/ref :db.type/long) EavColumns/LONG
              :db.type/double EavColumns/DOUBLE
              :db.type/string (when (and capacities
                                         (pos? (aget capacities (int j))))
                                (aget capacities (int j)))
              nil))
          attrs)]
    (when (every? some? kinds)
      (int-array (if entity? (cons EavColumns/LONG kinds) kinds)))))

(defn- covering
  "Every complete entity has every requested scalar. Equality with even
  one requested attribute's exact population proves a subset loses no rows."
  [entries store attrs fields ranges]
  (let [candidates (filter #(and (= ranges (:ranges %))
                                 (every? (:slots %) fields))
                           entries)]
    (or (some #(when (= attrs (:attrs %)) %) candidates)
        (when (seq candidates)
          (let [n (i/a-size store (first attrs))]
            (some #(when (= n (:total %)) %) candidates))))))

(defn- enough? [{:keys [rows total]} minimum]
  (<= (* minimum total) rows))

(defn available?
  "Cheap planning hint. Avoid compiling against a stale group. The reader
  still checks exact population, partition boundaries and snapshot."
  [pool lmdb attrs minimum]
  (let [{:keys [entries version]} @pool]
    (when (some #(and (enough? % minimum)
                      (every? (:slots %) attrs)) entries)
      (let [rtx (i/get-rtx lmdb)]
        (try
          (= version (parallel/snapshot-id rtx))
          (finally (i/return-rtx lmdb rtx)))))))

(defn- promote [entries entry]
  (if (identical? (first entries) entry)
    entries
    (into [entry] (remove #(identical? entry %)) entries)))

(defn- acquire!
  [pool snapshot shape hit minimum]
  (locking pool
    (let [{:keys [limit users version] :as current} @pool
          state (if (= snapshot version)
                  current
                  (when (and limit
                             (zero? users)
                             (or (nil? version)
                                 (< (long version) (long snapshot))))
                    {:limit limit :users 0 :version snapshot}))
          {:keys [entries seen]} state]
      (when (and state
                 (pos? limit))
        (cond
          ;; Population checks happen outside the monitor. Recheck identity
          ;; in case another query evicted the candidate in the meantime.
          (and hit
               (some #(identical? hit %) entries))
          (do (reset! pool (assoc state :users (inc users)
                                  :entries (promote entries hit)))
              {:mode :reuse :entry hit})

          ;; Lookup and scalar consumers never start or request a build.
          (nil? shape) nil

          (not (some #{shape} seen))
          (do (reset! pool (assoc state :seen
                                  (vec (take 32 (cons shape seen)))))
              {:mode :observe})

          (and (zero? users)
               (<= minimum limit)
               (not-any? #(= shape (:shape %)) entries))
          ;; One builder shares the remaining budget across all workers.
          ;; Reclaim cold groups only while no reader can still hold them.
          (let [free (- limit (reduce + 0 (map :bytes entries)))
                [kept available]
                (loop [kept (vec entries)
                       left free]
                  (if (and (seq kept)
                           (< left minimum))
                    (recur (pop kept) (+ left (:bytes (peek kept))))
                    [kept left]))]
            (reset! pool (assoc state :users 1 :entries kept))
            {:mode :build :available available}))))))

(defn- release! [pool snapshot entry]
  (locking pool
    (when-let [state @pool]
      (reset! pool
              (cond-> (update state :users dec)
                (and entry
                     (= snapshot (:version state)))
                (update :entries #(into [entry] %)))))))

(defn- completed
  [parts shape attrs fields ranges available ^AtomicLong remaining]
  (let [rows (reduce + (map #(.size ^EavColumns %) parts))]
    (when (and (pos? rows)
               (every? #(.seal ^EavColumns %) parts))
      {:shape shape :attrs attrs :slots (zipmap fields (range))
       :ranges ranges :parts (zipmap ranges parts)
       :ordered-parts (into-array EavColumns parts)
       :rows rows :total (reduce + (map #(.count ^EavColumns %) parts))
       :bytes (- available (.get remaining))})))

(defn- report [mode entry]
  (if entry
    (assoc (select-keys entry [:rows :total :bytes]) :mode mode)
    {:mode :bypass}))

(defn lookup
  "Serve a sorted batch only if every requested ID has every column.
  Validate and lease the group on the calling worker's read snapshot."
  [pool lmdb ^List batch key attrs predicates equal skips width]
  (let [entries (:entries @pool)
        n       (.size batch)]
    (when (and (pos? n)
               (seq entries))
      (let [low  (long (aget ^objects (.get batch 0) (int key)))
            high (long (aget ^objects (.get batch (dec n)) (int key)))
            hit  (some #(when (and (every? (:slots %) attrs)
                                   (EavColumns/covers
                                     (:ordered-parts %) low high))
                          %)
                       entries)]
        (when hit
          (let [rtx (i/get-rtx lmdb)]
            (try
              (let [snapshot (parallel/snapshot-id rtx)]
                (when (acquire! pool snapshot nil hit nil)
                  (try
                    (EavColumns/join
                      (:ordered-parts hit) batch key
                      (int-array (map (:slots hit) attrs))
                      (pred/fork-predicates predicates) equal skips width
                      parallel/check!)
                    (finally (release! pool snapshot nil)))))
              (finally (i/return-rtx lmdb rtx)))))))))

(defn run
  "Run all partitions under one lease. Publish only complete matching
  snapshots. A failed worker, timeout or concurrent commit discards a build."
  [pool store snapshot ranges
   {:keys [column-layout scan-columns entity-value? summary min-coverage]}
   execute]
  (let [attrs   (:attributes summary)
        ;; The entity slot cannot collide with any attribute keyword.
        fields  (if entity-value? (into [nil] attrs) attrs)
        shape   [fields ranges]
        state   @pool
        entries (:entries state)
        hit     (when (= snapshot (:version state))
                  (covering (if min-coverage
                              (filter #(enough? % min-coverage) entries)
                              entries)
                            store attrs fields ranges))
        minimum (* (count ranges) (EavColumns/minimumBytes column-layout))
        {:keys [mode entry available]}
        (acquire! pool snapshot (when-not min-coverage shape) hit minimum)
        columns (if entity-value?
                  (int-array (cons 0 scan-columns))
                  scan-columns)]
    (case mode
      :build
      (let [published (volatile! nil)]
        (try
          (let [left    (AtomicLong. available)
                parts   (mapv (fn [_] (EavColumns. column-layout left)) ranges)
                results (execute {:parts (zipmap ranges parts)
                                  :columns columns})]
            (when (every? some? results)
              (vreset! published
                       (completed parts shape attrs fields ranges
                                  available left)))
            [results (report mode @published)])
          (finally (release! pool snapshot @published))))

      :reuse
      (try
        [(execute {:parts (:parts entry) :columns columns
                   :sources (int-array (map (:slots entry) fields))})
         (report mode entry)]
        (finally (release! pool snapshot nil)))

      (when-not min-coverage
        [(execute nil) {:mode (or mode :bypass)}]))))

(defn fold
  "Supply the projected prefix and resume EAV at the next entity when needed."
  [{:keys [parts columns sources]} bounds row consume check entity? read!]
  (let [^EavColumns part (get parts bounds)]
    (if sources
      (do (.fold part sources columns row consume check)
          (cond
            (= (.size part) (.count part)) true
            (zero? (.size part)) (read! bounds consume entity?)
            :else (read! [(inc (.lastId part)) (second bounds)]
                         consume entity?)))
      (do
        (when-not entity? (aset ^objects row 0 (EavProjection$EntityCell.)))
        (read! bounds (.recorder part columns consume) true)))))

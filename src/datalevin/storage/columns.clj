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
   [datalevin.cpp ColumnInput EavColumns EavProjection$EntityCell]
   [java.util List]
   [java.util.concurrent.atomic AtomicLong]))

(def ^:dynamic *observe-lookup*
  "Before a join miss, return the current query's recorder for this pool."
  nil)

(defn- budget [opts]
  (* 1048576 (long (:columnar-memory-mib opts))))

(defn pool [opts]
  (atom {:limit (budget opts) :users 0}))

(defn configure! [pool opts]
  (locking pool
    (let [{:keys [limit users reserved]} @pool
          next-limit (budget opts)]
      (when (not= limit next-limit)
        ;; A resize never frees the allowance of a running reader early.
        (reset! pool {:limit next-limit :users users
                      :reserved reserved})))))

(defn close! [pool]
  (locking pool (reset! pool nil)))

(defn reserve!
  "Charge invocation-local inputs against unused capacity. A builder may
  already own all free space while its partitions are still being filled."
  [pool bytes]
  (locking pool
    (let [{:keys [limit users entries reserved] :as state} @pool
          total (+ (or reserved 0) bytes)]
      (when (and state
                 (zero? users)
                 (<= (+ total (reduce + 0 (map :bytes entries))) limit))
        (reset! pool (assoc state :reserved total))
        true))))

(defn unreserve! [pool bytes]
  (locking pool
    (when-let [state @pool]
      (reset! pool (update state :reserved - bytes)))))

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
  "All requested attributes are distinct scalars. An exact group has the
  same conjunction. For a subset, equality with one requested attribute's
  population proves the extra attributes excluded no required rows."
  [entries store attrs fields]
  (let [candidates (filter #(and (not (:lookup? %))
                                 (every? (:slots %) fields))
                           entries)]
    (or (some #(when (= (count attrs) (count (:attrs %))) %) candidates)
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
    (when (some #(and (not (:lookup? %))
                      (enough? % minimum)
                      (every? (:slots %) attrs)) entries)
      (let [rtx (i/get-rtx lmdb)]
        (try
          (= version (parallel/snapshot-id rtx))
          (finally (i/return-rtx lmdb rtx)))))))

(defn- promote [entries entry]
  (if (identical? (first entries) entry)
    entries
    (into [entry] (remove #(identical? entry %)) entries)))

(defn for-snapshot
  "Discard observations and entries together. A pinned old reader cannot
  displace a later generation or claim its free space."
  [{:keys [version limit users reserved] :as current} snapshot]
  (if (= snapshot version)
    current
    (when (and limit
               (zero? users)
               (or (nil? version)
                   (< (long version) (long snapshot))))
      {:limit limit :users 0 :version snapshot :reserved reserved})))

(defn- acquire!
  [pool snapshot shape hit minimum]
  (locking pool
    (let [{:keys [limit users reserved] :as state}
          (for-snapshot @pool snapshot)
          space (when limit (- limit (or reserved 0)))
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

          ;; Readers only take leases. The planner admits builds separately.
          (nil? shape) nil

          (not (some #{shape} seen))
          (do (reset! pool (assoc state :seen
                                  (vec (take 32 (cons shape seen)))))
              {:mode :observe})

          (and (zero? users)
               (<= minimum space)
               (not-any? #(= shape (:shape %)) entries))
          ;; One builder shares the remaining budget across all workers.
          ;; Reclaim cold groups only while no reader can still hold them.
          (let [free (- space (reduce + 0 (map :bytes entries)))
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

(defn- full-input? [{:keys [rows total slots ordered-parts]}]
  (and (= rows total)
       (or (contains? slots nil)
           (every? #(.dense ^ColumnInput %) ordered-parts))))

(defn with-input
  "Borrow a complete entity-ordered input for the current read snapshot.
  Pass partitions, physical slots (entity first) and row count. A miss
  returns nil without invoking consume or triggering a build."
  [pool store lmdb attrs consume]
  (let [{:keys [version entries]} @pool
        rtx (i/get-rtx lmdb)]
    (try
      (when (= version (parallel/snapshot-id rtx))
        (when-let [hit (covering (filter full-input? entries)
                                 store attrs attrs)]
          (when (acquire! pool version nil hit nil)
            (try
              (let [slots (:slots hit)
                    id    (get slots nil ColumnInput/ENTITY)]
                (consume (:ordered-parts hit)
                         (int-array (cons id (map slots attrs)))
                         (:rows hit)))
              (finally (release! pool version nil))))))
      (finally (i/return-rtx lmdb rtx)))))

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

(defn- build!
  [pool snapshot shape attrs fields ranges layout columns available
   execute bounds]
  (let [published (volatile! nil)]
    (try
      (let [left    (AtomicLong. available)
            parts   (mapv (fn [_] (EavColumns. layout left)) ranges)
            results (execute {:parts (zipmap ranges parts) :columns columns})]
        (when (every? some? results)
          (when-let [entry (completed parts shape attrs fields ranges
                                      available left)]
            (if-let [[low high] bounds]
              (when (EavColumns/covers (:ordered-parts entry) low high)
                (vreset! published (assoc entry :lookup? true)))
              (vreset! published entry))))
        [results (report :build @published)])
      (finally (release! pool snapshot @published)))))

(defn build-lookup!
  "Admit only a complete dense range without evicting scan projections.
  The lease covers every worker, but no monitor is held during the scan."
  [pool snapshot attrs ranges layout columns execute]
  (let [low    (ffirst ranges)
        high   (dec (second (peek ranges)))
        bytes  (reduce + (map (fn [[a b]]
                                (EavColumns/denseBytes layout (- b a)))
                              ranges))
        claim?
        (locking pool
          (let [{:keys [limit users reserved entries version] :as state} @pool]
            (when (and (= snapshot version)
                       (zero? users)
                       (<= (+ bytes (or reserved 0)
                              (reduce + 0 (map :bytes entries))) limit)
                       (not-any? #(and (every? (:slots %) attrs)
                                       (EavColumns/covers
                                         (:ordered-parts %) low high))
                                 entries))
              (reset! pool (assoc state :users 1))
              true)))]
    (when claim?
      ;; A partial ID interval must never claim an aggregate's scan shape.
      (second (build! pool snapshot nil attrs attrs ranges layout
                      columns bytes execute [low high])))))

(defn run
  "Run all partitions under one lease. Publish only complete matching
  snapshots. A failed worker, timeout or concurrent commit discards a build."
  [pool store snapshot ranges
   {:keys [column-layout scan-columns entity-value? summary min-coverage
           column-filters]}
   execute]
  (let [attrs   (:attributes summary)
        ;; The entity slot cannot collide with any attribute keyword.
        fields  (if entity-value? (into [nil] attrs) attrs)
        shape   [fields ranges]
        state   @pool
        entries (:entries state)
        hit     (when (= snapshot (:version state))
                  (covering
                    (filter #(and (= ranges (:ranges %))
                                  (or (nil? min-coverage)
                                      (enough? % min-coverage)))
                            entries)
                    store attrs fields))
        minimum (* (count ranges) (EavColumns/minimumBytes column-layout))
        {:keys [mode entry available]}
        (acquire! pool snapshot (when-not min-coverage shape) hit minimum)
        columns (if entity-value?
                  (int-array (cons 0 scan-columns))
                  scan-columns)]
    (case mode
      :build
      (build! pool snapshot shape attrs fields ranges column-layout
              columns available execute nil)

      :reuse
      (try
        [(execute {:parts (:parts entry) :columns columns
                   :filters column-filters
                   :sources (int-array (map (:slots entry) fields))})
         (cond-> (report mode entry)
           column-filters (assoc :filters (alength ^objects column-filters)))]
        (finally (release! pool snapshot nil)))

      (when-not min-coverage
        [(execute nil) {:mode (or mode :bypass)}]))))

(defn fold
  "Supply the projected prefix and resume EAV at the next entity when needed."
  [{:keys [parts columns sources filters]}
   bounds row consume check entity? read!]
  (let [^EavColumns part (get parts bounds)]
    (if sources
      (do (.fold ^ColumnInput part sources columns row consume check filters)
          (cond
            (= (.size part) (.count part)) true
            (zero? (.size part)) (read! bounds consume entity?)
            :else (read! [(inc (.lastId part)) (second bounds)]
                         consume entity?)))
      (do
        (when-not entity? (aset ^objects row 0 (EavProjection$EntityCell.)))
        (read! bounds (.recorder part columns consume) true)))))

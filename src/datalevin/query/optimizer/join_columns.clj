;;
;; Copyright (c) Huahai Yang. All rights reserved.
;; The use and distribution terms for this software are covered by the
;; Eclipse Public License 2.0 (https://opensource.org/license/epl-2-0)
;; which can be found in the file LICENSE at the root of this distribution.
;; By using this software in any fashion, you are agreeing to be bound by
;; the terms of this license.
;; You must not remove this notice, or any other, from this software.
;;
(ns ^:no-doc datalevin.query.optimizer.join-columns
  "Price repeated dense lookups using completed queries on one snapshot."
  (:require
   [datalevin.db :as db]
   [datalevin.interface :as i]
   [datalevin.lmdb :as lmdb]
   [datalevin.query.optimizer.parallel :as workers]
   [datalevin.query.parallel :as parallel]
   [datalevin.query.snapshot :as snapshot]
   [datalevin.query.view :as view]
   [datalevin.storage.columns :as columns]
   [datalevin.storage.scan :as scan]
   [datalevin.timeout :as timeout])
  (:import
   [datalevin.cpp EavColumns EavProjection EavProjection$DoubleCell
    EavStringCache]
   [datalevin.db DB]
   [datalevin.storage Store]
   [java.util List]
   [java.util.concurrent ForkJoinWorkerThread]))

(def ^:private ^:const history-size 32)
(def ^:private ^:const min-lookups 65536)
;; At the maximum charge of 256 bytes per value, cap a direct column at
;; 16 MiB. The shared pool must still admit the entire projection.
(def ^:private ^:const small-span 65536)

(defn- combine
  "Add observed work, taking the union of the requested ID intervals."
  [a b]
  (if a
    {:lo    (min (long (:lo a)) (long (:lo b)))
     :hi    (max (long (:hi a)) (long (:hi b)))
     :rows  (+ (long (:rows a)) (long (:rows b)))
     :nanos (+ (long (:nanos a)) (long (:nanos b)))}
    b))

(defn- observe! [stats attrs ^List chunk key elapsed]
  (let [n   (.size chunk)
        id  #(aget ^objects (.get chunk (int %)) (int key))
        low (long (id 0))
        hi  (long (id (dec n)))]
    (when (and (<= 0 low hi)
               (< hi Long/MAX_VALUE)
               (<= (count attrs) 32))
      (let [sample {:lo low :hi hi :rows n :nanos elapsed}]
        (swap! stats
               (fn [m]
                 (if (or (< (count m) history-size)
                         (contains? m attrs))
                   (update m attrs combine sample)
                   m)))))))

(defn- history [previous stats]
  ;; Count at most one visit per group per query. Expire both cold and
  ;; rejected groups so changing parameter distributions can qualify again.
  (let [recent (into {} (for [[k v] previous
                              :let [age (long (:age v))]
                              :when (< age history-size)]
                          [k (assoc v :age (inc age))]))
        seen   (reduce-kv
                 (fn [m k v]
                   (let [{:keys [visits tried?] :as old} (m k)]
                     (if tried?
                       m
                       (assoc m k (assoc (combine old v)
                                         :visits (inc (long (or visits 0)))
                                         :age 0)))))
                 recent stats)]
    (if (> (count seen) history-size)
      (into {} (take history-size (sort-by (comp :age val) seen)))
      seen)))

(defn- span ^long [{:keys [lo hi]}]
  (inc (- (long hi) (long lo))))

(defn- savings
  "Forecast eight revisits. For small spans, allow sustained demand to
  justify a build costing up to the work already observed. Discount stalls."
  ^double [{:keys [rows nanos visits] :as sample}]
  (let [visits   (long visits)
        forecast (if (<= (span sample) small-span)
                   (max 8 (min visits 256))
                   8)]
    (/ (* forecast (min (* 0.5 (long nanos)) (* 200.0 (long rows))))
       visits)))

(defn- cost
  "Estimated dense scan and packing time in ns, calibrated on SF1 with
  four workers. A wider group pays for each additional decoded value."
  ^double [attrs interval]
  (let [n (span interval)
        p (workers/participants n workers/*scan-rows-per-worker*)]
    (* n (+ 40.0 (* 12.0 (count attrs))) (/ 4.0 p))))

(defn- repeated? [{:keys [rows visits tried?]}]
  (and (not tried?)
       (>= (long visits) 2)
       (>= (long rows) min-lookups)))

(defn- candidate [[attrs sample]]
  (when (and (zero? (long (:age sample)))
             (repeated? sample)
             ;; Leave another observation for overlapping large joins.
             (or (>= (long (:visits sample)) 3)
                 (< (span sample) 1048576)))
    (let [gain (- (savings sample) (cost attrs sample))]
      (when (pos? gain)
        {:attrs attrs :bounds sample :gain gain :groups [attrs]}))))

(defn- share
  "Combine overlapping requests only if their incremental savings cover
  the extra columns. A selective group can ride a profitable wider scan."
  [{:keys [attrs bounds] :as plan} demand]
  (reduce-kv
    (fn [best fields sample]
      (if (and (not= attrs fields)
               (<= (long (:age sample)) 1)
               (repeated? sample)
               (some (set attrs) fields))
        (let [both (combine bounds sample)
              cols (vec (distinct (into attrs fields)))
              net  (- (+ (savings bounds) (savings sample)) (cost cols both))]
          (if (and (<= (span both)
                       (* 1.01 (min (span bounds) (span sample))))
                   (> net (double (:gain best))))
            {:attrs cols :bounds both :gain net :groups [attrs fields]}
            best))
        best))
    plan demand))

(defn- ranges [^long lo ^long hi]
  (let [end (inc hi)
        n   (- end lo)
        p   (workers/participants n workers/*scan-rows-per-worker*)
        w   (inc (quot (dec n) p))]
    ;; Bound the last step before adding it to an ID near Long/MAX_VALUE.
    (mapv (fn [^long start]
            [start (+ start (min w (- end start)))])
          (range lo end w))))

(defn- dense-sample?
  "Reject obvious gaps cheaply. Only the finished columns prove coverage."
  [store attrs ^long lo ^long hi]
  (every? (fn [^long j]
            (let [id (+ lo (quot (* j (- hi lo)) 8))]
              (every? #(some? (i/ea-first-v store id %)) attrs)))
          (range 9)))

(defn- over-budget?
  "Allow 50 ms of startup jitter, then require the observed rate to
  recover the build within the forecast savings."
  [^double elapsed ^double budget ^long rows ^long total]
  (> elapsed (+ 5e7 (* budget (/ (double rows) total)))))

(defn- project!
  [pool ^Store store version schema revision attrs layout caps lo hi budget]
  (let [lmdb   (.-lmdb store)
        aids   (int-array (map #(:db/aid (schema %)) attrs))
        slots  (int-array (range 1 (inc (count attrs))))
        start  (System/nanoTime)
        stop   (ex-info "Join projection exceeded its budget" {})
        scan!
        (fn [projection [^long a ^long b :as bounds]]
          (let [row              (object-array (inc (count attrs)))
                ^EavColumns part (get (:parts projection) bounds)
                check!
                (fn []
                  (parallel/check!)
                  (let [n  (.size part)
                        ms (timeout/time-left)]
                    (when (or (< n (.count part))
                              (and ms
                                   (< (long ms) 50))
                              (and (pos? n)
                                   (not= (.lastId part) (dec (+ a n))))
                              (over-budget? (- (System/nanoTime) start)
                                            budget n (- b a)))
                      (throw stop))))
                read!
                (fn [interval consume ids?]
                  (scan/fold-entity-rows
                    lmdb aids slots row consume check!
                    revision ids? caps interval))]
            (doseq [[j kind] (map-indexed vector layout)
                    :when (= kind EavColumns/DOUBLE)]
              (aset row (inc (long j)) (EavProjection$DoubleCell.)))
            (columns/fold projection bounds row (constantly nil)
                          check! false read!)))
        parts (ranges lo hi)]
    (binding [scan/*selective-materialization?*
              (EavProjection/selectiveAvailable)]
      (try
        (columns/build-lookup!
          pool version attrs parts layout slots
          #(parallel/map-read lmdb version (partial scan! %) parts))
        (catch clojure.lang.ExceptionInfo e
          (if (identical? stop e)
            (do (parallel/check!) {:mode :declined})
            (throw e)))))))

(defn- time-for-build?
  "Keep a margin for cold pages. Workers also check the actual deadline."
  [{:keys [attrs bounds]}]
  (if-some [ms (timeout/time-left)]
    (> (long ms) (+ 100.0 (/ (* 4.0 (cost attrs bounds)) 1e6)))
    true))

(defn- attempt!
  [pool ^Store store version {:keys [schema stamp]}
   {:keys [attrs bounds gain]}]
  (let [{:keys [lo hi]} bounds
        attrs  (vec (sort-by #(:db/aid (schema %)) attrs))]
    (when (and (<= (span bounds) (long (get @pool :limit 0)))
               (= schema (i/schema store))
               (every? (fn [attr]
                         (let [spec (schema attr)]
                           (and (:db/aid spec)
                                (not (:db/noindex spec))
                                (not= :db.cardinality/many
                                      (:db/cardinality spec))
                                (#{:db.type/long :db.type/double :db.type/ref
                                   :db.type/string :db.type/keyword}
                                 (:db/valueType spec)))))
                       attrs)
               (dense-sample? store attrs lo hi))
      ;; Counting distinct AVE keys can cost more than the scan. When a
      ;; small span might overflow the dictionary, budget for direct values.
      (let [n      (span bounds)
            limit  (min EavStringCache/MAX_ENTRIES n)
            caps   (:capacities
                     (scan/string-value-cache-plan
                       schema attrs (constantly limit)))
            direct (when (<= n small-span)
                     (cond-> #{:db.type/keyword}
                       (and caps
                            (< limit n)) (conj :db.type/string)))]
        (when-let [layout (columns/layout schema attrs caps false direct)]
          (project! pool store version schema (:schema-revision stamp)
                    attrs layout caps lo hi
                    (+ (double gain) (cost attrs bounds))))))))

(defn- requests! [pool version stats]
  (locking pool
    (when-let [state (columns/for-snapshot @pool version)]
      (when (pos? (long (:limit state)))
        (let [demand (history (:demand state) stats)]
          (reset! pool (assoc state :demand demand))
          demand)))))

(defn- mark-tried! [pool version groups]
  (locking pool
    (when (= version (:version @pool))
      (doseq [k groups
              :when (get-in @pool [:demand k])]
        (swap! pool assoc-in [:demand k :tried?] true)))))

(defn- promote!
  [pool store version demand]
  (let [plans (sort-by :gain > (keep candidate demand))
        snap  (delay (view/schema-snapshot store))]
    (loop [[plan & more] plans
           pending demand]
      (when (and plan
                 (= version (:version @pool)))
        (let [attrs  (:attrs plan)
              choice (share plan pending)]
          (if (and (pending attrs)
                   (time-for-build? choice))
            (let [result (attempt! pool store version @snap choice)
                  done   (if (#{:build :declined} (:mode result))
                           (:groups choice)
                           (do (when (and (not= choice plan)
                                          (time-for-build? plan))
                                 (attempt! pool store version @snap plan))
                               [attrs]))]
              (mark-tried! pool version done)
              (recur more (apply dissoc pending done)))
            (recur more pending)))))))

(defn- snapshot [lmdb]
  (lmdb/with-read-txn [rtx lmdb :reader]
    (parallel/snapshot-id rtx)))

(defn- finish!
  "All join workers have returned. Never wait for a worker under a lock."
  [^Store store version stats]
  (let [lmdb (.-lmdb store)
        pool (.-column-pool store)]
    (lmdb/with-read-txn [rtx lmdb :reader]
      (when (snapshot/matches? rtx version)
        (when-let [demand (requests! pool version stats)]
          (promote! pool store version demand))))))

(defn- local-store [source]
  (when (and (instance? DB source)
             (instance? Store (.-store ^DB source))
             (not (db/pending-tx-cache? source)))
    (.-store ^DB source)))

(defn execute
  "Observe the first local store until the query returns successfully.
  A query with no substantial misses opens no additional reader."
  [inputs run]
  (if-let [^Store store
           (when (and (nil? columns/*observe-lookup*)
                      (not (instance? ForkJoinWorkerThread
                                      (Thread/currentThread))))
             (some local-store inputs))]
    (let [pool (.-column-pool store)
          lmdb (.-lmdb store)]
      (if (and (pos? (long (get @pool :limit 0)))
               (not (lmdb/writing? lmdb)))
        (let [stats   (atom {})
              version (delay (snapshot lmdb))
              record! (partial observe! stats)
              watch   (fn [p]
                        (when (identical? p pool)
                          (force version)
                          record!))
              result  (binding [columns/*observe-lookup* watch] (run))]
          (when (seq @stats)
            (finish! store @version @stats))
          result)
        (run)))
    (run)))

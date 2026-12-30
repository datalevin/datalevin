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
   [datalevin.query.optimizer.admission :as admission]
   [datalevin.query.optimizer.allowance :as allowance]
   [datalevin.query.optimizer.memo.cost :as cost]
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
   [datalevin.storage Store]
   [java.util List]
   [java.util.concurrent ForkJoinWorkerThread]))

(def ^:private ^:const history-size 32)
;; At the maximum charge of 256 bytes per value, cap a direct column at
;; 16 MiB. The shared pool must still admit the entire projection.
(def ^:private ^:const small-span 65536)

(defn- chunk-count ^long [sample]
  (long (or (:chunks sample) (:visits sample) 1)))

(defn- combine
  "Add observed work, taking the union of the requested ID intervals."
  [a b]
  (if a
    {:lo     (min (long (:lo a)) (long (:lo b)))
     :hi     (max (long (:hi a)) (long (:hi b)))
     :rows   (+ (long (:rows a)) (long (:rows b)))
     :chunks (+ (chunk-count a) (chunk-count b))
     :nanos  (+ (long (:nanos a)) (long (:nanos b)))}
    b))

(defn- observe! [stats attrs ^List chunk key elapsed]
  (let [n   (.size chunk)
        id  #(aget ^objects (.get chunk (int %)) (int key))
        low (long (id 0))
        hi  (long (id (dec n)))]
    (when (and (<= 0 low hi)
               (< hi Long/MAX_VALUE)
               (<= (count attrs) 32))
      (let [sample {:lo low :hi hi :rows n :chunks 1 :nanos elapsed}]
        (swap! stats
               (fn [m]
                 (if (or (< (count m) history-size)
                         (contains? m attrs))
                   (update m attrs combine sample)
                   m)))))))

(defn- visit-rate ^double [visit]
  (/ (double (:nanos visit)) (long (:rows visit))))

(defn- add-visit [old visit]
  ;; A single cold read or pause should not finance a build. Exclude the
  ;; slowest visit from the rate only, retaining its bounds and demand.
  (let [total   (combine old visit)
        slowest (if-let [prior (:slowest old)]
                  (max-key visit-rate prior visit)
                  visit)
        rows    (- (long (:rows total)) (long (:rows slowest)))
        nanos   (- (long (:nanos total)) (long (:nanos slowest)))]
    (assoc total
           :age 0
           :visits (inc (long (get old :visits 0)))
           :peak-rows (max (long (get old :peak-rows 0)) (long (:rows visit)))
           :slowest slowest
           :rate (if (pos? rows) (/ (double nanos) rows) (visit-rate visit)))))

(defn- history [previous stats]
  ;; Count at most one visit per group per query. Expire both cold and
  ;; rejected groups so changing parameter distributions can qualify again.
  (let [recent (into {} (for [[k v] previous
                              :let [age (long (:age v))]
                              :when (< age history-size)]
                          [k (assoc v :age (inc age))]))
        seen   (reduce-kv
                 (fn [m k v]
                   (let [old (m k)]
                     (if (:tried? old)
                       m
                       (assoc m k (add-visit old v)))))
                 recent stats)]
    (if (> (count seen) history-size)
      (into {} (take history-size (sort-by (comp :age val) seen)))
      seen)))

(defn- span ^long [{:keys [lo hi]}]
  (inc (- (long hi) (long lo))))

(defn- dense-rate ^double [attrs]
  (+ 100.0 (* 25.0 (count attrs))))

(defn- lookup-prices
  "Price sorted reads in ns. Each chunk leases the snapshot and resolves
  slots once. Packed replay copies a row and reads each requested field.
  Use the measured EAV rate when available, otherwise a dense scan rate."
  [attrs ^long rows ^long chunks sample]
  (let [fields (count attrs)
        rate   (if sample
                 (double (or (:rate sample) (visit-rate sample)))
                 (dense-rate attrs))
        lease  (+ 320.0 (* 100.0 fields))
        replay (+ 16.0 (* 8.0 fields))]
    {:eav (* rate rows) :reuse (+ (* lease chunks) (* replay rows))}))

(defn- reuse?
  [attrs rows sample]
  (let [prices (lookup-prices attrs rows 1 sample)]
    (= :reuse (:kind (cost/choose :column-lookup
                                  {:kind :eav :cost (:eav prices)}
                                  {:kind :reuse :cost (:reuse prices)})))))

(defn- forecast
  "Project the observed visits, limiting extra credit for wide spans.
  Scale total work together so partial chunks and uneven visits count."
  [attrs {:keys [rows visits] :as sample}]
  (let [batch  (long workers/*scan-rows-per-worker*)
        width  (span sample)
        volume (* history-size batch)
        limit  (max 2 (quot volume width))
        scale  (min 1.0 (/ (double limit) (long visits)))
        prices (lookup-prices attrs rows (chunk-count sample) sample)
        ;; Trimming the slowest visit leaves two observations after
        ;; three visits. For sparse lookups, require that much demand at
        ;; the largest observed visit size. A small intervening request
        ;; alone should not justify building a wide projection.
        demand (min width batch (* 3 (long (get sample :peak-rows 0))))
        eav    (double (:eav prices))
        bound  (if (or (<= (long visits) 2)
                       (< (long rows) demand))
                 (min eav (* (dense-rate attrs) (long rows)))
                 eav)]
    {:eav   (* scale bound)
     :reuse (* scale (double (:reuse prices)))}))

(defn- cost
  "Estimated dense scan and packing time in ns, calibrated on SF1 with
  four workers. A wider group pays for each additional decoded value."
  ^double [attrs interval]
  (let [n (span interval)
        p (workers/participants n workers/*scan-rows-per-worker*)]
    (* n (+ 40.0 (* 12.0 (count attrs))) (/ 4.0 p))))

(defn- repeated? [{:keys [visits tried? rows] :as sample}]
  (and (not tried?)
       (or (> (long visits) 1)
           ;; Only credit repeated batches within one query at scan
           ;; scale. Chunking a small lookup alone is weak evidence.
           (and (> (chunk-count sample) 1)
                (>= (long rows) (long workers/*scan-rows-per-worker*))
                (<= (span sample) small-span)
                (>= (long rows) (* 2 (span sample)))))))

(defn- candidate [[attrs sample]]
  (when (and (zero? (long (:age sample)))
             (repeated? sample))
    (let [{:keys [eav reuse]} (forecast attrs sample)
          build (+ (double reuse) (cost attrs sample))
          best  (cost/choose :column-build
                             {:kind :eav :cost eav}
                             {:kind :build :cost build})]
      (when (= :build (:kind best))
        {:attrs attrs :bounds sample :gain (- (double eav) build)
         :groups [attrs]}))))

(defn- share
  "Price adding a second group against building the first alone. Compare
  the gains of winning pairs since their baseline populations differ."
  [{:keys [attrs bounds gain] :as plan} demand]
  (reduce-kv
    (fn [best fields sample]
      (if (and (not= attrs fields)
               (<= (long (:age sample)) 1)
               (repeated? sample)
               (some (set attrs) fields)
               (<= (span (combine bounds sample))
                   (* 1.01 (min (span bounds) (span sample)))))
        (let [both (combine bounds sample)
              cols (vec (distinct (into attrs fields)))
              {:keys [eav reuse]} (forecast fields sample)
              base (+ (cost attrs bounds) (double eav))
              wide (+ (cost cols both) (double reuse))
              pick (cost/choose :column-sharing
                                {:kind :separate :cost base}
                                {:kind :shared :cost wide})
              net  (+ (double gain) (- base wide))]
          (if (and (= :shared (:kind pick))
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
  [database attrs ^long lo ^long hi]
  (let [store (:store database)
        n     (min 9 (inc (- hi lo)))
        scope {:attributes attrs :bounds [lo hi] :purpose :density}]
    (when (admission/positions? database :column-build scope
                                (* n (count attrs)))
      (every? (fn [^long j]
                (let [id (+ lo (quot (* j (- hi lo)) (max 1 (dec n))))]
                  (every? #(some? (i/ea-first-v store id %)) attrs)))
              (range n)))))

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
            (columns/fold projection bounds row nil check! false read!)))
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
  [pool database version {:keys [schema stamp]}
   {:keys [attrs bounds gain]}]
  (let [{:keys [lo hi]} bounds
        store (:store database)
        attrs (vec (sort-by #(:db/aid (schema %)) attrs))]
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
                       attrs))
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
          (let [dense? (dense-sample? database attrs lo hi)]
            (cond
              (nil? dense?) {:mode :deferred}
              (not dense?) {:mode :sparse}
              (allowance/admit! :trials :column-build 1)
              (project! pool store version schema (:schema-revision stamp)
                        attrs layout caps lo hi
                        (+ (double gain) (cost attrs bounds)))
              :else {:mode :deferred})))))))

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
  [pool database version demand]
  (let [plans (sort-by :gain > (keep candidate demand))
        snap  (delay (view/schema-snapshot (:store database)))]
    (loop [[plan & more] plans
           pending demand]
      (when (and plan
                 (= version (:version @pool)))
        (let [attrs  (:attrs plan)
              choice (share plan pending)]
          (if (and (pending attrs)
                   (time-for-build? choice))
            (let [attempt #(attempt! pool database version @snap %)
                  result  (attempt choice)
                  retry?  (and (not= choice plan)
                               (not (#{:build :declined :deferred}
                                      (:mode result)))
                               (time-for-build? plan))
                  mode    (:mode (if retry? (attempt plan) result))
                  done    (if retry? [attrs] (:groups choice))]
              (allowance/record! :column-publication (or mode :bypass))
              (when-not (= :deferred mode)
                (mark-tried! pool version done))
              (recur more (apply dissoc pending done)))
            (recur more pending)))))))

(defn- snapshot [lmdb]
  (lmdb/with-read-txn [rtx lmdb :reader]
    (parallel/snapshot-id rtx)))

(defn- finish!
  "All join workers have returned. Never wait for a worker under a lock."
  [database version stats]
  (let [^Store store (:store database)
        lmdb         (.-lmdb store)
        pool         (.-column-pool store)]
    (lmdb/with-read-txn [rtx lmdb :reader]
      (when (snapshot/matches? rtx version)
        (when-let [demand (requests! pool version stats)]
          (promote! pool database version demand))))))

(defn- local-db [source]
  (when (db/native-tuples? source)
    source))

(defn execute
  "Observe the first local store until the query returns successfully.
  A query with no substantial misses opens no additional reader."
  [inputs run]
  (if-let [database
           (when (and (nil? columns/*lookup-policy*)
                      (not (instance? ForkJoinWorkerThread
                                      (Thread/currentThread))))
             (some local-db inputs))]
    (let [^Store store (:store database)
          pool         (.-column-pool store)
          lmdb         (.-lmdb store)]
      (if (and (pos? (long (get @pool :limit 0)))
               (not (lmdb/writing? lmdb)))
        (let [stats   (atom {})
              version (delay (snapshot lmdb))
              record! (partial observe! stats)
              watch   (fn [p]
                        (when (identical? p pool)
                          (force version)
                          record!))
              policy  {:observe watch :reuse? reuse?}
              result  (binding [columns/*lookup-policy* policy] (run))]
          (when (seq @stats)
            (finish! database @version @stats))
          result)
        (run)))
    (run)))

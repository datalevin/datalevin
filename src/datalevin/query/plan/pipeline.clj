;;
;; Copyright (c) Huahai Yang. All rights reserved.
;; The use and distribution terms for this software are covered by the
;; Eclipse Public License 2.0 (https://opensource.org/license/epl-2-0)
;; which can be found in the file LICENSE at the root of this distribution.
;; By using this software in any fashion, you are agreeing to be bound by
;; the terms of this license.
;; You must not remove this notice, or any other, from this software.
;;
(ns ^:no-doc datalevin.query.plan.pipeline
  "Schedule step pipelines, collect counts, and stream their output."
  (:refer-clojure :exclude [assoc])
  (:require
   [datalevin.constants :as c]
   [datalevin.db :as db]
   [datalevin.inline :refer [assoc]]
   [datalevin.pipe :as p]
   [datalevin.query.snapshot :as snapshot]
   [datalevin.timeout :as timeout]
   [datalevin.util :refer [raise]])
  (:import
   [java.util ArrayList Collection List]
   [java.util.concurrent Callable ExecutionException ExecutorCompletionService
    ExecutorService Executors Future Phaser TimeUnit]
   [org.eclipse.collections.impl.list.mutable FastList]))

(defonce ^:private pipe-thread-pool-atom (atom nil))

(defn get-pipe-thread-pool
  []
  (locking pipe-thread-pool-atom
    (let [^ExecutorService pool @pipe-thread-pool-atom]
      (if (or (nil? pool) (.isShutdown pool))
        (let [pool (Executors/newCachedThreadPool)]
          (reset! pipe-thread-pool-atom pool)
          pool)
        pool))))

(defn ^:no-doc shutdown-pipe-thread-pool!
  []
  (locking pipe-thread-pool-atom
    (when-let [^ExecutorService pool @pipe-thread-pool-atom]
      (.shutdownNow pool)
      (.awaitTermination pool 100 TimeUnit/MILLISECONDS)
      (reset! pipe-thread-pool-atom nil)))
  nil)

(defn- save-count [m step n]
  ;; A filter may reuse its input's output key. Keep both the final size
  ;; at that key and the peak before filtering.
  (assoc m (:out step) {:tuples-count n}
         :max-intermediate-size (max (long (:max-intermediate-size m 0))
                                     (long n))))

(defn save-intermediate-counts
  [res steps counts]
  (when res
    (locking res
      (vswap! res #(reduce (fn [m [step n]] (save-count m step n))
                           % (map vector steps counts))))))

(defn save-intermediates
  [res steps ^objects sinks ^Collection tuples]
  (when res
    (let [counts (map-indexed
                   (fn [i _]
                     (let [sink (aget sinks i)]
                       (if (p/pipe? sink)
                         (p/total sink)
                         (.size ^Collection (p/remove-end-scan sink)))))
                   (butlast steps))]
      (save-intermediate-counts res steps (concat counts [(.size tuples)])))))

(defn- run-stages! [tasks]
  ;; A failed consumer can strand a producer on a full pipe. Observe
  ;; completions in any order and interrupt peers before draining readers.
  (let [done    (ExecutorCompletionService. (get-pipe-thread-pool))
        workers (ArrayList. (count tasks))]
    (try
      (doseq [^Callable task tasks]
        (.add workers (.submit done task)))
      (dotimes [_ (.size workers)]
        (.get (.take done)))
      (catch Throwable error
        (doseq [^Future worker workers] (.cancel worker true))
        (throw (if (instance? ExecutionException error)
                 (.getCause error)
                 error))))))

(defn- run-stage [active ^Phaser ready work]
  ;; A bounded pipe cannot start unless every stage has a matching reader.
  ;; Withdraw the whole pipeline before it produces any rows on a mismatch.
  (try
    (snapshot/on-worker
      active
      (fn []
        (when (or (nil? ready)
                  (not (neg? (.awaitAdvanceInterruptibly ready
                                                        (.arrive ready)))))
          (work)))
      #(.forceTermination ready))
    (catch Throwable error
      (when ready (.forceTermination ready))
      (throw error))))

(defn- try-pipeline!
  "Start all stages on the planned revision, or return false before work."
  [db steps ^objects pipes input sink counting? step-execute-pipe]
  (let [last-idx (alength pipes)
        deadline timeout/*deadline*
        active   (snapshot/current)
        ready    (when active (Phaser. (int (inc last-idx))))
        bindings (get-thread-bindings)
        work     (fn [step ^long i]
                   (let [src (if (zero? i) input (aget pipes (dec i)))
                         out (if (= i last-idx) sink (aget pipes i))]
                     (step-execute-pipe step db src out)
                     (when (< i last-idx) (p/finish out))))
        tasks    (mapv (fn [step i]
                         ^Callable
                         #(with-bindings bindings
                            (run-stage active ready (fn [] (work step i)))))
                       steps (range))]
    (dotimes [i last-idx]
      (aset pipes i (if counting?
                      (p/counted-tuple-pipe deadline)
                      (p/tuple-pipe deadline))))
    (snapshot/with-task-scope tasks run-stages!)
    (or (nil? ready) (not (.isTerminated ready)))))

(defn- serial-pipeline!
  "Run on the original reader. Materialize intermediates because a bounded
  queue cannot drain until its producer has returned."
  [db steps ^objects pipes input sink step-execute-pipe]
  (let [last-idx (dec (count steps))]
    (loop [i   0
           src input]
      (if (= i last-idx)
        (step-execute-pipe (nth steps i) db src sink)
        (let [rows (FastList.)]
          (aset pipes i rows)
          (step-execute-pipe (nth steps i) db src rows)
          (recur (inc i) (p/list-tuple-pipe rows)))))))

(defn run-pipeline-into
  "Stream two or more steps between an optional input pipe and a sink."
  ^objects [db steps n input sink counting? step-execute-pipe]
  (let [pipes (object-array (dec (long n)))]
    (when (or (db/writing? db)
              (not (try-pipeline! db steps pipes input sink counting?
                                  step-execute-pipe)))
      (serial-pipeline! db steps pipes input sink step-execute-pipe))
    pipes))

(defn execute-into
  [db steps n sink counting? step-execute-pipe]
  (run-pipeline-into db steps n nil sink counting? step-execute-pipe))

(defn finish-span
  "Stream a suffix after a partition merge. A final parallel segment
  may already have merged its ranges directly into the collector."
  [db steps source ^Collection sink step-execute-pipe]
  (let [n (count steps)]
    (case n
      0 (when-not (identical? source sink)
          (p/add-batch sink source))
      1 (step-execute-pipe (first steps) db (p/list-tuple-pipe source) sink)
      (run-pipeline-into db steps n (p/list-tuple-pipe source) sink false
                         step-execute-pipe)))
  {:tuples sink})

(defn execute-span
  [db steps ^List source counting? step-execute step-execute-pipe]
  (let [n (long (count steps))]
    (case n
      0 {:tuples (or source (FastList.)) :counts []}
      1 (let [tuples (or (step-execute (first steps) db source)
                         (FastList.))]
          {:tuples tuples
           :counts (when counting? [(.size ^List tuples)])})
      (let [input  (when source (p/list-tuple-pipe source))
            tuples (FastList.
                     (int (if source
                            (.size source)
                            c/init-exec-size-threshold)))
            pipes  (run-pipeline-into
                     db steps n input tuples counting? step-execute-pipe)]
        (p/remove-end-scan tuples)
        {:tuples tuples
         :counts (when counting?
                   (conj
                     (mapv (fn [^long i]
                             (let [pipe (aget pipes i)]
                               (if (p/pipe? pipe) (p/total pipe)
                                   (.size ^Collection pipe))))
                           (range (dec n)))
                     (.size tuples)))}))))

(deftype CountSink [^:unsynchronized-mutable ^long n]
  clojure.lang.IDeref
  (deref [_] n)
  Collection
  (add [_ _]
    (timeout/check-every! n timeout/medium-mask (timeout/assert-time-left))
    (set! n (Math/incrementExact n))
    true)
  (addAll [_ rows]
    (timeout/assert-time-left)
    (set! n (Math/addExact n (long (.size ^Collection rows))))
    true))

(defn count-steps
  "Count a component's output without retaining the final tuples."
  [db steps step-execute-pipe]
  (when (empty? steps)
    (raise "Cannot count an empty query plan" {}))
  (when (db/writing? db)
    (raise "Exact plan counting requires a read-only database" {}))
  (let [sink (CountSink. 0)]
    (if (= 1 (count steps))
      (step-execute-pipe (first steps) db nil sink)
      (execute-into db steps (count steps) sink false step-execute-pipe))
    @sink))

(defn reduce-step-batches
  "Reduce bounded batches on a reader matching the planned input. Each
  batch belongs to the reducer, including the final partial batch."
  [db steps batch-size rf init step-execute-pipe]
  (when (empty? steps)
    (raise "Cannot reduce an empty query plan" {}))
  (when-not (pos? (long batch-size))
    (raise "Plan reduction batch size must be positive"
           {:batch-size batch-size}))
  (when (db/writing? db)
    (raise "Exact plan reduction requires a read-only database" {}))
  (let [steps (vec steps)
        pipes (object-array (count steps))
        size  (int batch-size)
        acc   (volatile! init)
        batch (volatile! (FastList. size))
        flush (fn []
                (timeout/assert-time-left)
                (vreset! acc (rf @acc @batch)))
        sink  (reify Collection
                (add [_ row]
                  (let [^FastList rows @batch]
                    (.add rows row)
                    (when (= size (.size rows))
                      (flush)
                      (vreset! batch (FastList. size))))
                  true)
                (addAll [this rows]
                  (if (instance? List rows)
                    (let [^List rows rows]
                      (dotimes [i (.size rows)]
                        (.add ^Collection this (.get rows i))))
                    (doseq [row rows] (.add ^Collection this row)))
                  true))
        run   (fn [step db src out]
                (if (identical? step ::reduce)
                  (p/drain-to src out)
                  (step-execute-pipe step db src out)))]
    ;; Overlap reduction with the last scan. If readers disagree, reduce
    ;; directly into the same bounded sink on the owner thread.
    (when-not (try-pipeline! db (conj steps ::reduce) pipes nil sink false run)
      (serial-pipeline! db steps pipes nil sink step-execute-pipe))
    (when (pos? (.size ^FastList @batch)) (flush))
    @acc))

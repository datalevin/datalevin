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
   [datalevin.inline :refer [assoc]]
   [datalevin.lmdb :as l]
   [datalevin.pipe :as p]
   [datalevin.query.snapshot :as snapshot]
   [datalevin.timeout :as timeout]
   [datalevin.util :as u :refer [raise]])
  (:import
   [java.util Collection List]
   [java.util.concurrent Callable ExecutionException ExecutorService Executors
    Future Phaser TimeUnit]
   [datalevin.db DB]
   [datalevin.storage Store]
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

(defn save-intermediates
  [res steps ^objects sinks ^Collection tuples]
  (when res
    (vswap! res merge
            (u/reduce-indexed
              (fn [m step i]
                (assoc m (:out step)
                       {:tuples-count
                        (let [sink (aget sinks i)]
                          (if (p/pipe? sink)
                            (p/total sink)
                            (.size ^Collection (p/remove-end-scan sink))))}))
              {(:out (peek steps)) {:tuples-count (.size tuples)}}
              (butlast steps)))))

(defn writing?
  [db]
  (l/writing? (.-lmdb ^Store (.-store ^DB db))))

(defn- worker-result
  [^Future worker]
  (try
    (.get worker)
    (catch ExecutionException e
      (let [cause (.getCause e)]
        (throw (if (= :query/timeout (:type (ex-data cause))) cause e))))))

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

(defn run-pipeline-into
  "Stream two or more steps between an optional input pipe and a sink."
  ^objects [db steps n input sink counting? step-execute-pipe]
  (let [last-idx (dec ^long n)
        deadline timeout/*deadline*
        pipes    (object-array last-idx)
        active   (snapshot/current)
        ready    (when active (Phaser. (int n)))
        bindings (get-thread-bindings)
        work
        (fn [step ^long i]
          (let [src (if (zero? i) input (aget pipes (dec i)))
                out (if (= i last-idx) sink (aget pipes i))]
            (try
              (step-execute-pipe step db src out)
              (finally (when (< i last-idx) (p/finish out))))))
        serial?  (writing? db)]
    (when-not serial?
      (dotimes [i last-idx]
        (aset pipes i (if counting?
                        (p/counted-tuple-pipe deadline)
                        (p/tuple-pipe deadline))))
      (let [tasks (mapv (fn [step i]
                          ^Callable
                          #(with-bindings bindings
                             (run-stage active ready (fn [] (work step i)))))
                        steps (range))]
        (doseq [worker (.invokeAll ^ExecutorService
                                   (get-pipe-thread-pool) tasks)]
          (worker-result worker))))
    (when (or serial?
              (and ready
                   (.isTerminated ready)))
      ;; Run on the original reader. Materialize each intermediate because
      ;; a bounded queue cannot drain until its producer has returned.
      (loop [i   0
             src input]
        (if (= i last-idx)
          (step-execute-pipe (nth steps i) db src sink)
          (let [rows (FastList.)]
            (aset pipes i rows)
            (step-execute-pipe (nth steps i) db src rows)
            (recur (inc i) (p/list-tuple-pipe rows))))))
    pipes))

(defn save-intermediate-counts
  [res steps counts]
  (when res
    (vswap! res merge
            (into {}
                  (map (fn [step count]
                         [(:out step) {:tuples-count count}])
                       steps counts)))))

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

(defn count-steps
  "Execute a component plan and count its output without retaining the final
  tuples. This is intended for offline exact-cardinality measurements."
  [db steps step-execute-pipe]
  (let [n        (count steps)
        deadline timeout/*deadline*
        pipes    (object-array
                   (mapv (fn [i]
                           (if (= i (dec n))
                             (p/counted-tuple-pipe deadline)
                             (p/tuple-pipe deadline)))
                         (range n)))
        bindings (get-thread-bindings)
        workers
        (mapv
          (fn [step ^long i]
            ^Callable
            #(with-bindings bindings
               (try
                 (step-execute-pipe
                   step db
                   (when (pos? i) (aget pipes (dec i)))
                   (aget pipes i))
                 (finally
                   (p/finish (aget pipes i))))))
          steps (range))
        output   (aget pipes (dec n))
        drain    ^Callable
        #(with-bindings bindings
           (loop []
             (when (p/produce output)
               (recur))))]
    (when (zero? n)
      (raise "Cannot count an empty query plan" {}))
    (when (writing? db)
      (raise "Exact plan counting requires a read-only database" {}))
    (doseq [worker (.invokeAll ^ExecutorService (get-pipe-thread-pool)
                               (conj workers drain))]
      (worker-result worker))
    (p/total output)))

(defn reduce-step-batches
  "Execute a component plan and reduce bounded batches of its output. The
  reducing function receives the accumulator and a `FastList` of tuples. This
  is intended for offline measurements that must apply post-plan clauses
  without retaining the complete intermediate relation."
  [db steps batch-size rf init step-execute-pipe]
  (let [steps      (vec steps)
        n          (count steps)
        batch-size (long batch-size)
        deadline   timeout/*deadline*
        pipes      (object-array (repeatedly n #(p/tuple-pipe deadline)))
        bindings   (get-thread-bindings)
        workers
        (mapv
          (fn [step ^long i]
            ^Callable
            #(with-bindings bindings
               (try
                 (step-execute-pipe
                   step db
                   (when (pos? i) (aget pipes (dec i)))
                   (aget pipes i))
                 (finally
                   (p/finish (aget pipes i))))))
          steps (range))
        output     (aget pipes (dec n))
        drain      ^Callable
        #(with-bindings bindings
           (loop [acc   init
                  batch (FastList. (int batch-size))]
             (if-some [tuple (p/produce output)]
               (do
                 (.add batch tuple)
                 (if (>= (.size batch) batch-size)
                   (recur (rf acc batch) (FastList. (int batch-size)))
                   (recur acc batch)))
               (if (pos? (.size batch)) (rf acc batch) acc))))]
    (when (zero? n)
      (raise "Cannot reduce an empty query plan" {}))
    (when-not (pos? batch-size)
      (raise "Plan reduction batch size must be positive"
               {:batch-size batch-size}))
    (when (writing? db)
      (raise "Exact plan reduction requires a read-only database" {}))
    (let [^java.util.List futures
          (.invokeAll ^ExecutorService (get-pipe-thread-pool)
                      (conj workers drain))]
      (doseq [worker (butlast futures)]
        (worker-result worker))
      (worker-result (.get futures (unchecked-dec-int (.size futures)))))))

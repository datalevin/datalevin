;;
;; Copyright (c) Huahai Yang. All rights reserved.
;; The use and distribution terms for this software are covered by the
;; Eclipse Public License 2.0 (https://opensource.org/license/epl-2-0)
;; which can be found in the file LICENSE at the root of this distribution.
;; By using this software in any fashion, you are agreeing to be bound by
;; the terms of this license.
;; You must not remove this notice, or any other, from this software.
;;
(ns ^:no-doc datalevin.query.plan.partition
  "Identify partition-safe segments and execute them across tuple partitions."
  (:refer-clojure :exclude [update])
  (:require
   [datalevin.constants :as c]
   [datalevin.inline :refer [update]]
   [datalevin.query.plan.pipeline :as pipeline]
   [datalevin.query.predicate :as qpred]
   [datalevin.query.snapshot :as snapshot]
   [datalevin.storage :as storage]
   [datalevin.timeout :as timeout]
   [datalevin.util :as u])
  (:import
   [datalevin.utl QueryKey$RowSet]
   [java.util ArrayList Collection List]
   [java.util.concurrent Callable ForkJoinPool ForkJoinTask
    ForkJoinWorkerThread]
   [java.util.concurrent.atomic AtomicInteger]
   [org.eclipse.collections.impl.list.mutable FastList]))

(defn- projects? [step]
  (= :project-distinct (:op (first (peek (:tail step))))))

(defn- partition-safe-step?
  [step step-type]
  (case (step-type step)
    :link            true
    ;; Each execution compiles its own callable and argument scratch space.
    ;; The planner admits only pure comparisons into TuplePredicateStep.
    :tuple-predicate true
    :semi-join       (every? #(partition-safe-step? % step-type)
                             (:join-steps (:params step step)))
    :merge
    (and (nil? (:result step))
         (every? (fn [[_ opts]]
                   (qpred/forkable-predicate? (:pred opts)))
                 (:attrs-v step)))
    false))

(defn- partition-step-count
  ^long [steps step-type]
  (reduce (fn [^long n step]
            (let [work (if (= :semi-join (step-type step))
                         (partition-step-count
                           (:join-steps (:params step step)) step-type)
                         1)]
              (+ n work (count (:tail step))
                 (if (:pushed-filter? step) 1 0)
                 (if (projects? step) -1 0))))
          0 steps))

(defn- next-partition-segment
  [steps start step-type]
  (let [n       (long (count steps))
        minimum (long c/query-partition-min-step-count)]
    (loop [idx (long start)]
      (when (< idx n)
        (if (partition-safe-step? (nth steps idx) step-type)
          (let [end
                (long
                  (loop [end (u/long-inc idx)]
                    (if (and (< end n)
                             (not (projects? (nth steps (dec end))))
                             (partition-safe-step? (nth steps end) step-type))
                      (recur (u/long-inc end))
                      end)))]
            (if (<= minimum
                    (partition-step-count (subvec steps idx end) step-type))
              [idx end]
              (recur (long end))))
          (recur (u/long-inc idx)))))))

(defn first-plan-segment
  [context db steps step-type]
  (when (and context
             c/query-partitioned-execution?
             (pos? (long c/query-partition-target-size))
             (pos? (long c/query-partition-min-input-size))
             (pos? (long c/query-partition-min-step-count)))
    (when (and (identical? :init (step-type (first steps)))
               (not (pipeline/writing? db)))
      (next-partition-segment steps 1 step-type))))

(defn partition-plan?
  [context db steps step-type]
  (boolean (first-plan-segment context db steps step-type)))

(defn partition-participant-capacity
  ^long [^long n ^long cpu-count ^long pool-slots ^long target-size]
  (let [cpu-capacity      (max 1 cpu-count)
        executor-capacity (inc (max 0 pool-slots))
        useful-work       (max 1 (quot (+ n (dec target-size)) target-size))]
    (long (min cpu-capacity executor-capacity useful-work))))

(defn partition-participant-count
  ^long [^long n]
  (if (< n (long c/query-partition-min-input-size))
    1
    (let [^ForkJoinPool pool (ForkJoinPool/commonPool)
          ^Thread thread     (Thread/currentThread)
          parallelism        (long (.getParallelism pool))
          pool-slots
          (if (and (instance? ForkJoinWorkerThread thread)
                   (identical?
                     pool
                     (.getPool ^ForkJoinWorkerThread thread)))
            (max 0 (dec parallelism))
            parallelism)]
      (partition-participant-capacity
        n (.availableProcessors (Runtime/getRuntime)) pool-slots
        (long c/query-partition-target-size)))))

(defn- copy-tuple-partition
  ^FastList [^List tuples ^long start ^long end]
  (let [out (FastList. (int (- end start)))]
    (loop [i start]
      (when (< i end)
        (.add out (.get tuples (int i)))
        (recur (inc i))))
    out))

(defn- execute-step-partition
  [db steps ^List tuples step-execute finish-range]
  (binding [storage/*parallel-list-scan?* false]
    (loop [remaining steps
           tuples    tuples
           counts    []]
      (cond
        (zero? (.size tuples))
        {:tuples tuples
         :counts (into counts
                       (repeat (+ (count remaining)
                                  (if finish-range 1 0))
                               0))}

        (seq remaining)
        (let [result (or (step-execute (first remaining) db tuples)
                         (FastList.))]
          (recur (next remaining) result (conj counts (.size ^List result))))

        finish-range (finish-range tuples counts)
        :else        {:tuples tuples :counts counts}))))

(def ^:private ^:const ranges-per-participant 16)

(defn- merge-distinct!
  "Ranges project independently. Keep the first row per key in range
  order before any later step can observe the merged relation."
  [^QueryKey$RowSet seen ^Collection out ^List rows]
  (dotimes [i (.size rows)]
    (when (zero? (bit-and i 1023)) (timeout/assert-time-left))
    (let [row ^objects (.get rows i)]
      (when (.add seen row) (.add out row)))))

(defn- execute-partitioned-steps
  [db steps ^List tuples participants step-execute
   {:keys [finish-range sink]}]
  (let [participants (long participants)
        n            (.size tuples)
        range-count  (min n (* ranges-per-participant participants))
        partitions   (mapv (fn [^long i]
                             (copy-tuple-partition
                               tuples (quot (* i n) range-count)
                               (quot (* (inc i) n) range-count)))
                           (range range-count))
        list-steps   (if finish-range (pop steps) steps)
        results      (object-array range-count)
        next-range   (AtomicInteger.)
        run-worker
        (fn []
          (try
            (loop [i (.getAndIncrement next-range)]
              (when (< i range-count)
                (aset results i
                      (execute-step-partition
                        db list-steps (nth partitions i) step-execute
                        finish-range))
                (recur (.getAndIncrement next-range))))
            (catch Throwable e
              (.set next-range (int range-count))
              (throw e))))
        active       (snapshot/current)
        bindings     (get-thread-bindings)
        pool         (ForkJoinPool/commonPool)
        tasks        (ArrayList. (int (dec participants)))]
    (try
      (dotimes [_ (dec participants)]
        (.add tasks
              (.submit pool ^Callable
                       (reify Callable
                         (call [_]
                           ;; The owner drains any ranges left unclaimed.
                           (with-bindings bindings
                             (snapshot/on-worker active run-worker
                                                 (constantly nil))))))))
      (run-worker)
      (doseq [^ForkJoinTask task tasks] (.get task))
      ;; Each range owns a result slot, so completion order cannot reorder
      ;; tuples.
      (let [total-count (reduce + 0 (map #(.size ^List (:tuples %)) results))
            seen        (when (projects? (peek steps)) (QueryKey$RowSet. 16))
            ^Collection out
            (or sink (if seen (FastList.) (FastList. (int total-count))))
            counts      (long-array (count steps))]
        (doseq [{part-tuples :tuples part-counts :counts} results]
          (if seen
            (merge-distinct! seen out part-tuples)
            (.addAll out ^Collection part-tuples))
          (doseq [[idx count] (map-indexed vector part-counts)]
            (aset-long counts idx (+ (aget counts idx) (long count)))))
        (when seen (aset-long counts (dec (count steps)) (.size out)))
        {:tuples out :counts (vec counts) :range-count range-count})
      (catch Throwable e
        ;; Finish in-flight reads before the caller can release the database.
        (.set next-range (int range-count))
        (doseq [^ForkJoinTask task tasks] (.quietlyJoin task))
        (throw e)))))

(defn- execute-partition-segment
  [db steps segment-start segment-end ^List source step-type step-execute
   explain {:keys [finish-range sink] :as output}]
  (let [segment-start (long segment-start)
        segment-end   (long segment-end)]
    (loop [idx    segment-start
           tuples source
           counts []]
      (let [remaining (- segment-end idx)]
        (cond
          (zero? remaining)
          {:tuples tuples :counts counts}

          (zero? (.size tuples))
          {:tuples tuples
           :counts (into counts (repeat remaining 0))}

          :else
          (let [tuple-count (.size tuples)
                participants
                (if (>= (partition-step-count
                          (subvec steps idx segment-end) step-type)
                        (long c/query-partition-min-step-count))
                  (partition-participant-count tuple-count)
                  1)]
            (if (< 1 participants)
              (let [segment (subvec steps idx segment-end)
                    result
                    (execute-partitioned-steps
                      db segment tuples participants step-execute output)]
                (when explain
                  (vswap! explain update :partitioned-execution (fnil conj [])
                          (cond->
                              {:mode :partitioned-segment
                               :segment-start-step-index segment-start
                               :split-step-index idx
                               :segment-end-step-index segment-end
                               :input-rows tuple-count
                               :partitions participants
                               :ranges (:range-count result)
                               :segment-step-count
                               (- segment-end segment-start)
                               :segment-step-types
                               (mapv step-type
                                     (subvec steps segment-start segment-end))
                               :partitioned-step-count remaining
                               :partitioned-step-types (mapv step-type segment)
                               :previous-step-type
                               (when (pos? segment-start)
                                 (step-type (nth steps (dec segment-start))))
                               :next-step-type
                               (when (< segment-end (count steps))
                                 (step-type (nth steps segment-end)))}
                            (projects? (peek segment))
                            (assoc :global-distinct? true)
                            sink (assoc :terminal-sink? true)
                            finish-range
                            (assoc :local-minimum
                                   {:input-rows (peek (:counts result))
                                    :retained-rows
                                    (.size ^List (:tuples result))}))))
                {:tuples (:tuples result)
                 :counts (into counts (:counts result))})
              (let [result (or (step-execute (nth steps idx) db tuples)
                               (FastList.))]
                (recur (inc idx) result
                       (conj counts (.size ^List result)))))))))))

(defn execute
  ([db steps step-type step-execute pipeline-span explain]
   (execute db steps step-type step-execute pipeline-span explain
            (next-partition-segment steps 0 step-type)))
  ([db steps step-type step-execute pipeline-span explain first-segment]
   (execute
     db steps step-type step-execute pipeline-span explain first-segment nil))
  ([db steps step-type step-execute pipeline-span explain first-segment
    finish-range]
   (execute db steps step-type step-execute pipeline-span explain first-segment
            finish-range nil))
  ([db steps step-type step-execute pipeline-span explain first-segment
    finish-range {:keys [sink finish-span]}]
   (loop [idx     0
          tuples  nil
          counts  []
          segment first-segment]
     (if-let [[start end] segment]
       (let [prefix (pipeline-span (subvec steps idx start) tuples)
             result
             (execute-partition-segment
               db steps start end (:tuples prefix) step-type step-execute
               explain
               (when (= end (count steps))
                 {:finish-range finish-range :sink sink}))]
         (recur (long end) (:tuples result)
                (into (into counts (:counts prefix)) (:counts result))
                (next-partition-segment steps end step-type)))
       (let [tail ((or finish-span pipeline-span) (subvec steps idx) tuples)]
         {:tuples (:tuples tail) :counts (into counts (:counts tail))})))))

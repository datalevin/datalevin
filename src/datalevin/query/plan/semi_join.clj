;;
;; Copyright (c) Huahai Yang. All rights reserved.
;; The use and distribution terms for this software are covered by the
;; Eclipse Public License 2.0 (https://opensource.org/license/epl-2-0)
;; which can be found in the file LICENSE at the root of this distribution.
;; By using this software in any fashion, you are agreeing to be bound by
;; the terms of this license.
;; You must not remove this notice, or any other, from this software.
;;
(ns ^:no-doc datalevin.query.plan.semi-join
  "Execute indexed semi-joins and preserve matching input tuples."
  (:require
   [datalevin.pipe :as p]
   [datalevin.query.plan.columns :as cols]
   [datalevin.query.plan.pipeline :as pipeline]
   [datalevin.query.resolve :as qresolve]
   [datalevin.relation :as r]
   [datalevin.storage :as storage]
   [datalevin.util :refer [raise]])
  (:import
   [datalevin.utl QueryKey$KeyAccumulator]
   [java.util AbstractCollection Collection Collections List]
   [java.util.concurrent Callable ExecutorService Future]
   [org.eclipse.collections.impl.list.mutable FastList]))

(defn- key-set-sink
  [indices]
  (let [indices (int-array indices)
        width (alength indices)
        ^QueryKey$KeyAccumulator keys (QueryKey$KeyAccumulator.)
        ^objects scratch (when (< 1 width) (object-array width))
        lookup (when scratch (r/array-lookup))
        add-key!
        (if (= width 1)
          (let [index (aget indices 0)]
            (fn [^objects tuple]
              (.add keys (aget tuple index))))
          (fn [^objects tuple]
            (dotimes [i width]
              (aset scratch i (aget tuple (aget indices i))))
            (r/reset-array-lookup! lookup scratch)
            (if (.contains keys lookup)
              false
              (.add keys (r/wrap-array (aclone scratch))))))
        contains-key?
        (if (= width 1)
          (let [index (aget indices 0)]
            (fn [^objects tuple]
              (.contains keys (aget tuple index))))
          (fn [^objects tuple]
            (dotimes [i width]
              (aset scratch i (aget tuple (aget indices i))))
            (r/reset-array-lookup! lookup scratch)
            (.contains keys lookup)))
        sink
        (proxy [AbstractCollection] []
          (iterator [] (.iterator (Collections/emptyList)))
          (size [] (.size keys))
          (add [tuple] (boolean (add-key! tuple))))]
    [sink contains-key?]))

(defn- execute-join-steps-into
  [db join-steps ^List tuples sink
   step-type step-execute step-execute-pipe]
  (let [filters
        (take-while #(= :tuple-predicate (step-type %)) (rseq (vec join-steps)))
        predicates
        (mapv (fn [{:keys [clause cols]}]
                (let [[[f & args]] clause]
                  (qresolve/-call-fn
                    {} (r/relation! (cols/cols->attrs cols) nil) f args)))
              (reverse filters))
        pred (when (seq predicates)
               (if (= 1 (count predicates))
                 (first predicates)
                 (apply every-pred predicates)))
        sink (if (seq predicates)
               (proxy [AbstractCollection] []
                 (iterator [] (.iterator (Collections/emptyList)))
                 (size [] (.size ^Collection sink))
                 (add [tuple]
                   (boolean (and (pred tuple)
                                 (.add ^Collection sink tuple)))))
               sink)
        join-steps
        (subvec (vec join-steps) 0 (- (count join-steps) (count filters)))]
    (case (count join-steps)
      1
      (step-execute-pipe (first join-steps) db (p/list-tuple-pipe tuples) sink)

      2
      (if (or (pipeline/writing? db) (not storage/*parallel-list-scan?*))
        (let [middle (step-execute (first join-steps) db tuples)]
          (step-execute-pipe (peek join-steps) db
                             (p/list-tuple-pipe middle) sink))
        (let [middle   (p/tuple-pipe)
              bindings (get-thread-bindings)
              tasks    [^Callable
                        #(with-bindings bindings
                           (try
                             (step-execute-pipe
                               (first join-steps) db
                               (p/list-tuple-pipe tuples) middle)
                             (finally (p/finish middle))))
                        ^Callable
                        #(with-bindings bindings
                           (step-execute-pipe (peek join-steps) db middle
                                              sink))]]
          (doseq [^Future f (.invokeAll ^ExecutorService
                                        (pipeline/get-pipe-thread-pool) tasks)]
            (.get f))))

      (raise "Unsupported indexed semi-join step count"
             {:step-count (count join-steps)}))))

(defn index-semi-join-execute-into
  [db key-indices join-steps tuples sink step-type step-execute step-execute-pipe]
  (when (and tuples (pos? (.size ^List tuples)))
    (let [[key-sink contains-key?] (key-set-sink key-indices)]
      (execute-join-steps-into
        db join-steps tuples key-sink step-type step-execute step-execute-pipe)
      (dotimes [i (.size ^List tuples)]
        (let [tuple (.get ^List tuples i)]
          (when (contains-key? tuple)
            (.add ^Collection sink tuple))))))
  sink)

(defn index-semi-join-execute
  [db key-indices join-steps tuples step-type step-execute step-execute-pipe]
  (index-semi-join-execute-into
    db key-indices join-steps tuples
    (FastList. (int (if tuples (.size ^List tuples) 0)))
    step-type step-execute step-execute-pipe))

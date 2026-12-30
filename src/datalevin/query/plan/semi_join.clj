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
  "Build matching keys with an indexed join or an independent scan."
  (:require
   [datalevin.db :as db]
   [datalevin.pipe :as p]
   [datalevin.query.execute.pipeline :as kernel]
   [datalevin.query.optimizer.allowance :as allowance]
   [datalevin.query.optimizer.column-access :as access]
   [datalevin.query.plan.columns :as cols]
   [datalevin.query.plan.physical-ir :as ir]
   [datalevin.query.plan.pipeline :as pipeline]
   [datalevin.query.resolve :as qresolve]
   [datalevin.relation :as r]
   [datalevin.storage :as storage]
   [datalevin.storage.columns :as columns]
   [datalevin.util :refer [raise]])
  (:import
   [datalevin.storage Store]
   [datalevin.utl QueryKey$KeyAccumulator]
   [java.util AbstractCollection Collection Collections List]))

(defn- key-sink
  [^QueryKey$KeyAccumulator keys add-key!]
  (proxy [AbstractCollection] []
    (iterator [] (.iterator (Collections/emptyList)))
    (size [] (.size keys))
    (add [tuple] (boolean (add-key! tuple)))))

(defn- key-set-sink
  [indices]
  (let [indices                       (int-array indices)
        width                         (alength indices)
        ^QueryKey$KeyAccumulator keys (QueryKey$KeyAccumulator.)
        ^objects scratch              (when (< 1 width) (object-array width))
        lookup                        (when scratch (r/array-lookup))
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
            (.contains keys lookup)))]
    [(key-sink keys add-key!) contains-key?]))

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
      0 (raise "Indexed semi-join requires an index step" {:step-count 0})
      1 (step-execute-pipe (first join-steps) db (p/list-tuple-pipe tuples)
                           sink)
      (if (or (not storage/*parallel-list-scan?*)
              (db/writing? db))
        (let [input (reduce
                      #(step-execute %2 db %1)
                      tuples (pop join-steps))]
          (step-execute-pipe
            (peek join-steps) db (p/list-tuple-pipe input) sink))
        (pipeline/run-pipeline-into
          db join-steps (count join-steps) (p/list-tuple-pipe tuples) sink
          false step-execute-pipe)))))

(defn index-semi-join-execute-into
  "Probe one representative per key when requested. Always test the full
  input for membership so outer multiplicity and payloads are preserved."
  [db {:keys [in-cols key-indices join-steps distinct-probes?]}
   ^List tuples sink step-type step-execute step-execute-pipe]
  (when (and tuples
             (pos? (.size tuples)))
    (let [indices                   (or key-indices (range (count in-cols)))
          [key-sink contains-key?] (key-set-sink indices)
          probes
          (if (and distinct-probes?
                   (= 1 (count indices)))
            (let [seen  (QueryKey$KeyAccumulator.)
                  index (int (first indices))]
              (r/select-tuples #(.add seen (aget ^objects % index)) tuples))
            tuples)]
      (execute-join-steps-into
        db join-steps probes key-sink step-type step-execute step-execute-pipe)
      (dotimes [i (.size tuples)]
        (let [tuple (.get tuples i)]
          (when (contains-key? tuple)
            (.add ^Collection sink tuple))))))
  sink)

(defn- matching-keys [parts slots refs owner explain]
  (let [test {:op :select :slot 0 :comparison '= :bound (long owner)}
        scan (kernel/leased-scan refs slots parts [test])
        plan (ir/connect scan {:op :collect-keys :outputs [1]})]
    (when-let [bound (kernel/prepare plan slots parts)]
      (let [keys (kernel/collect-keys bound parts)]
        (kernel/report! explain plan)
        keys))))

(defn column-keys
  "Resolve the constant again on the leased snapshot. For a broad reverse
  posting, filter owner references and collect only the matching keys."
  ([database init refs] (column-keys database init refs nil))
  ([database {:keys [attr val]} refs explain]
   (when (and refs
              (db/native-tuples? database)
              (not (db/writing? database)))
     (let [^Store store (:store database)
           pool         (.-column-pool store)]
       (when (seq (:entries @pool))
         (columns/with-input
           pool store (.-lmdb store) refs false
           (fn [parts slots rows _]
             (let [owner (access/witness-owner database attr val
                                                (first refs) rows)
                   keys  (when owner
                           (matching-keys parts slots refs owner explain))]
               (allowance/record! :column-witness (if keys :column :scan))
               keys))))))))

(defn scan-semi-join-execute-into
  [db steps input-index target-index src ^Collection sink step-execute-pipe
   & [refs explain]]
  (when-let [first-tuple (when src (p/produce src))]
    (let [input-index  (int input-index)
          target-index (int target-index)
          ^QueryKey$KeyAccumulator keys
          (or (column-keys db (first steps) refs explain)
              (let [keys (QueryKey$KeyAccumulator.)
                    add! #(.add keys (aget ^objects % target-index))
                    sink (key-sink keys add!)]
                (pipeline/execute-into
                  db steps (count steps) sink false step-execute-pipe)
                keys))]
      (loop [^objects tuple first-tuple]
        (when (.contains keys (aget tuple input-index))
          (.add sink tuple))
        (when-let [next-tuple (p/produce src)]
          (recur next-tuple)))))
  sink)

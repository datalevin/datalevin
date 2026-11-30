;;
;; Copyright (c) Huahai Yang. All rights reserved.
;; The use and distribution terms for this software are covered by the
;; Eclipse Public License 2.0 (https://opensource.org/license/epl-2-0)
;; which can be found in the file LICENSE at the root of this distribution.
;; By using this software in any fashion, you are agreeing to be bound by
;; the terms of this license.
;; You must not remove this notice, or any other, from this software.
;;
(ns ^:no-doc datalevin.query.plan.scan
  "Read access cursors and run native scans in a pipeline."
  (:refer-clojure :exclude [assoc])
  (:require
   [clojure.set :as set]
   [datalevin.constants :as c]
   [datalevin.db :as db]
   [datalevin.inline :refer [assoc]]
   [datalevin.pipe :as p]
   [datalevin.query.access :as qaccess]
   [datalevin.util :as u :refer [raise]])
  (:import
   [java.util Collection]
   [org.eclipse.collections.impl.list.mutable FastList]))

(defn read-access-prefix
  ([path demand bounds work source]
   (read-access-prefix path demand bounds work source nil))
  ([path demand bounds work source bindings]
   (when-not (qaccess/planning-sample? path)
     (raise "Access path does not permit planning reads"
            {:error :query-source/unsupported :phase :planning}))
   (let [cursor (qaccess/open-access
                  path demand bounds work source bindings)]
     (try
       (qaccess/next-batch cursor)
       (finally
         (qaccess/close-cursor cursor))))))

(defn- read-access-all
  ([path demand bounds work source observe-batch]
   (read-access-all path demand bounds work source nil observe-batch))
  ([path demand bounds work source bindings observe-batch]
   (let [cursor (qaccess/open-access
                  path demand bounds (assoc work :max-candidates nil)
                  source bindings)
         tuples (FastList.)]
    (try
      (loop []
        (let [{batch-tuples :tuples
               :keys        [exhausted?]
               :as          batch} (qaccess/next-batch cursor)]
          (when observe-batch
            (observe-batch batch))
          (.addAll tuples ^Collection batch-tuples)
          (if exhausted?
            tuples
            (recur))))
      (finally
        (qaccess/close-cursor cursor))))))

(defn- tuple-bindings
  [cols tuple]
  (let [get-value (if (u/array? tuple)
                    #(aget ^objects tuple (long %))
                    #(nth tuple %))]
    (persistent!
      (reduce-kv
        (fn [bindings i col]
          (assoc! bindings col (get-value i)))
        (transient {}) cols))))

(defn- merge-access-tuple
  [input-cols access-cols output-cols input-tuple access-tuple]
  (let [input-bindings  (tuple-bindings input-cols input-tuple)
        access-bindings (tuple-bindings access-cols access-tuple)
        shared          (set/intersection (set input-cols)
                                          (set access-cols))]
    (when (every? #(= (get input-bindings %)
                      (get access-bindings %))
                  shared)
      (let [bindings (merge input-bindings access-bindings)]
        (object-array (map bindings output-cols))))))

(defn- read-correlated-all
  [path demand bounds work db input-cols access-cols output-cols source observe-batch]
  (let [tuples (FastList.)]
    (doseq [input-tuple source]
      (let [bindings   (tuple-bindings input-cols input-tuple)
            candidates (read-access-all
                         path demand bounds work db bindings observe-batch)]
        (doseq [access-tuple candidates]
          (when-let [tuple
                     (merge-access-tuple input-cols access-cols output-cols
                                         input-tuple access-tuple)]
            (.add tuples tuple)))))
    tuples))

(defn read-step-access
  [path demand bounds work db input-cols access-cols cols source observe-batch]
  (if (and (= :query-source (:method path))
           (satisfies? qaccess/IBatchedAccessMethod (:implementation path)))
    (qaccess/-execute-batched-access
      (:implementation path) path demand bounds work
      db input-cols cols source)
    (if (seq input-cols)
      (read-correlated-all
        path demand bounds work db input-cols access-cols cols source observe-batch)
      (read-access-all path demand bounds work db observe-batch))))

(defn- known-entity-clause-present?
  [db e attr val]
  (if (some? val)
    (db/-populated? db :eav e attr val)
    (db/-ea-populated? db e attr)))

(defn init-execute
  [db attr pred val range vars know-e? result]
  (let [get-v? (< 1 (count vars))
        e      (first vars)]
    (if result
      result
      (cond
        know-e?
        (let [src (doto (FastList.) (.add (object-array [e])))]
          (if get-v?
            (db/-eav-scan-v-list
              db src 0 [[attr {:skip? false :pred pred}]])
            (if (known-entity-clause-present? db e attr val)
              src
              (FastList.))))
        (nil? val)
        (db/-init-tuples-list
          db attr (or range [[[:closed c/v0] [:closed c/vmax]]]) pred get-v?)
        :else
        (db/-init-tuples-list
          db attr [[[:closed val] [:closed val]]] nil false)))))

(defn init-execute-pipe
  [db sink attr pred val range vars know-e? result counting?]
  (let [get-v? (< 1 (count vars))
        e      (first vars)]
    (if result
      (p/add-batch sink result)
      (cond
        know-e?
        (if get-v?
          (let [pipe (if counting?
                       (p/counted-tuple-pipe)
                       (p/tuple-pipe))
                src  (doto ^Collection pipe
                       (.add (object-array [e]))
                       (p/finish))]
            (db/-eav-scan-v
              db src sink 0 [[attr {:skip? false :pred pred}]]))
          (when (known-entity-clause-present? db e attr val)
            (.add ^Collection sink (object-array [e]))))
        (nil? val)
        (db/-init-tuples
          db sink attr
          (or range [[[:closed c/v0] [:closed c/vmax]]]) pred get-v?)
        :else
        (db/-init-tuples
          db sink attr [[[:closed val] [:closed val]]] nil false)))))

(defn init-sample
  [db attr pred val range vars mcount]
  (let [get-v? (< 1 (count vars))]
    (cond
      (some? val)
      (db/-sample-init-tuples-list
        db attr mcount [[[:closed val] [:closed val]]] nil false)
      range (db/-sample-init-tuples-list db attr mcount range pred get-v?)
      :else (cond-> (db/-e-sample db attr)
              get-v?
              (#(db/-eav-scan-v-list db % 0
                                     [[attr {:skip? false :pred pred}]]))
              (not get-v?)
              (#(db/-eav-scan-v-list db % 0
                                     [[attr {:skip? true :pred pred}]]))))))

(defn merge-execute-pipe
  [db source sink index attrs-v result]
  (if result
    (do (when source
          (loop []
            (when (p/produce source)
              (recur))))
        (p/add-batch sink result))
    (let [batch-size (long c/query-pipe-batch-size)]
      (if (zero? batch-size)
        (db/-eav-scan-v db source sink index attrs-v)
        (let [buffer (p/batch-buffer)]
          (loop []
            (if-let [tuple (p/produce source)]
              (do (.add buffer tuple)
                  (when (>= (.size buffer) batch-size)
                    (p/add-batch
                      sink (db/-eav-scan-v-list db buffer index attrs-v))
                    (.clear buffer))
                  (recur))
              (when (pos? (.size buffer))
                (p/add-batch
                  sink (db/-eav-scan-v-list db buffer index attrs-v))))))))))

(defn link-execute-pipe
  [db src sink index attr var fidx]
  (let [batch-size (long c/query-pipe-batch-size)]
    (if (zero? batch-size)
      (cond
        (int? var) (db/-val-eq-scan-e db src sink index attr var)
        fidx       (db/-val-eq-filter-e db src sink index attr fidx)
        :else      (db/-val-eq-scan-e db src sink index attr))
      (let [buffer (p/batch-buffer)]
        (loop []
          (if-let [tuple (p/produce src)]
            (do (.add buffer tuple)
                (when (>= (.size buffer) batch-size)
                  (p/add-batch
                    sink
                    (cond
                      (int? var)
                      (db/-val-eq-scan-e-list db buffer index attr var)
                      fidx
                      (db/-val-eq-filter-e-list db buffer index attr fidx)
                      :else
                      (db/-val-eq-scan-e-list db buffer index attr)))
                  (.clear buffer))
                (recur))
            (when (pos? (.size buffer))
              (p/add-batch
                sink
                (cond
                  (int? var)
                  (db/-val-eq-scan-e-list db buffer index attr var)
                  fidx
                  (db/-val-eq-filter-e-list db buffer index attr fidx)
                  :else
                  (db/-val-eq-scan-e-list db buffer index attr))))))))))

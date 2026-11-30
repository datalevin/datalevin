;;
;; Copyright (c) Huahai Yang. All rights reserved.
;; The use and distribution terms for this software are covered by the
;; Eclipse Public License 2.0 (https://opensource.org/license/epl-2.0)
;; which can be found in the file LICENSE at the root of this distribution.
;; By using this software in any fashion, you are agreeing to be bound by
;; the terms of this license.
;; You must not remove this notice, or any other, from this software.
;;
(ns ^:no-doc datalevin.ha.replication.batch
  "Bound follower fetch sizes using recent WAL record sizes."
  (:require
   [datalevin.constants :as c]
   [datalevin.ha.util :refer [long-max2 long-min2]]))

(defn- ha-follower-max-batch-records
  [m]
  (long (or (:ha-follower-max-batch-records m)
            c/*ha-follower-max-batch-records*)))

(defn- ha-follower-target-batch-bytes
  [m]
  (long (or (:ha-follower-target-batch-bytes m)
            c/*ha-follower-target-batch-bytes*)))

(def ^:private ha-follower-adaptive-batch-assumed-record-bytes 4096)
(def ^:private ha-follower-adaptive-batch-sample-limit 16)
(def ^:private ha-follower-adaptive-batch-value-max-depth 3)
(def ^:private ha-follower-adaptive-batch-value-sample-limit 8)
(def ^:private ha-follower-adaptive-batch-byte-array-class
  (class (byte-array 0)))
(def ^:private ha-follower-adaptive-batch-value-overhead-bytes 16)
(def ^:private ha-follower-adaptive-batch-record-overhead-bytes 32)

(declare estimate-ha-follower-value-bytes*)

(defn- estimate-ha-follower-truncated-map-bytes
  ^long [value]
  (let [entry-count (if (counted? value)
                      (long (count value))
                      1)]
    (long (+ 32
             (* 2
                (long ha-follower-adaptive-batch-value-overhead-bytes)
                entry-count)))))

(defn- estimate-ha-follower-truncated-coll-bytes
  ^long [value]
  (let [item-count (if (counted? value)
                     (long (count value))
                     1)]
    (long (+ 16
             (* (long ha-follower-adaptive-batch-value-overhead-bytes)
                item-count)))))

(defn- extrapolate-ha-follower-sampled-bytes
  ^long [^long base-bytes ^long sample-bytes ^long sampled-count
         ^long total-count]
  (let [limit          (long ha-follower-adaptive-batch-value-sample-limit)
        avg-item-bytes (if (pos? sampled-count)
                         (long-max2
                           1
                           (long (Math/ceil
                                   (/ (double (- sample-bytes base-bytes))
                                      (double sampled-count)))))
                         (long ha-follower-adaptive-batch-value-overhead-bytes))
        known-total?   (not= total-count -1)]
    (cond
      (and known-total? (> total-count sampled-count))
      (let [remaining-count (unchecked-subtract total-count sampled-count)]
        (long (+ sample-bytes
                 (* avg-item-bytes remaining-count))))

      (and (not known-total?)
           (= sampled-count limit))
      (long (+ sample-bytes avg-item-bytes))

      :else
      sample-bytes)))

(defn- estimate-ha-follower-map-bytes
  ^long [value ^long remaining-depth]
  (if (<= remaining-depth 0)
    (estimate-ha-follower-truncated-map-bytes value)
    (let [limit       (long ha-follower-adaptive-batch-value-sample-limit)
          next-depth  (unchecked-dec remaining-depth)
          total-count (long (if (counted? value)
                              (count value)
                              -1))]
      (loop [entries       (seq value)
             sampled-count (long 0)
             sample-bytes  (long 32)]
        (if (and (< sampled-count limit)
                 (seq entries))
          (let [entry     (first entries)
                key-bytes (estimate-ha-follower-value-bytes*
                            (key entry)
                            next-depth)
                val-bytes (estimate-ha-follower-value-bytes*
                            (val entry)
                            next-depth)]
            (recur (rest entries)
                   (unchecked-inc sampled-count)
                   (+ sample-bytes
                      (long key-bytes)
                      (long val-bytes))))
          (extrapolate-ha-follower-sampled-bytes
            32
            sample-bytes
            sampled-count
            total-count))))))

(defn- estimate-ha-follower-coll-bytes
  ^long [value ^long remaining-depth]
  (if (<= remaining-depth 0)
    (estimate-ha-follower-truncated-coll-bytes value)
    (let [limit       (long ha-follower-adaptive-batch-value-sample-limit)
          next-depth  (unchecked-dec remaining-depth)
          total-count (long (if (counted? value)
                              (count value)
                              -1))]
      (loop [items         (seq value)
             sampled-count (long 0)
             sample-bytes  (long 16)]
        (if (and (< sampled-count limit)
                 (seq items))
          (let [item-bytes (long (estimate-ha-follower-value-bytes*
                                   (first items)
                                   next-depth))]
            (recur (rest items)
                   (unchecked-inc sampled-count)
                   (+ sample-bytes item-bytes)))
          (extrapolate-ha-follower-sampled-bytes
            16
            sample-bytes
            sampled-count
            total-count))))))

(defn- estimate-ha-follower-value-bytes*
  ^long [value ^long remaining-depth]
  (cond
    (nil? value)
    1

    (string? value)
    (+ 16 (* 2 (long (count value))))

    (keyword? value)
    (let [name-len (long (count (name value)))
          ns-len   (if-let [ns (namespace value)]
                     (long (count ns))
                     0)]
      (+ 24 (* 2 (+ name-len ns-len))))

    (symbol? value)
    (let [name-len (long (count (name value)))
          ns-len   (if-let [ns (namespace value)]
                     (long (count ns))
                     0)]
      (+ 24 (* 2 (+ name-len ns-len))))

    (number? value)
    8

    (boolean? value)
    1

    (char? value)
    2

    (instance? java.util.UUID value)
    16

    (instance? ha-follower-adaptive-batch-byte-array-class value)
    (alength ^bytes value)

    (instance? java.nio.ByteBuffer value)
    (.remaining ^java.nio.ByteBuffer value)

    (map? value)
    (estimate-ha-follower-map-bytes value remaining-depth)

    (vector? value)
    (estimate-ha-follower-coll-bytes value remaining-depth)

    (sequential? value)
    (estimate-ha-follower-coll-bytes value remaining-depth)

    (coll? value)
    (estimate-ha-follower-coll-bytes value remaining-depth)

    :else
    (long ha-follower-adaptive-batch-value-overhead-bytes)))

(defn- estimate-ha-follower-value-bytes ^long
  [value]
  (estimate-ha-follower-value-bytes*
   value
   (long ha-follower-adaptive-batch-value-max-depth)))

(defn- estimate-ha-follower-record-bytes ^long
  [record]
  (if-let [payload-bytes (some-> (:payload-bytes record) long)]
    (long-max2 1 payload-bytes)
    (long-max2
     1
     (+ (long ha-follower-adaptive-batch-record-overhead-bytes)
        (long (estimate-ha-follower-value-bytes (:lsn record)))
        (long (estimate-ha-follower-value-bytes (:ha-term record)))
        (long (estimate-ha-follower-value-bytes (:rows record)))
        (long (estimate-ha-follower-value-bytes (:ops record)))))))

(defn estimate-batch-bytes
  [records]
  (when (seq records)
    (let [sample (vec (take ha-follower-adaptive-batch-sample-limit records))
          sample-count (count sample)]
      (when (pos? sample-count)
        (let [sample-bytes (reduce
                            (fn [^long total record]
                              (+ total
                                 (long-max2 1
                                            (estimate-ha-follower-record-bytes
                                             record))))
                            0
                            sample)
              avg-record-bytes (long-max2
                                1
                                (long (Math/ceil
                                       (/ (double sample-bytes)
                                          (double sample-count)))))]
          (long (* avg-record-bytes (long (count records)))))))))

(defn summarize-record
  [record]
  (cond-> {:lsn (long (:lsn record))
           :row-count (count (:rows record))
           :op-count (count (:ops record))}
    (some? (:payload-bytes record))
    (assoc :payload-bytes (long (:payload-bytes record)))))

(defn requested-record-count
  [m]
  (let [max-records      (long-max2 1 (ha-follower-max-batch-records m))
        target-bytes     (long-max2 1 (ha-follower-target-batch-bytes m))
        last-batch-size  (long (or (:ha-follower-last-batch-size m) 0))
        last-batch-bytes (long (or (:ha-follower-last-batch-estimated-bytes m)
                                   0))
        avg-record-bytes
        (if (and (pos? last-batch-size)
                 (pos? last-batch-bytes))
          (long-max2 1
                     (long (Math/ceil
                             (/ (double last-batch-bytes)
                                (double last-batch-size)))))
          (long ha-follower-adaptive-batch-assumed-record-bytes))
        target-records   (long-max2 1
                                    (quot (long target-bytes)
                                          avg-record-bytes))]
    (long-min2 max-records target-records)))

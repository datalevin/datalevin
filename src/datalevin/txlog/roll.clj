;;
;; Copyright (c) Huahai Yang. All rights reserved.
;; The use and distribution terms for this software are covered by the
;; Eclipse Public License 2.0 (https://opensource.org/license/epl-2-0)
;; which can be found in the file LICENSE at the root of this distribution.
;; By using this software in any fashion, you are agreeing to be bound by
;; the terms of this license.
;; You must not remove this notice, or any other, from this software.
;;
(ns ^:no-doc datalevin.txlog.roll
  "Segment rotation checks and sliding-window append latency near a roll.")

(def ^:private sample-max 512)
(def ^:private linear-bucket-max-ms 255)
(def ^:private linear-bucket-count
  (long (inc (long linear-bucket-max-ms))))
(def ^:private tail-bucket-count 32)
(def ^:private tail-base-shift 8) ; 2^8 = 256ms
(def ^:private hist-bucket-count
  (long (+ (long linear-bucket-count)
           (long tail-bucket-count))))
(def ^:private stats-head-idx 0)
(def ^:private stats-size-idx 1)
(def ^:private stats-hist-offset 2)
(def ^:private stats-array-size
  (long (+ (long stats-hist-offset)
           (long hist-bucket-count))))
(def ^:private long-array-class (class (long-array 0)))

(defn new-samples
  ^longs []
  (long-array sample-max))

(defn new-stats
  ^longs []
  (long-array stats-array-size))

(defn- near-roll-threshold
  [^long segment-max-bytes]
  (if (pos? segment-max-bytes)
    (max 1 ^long (min ^long (quot ^long segment-max-bytes 20)
                      (long (* 16 1024 1024))))
    0))

(defn near-roll-append?
  [state ^long segment-offset]
  (let [max-bytes (long (or (:segment-max-bytes state) 0))
        threshold (near-roll-threshold max-bytes)]
    (and (pos? max-bytes)
         (>= segment-offset
             (long (max 0 (- max-bytes (long threshold))))))))

(defn- bucket-idx
  ^long [^long duration-ms]
  (if (<= duration-ms (long linear-bucket-max-ms))
    duration-ms
    (let [lg       (long (- 63 (Long/numberOfLeadingZeros duration-ms)))
          tail-idx (long (max 0 (- lg
                                   (long tail-base-shift))))]
      (long (+ (long linear-bucket-count)
               (min (long (dec (long tail-bucket-count)))
                    tail-idx))))))

(defn- bucket-upper-ms
  ^long [^long bucket-idx]
  (if (< bucket-idx (long linear-bucket-count))
    bucket-idx
    (let [tail-idx (long (max 0
                              (- bucket-idx
                                 (long linear-bucket-count))))
          shift    (long (+ (inc (long tail-base-shift))
                            tail-idx))]
      (if (>= shift 63)
        Long/MAX_VALUE
        (dec (bit-shift-left 1 shift))))))

(defn- hist-inc!
  [^longs stats ^long duration-ms]
  (let [bucket-idx (bucket-idx duration-ms)
        hist-idx   (+ (long stats-hist-offset) bucket-idx)]
    (aset-long stats hist-idx
               (long (inc (long (aget stats hist-idx)))))))

(defn- hist-dec!
  [^longs stats ^long duration-ms]
  (let [bucket-idx (bucket-idx duration-ms)
        hist-idx   (+ (long stats-hist-offset) bucket-idx)
        current    (long (aget stats hist-idx))]
    (when (pos? current)
      (aset-long stats hist-idx (dec current)))))

(defn- p99-from-hist
  ^long [^longs stats ^long sample-size]
  (if (pos? sample-size)
    (let [rank (long (inc (quot (* 99 (dec sample-size)) 100)))]
      (loop [bucket-idx 0
             seen       0]
        (if (< bucket-idx (long hist-bucket-count))
          (let [cnt   (long
                        (aget stats (+ (long stats-hist-offset)
                                       bucket-idx)))
                seen* (+ ^long seen ^long cnt)]
            (if (>= seen* rank)
              (bucket-upper-ms bucket-idx)
              (recur (inc bucket-idx) seen*)))
          (bucket-upper-ms
           (dec (long hist-bucket-count))))))
    0))

(defn- ensure-buffers!
  [samples-v sorted-v]
  (let [ring0     @samples-v
        stats0    @sorted-v
        ring-ok?  (and (instance? long-array-class ring0)
                       (= (alength ^longs ring0)
                          sample-max))
        stats-ok? (and (instance? long-array-class stats0)
                       (= (alength ^longs stats0)
                          stats-array-size))]
    (if (and ring-ok?
             stats-ok?)
      [ring0 stats0]
      (let [^longs ring  (new-samples)
            ^longs stats (new-stats)]
        (vreset! samples-v ring)
        (vreset! sorted-v stats)
        [ring stats]))))

(defn record-append-ms!
  "Update the sliding p99 under the WAL append lock. The stats array stores
  the ring head and size followed by linear and logarithmic bucket counts."
  [state duration-ms]
  (when-let [samples-v (:append-near-roll-durations state)]
    (when-let [sorted-v (:append-near-roll-sorted-durations state)]
      (let [duration-ms  (long (max 0 (long (or duration-ms 0))))
            p99-v        (:append-p99-near-roll-ms state)
            metrics-lock (or (:append-lock state) state)]
        (locking metrics-lock
          (let [[^longs ring ^longs stats]
                (ensure-buffers! samples-v sorted-v)
                head      (long (aget stats stats-head-idx))
                size      (long (aget stats stats-size-idx))
                full?     (>= size (long sample-max))
                dropped   (when full?
                            (long (aget ring (int head))))
                size*     (if full? size (inc size))
                next-head (if (= (inc head) (long sample-max))
                            0
                            (inc head))]
            (when full?
              (hist-dec! stats dropped))
            (aset-long ring (int head) duration-ms)
            (hist-inc! stats duration-ms)
            (aset-long stats stats-head-idx next-head)
            (aset-long stats stats-size-idx size*)
            (when p99-v
              (vreset! p99-v (p99-from-hist stats size*)))))))))

(defn should-roll-segment?
  [^long segment-bytes ^long segment-created-ms ^long now-ms
   {:keys [segment-max-bytes segment-max-ms]
    :or {segment-max-bytes (* 256 1024 1024)
         segment-max-ms 300000}}]
  (let [segment-max-bytes (long segment-max-bytes)
        segment-max-ms    (long segment-max-ms)]
    (or (>= segment-bytes segment-max-bytes)
        (>= (- now-ms segment-created-ms) segment-max-ms))))

(defn candidate?
  "Probe for rotation without I/O. The caller rechecks under the append lock."
  [state ^long now-ms]
  (let [created-src (:segment-created-ms state)
        created     (long (if (instance? clojure.lang.IDeref created-src)
                            @created-src
                            (or created-src now-ms)))
        offset-src  (:segment-offset state)
        offset      (when (some? offset-src)
                      (long (if (instance? clojure.lang.IDeref offset-src)
                              @offset-src
                              offset-src)))]
    (if (some? offset)
      (should-roll-segment? offset created now-ms state)
      ;; When fast byte probe is unavailable, keep previous behavior.
      true)))

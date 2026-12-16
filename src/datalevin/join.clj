;;
;; Copyright (c) Huahai Yang. All rights reserved.
;; The use and distribution terms for this software are covered by the
;; Eclipse Public License 2.0 (https://opensource.org/license/epl-2-0)
;; which can be found in the file LICENSE at the root of this distribution.
;; By using this software in any fashion, you are agreeing to be bound by
;; the terms of this license.
;; You must not remove this notice, or any other, from this software.
;;
(ns ^:no-doc datalevin.join
  "Join algorithms"
  (:require
   [datalevin.relation :as r]
   [datalevin.db :as db]
   [datalevin.query-util :as qu]
   [datalevin.timeout :as timeout]
   [datalevin.util :as u :refer [ concatv raise]])
  (:import
   [java.math BigInteger]
   [java.util AbstractList BitSet Collection Map Set List Map$Entry]
   [datalevin.utl QueryKey$KeyMap QueryKey$KeySet]
   [org.eclipse.collections.impl.list.mutable FastList]
   [org.eclipse.collections.impl.map.mutable.primitive LongObjectHashMap]
   [org.roaringbitmap PeekableIntIterator RoaringBitmap]))

;; hash join

(defn- resolve-eid
  [source eid]
  (cond
    (number? eid)     eid
    (sequential? eid) (db/entid source eid)
    :else             eid))

(defn getter-fn
  [attrs attr]
  (let [idx (attrs attr)]
    (if (contains? qu/*lookup-attrs* attr)
      (let [source qu/*implicit-source*]
        (fn contained-int-getter-fn [^objects tuple]
          (resolve-eid source (aget tuple idx))))
      (fn int-getter [^objects tuple] (aget tuple idx)))))

(defn- tuple-key-fns
  [attrs common-attrs]
  (let [n (count common-attrs)]
    (if (== n 1)
      (let [getter (getter-fn attrs (first common-attrs))]
        [getter getter])
      (let [^ints idxs        (int-array n)
            ^booleans resolve (boolean-array n)
            resolve?          (boolean
                                (some #(contains? qu/*lookup-attrs* %)
                                      common-attrs))]
        (loop [i            0,
               common-attrs (seq common-attrs)]
          (when common-attrs
            (let [attr (first common-attrs)
                  r?   (contains? qu/*lookup-attrs* attr)]
              (aset idxs i (int (attrs attr)))
              (when r? (aset resolve i true))
              (recur (unchecked-inc i) (next common-attrs)))))
        (if resolve?
          (let [source qu/*implicit-source*]
            [(fn build-resolved-tuple-key [^objects tuple]
               (let [^objects arr (object-array n)]
                 (dotimes [i n]
                   (let [v (aget tuple (aget idxs i))]
                     (aset arr i (if (aget resolve i) (resolve-eid source v)
                                   v))))
                 (r/wrap-array arr)))
             (let [^objects scratch (object-array n)
                   lookup           (r/array-lookup)]
               (fn lookup-resolved-tuple-key [^objects tuple]
                 (dotimes [i n]
                   (let [v (aget tuple (aget idxs i))]
                     (aset scratch i (if (aget resolve i) (resolve-eid source v)
                                       v))))
                 (r/reset-array-lookup! lookup scratch)))])
          [(fn build-tuple-key [^objects tuple]
             (let [^objects arr (object-array n)]
               (dotimes [i n]
                 (aset arr i (aget tuple (aget idxs i))))
               (r/wrap-array arr)))
           (let [^objects scratch (object-array n)
                 lookup           (r/array-lookup)]
             (fn lookup-tuple-key [^objects tuple]
               (dotimes [i n]
                 (aset scratch i (aget tuple (aget idxs i))))
               (r/reset-array-lookup! lookup scratch)))])))))

(defn tuple-key-fn
  [attrs common-attrs]
  (first (tuple-key-fns attrs common-attrs)))

(defn hash-tuples
  [key-fn ^List tuples]
  (let [size     (if tuples (.size tuples) 0)
        capacity (min Integer/MAX_VALUE
                      (inc (quot (* (long size) 4) 3)))
        ^Map res (QueryKey$KeyMap. (int capacity))]
    (when tuples
      (dotimes [i size]
        (let [x (.get tuples i)
              k (key-fn x)]
          (if-let [bucket (.get res k)]
            (if (u/array? bucket)
              (.put res k (doto (FastList. 2)
                            (.add bucket)
                            (.add x)))
              (.add ^List bucket x))
            (.put res k x)))))
    res))

(defn- hash-long-tuples
  [key-fn ^List tuples]
  (let [size                   (.size tuples)
        ^LongObjectHashMap res (LongObjectHashMap. size)]
    (loop [i 0]
      (if (< i size)
        (let [x (.get tuples i)
              k (key-fn x)]
          (if (int? k)
            (let [k      (long k)
                  bucket (.get res k)]
              (if bucket
                (if (u/array? bucket)
                  (.put res k (doto (FastList. 2)
                                (.add bucket)
                                (.add x)))
                  (.add ^List bucket x))
                (.put res k x))
              (recur (unchecked-inc i)))
            nil))
        res))))

(defn- long-bucket
  [^LongObjectHashMap hash k]
  (when (int? k)
    (.get hash (long k))))

(defn- attr-keys
  "attrs are map, preserve order by val"
  [attrs]
  (->> attrs (sort-by val) (mapv key)))

(defn- diff-keys
  "return (- vec2 vec1) elements"
  [vec1 vec2]
  (persistent!
    (reduce
      (fn [d e2]
        (if (some (fn [e1] (= e1 e2)) vec1)
          d
          (conj! d e2)))
      (transient []) vec2)))

(defn- hash-join-with-deadline
  [rel1 rel2 deadline]
  (let [tuples1      ^List (:tuples rel1)
        tuples2      ^List (:tuples rel2)
        attrs1       (:attrs rel1)
        attrs2       (:attrs rel2)
        common-attrs (qu/intersect-keys attrs1 attrs2)
        keep-attrs1  (attr-keys attrs1)
        keep-attrs2  (diff-keys keep-attrs1 (attr-keys attrs2))
        keep-idxs1   (int-array (sort (vals attrs1)))
        keep-idxs2   (int-array (->Eduction (map attrs2) keep-attrs2))
        [key-fn1 lookup-key-fn1]
        (tuple-key-fns attrs1 common-attrs)
        [key-fn2 lookup-key-fn2]
        (tuple-key-fns attrs2 common-attrs)
        attrs        (zipmap (concatv keep-attrs1 keep-attrs2) (range))]
    (if (or (nil? tuples1) (nil? tuples2))
      (r/relation! attrs (FastList.) deadline)
      (if (< (.size tuples1) (.size tuples2))
        (r/relation!
          attrs
          (let [acc                      (FastList.)
                ^LongObjectHashMap lhash (when (== 1 (count common-attrs))
                                           (hash-long-tuples key-fn1 tuples1))
                ^Map hash                (when-not lhash
                                               (hash-tuples key-fn1 tuples1))]
            (dotimes [i (.size tuples2)]
              (let [^objects tuple2 (.get tuples2 i)
                    k               (lookup-key-fn2 tuple2)]
                (when-some [bucket (if lhash
                                     (long-bucket lhash k)
                                     (.get hash k))]
                  (if (u/array? bucket)
                    (.add acc (r/join-tuples bucket keep-idxs1
                                             tuple2 keep-idxs2))
                    (let [^List tuples1 bucket]
                      (dotimes [j (.size tuples1)]
                        (.add acc (r/join-tuples (.get tuples1 j) keep-idxs1
                                                 tuple2 keep-idxs2))))))))
            acc)
          deadline)
        (r/relation!
          attrs
          (let [acc                      (FastList.)
                ^LongObjectHashMap lhash (when (== 1 (count common-attrs))
                                           (hash-long-tuples key-fn2 tuples2))
                ^Map hash                (when-not lhash
                                               (hash-tuples key-fn2 tuples2))]
            (dotimes [i (.size tuples1)]
              (let [^objects tuple1 (.get tuples1 i)
                    k               (lookup-key-fn1 tuple1)]
                (when-some [bucket (if lhash
                                     (long-bucket lhash k)
                                     (.get hash k))]
                  (if (u/array? bucket)
                    (.add acc (r/join-tuples tuple1 keep-idxs1
                                             bucket keep-idxs2))
                    (let [^List tuples2 bucket]
                      (dotimes [j (.size tuples2)]
                        (.add acc (r/join-tuples tuple1 keep-idxs1
                                                 (.get tuples2 j)
                                                 keep-idxs2))))))))
            acc)
          deadline)))))

(defn hash-join
  ([rel1 rel2] (hash-join-with-deadline rel1 rel2 timeout/*deadline*))
  ([rel1 rel2 deadline] (hash-join-with-deadline rel1 rel2 deadline)))

(defn- checked-relation [rel check!]
  (let [^List tuples (:tuples rel)]
    (assoc rel :tuples
           (when tuples
             (proxy [AbstractList] []
               (size [] (check!) (.size tuples))
               (get [i] (check!) (.get tuples i)))))))

(defn hash-join-row-count
  "Count exact output multiplicity using the join's key and bucket semantics.
  Two Java List sizes have a product that fits in a long."
  ^long [left right check!]
  (let [^List a (:tuples left)
        ^List b (:tuples right)
        common  (qu/intersect-keys (:attrs left) (:attrs right))]
    (cond
      (or (nil? a) (nil? b)) 0
      (empty? common)        (* (long (.size a)) (long (.size b)))
      :else
      (let [[small large small-attrs large-attrs]
            (if (< (.size a) (.size b))
              [a b (:attrs left) (:attrs right)]
              [b a (:attrs right) (:attrs left)])
            build      (first (tuple-key-fns small-attrs common))
            lookup     (second (tuple-key-fns large-attrs common))
            ^Map index (hash-tuples build small)]
        (loop [i    0
               rows 0]
          (check!)
          (if (= i (.size ^List large))
            rows
            (let [bucket  (.get index (lookup (.get ^List large i)))
                  matches (long (cond (nil? bucket)     0
                                      (u/array? bucket) 1
                                      :else             (.size ^List bucket)))]
              (recur (inc i) (+ rows matches)))))))))

(defn- allocation-bytes
  "Keep byte estimates exact when row counts times row sizes exceed a long."
  [^long base ^long rows ^long row-bytes]
  (try
    (Math/addExact base (Math/multiplyExact rows row-bytes))
    (catch ArithmeticException _
      (bigint (.add (BigInteger/valueOf base)
                    (.multiply (BigInteger/valueOf rows)
                               (BigInteger/valueOf row-bytes)))))))

(defn- probed-join
  "The equijoin hash-join computes, in its order and with its key semantics,
  probing each tuple of the larger side once. The probe records each
  tuple's bucket, so the exact output count is known before any output
  tuple exists; admit! receives it first. check! runs once per tuple read."
  [rel1 rel2 check! admit!]
  (let [^List tuples1 (:tuples rel1)
        ^List tuples2 (:tuples rel2)
        attrs1        (:attrs rel1)
        attrs2        (:attrs rel2)
        common-attrs  (qu/intersect-keys attrs1 attrs2)
        keep-attrs1   (attr-keys attrs1)
        keep-attrs2   (diff-keys keep-attrs1 (attr-keys attrs2))
        keep-idxs1    (int-array (sort (vals attrs1)))
        keep-idxs2    (int-array (->Eduction (map attrs2) keep-attrs2))
        [key-fn1 lookup-key-fn1]
        (tuple-key-fns attrs1 common-attrs)
        [key-fn2 lookup-key-fn2]
        (tuple-key-fns attrs2 common-attrs)
        attrs         (zipmap (concatv keep-attrs1 keep-attrs2) (range))
        first-small?  (< (.size tuples1) (.size tuples2))
        ^List small   (if first-small? tuples1 tuples2)
        ^List large   (if first-small? tuples2 tuples1)
        build-key     (if first-small? key-fn1 key-fn2)
        lookup-key    (if first-small? lookup-key-fn2 lookup-key-fn1)
        checked       (proxy [AbstractList] []
                        (size [] (.size small))
                        (get [i] (check!) (.get small i)))
        lhash         (when (== 1 (count common-attrs))
                        (hash-long-tuples build-key checked))
        ^Map hash     (when-not lhash (hash-tuples build-key checked))
        size          (.size large)
        buckets       (object-array size)
        rows          (loop [i 0 rows 0]
                        (if (< i size)
                          (let [_      (check!)
                                k      (lookup-key (.get large i))
                                bucket (if lhash
                                         (long-bucket lhash k)
                                         (.get hash k))]
                            (aset buckets i bucket)
                            (recur (unchecked-inc i)
                                   (+ rows
                                      (long (cond (nil? bucket)     0
                                                  (u/array? bucket) 1
                                                  :else
                                                  (.size ^List bucket))))))
                          rows))
        _             (admit! rows)
        acc           (FastList. (int (min (long rows) Integer/MAX_VALUE)))
        emit          (if first-small?
                        (fn [small-tuple large-tuple]
                          (.add acc (r/join-tuples small-tuple keep-idxs1
                                                   large-tuple keep-idxs2)))
                        (fn [small-tuple large-tuple]
                          (.add acc (r/join-tuples large-tuple keep-idxs1
                                                   small-tuple keep-idxs2))))]
    (dotimes [i size]
      (when-some [bucket (aget buckets i)]
        (let [tuple (.get large i)]
          (if (u/array? bucket)
            (emit bucket tuple)
            (let [^List bucket bucket]
              (dotimes [j (.size bucket)]
                (emit (.get bucket j) tuple)))))))
    (r/relation! attrs acc timeout/*deadline*)))

(defn hash-join-bounded
  "Run the shared hash join with explicit allocation and cancellation hooks.
  No hooks are consulted by the ordinary hash-join entry point. reserve! takes
  (output-rows, bytes), admitting list capacity as well as exact integer bytes;
  retain! owns a successful result reservation, release! releases workspace.
  Input values are borrowed from already owned relations. Output containers
  are admitted before the join creates any output tuple, using exact key/bag
  multiplicity rather than the Cartesian upper bound for an equijoin. An
  equijoin probes each tuple once, keeping its bucket for the output pass."
  [left right {:keys [check! reserve! retain! release!]}]
  (check!)
  (let [n         (long (if-let [^List xs (:tuples left)] (.size xs) 0))
        m         (long (if-let [^List xs (:tuples right)] (.size xs) 0))
        width     (+ (count (:attrs left)) (count (:attrs right)))
        ;; Include one bucket reference per probed tuple in the base cost.
        base      (+ 4096 (* 128 width) (* 16 (max n m)))
        workspace (reserve! 0 (allocation-bytes base (min n m)
                                                (+ 512 (* 32 width))))
        retained  (volatile! nil)
        success?  (volatile! false)
        admit!    (fn [rows]
                    (vreset! retained
                             (reserve!
                               rows (allocation-bytes (+ 2048 (* 128 width))
                                                      rows
                                                      (+ 96 (* 16 width))))))]
    (try
      (let [equijoin? (and (some? (:tuples left))
                           (some? (:tuples right))
                           (seq (qu/intersect-keys (:attrs left)
                                                   (:attrs right))))
            result    (if equijoin?
                        (probed-join left right check! admit!)
                        (let [left  (checked-relation left check!)
                              right (checked-relation right check!)]
                          (admit! (hash-join-row-count left right check!))
                          (hash-join left right)))]
        (check!)
        (retain! @retained)
        (vreset! success? true)
        result)
      (finally
        (release! workspace)
        (when (and @retained
                   (not @success?)) (release! @retained))))))

(defn hash-join-into
  [rel1 rel2 sink]
  (let [tuples1                  ^List (:tuples rel1)
        tuples2                  ^List (:tuples rel2)
        attrs1                   (:attrs rel1)
        attrs2                   (:attrs rel2)
        common-attrs             (qu/intersect-keys attrs1 attrs2)
        keep-attrs1              (attr-keys attrs1)
        keep-attrs2              (diff-keys keep-attrs1 (attr-keys attrs2))
        keep-idxs1               (int-array (sort (vals attrs1)))
        keep-idxs2               (int-array
                                   (->Eduction (map attrs2) keep-attrs2))
        [key-fn1 lookup-key-fn1] (tuple-key-fns attrs1 common-attrs)
        [key-fn2 lookup-key-fn2] (tuple-key-fns attrs2 common-attrs)]
    (when (and tuples1
               tuples2)
      (if (< (.size tuples1) (.size tuples2))
        (let [^LongObjectHashMap lhash (when (== 1 (count common-attrs))
                                         (hash-long-tuples key-fn1 tuples1))
              ^Map hash                (when-not lhash
                                         (hash-tuples key-fn1 tuples1))]
          (dotimes [i (.size tuples2)]
            (let [^objects tuple2 (.get tuples2 i)
                  k               (lookup-key-fn2 tuple2)]
              (when-some [bucket (if lhash
                                   (long-bucket lhash k)
                                   (.get hash k))]
                (if (u/array? bucket)
                  (.add ^Collection sink
                        (r/join-tuples bucket keep-idxs1 tuple2 keep-idxs2))
                  (let [^List tuples1 bucket]
                    (dotimes [j (.size tuples1)]
                      (.add ^Collection sink
                            (r/join-tuples (.get tuples1 j) keep-idxs1
                                           tuple2 keep-idxs2)))))))))
        (let [^LongObjectHashMap lhash (when (== 1 (count common-attrs))
                                         (hash-long-tuples key-fn2 tuples2))
              ^Map hash                (when-not lhash
                                         (hash-tuples key-fn2 tuples2))]
          (dotimes [i (.size tuples1)]
            (let [^objects tuple1 (.get tuples1 i)
                  k               (lookup-key-fn1 tuple1)]
              (when-some [bucket (if lhash
                                   (long-bucket lhash k)
                                   (.get hash k))]
                (if (u/array? bucket)
                  (.add ^Collection sink
                        (r/join-tuples tuple1 keep-idxs1 bucket keep-idxs2))
                  (let [^List tuples2 bucket]
                    (dotimes [j (.size tuples2)]
                      (.add ^Collection sink
                            (r/join-tuples tuple1 keep-idxs1
                                           (.get tuples2 j)
                                           keep-idxs2)))))))))))
    sink))

(defn- projection-key-fn
  [attrs vars]
  (case (count vars)
    0 (let [singleton (Object.)] (fn [_] singleton))
    1 (let [idx (int (attrs (first vars)))]
        (fn [^objects tuple] (aget tuple idx)))
    (let [^ints idxs (int-array (map attrs vars))
          width      (alength idxs)]
      (fn [^objects tuple]
        (let [key (object-array width)]
          (dotimes [i width]
            (aset key i (aget tuple (aget idxs i))))
          (r/wrap-array key))))))

(def ^:private ^:const dense-composition-min-candidates 65536)
(def ^:private ^:const dense-composition-min-fanout 4)
(def ^:private ^:const dense-composition-max-bitset-bytes
  (* 64 1024 1024))
(def ^:private ^:const dense-composition-sample-size 512)
(def ^:private ^:const dense-composition-min-sample-repeats 16)
(def ^:private ^:const dense-composition-sample-threshold 4096)
(def ^:private ^:const dense-composition-roaring-min-domain 4096)

(defn- composition-bitmap
  [roaring? ^long domain-size]
  (if roaring?
    (RoaringBitmap.)
    (BitSet. (int domain-size))))

(defn- composition-bitmap-add!
  [roaring? bitmap ^long ordinal]
  (if roaring?
    (.add ^RoaringBitmap bitmap (int ordinal))
    (.set ^BitSet bitmap (int ordinal))))

(defn- composition-bitmap-cardinality
  ^long [roaring? bitmap]
  (if roaring?
    (.getCardinality ^RoaringBitmap bitmap)
    (.cardinality ^BitSet bitmap)))

(defn- composition-bitmap-or!
  [roaring? target source]
  (if roaring?
    (.or ^RoaringBitmap target ^RoaringBitmap source)
    (.or ^BitSet target ^BitSet source)))

(defn- clone-composition-bitmap
  [roaring? bitmap]
  (if roaring?
    (.clone ^RoaringBitmap bitmap)
    (.clone ^BitSet bitmap)))

(defn- sampled-key-reuse?
  [^List tuples key-fn]
  (let [n         (min (.size tuples) dense-composition-sample-size)
        ^Set seen (QueryKey$KeySet. n)]
    (loop [i        0,
           repeated 0]
      (cond
        (>= repeated dense-composition-min-sample-repeats) true
        (= i n) false
        :else
        (recur (unchecked-inc-int i)
               (if (.add seen (key-fn (.get tuples i)))
                 repeated
                 (unchecked-inc repeated)))))))

(defn- sampled-unresolved-ref?
  [^List tuples ^long idx]
  (let [n (min (.size tuples) dense-composition-sample-size)]
    (loop [i 0]
      (cond
        (= i n) false
        (sequential? (aget ^objects (.get tuples i) idx)) true
        :else (recur (unchecked-inc-int i))))))

(defn- build-dense-value-domain!
  "Populate `value-ordinals`/`ordinal-values` and exact hash-side join counts.
   Marks `unresolved-projection` when a lookup-marked value is a sequential
   lookup ref."
  [hash-tuples value-idx lookup-value? value-ordinals
   ordinal-values hash-key-fn join-counts unresolved-projection]
  (let [^List hash-tuples               hash-tuples
        value-idx                       (long value-idx)
        ^Map value-ordinals             value-ordinals
        ^FastList ordinal-values        ordinal-values
        ^Map join-counts                join-counts
        ^booleans unresolved-projection unresolved-projection]
    (dotimes [i (.size hash-tuples)]
      (let [^objects tuple (.get hash-tuples i)
            value          (aget tuple value-idx)]
        ;; A lookup-marked var is common for ref-valued rule heads, even
        ;; when an EAV scan has already produced numeric entity ids. The
        ;; dense representation is safe for those resolved values. Keep
        ;; the conservative path for actual lookup-ref tuples because it
        ;; preserves their original query representation.
        (when (and lookup-value?
                   (sequential? value))
          (aset unresolved-projection 0 true))
        (when-not (.containsKey value-ordinals value)
          (.put value-ordinals value (.size ordinal-values))
          (.add ordinal-values value))
        (let [join-key (hash-key-fn tuple)
              n        (.get join-counts join-key)]
          (.put join-counts join-key
                (unchecked-inc (long (or n 0)))))))))

(defn- count-dense-candidate-pairs
  "Count the exact number of proof pairs and the distinct anchor domain.
   Returns `[candidate-pairs anchors]`."
  [scan-tuples anchor-idx lookup-anchor? join-counts scan-key-fn
   unresolved-projection]
  (let [^List scan-tuples               scan-tuples
        anchor-idx                      (long anchor-idx)
        ^Map join-counts                join-counts
        ^booleans unresolved-projection unresolved-projection
        ^Set anchors                    (QueryKey$KeySet.)
        candidate-pairs
        (long
          (loop [i     0,
                 total 0]
            (if (< i (.size scan-tuples))
              (let [^objects tuple (.get scan-tuples i)
                    anchor         (aget tuple anchor-idx)
                    _              (when (and lookup-anchor?
                                              (sequential? anchor))
                                     (aset unresolved-projection 0 true))
                    _              (.add anchors anchor)
                    n              (.get join-counts (scan-key-fn tuple))
                    n              (long (or n 0))
                    total          (if (> total (- Long/MAX_VALUE n))
                                     Long/MAX_VALUE
                                     (unchecked-add total n))]
                (recur (unchecked-inc-int i) total))
              total)))]
    [candidate-pairs anchors]))

(defn- build-dense-adjacency
  "Map each join key to the bitmap of distinct projected values reachable on
   the hash side."
  [hash-tuples hash-key-fn value-idx value-ordinals roaring? domain-size]
  (let [^List hash-tuples   hash-tuples
        value-idx           (long value-idx)
        ^Map value-ordinals value-ordinals
        domain-size         (long domain-size)
        ^Map adjacency      (QueryKey$KeyMap.)]
    ;; Each join key maps to the distinct projected values reachable on the
    ;; hash side.
    (dotimes [i (.size hash-tuples)]
      (let [^objects tuple  (.get hash-tuples i)
            join-key        (hash-key-fn tuple)
            values          (or (.get adjacency join-key)
                                (let [values (composition-bitmap
                                               roaring? domain-size)]
                                  (.put adjacency join-key values)
                                  values))
            ^Number ordinal (.get value-ordinals (aget tuple value-idx))]
        (composition-bitmap-add! roaring? values (.intValue ordinal))))
    adjacency))

(defn- compose-dense-groups
  "OR the hash-side value sets into per-anchor groups. Returns
   `[groups total-output]`, where `total-output` is a one-element long array."
  [scan-tuples adjacency scan-key-fn anchor-idx roaring? domain-size]
  (let [^List scan-tuples   scan-tuples
        ^Map adjacency      adjacency
        anchor-idx          (long anchor-idx)
        domain-size         (long domain-size)
        ^Map groups         (QueryKey$KeyMap.)
        ^longs total-output (long-array 1)]
    ;; Composition becomes an OR of complete value sets instead of one
    ;; hash-set insertion for every proof pair.
    (dotimes [i (.size scan-tuples)]
      (let [^objects tuple (.get scan-tuples i)
            values         (.get adjacency (scan-key-fn tuple))]
        (when values
          (let [anchor (aget tuple anchor-idx)
                known  (.get groups anchor)]
            (if known
              (when (< (composition-bitmap-cardinality roaring? known)
                       domain-size)
                (let [before (composition-bitmap-cardinality roaring? known)]
                  (composition-bitmap-or! roaring? known values)
                  (aset total-output 0
                        (unchecked-add
                          (aget total-output 0)
                          (long
                            (- (composition-bitmap-cardinality
                                 roaring? known)
                               before))))))
              (let [copy (clone-composition-bitmap roaring? values)]
                (.put groups anchor copy)
                (aset total-output 0
                      (unchecked-add
                        (aget total-output 0)
                        (composition-bitmap-cardinality roaring? copy)))))))))
    [groups total-output]))

(defn- emit-dense-composition
  "Emit the composed relation tuples."
  [groups total-output vars anchor-var value-var ordinal-values roaring?]
  (let [^Map groups              groups
        ^longs total-output      total-output
        ^List vars               vars
        ^FastList ordinal-values ordinal-values
        anchor-pos               (int (.indexOf vars anchor-var))
        value-pos                (int (.indexOf vars value-var))
        capacity
        (int (Math/min (aget total-output 0) (long 1000000)))
        output                   (FastList. capacity)]
    (doseq [^Map$Entry entry (.entrySet groups)]
      (let [anchor (.getKey entry)
            known  (.getValue entry)
            emit!  (fn [^long ordinal]
                     (let [tuple (object-array 2)]
                       (aset tuple anchor-pos anchor)
                       (aset tuple value-pos
                             (.get ordinal-values ordinal))
                       (.add output tuple)))]
        (if roaring?
          (let [^PeekableIntIterator iter
                (.getIntIterator ^RoaringBitmap known)]
            (while (.hasNext iter)
              (emit! (.next iter))))
          (loop [ordinal (.nextSetBit ^BitSet known 0)]
            (when-not (neg? ordinal)
              (emit! ordinal)
              (recur (.nextSetBit
                       ^BitSet known
                       (unchecked-inc-int ordinal))))))))
    output))

(defn ^:no-doc dense-binary-composition
  "Use bitset unions for a dense two-relation composition. Returns nil when
   the shape or measured relation density does not justify the representation."
  [rel1 rel2 vars]
  (let [^List tuples1 (:tuples rel1)
        ^List tuples2 (:tuples rel2)
        attrs1        (:attrs rel1)
        attrs2        (:attrs rel2)
        vars          (vec vars)
        common-attrs  (qu/intersect-keys attrs1 attrs2)
        vars1         (filterv #(and (contains? attrs1 %)
                                     (not (contains? attrs2 %)))
                               vars)
        vars2         (filterv #(and (contains? attrs2 %)
                                     (not (contains? attrs1 %)))
                               vars)]
    (when (and (= 2 (count vars))
               (seq common-attrs)
               (= 1 (count vars1))
               (= 1 (count vars2)))
      (let [hash-first?       (< (.size tuples1) (.size tuples2))
            ^List hash-tuples (if hash-first? tuples1 tuples2)
            ^List scan-tuples (if hash-first? tuples2 tuples1)
            hash-attrs        (if hash-first? attrs1 attrs2)
            scan-attrs        (if hash-first? attrs2 attrs1)
            value-var         (if hash-first? (first vars1) (first vars2))
            anchor-var        (if hash-first? (first vars2) (first vars1))
            value-idx         (int (hash-attrs value-var))
            anchor-idx        (int (scan-attrs anchor-var))
            lookup-value?     (boolean (contains? qu/*lookup-attrs* value-var))
            lookup-anchor?    (boolean (contains? qu/*lookup-attrs* anchor-var))
            ^booleans unresolved-projection
            (boolean-array 1)
            [hash-key-fn _]   (tuple-key-fns hash-attrs common-attrs)
            [scan-build-key-fn scan-key-fn]
            (tuple-key-fns scan-attrs common-attrs)
            input-size        (long (+ (long (.size hash-tuples))
                                       (.size scan-tuples)))
            ^Map value-ordinals
            (QueryKey$KeyMap.)
            ^FastList ordinal-values
            (FastList.)
            ^Map join-counts  (QueryKey$KeyMap.)]
        ;; Avoid an exact costing pass when a bounded sample finds no evidence
        ;; that either side reuses join keys enough for dense composition. An
        ;; actual lookup-ref sample also keeps its zero-cost early fallback;
        ;; the exact pass below catches mixed inputs whose lookup refs occur
        ;; later.
        (when (and (not (and lookup-value?
                             (sampled-unresolved-ref?
                               hash-tuples value-idx)))
                   (not (and lookup-anchor?
                             (sampled-unresolved-ref?
                               scan-tuples anchor-idx)))
                   (or (< input-size dense-composition-sample-threshold)
                       (sampled-key-reuse? hash-tuples hash-key-fn)
                       (sampled-key-reuse? scan-tuples scan-build-key-fn)))
          ;; Establish a compact value domain and exact hash-side key counts.
          (build-dense-value-domain!
            hash-tuples value-idx lookup-value? value-ordinals
            ordinal-values hash-key-fn join-counts unresolved-projection)
          ;; Count the other output domain and exact number of proof pairs.
          (let [[candidate-pairs ^Set anchors]
                (count-dense-candidate-pairs
                  scan-tuples anchor-idx lookup-anchor? join-counts
                  scan-key-fn unresolved-projection)
                domain-size  (.size ordinal-values)
                anchor-count (.size anchors)
                bitset-words (long (quot (+ (long domain-size) 63) 64))
                bitset-bytes (long (* bitset-words 8
                                      (+ (long anchor-count)
                                         (.size join-counts))))
                roaring?     (> domain-size
                                dense-composition-roaring-min-domain)]
            (when (and (not (aget unresolved-projection 0))
                       (pos? domain-size)
                       (pos? (long anchor-count))
                       (>= (long candidate-pairs)
                           dense-composition-min-candidates)
                       (>= (long candidate-pairs)
                           (* dense-composition-min-fanout input-size))
                       (<= bitset-bytes dense-composition-max-bitset-bytes))
              (let [adjacency (build-dense-adjacency
                                hash-tuples hash-key-fn value-idx
                                value-ordinals roaring? domain-size)
                    [groups ^longs total-output]
                    (compose-dense-groups scan-tuples adjacency scan-key-fn
                                          anchor-idx roaring? domain-size)
                    output    (emit-dense-composition
                                groups total-output vars anchor-var value-var
                                ordinal-values roaring?)]
                (-> (r/relation! (zipmap vars (range)) output)
                    (r/with-unique-key vars)
                    (vary-meta
                      assoc ::dense-composition
                      {:candidate-pairs candidate-pairs
                       :input-tuples   input-size
                       :output-tuples  (aget total-output 0)
                       :anchor-count   anchor-count
                       :domain-size    domain-size
                       :bitmap         (if roaring? :roaring :dense)
                       :memory-limit   dense-composition-max-bitset-bytes
                       :memory-upper-bound bitset-bytes}))))))))))

(def ^:dynamic *projection-compile-threshold*
  "Minimum scan rows for a compiled distinct join. Nil disables compilation."
  65536)

(def ^:private project!
  (delay (requiring-resolve 'datalevin.query.join-jvm/project!)))

(defn- compile-projection?
  "Use grouped pruning for high fanout. Scan-only projections always
  need just the existence of a bucket."
  [^List rows plan many? key-count build-count]
  (and *projection-compile-threshold*
       (>= (.size rows) (long *projection-compile-threshold*))
       (<= 1 (count plan) 32)
       (or (not many?)
           (<= (long build-count) (* 2 (long key-count))))
       (not (u/graal?))))

(defn hash-join-project-distinct
  "Hash-join two relations while retaining only distinct `vars`, without
   accumulating the complete proof relation. If projected columns split across
   the two inputs, stop probing an output group once it has reached the other
   input's complete projected domain."
  [rel1 rel2 vars]
  (let [^List tuples1 (:tuples rel1)
        ^List tuples2 (:tuples rel2)
        attrs1        (:attrs rel1)
        attrs2        (:attrs rel2)
        vars          (vec (distinct vars))
        available     (into (set (keys attrs1)) (keys attrs2))
        missing       (into [] (remove available) vars)
        _             (when (seq missing)
                        (raise "Cannot project missing joined attributes"
                                 {:missing   missing
                                  :available available}))
        output-attrs  (zipmap vars (range))
        output        (FastList.)
        result
        (if (or (nil? tuples1) (nil? tuples2)
                (zero? (.size tuples1)) (zero? (.size tuples2)))
          (r/relation! output-attrs output)
          (if-some [composed (dense-binary-composition rel1 rel2 vars)]
            composed
            (let [common-attrs    (qu/intersect-keys attrs1 attrs2)
                  hash-first?     (< (.size tuples1) (.size tuples2))
                  ^List hash-input-tuples
                  (if hash-first? tuples1 tuples2)
                  ^List scan-tuples
                  (if hash-first? tuples2 tuples1)
                  hash-attrs      (if hash-first? attrs1 attrs2)
                  scan-attrs      (if hash-first? attrs2 attrs1)
                  [hash-key-fn _] (tuple-key-fns hash-attrs common-attrs)
                  [_ scan-key-fn] (tuple-key-fns scan-attrs common-attrs)
                  ^LongObjectHashMap lhash
                  (when (== 1 (count common-attrs))
                    (hash-long-tuples hash-key-fn hash-input-tuples))
                  ^Map hash
                  (when-not lhash
                        (hash-tuples hash-key-fn hash-input-tuples))
                  value-vars      (filterv
                                    #(and (contains? hash-attrs %)
                                          (not (contains? scan-attrs %)))
                                    vars)
                  anchor-vars     (filterv #(contains? scan-attrs %) vars)
                  composition?    (and (seq value-vars)
                                       (not-any?
                                         #(contains? qu/*lookup-attrs* %) vars)
                                       (= (count vars)
                                          (+ (count anchor-vars)
                                             (count value-vars))))
                  output-plan     (mapv
                                    (fn [var]
                                      (if-let [idx (get attrs1 var)]
                                        [0 (int idx)]
                                        [1 (int (attrs2 var))]))
                                    vars)
                  output-width    (count output-plan)
                  build-side      (if hash-first? 0 1)
                  key-count       (if lhash (.size lhash) (.size hash))
                  many?           (and (< key-count (.size hash-input-tuples))
                                       (some #(= build-side (first %))
                                             output-plan))
                  output-scratch  (object-array output-width)
                  emit!
                  (fn [^objects tuple1 ^objects tuple2]
                    (dotimes [i output-width]
                      (let [[side idx] (nth output-plan i)]
                        (aset output-scratch i
                              (aget (if (zero? ^long side) tuple1 tuple2)
                                    ^long idx))))
                    (.add output (aclone output-scratch)))]
              (cond
                ;; Keep grouped domain pruning when several join keys
                ;; can reach the same projected pair.
                (and (or (not composition?)
                         (every? output-attrs common-attrs))
                     (compile-projection?
                       scan-tuples output-plan many? key-count
                       (.size hash-input-tuples)))
                (@project! scan-tuples
                           (if lhash
                             #(long-bucket lhash (scan-key-fn %))
                             #(.get hash (scan-key-fn %)))
                           output-plan build-side output many?)

                composition?
                (let [value-key    (projection-key-fn hash-attrs value-vars)
                      anchor-key   (projection-key-fn scan-attrs anchor-vars)
                      value-domain (QueryKey$KeySet.)
                      groups       (QueryKey$KeyMap.)]
                  (dotimes [i (.size hash-input-tuples)]
                    (.add value-domain
                          (value-key (.get hash-input-tuples i))))
                  (let [domain-size (.size value-domain)]
                    (dotimes [i (.size scan-tuples)]
                      (let [^objects scan-tuple (.get scan-tuples i)
                            anchor              (anchor-key scan-tuple)
                            ^Set known          (.get groups anchor)]
                        (when-not (and known
                                       (= (.size known) domain-size))
                          (let [join-key (scan-key-fn scan-tuple)]
                            (when-some [bucket (if lhash
                                                 (long-bucket lhash join-key)
                                                 (.get hash join-key))]
                              (let [^Set known
                                    (or known
                                        (let [values (QueryKey$KeySet.)]
                                          (.put groups anchor values)
                                          values))
                                    accept!
                                    (fn [^objects hash-tuple]
                                      (when (.add known
                                                  (value-key hash-tuple))
                                        (if hash-first?
                                          (emit! hash-tuple scan-tuple)
                                          (emit! scan-tuple hash-tuple))))]
                                (if (u/array? bucket)
                                  (accept! bucket)
                                  (let [^List bucket bucket]
                                    (loop [j 0]
                                      (when (and (< j (.size bucket))
                                                 (< (.size known) domain-size))
                                        (accept! (.get bucket j))
                                        (recur
                                          (unchecked-inc-int j))))))))))))))
                :else
                (let [seen   (QueryKey$KeySet.)
                      lookup (r/array-lookup)]
                  (dotimes [i (.size scan-tuples)]
                    (let [^objects scan-tuple (.get scan-tuples i)
                          join-key            (scan-key-fn scan-tuple)]
                      (when-some [bucket (if lhash
                                           (long-bucket lhash join-key)
                                           (.get hash join-key))]
                        (let [accept!
                              (fn [^objects hash-tuple]
                                (let [tuple1 (if hash-first?
                                               hash-tuple scan-tuple)
                                      tuple2 (if hash-first?
                                               scan-tuple hash-tuple)]
                                  (dotimes [j output-width]
                                    (let [[side idx] (nth output-plan j)]
                                      (aset output-scratch j
                                            (aget ^objects
                                                  (if (zero? ^long side)
                                                    tuple1 tuple2)
                                                  ^long idx))))
                                  (r/reset-array-lookup! lookup output-scratch)
                                  (when-not (.contains seen lookup)
                                    (let [projected (aclone output-scratch)]
                                      (.add seen (r/wrap-array projected))
                                      (.add output projected)))))]
                          (if (u/array? bucket)
                            (accept! bucket)
                            (let [^List bucket bucket]
                              (dotimes [j (.size bucket)]
                                (accept! (.get bucket j)))))))))))
              (r/relation! output-attrs output))))]
    (r/with-unique-key result vars)))

(defn subtract-rel
  [a b]
  (let [{attrs-a :attrs, ^List tuples-a :tuples}
        a
        {attrs-b :attrs, ^List tuples-b :tuples}
        b
        attrs    (qu/intersect-keys attrs-a attrs-b)
        key-fn-b (tuple-key-fn attrs-b attrs)
        key-fn-a (second (tuple-key-fns attrs-a attrs))
        size-b   (if tuples-b (.size tuples-b) 0)
        keys     (QueryKey$KeySet. (int size-b))
        res      (FastList.)]
    (dotimes [i size-b]
      (.add keys (key-fn-b (.get tuples-b i))))
    (dotimes [i (.size tuples-a)]
      (let [tuple (.get tuples-a i)]
        (when-not (.contains keys (key-fn-a tuple))
          (.add res tuple))))
    (assoc a :tuples res)))

(defn subtract-rel-bounded
  "Run shared relation subtraction with admitted index/output containers.
  Inputs and surviving rows remain borrowed. The output keeps every surviving
  left witness, including duplicates; right multiplicity only affects index
  workspace. Hook ownership follows hash-join-bounded."
  [left right {:keys [check! reserve! retain! release!]}]
  (check!)
  (let [n         (.size ^List (:tuples left))
        m         (.size ^List (:tuples right))
        width     (+ (count (:attrs left)) (count (:attrs right)))
        workspace (reserve! 0 (allocation-bytes (+ 4096 (* 128 width))
                                                m (+ 512 (* 32 width))))
        retained  (volatile! nil)
        success?  (volatile! false)]
    (try
      (vreset! retained
               (reserve! n (allocation-bytes (+ 2048 (* 128 width)) n 16)))
      (let [result (subtract-rel (checked-relation left check!)
                                 (checked-relation right check!))]
        (check!)
        (retain! @retained)
        (vreset! success? true)
        result)
      (finally
        (release! workspace)
        (when (and @retained
                   (not @success?)) (release! @retained))))))

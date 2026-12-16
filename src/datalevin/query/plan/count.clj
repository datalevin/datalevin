;;
;; Copyright (c) Huahai Yang. All rights reserved.
;; The use and distribution terms for this software are covered by the
;; Eclipse Public License 2.0 (https://opensource.org/license/epl-2-0)
;; which can be found in the file LICENSE at the root of this distribution.
;; By using this software in any fashion, you are agreeing to be bound by
;; the terms of this license.
;; You must not remove this notice, or any other, from this software.
;;
(ns ^:no-doc datalevin.query.plan.count
  "Count independent branches without expanding their Cartesian product."
  (:require
   [datalevin.constants :as c]
   [datalevin.db :as db]
   [datalevin.join :as j]
   [datalevin.query.optimizer.count :as optimizer]
   [datalevin.query.plan.pipeline :as pipeline]
   [datalevin.query.plan.terminal :as terminal]
   [datalevin.query.snapshot :as snapshot]
   [datalevin.timeout :as timeout])
  (:import
   [datalevin.utl QueryKey$KeyAccumulator QueryKey$KeyMap]
   [java.util BitSet List]
   [java.util.concurrent Callable ExecutorService Future]
   [org.eclipse.collections.api.iterator LongIterator]
   [org.eclipse.collections.impl.list.mutable FastList]
   [org.eclipse.collections.impl.map.mutable.primitive LongLongHashMap]))

(defn- tuple-key [^long index] (fn [^objects row] (aget row index)))

(defn- key-counts
  ^QueryKey$KeyMap [^List rows key-fn]
  (let [counts (QueryKey$KeyMap.)
        n      (if rows (.size rows) 0)]
    (dotimes [i n]
      (when (zero? (bit-and i 4095)) (timeout/assert-time-left))
      (let [key (key-fn (.get rows i))
            n   (long (or (.get counts key) 0))]
        (.put counts key (inc n))))
    counts))

(defn- dense-counts
  ^LongLongHashMap [^List rows ^long index]
  (let [counts (LongLongHashMap.)
        n      (if rows (.size rows) 0)]
    (dotimes [i n]
      (when (zero? (bit-and i 4095)) (timeout/assert-time-left))
      (.addToValue counts (long (aget ^objects (.get rows i) index)) 1))
    counts))

(defn- checked-postings
  [database {:keys [attr attrs-v]} keys]
  (let [postings (if keys
                   (db/-val-eq-scan-e-list database keys 0 attr)
                   (db/-init-tuples-list
                     database attr [[[:closed c/v0] [:closed c/vmax]]]
                     nil true))]
    (if (and postings
             (seq attrs-v))
      (db/-eav-scan-v-list database postings (if keys 1 0) attrs-v)
      postings)))

(defn- prepare-posting
  [database {:keys [access] :as branch}]
  (if (= :dense access)
    (assoc branch :prepared? true
           :counts (dense-counts (checked-postings database branch nil) 1))
    (assoc branch :prepared? true)))

(defn- start-branch
  [database {:keys [access index key input-attrs target-steps] :as branch}
   execute-steps]
  (if (= :hash access)
    (let [{:keys [attrs tuples]} (execute-steps nil database target-steps)]
      (assoc branch :prepared? true :key-fn (j/getter-fn input-attrs key)
             :counts (key-counts tuples (j/getter-fn attrs key))))
    (assoc branch :key-fn (tuple-key index))))

(defn- posting-keys
  ^List [key-fn ^List rows ^BitSet live]
  (let [seen (QueryKey$KeyAccumulator.)
        keys (FastList.)]
    (loop [i (.nextSetBit live 0)]
      (when (<= 0 i)
        (let [key (key-fn (.get rows i))]
          (when (.add seen key) (.add keys (object-array [key]))))
        (recur (.nextSetBit live (inc i)))))
    keys))

(defn- posting-frequencies
  ^QueryKey$KeyMap [database branch keys]
  (key-counts (checked-postings database branch keys) (tuple-key 0)))

(defn- dense-keys?
  [^List rows ^BitSet live key-fn]
  ;; AVE encodes longs and refs even if the left column has another type.
  ;; For such keys let the original indexed lookup resolve the encoding.
  (loop [i (.nextSetBit live 0)]
    (or (neg? i)
        (and (int? (key-fn (.get rows i)))
             (recur (.nextSetBit live (inc i)))))))

(defn- branch-multiplicities
  ^longs [database ^objects branches branch-index ^List rows ^BitSet live]
  (timeout/assert-time-left)
  (let [branch-index (int branch-index)
        initial      (aget branches branch-index)
        key-fn       (:key-fn initial)
        keys         (when-not (:prepared? initial)
                       (posting-keys key-fn rows live))
        {:keys [access counts] :as branch}
        (if keys
          (let [choice
                (optimizer/refine-access
                  database initial keys (.size rows) (.cardinality live))
                choice   (if (and (= :dense (:access choice))
                                  (not (dense-keys? rows live key-fn)))
                           (assoc choice :access :indexed)
                           choice)
                prepared (prepare-posting database choice)]
            (aset branches branch-index prepared)
            prepared)
          initial)
        ^LongLongHashMap dense-counts
        (when (and (= :dense access)
                   (or keys (dense-keys? rows live key-fn)))
          counts)
        ^QueryKey$KeyMap indexed-counts
        (when-not dense-counts
          (if (= :hash access)
            counts
            (posting-frequencies
              database branch
              (or keys (posting-keys key-fn rows live)))))
        matches      (long-array (.size rows))]
    (loop [i (.nextSetBit live 0)]
      (when (<= 0 i)
        (let [key (key-fn (.get rows i))
              n   (if dense-counts
                    (.get dense-counts (long key))
                    (long (or (.get indexed-counts key) 0)))]
          (if (pos? n)
            (aset matches i n)
            (.clear live i)))
        (recur (.nextSetBit live (inc i)))))
    matches))

(defn- count-batch
  ^long [database ^objects branches ^long total ^List rows]
  (let [live    (doto (BitSet.) (.set 0 (.size rows)))
        matches (object-array (alength branches))]
    (dotimes [i (alength matches)]
      (when-not (.isEmpty live)
        (aset matches i (branch-multiplicities database branches i rows live))))
    (loop [i     (.nextSetBit live 0)
           total total]
      (if (neg? i)
        total
        (let [product (areduce
                        matches j product 1
                        (Math/multiplyExact (long product)
                                            (aget ^longs (aget matches j) i)))]
          (recur (.nextSetBit live (inc i))
                 (Math/addExact total (long product))))))))

(defn- count-hash-batch
  ^long [^QueryKey$KeyMap counts ^long index ^long total ^List rows]
  (loop [i     0
         total total]
    (if (< i (.size rows))
      (let [key (aget ^objects (.get rows i) index)
            n   (long (or (.get counts key) 0))]
        (recur (inc i) (Math/addExact total n)))
      total)))

(defn- execute-hash-postings
  [database prefix {:keys [index] :as branch} execute-steps step-execute-pipe]
  (let [access (volatile! nil)]
    (pipeline/reduce-step-batches
      database prefix c/query-pipe-batch-size
      (fn [total ^List rows]
        (timeout/assert-time-left)
        (let [choice @access]
          (if (instance? QueryKey$KeyMap choice)
            (count-hash-batch choice index total rows)
            (let [[^List keys :as batch] (terminal/posting-batch-keys
                                           index rows)]
              (if (and (every? #(int? (aget ^objects % 0)) keys)
                       (or (= :indexed choice)
                           (optimizer/hash-postings-cheaper?
                             database branch keys (.size rows))))
                (do (vreset! access :indexed)
                    (terminal/count-posting-keys database branch total batch))
                (let [counts (:counts (start-branch
                                        database (assoc branch :access :hash)
                                        execute-steps))]
                  (vreset! access counts)
                  (count-hash-batch counts index total rows)))))))
      0 step-execute-pipe)))

(defn- execute-factored
  [database {:keys [prefix branches]} execute-steps step-execute-pipe]
  (let [branches (sort-by #(if (= :hash (:access %)) 0 1) branches)
        single?  (= 1 (count branches))
        prepared (volatile! nil)]
    (pipeline/reduce-step-batches
      database prefix c/query-pipe-batch-size
      (fn [total rows]
        (let [^objects branches
              (or @prepared
                  (vreset! prepared
                           (object-array
                             (map #(start-branch database % execute-steps)
                                  branches))))
              first-branch (aget branches 0)]
          (if (and single?
                   (:prepared? first-branch)
                   (= :indexed (:access first-branch)))
            (terminal/count-posting-batch database first-branch total rows)
            (count-batch database branches total rows))))
      0 step-execute-pipe)))

(defn execute
  [database {:keys [prefix branches] :as plan} execute-steps step-execute-pipe]
  (let [branch (first branches)]
    (if (= :hash-postings (:access branch))
      (execute-hash-postings
        database prefix branch execute-steps step-execute-pipe)
      (execute-factored database plan execute-steps step-execute-pipe))))

(defn- anchored-multiplicity
  ^long [^objects row ^ints indexes ^objects counts ^longs matches]
  (loop [i 0]
    (if (< i (alength counts))
      (let [key (long (aget row (aget indexes i)))
            n   (.get ^LongLongHashMap (aget counts i) key)]
        (if (zero? n)
          0
          (do (aset matches i n)
              (recur (inc i)))))
      (areduce
        matches j product 1
        (Math/multiplyExact (long product) (aget matches j))))))

(defn- anchor-keys
  [^List rows indexes]
  (let [n    (int (if rows (.size rows) 0))
        live (doto (BitSet.) (.set 0 n))]
    (into {}
          (map (fn [index] [index (posting-keys (tuple-key index) rows live)]))
          indexes)))

(defn- anchored-branch-counts
  [database {:keys [access steps index] :as branch} ^List keys scan]
  (if (and keys
           (.isEmpty keys))
    (LongLongHashMap.)
    (let [access (if keys
                   (optimizer/refine-anchor-access database branch keys)
                   access)]
      (case access
        :probe    (dense-counts (checked-postings database branch keys) 0)
        :key-scan (dense-counts (checked-postings database branch nil) 1)
        (dense-counts (scan steps) index)))))

(defn- run-builds
  [jobs]
  (let [active   (snapshot/current)
        bindings (get-thread-bindings)
        tasks    (mapv (fn [job]
                         ^Callable
                         #(with-bindings bindings (snapshot/task active job)))
                       jobs)
        results  (.invokeAll ^ExecutorService (pipeline/get-pipe-thread-pool)
                             tasks)]
    (mapv #(snapshot/complete (.get ^Future %)) results)))

(defn- anchored-inputs
  [database {:keys [steps branches]} scan]
  (let [probes          (into #{}
                              (comp (filter #(= :probe (:access %)))
                                 (map :anchor-index))
                              branches)
        anchor          (delay (scan steps))
        keys            (delay (anchor-keys @anchor probes))
        jobs            (into
                          [#(deref anchor)]
                          (map (fn [{:keys [access anchor-index] :as branch}]
                                 #(anchored-branch-counts
                                    database branch
                                    (when (= :probe access)
                                      (get @keys anchor-index))
                                    scan)))
                          branches)

        [rows & counts] (run-builds jobs)]
    [rows
     (object-array counts)
     (int-array (map :anchor-index branches))]))

(defn execute-anchored
  "Build independent branch counts and weight each anchor tuple by its matches."
  ^long [database plan step-execute]
  (let [scan    (fn [steps] (reduce #(step-execute %2 database %1) nil steps))
        [^List rows ^objects counts ^ints indexes]
        (anchored-inputs database plan scan)
        matches (long-array (alength counts))
        n       (long (if rows (.size rows) 0))]
    (loop [i     0
           total 0]
      (if (< i n)
        (do
          (when (zero? (bit-and i 4095))
            (timeout/assert-time-left))
          (recur (inc i)
                 (Math/addExact
                   total (anchored-multiplicity
                           (.get rows i) indexes counts matches))))
        total))))

(defn- side-counts
  ^LongLongHashMap [database {:keys [steps branches key-index] :as side} scan]
  (if (empty? branches)
    (dense-counts (scan steps) key-index)
    (let [[^List rows ^objects counts ^ints indexes]
          (anchored-inputs database side scan)
          weights (LongLongHashMap.)
          matches (long-array (alength counts))
          n       (long (if rows (.size rows) 0))
          index   (long key-index)]
      (dotimes [i n]
        (when (zero? (bit-and i 4095)) (timeout/assert-time-left))
        (let [^objects row (.get rows i)
              weight       (anchored-multiplicity row indexes counts matches)]
          (when (pos? weight)
            (let [key (long (aget row index))]
              (.put weights key (Math/addExact (.get weights key) weight))))))
      weights)))

(defn- count-keys
  ^List [^LongLongHashMap counts]
  (let [keys               (FastList. (.size counts))
        ^LongIterator iter (.longIterator (.keySet counts))]
    (while (.hasNext iter)
      (.add keys (object-array [(.next iter)])))
    keys))

(defn execute-bridge
  "Count both sides and weight each qualifying connecting row by its matches."
  ^long [database {:keys [sides directions]} step-execute]
  (let [scan (fn [steps] (reduce #(step-execute %2 database %1) nil steps))
        [^LongLongHashMap left ^LongLongHashMap right :as counts]
        (run-builds (mapv (fn [side] #(side-counts database side scan)) sides))]
    (if (or (.isEmpty left) (.isEmpty right))
      0
      (let [[left-keys right-keys :as domains] (mapv count-keys counts)
            [left-access right-access]         directions
            index
            (if (<= (optimizer/probe-work database left-access left-keys)
                    (optimizer/probe-work database right-access right-keys))
              0 1)
            ^LongLongHashMap input             (counts index)
            ^LongLongHashMap output            (counts (- 1 index))
            ;; The posting supplies the probe key and entity ID. The EAV
            ;; checks append the opposite key for each surviving entity.
            ^List rows
            (checked-postings database (directions index) (domains index))
            n                                  (long (if rows (.size rows) 0))]
        (loop [i     0
               total 0]
          (if (< i n)
            (let [^objects row (.get rows i)
                  a            (.get input (long (aget row 0)))
                  b            (.get output (long (aget row 2)))]
              (when (zero? (bit-and i 4095))
                (timeout/assert-time-left))
              (recur (inc i) (Math/addExact total (Math/multiplyExact a b))))
            total))))))

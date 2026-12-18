;;
;; Copyright (c) Huahai Yang. All rights reserved.
;; The use and distribution terms for this software are covered by the
;; Eclipse Public License 2.0 (https://opensource.org/license/epl-2-0)
;; which can be found in the file LICENSE at the root of this distribution.
;; By using this software in any fashion, you are agreeing to be bound by
;; the terms of this license.
;; You must not remove this notice, or any other, from this software.
;;
(ns ^:no-doc datalevin.query.execute.ordered-count
  "Reduce one contiguous group at a time over the complete Datalog basis."
  (:require
   [datalevin.query.optimizer.memo :as memo]
   [datalevin.query.optimizer.requirements :as req]
   [datalevin.timeout :as timeout])
  (:import
   [datalevin.utl QueryKey$KeyAccumulator QueryKey$RowSet]
   [java.util List]))

(defn- witnesses [^ints slots]
  (case (alength slots)
    0 nil
    1 (QueryKey$KeyAccumulator.)
    (QueryKey$RowSet. 8)))

(defn- new-witness?
  [seen ^ints slots ^objects tuple]
  (let [n (alength slots)]
    (case n
      0 false
      1 (.add ^QueryKey$KeyAccumulator seen (aget tuple (aget slots 0)))
      (let [row (object-array n)]
        (dotimes [i n]
          (aset row i (aget tuple (aget slots i))))
        (.add ^QueryKey$RowSet seen row)))))

(defn- emit [rows key-first? group n]
  (let [size (Integer/valueOf (int n))]
    (conj! rows (if key-first? [group size] [size group]))))

(def ^:private tuple-class (class (object-array 0)))

(defn- reduce-runs
  "Verify layout, key type and order on the actual relation. A miss discards
  every private group and leaves the original relation available for replay."
  [^List tuples column ^ints slots key-first?]
  (let [column (int column)
        end    (long (reduce max column slots))
        n      (.size tuples)]
    (loop [i     0
           group nil
           seen  nil
           size  0
           rows  (transient [])]
      (if (= i n)
        (persistent! (if group (emit rows key-first? group size) rows))
        (let [tuple ^objects (.get tuples i)
              value (when (and (.isInstance ^Class tuple-class tuple)
                               (< end (alength tuple)))
                      (aget tuple column))]
          (when (zero? (bit-and i 1023)) (timeout/assert-time-left))
          (when (and (instance? Long value)
                     (or (nil? group)
                         (<= (long group) (long value))))
            (if (= value group)
              (recur (inc i) group seen
                     (if (new-witness? seen slots tuple) (inc size) size)
                     rows)
              (let [next-seen (witnesses slots)]
                (new-witness? next-seen slots tuple)
                (recur (inc i) value next-seen 1
                       (if group
                         (emit rows key-first? group size)
                         rows))))))))))

(defn- planned-consumer [plan]
  (when (= 1 (count plan))
    (let [components (val (first plan))]
      (when (= 1 (count components))
        (:consumer (memo/prefix-opportunity (last (first components))))))))

(defn aggregate
  "A cached or rewritten plan must still implement the current query's
  full basis. Bind slots from the final layout, never from a prefix."
  [parsed {:keys [plan]} {:keys [attrs tuples]}]
  (when-let [{:keys [key key-column witnesses basis] :as consumer}
             (planned-consumer plan)]
    (when (and (= consumer (req/grouped-count parsed))
               (instance? List tuples)
               (memo/properties-satisfy? {:bindings (set (keys attrs))}
                                         {:required-vars basis})
               (every? #(nat-int? (get attrs %)) basis)
               (= (count basis) (count (set (map attrs basis)))))
      (let [slots (int-array (map attrs witnesses))]
        (when-let [rows (reduce-runs tuples (attrs key) slots
                                    (zero? (long key-column)))]
          {:rows rows :input-tuples (.size ^List tuples)
           :aggregation :ordered-count :group-count (count rows)
           :order-verified true :ordering [key-column :asc]
           :grouping #{key} :witnesses witnesses})))))

(defn satisfies-order?
  "Order terms address result positions. The aggregate argument may have
  the same name as the group key, so use the comparator's first match."
  [reduced order find-vars]
  (and (= :ordered-count (:aggregation reduced))
       (true? (:order-verified reduced))
       (= 2 (count order))
       (let [[term direction] order
             column (if (integer? term) term (.indexOf ^List find-vars term))]
         (memo/properties-satisfy? reduced {:ordering [column direction]}))))

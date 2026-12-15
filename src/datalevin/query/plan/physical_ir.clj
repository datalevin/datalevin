;;
;; Copyright (c) Huahai Yang. All rights reserved.
;; The use and distribution terms for this software are covered by the
;; Eclipse Public License 2.0 (https://opensource.org/license/epl-2-0)
;; which can be found in the file LICENSE at the root of this distribution.
;; By using this software in any fashion, you are agreeing to be bound by
;; the terms of this license.
;; You must not remove this notice, or any other, from this software.
;;
(ns ^:no-doc datalevin.query.plan.physical-ir
  "Typed query-local programs and physical pipelines. Slot numbers are
  logical until the runtime borrows the input columns."
  (:require
   [datalevin.query.shape :as shape])
  (:import
   [datalevin.cpp ColumnInput]
   [datalevin.utl GroupedAggregate]))

(def ^:private primitive #{:long :double})
(def ^:private arithmetic '#{+ - *})
(def ^:private comparisons '#{< <= > >=})

(defn- expression
  "Return a typed operand or nil for any unsupported subtree."
  [env x]
  (cond
    (symbol? x) (get env x)
    (instance? Long x) [:long :literal x]
    (instance? Double x) [:double :literal x]
    (and (string? x)
         (<= (count x) 256)) [:string :literal x]
    (and (list? x)
         (= 2 (count x))
         (#{'inc 'dec} (first x)))
    (expression env (list (if (= 'inc (first x)) '+ '-) (second x) 1))
    (and (list? x)
         (shape/numeric-choice? (first x) (rest x)))
    (let [[_ table [op a b]] x
          left  (expression env a)
          right (expression env b)]
      (when (and (primitive (first left))
                 (primitive (first right)))
        [(if (double? (get table true)) :double :long)
         :choice [op left right] table]))
    (and (list? x)
         (= 3 (count x))
         (contains? arithmetic (first x)))
    (let [[op a b] x
          left     (expression env a)
          right    (expression env b)]
      (when (and (primitive (first left))
                 (primitive (first right)))
        [(if (= :long (first left) (first right)) :long :double)
         op left right]))))

(defn- lower [env forms]
  (loop [env   env
         forms (seq forms)
         ops   []]
    (if-let [[out index [op & args :as call]] (first forms)]
      (if out
        (when-let [expr (expression env call)]
          (recur (assoc env out [(first expr) :slot index])
                 (next forms) (conj ops [:store index expr])))
        (when (and (comparisons op)
                   (= 2 (count args)))
          (let [[a b] (mapv #(expression env %) args)]
            (when (and a
                       (or (= (first a) (first b))
                           (and (primitive (first a))
                                (primitive (first b)))))
              (recur env (next forms) (conj ops [:filter op a b]))))))
      ops)))

(defn- updates
  "Unroll numeric sums when a computation or join can share the loop.
   Keys must be available before any computed value is materialized."
  [env ops {:keys [aggregate-columns aggregate-operations join column-only?]}]
  (when (and aggregate-columns
             (<= (count aggregate-columns) 32))
    (let [computed (into {} (for [[action index expr] ops
                                  :when (= :store action)]
                              [index (first expr)]))
          kinds    (into computed (for [[kind _ index] (vals env)]
                                    [index kind]))
          pairs    (map vector aggregate-columns aggregate-operations)
          adds     (keep-indexed
                     (fn [i [col op]]
                       (when (or (= op GroupedAggregate/SUM)
                                 (= op GroupedAggregate/AVG))
                         [i col (kinds col)]))
                     pairs)]
      (when (and (or (:multi? join)
                     (and (or join column-only?) (seq adds))
                     (some #(contains? computed (second %)) adds))
                 (every? #(primitive (last %)) adds)
                 (not-any? (fn [[col op]]
                             (and (= op GroupedAggregate/KEY)
                                  (contains? computed col)))
                           pairs))
        adds))))

(defn row-plan
  "Share the typed instructions between row and block compilation."
  [columns types forms plan]
  (when (<= (count (take 129 (tree-seq sequential? seq forms))) 128)
    (let [env (into {} (keep (fn [[sym index]]
                               (when-let [kind (get types sym)]
                                 [sym [kind :slot index]])))
                    columns)]
      (when-let [ops (lower env forms)]
        (let [used   (into #{} (filter symbol?)
                           (tree-seq sequential? seq forms))
              adds   (updates env ops plan)
              inputs (when adds (:double-inputs plan))
              ;; Also guard SUM/AVG inputs outside the expressions.
              slots  (into #{} (map second) adds)
              guards (for [[sym [_ _ col :as input]] env
                           :when (or (used sym)
                                     (slots col)
                                     (contains? inputs col))]
                       input)]
          {:ops ops :adds (when adds (vec adds)) :env env
           :double-inputs inputs :guards (vec guards)})))))

(def ^:private output-ops
  {GroupedAggregate/KEY :key
   GroupedAggregate/SUM :sum
   GroupedAggregate/AVG :avg
   GroupedAggregate/COUNT :count})

(defn- scan-input
  [{:keys [env]} {:keys [summary scan-columns entity-value? schema join]}]
  (let [attrs (:attributes summary)
        ids?  (and (not join) entity-value?)
        slots (if join (range 1 (inc (count attrs))) scan-columns)
        types (into {} (map (fn [[t _ slot]] [slot t])) (vals env))]
    {:op :column-scan
     :columns
     (mapv (fn [slot attr]
             {:slot slot :attribute attr
              :type (or (types slot)
                        (case (:db/valueType (get schema attr))
                          :db.type/instant :instant
                          :db.type/ref :long
                          nil))})
           (if ids? (cons 0 slots) slots)
           (if ids? (cons nil attrs) attrs))}))

(defn- selection
  [[_ op [kind lhs slot] [t rhs value]]]
  (when (and (= lhs :slot)
             (= rhs :literal)
             (or (= kind t)
                 (and (= kind :double)
                      (= t :long))))
    {:op :select :slot slot :comparison op
     :bound (if (= kind :double) (double value) value)}))

(defn- probe-op [{:keys [join program-columns]}]
  (when join
    (let [build (select-keys join [:path :limit])
          key   (program-columns (:key join))]
      (if (:multi? join)
        {:op :hash-expand :key key
         :build (assoc build :op :multi-hash-build
                       :columns (mapv (fn [[v type]]
                                        {:slot (program-columns v) :type type})
                                      (:outputs join)))}
        {:op :hash-probe :key key
         :build (assoc build :op :unique-hash-build)
         :slot (program-columns (:payload join)) :type :long}))))

(defn- instruction [[action target a b]]
  (if (= action :store)
    {:op :compute :slot target :expr a}
    {:op :filter :comparison target :left a :right b}))

(defn- count-probe
  "A count of distinct entity pairs can use build multiplicities if no
  operation needs an individual build row. Keep all required attributes
  on the build so that missing payloads still remove rows."
  [{:keys [op key build]} slots outputs]
  (when (and (= op :hash-expand)
             (every? (fn [[action slot]]
                       (or (= action :count)
                           (and (= action :key)
                                (slots slot))))
                     outputs))
    {:op :hash-probe :key key :type :long
     :slot (:slot (first (:columns build)))
     :build (assoc (dissoc build :columns) :op :frequency-hash-build)}))

(defn physical-plan
  "Only a prefix of fact comparisons may move into block selection.
  A multi-match probe streams position pairs. Remaining predicates keep
  their scheduled positions relative to potentially failing expressions."
  [{:keys [ops adds] :as row}
   {:keys [aggregate-columns aggregate-operations join] :as plan}]
  (when (and (some? adds)
             (or (:multi? join) (seq adds))
             (or (nil? join) (every? #(= :double (last %)) adds)))
    (let [input    (scan-input row plan)
          slots    (set (map :slot (:columns input)))
          prefix   (->> ops
                        (take-while #(= :filter (first %)))
                        (map selection)
                        (take-while #(slots (:slot %))))
          selects  (vec (sort-by #(if (string? (:bound %)) 0 1) prefix))
          tail     (drop (count selects) ops)
          outputs  (mapv (fn [op slot]
                           (if (= op GroupedAggregate/COUNT)
                             [:count]
                             [(output-ops op) slot]))
                         aggregate-operations aggregate-columns)
          join-op  (probe-op plan)
          weighted (when (empty? tail) (count-probe join-op slots outputs))
          probe    (or weighted join-op)
          start    (cond-> selects
                     probe (conj probe)
                     (= :hash-expand (:op probe))
                     (conj {:op :batch :layout :index-pairs
                            :capacity ColumnInput/ROWS}))]
      {:input input
       :operators (into start (map instruction) tail)
       :sink (cond-> {:op :group-aggregate :outputs outputs}
               weighted (assoc :weight (:slot weighted)))})))

(defn- literal? [type value]
  (case type
    :long   (instance? Long value)
    :double (instance? Double value)
    :string (string? value)
    false))

(defn- reads
  "Return the slots read by a well-typed expression, or nil on failure."
  [types expr]
  (when (vector? expr)
    (let [[type op x y] expr]
      (when (primitive type)
        (case op
          :slot    (when (= type (types x)) #{x})
          :literal (when (literal? type x) #{})
          (let [choice? (= op :choice)
                [a b]   (if choice? (next x) [x y])]
            (when (if choice?
                    (and (comparisons (first x))
                         (map? y)
                         (every? #(literal? type (get y %)) [true false]))
                    (and (arithmetic op)
                         (= type (if (= :long (first a) (first b))
                                   :long :double))))
              (when-let [left (reads types a)]
                (when-let [right (reads types b)]
                  (into left right))))))))))

(defn- check-step [[types live] {:keys [op slot expr comparison left right]}]
  (or (case op
        :compute
        (when (and (nat-int? slot)
                   (not (contains? types slot)))
          (when-let [inputs (reads types expr)]
            [(assoc types slot (first expr)) (into live inputs)]))
        :filter
        (when (comparisons comparison)
          (when-let [a (reads types left)]
            (when-let [b (reads types right)]
              [types (into (into live a) b)])))
        nil)
      (reduced nil)))

(defn- valid-probe? [types {:keys [slot key type build]} weight]
  (and (if weight
         (and (= :frequency-hash-build (:op build))
              (= weight slot))
         (= :unique-hash-build (:op build)))
       (seq (:path build))
       (pos-int? (:limit build))
       (nat-int? slot)
       (= :long type (types key))
       (not (contains? types slot))))

(defn- valid-expansion? [types {:keys [key build]} batch]
  (let [columns (:columns build)
        slots   (map :slot columns)]
    (and (= :long (types key))
         (= :multi-hash-build (:op build))
         (pos-int? (:limit build))
         (= :long (:type (first columns)))
         (= (count columns) (count (:path build)))
         (every? #(primitive (:type %)) columns)
         (every? nat-int? slots)
         (apply distinct? slots)
         (not-any? #(contains? types %) slots)
         (= :batch (:op batch))
         (= :index-pairs (:layout batch))
         (pos-int? (:capacity batch))
         (<= (:capacity batch) ColumnInput/ROWS))))

(defn analyze
  "Check slot definitions and uses across selection, join and reduction.
  Derive live inputs independently for each side of a paired batch."
  [{:keys [input operators sink]}]
  (let [columns (:columns input)
        types   (into {} (map (juxt :slot :type)) columns)
        [tests tail] (split-with #(= :select (:op %)) operators)
        head    (first tail)
        probe   (when (= :hash-probe (:op head)) head)
        expand  (when (= :hash-expand (:op head)) head)
        batch   (when expand (second tail))
        build   (get-in expand [:build :columns])
        body    (drop (cond expand 2 probe 1 :else 0) tail)
        weight  (:weight sink)
        outputs (:outputs sink)
        groups  (mapv second (filter #(= :key (first %)) outputs))
        initial (if probe
                  (assoc types (:slot probe) :long)
                  (into types (map (juxt :slot :type)) build))
        long-key
        (when (and (= 1 (count groups))
                   (= :long (initial (first groups))))
          (first groups))
        [final live] (reduce check-step [initial #{}] body)]
    (when (and (= :column-scan (:op input))
               (= :group-aggregate (:op sink))
               (seq columns)
               (= (count types) (count columns))
               (every? nat-int? (keys types))
               (every? #{:string :long :double :instant} (vals types))
               final
               (every? (fn [{:keys [slot comparison bound]}]
                         (and (comparisons comparison)
                              (literal? (types slot) bound))) tests)
               (or (nil? expand) (valid-expansion? types expand batch))
               (or (nil? probe) (valid-probe? types probe weight))
               (or (nil? weight)
                   (and probe
                        (nat-int? weight)
                        (empty? body)
                        (every? types groups)
                        (every? #(#{:key :count} (first %)) outputs)))
               (or long-key
                   (and (<= (count groups) 2)
                        (every? #(= :string (types %)) groups)))
               (every? #(#{:key :count :sum :avg} (first %)) outputs))
      (let [adds (keep-indexed (fn [i [op slot]]
                                 (when (#{:sum :avg} op)
                                   [i slot (final slot)]))
                               outputs)
            live (into live (map second) adds)
            need (cond-> live long-key (conj long-key))]
        (when (and (or (seq adds)
                       (and (or expand weight)
                            (some #{[:count]} outputs)))
                   (every? #(primitive (last %)) adds)
                   (or (not (or probe expand))
                       (every? #(= :double (last %)) adds)))
          {:tests (vec tests) :probe probe :steps (vec body)
           :expand expand :batch batch :weight weight
           :groups groups :long-key long-key :adds (vec adds)
           :loads (filterv #(need (:slot %)) (concat columns build))
           :build-slots (zipmap (map :slot build) (range))
           :use-payload? (and probe (contains? live (:slot probe)))})))))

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

(def max-window 65536)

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

(defn- column-type [schema attr]
  (if attr
    (case (:db/valueType (get schema attr))
      (:db.type/long :db.type/ref) :long
      :db.type/double :double
      :db.type/string :string
      :db.type/instant :instant
      nil)
    :long))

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
              :type (or (types slot) (column-type schema attr))})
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

(defn- unique-probe [key slot build]
  {:op :hash-probe :key key :slot slot :type :long
   :build (assoc (select-keys build [:path :limit]) :op :unique-hash-build)})

(defn terminal-plan
  "Number scan slots in requested order. A unique probe appends one
  logical payload slot, independent of the borrowed block's width."
  [schema attrs entity? tests join sink]
  (let [fields  (if entity? (cons nil attrs) attrs)
        columns (mapv (fn [slot attr]
                        {:slot slot :attribute attr
                         :type (column-type schema attr)})
                      (range) fields)]
    (when (every? :type columns)
      {:input {:op :column-scan :columns columns}
       :operators (cond-> tests
                    join (conj (unique-probe (:slot join) (count columns)
                                             join)))
       :sink sink})))

(defn connect
  "Connect a selected scan to one synchronous consumer. Slots keep their
  identity across the edge. The batch borrows the scan's offset vector."
  [scan sink]
  {:input {:op :batch-input
           :source (assoc scan :sink {:op :emit-batch :layout :selection})}
   :operators [] :sink sink})

(defn hash-plan
  "Append the right payload to each left tuple. The unfiltered join can
  choose its build from input sizes without producing selection batches."
  [scan {:keys [width left-key right-key]}]
  (let [slots (map :slot (get-in scan [:input :columns]))
        sink  {:op :hash-join :key right-key :build :smaller
               :left {:op :tuple-input :width width :key left-key :type :long}
               :outputs (filterv #(not= right-key %) slots)}]
    (if (seq (:operators scan))
      (connect scan sink)
      (assoc scan :sink sink))))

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
        (unique-probe key (program-columns (:payload join)) build)))))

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

(defn- counts
  "The primitive count kernels consume one aggregate after zero to two
  keys. A joined count groups by the unique probe's payload."
  [types probe outputs]
  (let [keys     (butlast outputs)
        groups   (mapv second keys)
        last-op  (last outputs)
        distinct (when (= :count-distinct (first last-op)) (second last-op))]
    (when (and (<= (count groups) 2)
               (every? #(and (= :key (first %))
                             (= 2 (count %))) keys)
               (apply distinct? (conj groups distinct))
               (or (= [:count] last-op)
                   (and (= [:count-distinct distinct] last-op)
                        (#{:string :long} (types distinct))))
               (or (seq groups) distinct)
               (if probe
                 (and (nil? distinct)
                      (= [(:slot probe)] groups))
                 (or (every? #(= :string (types %)) groups)
                     (and (nil? distinct)
                          (= 1 (count groups))
                          (= :long (types (first groups)))))))
      {:kernel (if probe :joined-counts :counts)
       :groups groups :distinct distinct})))

(defn- rank
  "Rank only scan fields. A projected unique tie key proves total order
  in the optimizer. The probe payload may be decoded on the final page."
  [types probe {:keys [order outputs offset limit]}]
  (let [[primary dir] (first order)
        [tie reverse] (last order)]
    (when (and (<= 1 (count order) 2)
               (every? #(and (= 2 (count %))
                             (#{:asc :desc} (second %))) order)
               (primitive (types primary))
               (= :long (types tie))
               (nat-int? offset)
               (pos-int? limit)
               (<= (+ offset limit) max-window)
               (every? (set outputs) [primary tie])
               (or (nil? probe) (some #{(:slot probe)} outputs))
               (every? #(or (types %) (and probe (= % (:slot probe)))) outputs))
      {:kernel :top-k :primary primary :tie tie
       :desc (= :desc dir) :reverse (= :desc reverse)
       :offset offset :window (+ offset limit)})))

(defn- project [columns types {:keys [format outputs]}]
  (let [{:keys [slot attribute type]} (first columns)]
    (when (and (nil? attribute)
               (= :long type)
               (case format
                 :entities (= outputs [slot])
                 :tuples (and (some #{slot} outputs)
                              (every? types outputs))
                 false))
      {:kernel :project})))

(defn- aggregate
  [types columns {:keys [probe expand weight]} body outputs]
  (let [build   (get-in expand [:build :columns])
        groups  (mapv second (filter #(= :key (first %)) outputs))
        initial (if probe
                  (assoc types (:slot probe) :long)
                  (into types (map (juxt :slot :type)) build))
        long-key
        (when (and (= 1 (count groups))
                   (= :long (initial (first groups))))
          (first groups))
        [final live] (reduce check-step [initial #{}] body)]
    (when (and final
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
          {:kernel :aggregate :steps (vec body)
           :groups groups :long-key long-key :adds (vec adds)
           :loads (filterv #(need (:slot %)) (concat columns build))
           :build-slots (zipmap (map :slot build) (range))
           :use-payload? (and probe (contains? live (:slot probe)))})))))

(defn- hash-sink
  [columns types {:keys [key left build outputs]}]
  (when (and (= :tuple-input (:op left))
             (pos-int? (:width left))
             (nat-int? (:key left))
             (< (:key left) (:width left))
             (= :long (:type left) (types key))
             (= :smaller build)
             (= outputs (into [] (comp (map :slot) (remove #{key})) columns)))
    {:kernel :hash-join :left-key (:key left)
     :width (:width left) :right-key key}))

(defn- valid-test?
  [types {:keys [op slot comparison bound domain]}]
  (let [kind (types slot)]
    (case op
      :membership (and (= :long kind)
                       (= :sip domain))
      :select (and (or (comparisons comparison)
                       (and (= :long kind)
                            (= '= comparison)))
                   (literal? kind bound))
      false)))

(defn- analyze-scan
  [{:keys [input operators sink]} connected?]
  (let [columns (:columns input)
        types   (into {} (map (juxt :slot :type)) columns)
        [tests tail] (split-with #(#{:select :membership} (:op %)) operators)
        head    (first tail)
        probe   (when (= :hash-probe (:op head)) head)
        expand  (when (= :hash-expand (:op head)) head)
        batch   (when expand (second tail))
        body    (drop (cond expand 2 probe 1 :else 0) tail)
        weight  (:weight sink)
        outputs (:outputs sink)
        simple? (and (nil? expand)
                     (nil? weight)
                     (empty? body))]
    (when (and (= :column-scan (:op input))
               (seq columns)
               (seq outputs)
               (= (count types) (count columns))
               (every? nat-int? (keys types))
               (every? #{:string :long :double :instant} (vals types))
               (every? #(valid-test? types %) tests)
               (or (nil? expand) (valid-expansion? types expand batch))
               (or (nil? probe) (valid-probe? types probe weight)))
      (let [base {:columns columns :tests (vec tests) :probe probe
                  :expand expand :batch batch :weight weight}
            scan? (and simple?
                       (nil? probe))]
        (when-let [kernel
                   (case (:op sink)
                     :hash-join
                     (when (and scan?
                                (= connected? (boolean (seq tests))))
                       (hash-sink columns types sink))
                     :collect-keys
                     (when (and scan?
                                connected?
                                (= 1 (count outputs))
                                (= :long (types (first outputs))))
                       {:kernel :collect-keys :key (first outputs)})
                     :project
                     (when scan? (project columns types sink))
                     :top-k
                     (when simple? (rank types probe sink))
                     :group-aggregate
                     (when (every? vector? outputs)
                       (or (when simple? (counts types probe outputs))
                           (aggregate types columns base body outputs)))
                     nil)]
          (merge base kernel))))))

(defn analyze
  "Validate the input and sink together. A batch edge carries the scan
  slots unchanged and supports only synchronous selection consumers."
  [{:keys [input operators sink] :as plan}]
  (if (= :batch-input (:op input))
    (let [source (:source input)]
      (when (and (= {:op :emit-batch :layout :selection} (:sink source))
                 (empty? operators)
                 (#{:hash-join :collect-keys} (:op sink)))
        (analyze-scan (assoc source :sink sink) true)))
    (analyze-scan plan false)))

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
   [datalevin.query.plan.alternative-ir :as alternative]
   [datalevin.query.plan.direct-ir :as direct]
   [datalevin.query.plan.index-ir :as index]
   [datalevin.query.plan.root-ir :as root]
   [datalevin.query.shape :as shape])
  (:import
   [datalevin.cpp ColumnInput]
   [datalevin.utl GroupedAggregate]))

(def max-window 65536)

(def ^:private primitive #{:long :double})
(def ^:private arithmetic '#{+ - *})
(def ^:private comparisons '#{< <= > >=})

(defn numeric-type
  "Common primitive type for two numeric IR operands."
  [left right]
  (if (= :long (first left) (first right)) :long :double))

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
        [(numeric-type left right) op left right]))))

(defn- substring [env [op v start end :as form]]
  (when (and (= 'subs op)
             (<= 3 (count form) 4)
             (= :string (first (get env v)))
             (int? start)
             (<= 0 (long start) Integer/MAX_VALUE)
             (or (= 3 (count form))
                 (and (int? end)
                      (<= (long start) (long end) Integer/MAX_VALUE))))
    [:string :subs (nth (get env v) 2) [start end]]))

(defn- lower [env forms scalar?]
  (loop [env   env
         forms (seq forms)
         ops   []]
    (if-let [[out index [op & args :as call]] (first forms)]
      (if out
        (when-let [expr (or (expression env call)
                            (when scalar? (substring env call)))]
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
                     (and (or join column-only?)
                          (seq adds))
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
      (when-let [ops (lower env forms (nil? plan))]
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

(defn numeric-batch
  "Bind a direct row reduction to the selective projector's numeric
  columns. Slot zero holds IDs and the remaining slots follow aid order."
  [{:keys [ops adds guards] :as row}
   {:keys [aggregate-columns aggregate-operations scan-columns] :as plan}]
  (when (and (seq adds)
             (<= (count scan-columns) Long/SIZE)
             (= (seq scan-columns) (range 1 (inc (count scan-columns)))))
    (let [columns (:columns (scan-input row plan))
          types   (into {} (map (juxt :slot :type)) columns)
          groups  (for [[slot op] (map vector aggregate-columns
                                      aggregate-operations)
                        :when (= op GroupedAggregate/KEY)]
                    slot)
          live    (into (set groups) (map last) guards)]
      (when (and (every? primitive (vals types))
                 (every? types live))
        {:loads   (filterv #(live (:slot %)) columns)
         :groups  (mapv (fn [slot] [slot (types slot)]) groups)
         :steps   (mapv instruction ops)
         :doubles (reduce (fn [^long mask {:keys [slot type]}]
                            (if (= type :double)
                              (bit-set mask (dec (long slot)))
                              mask))
                          0 columns)}))))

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

(defn- rule-type [v]
  (cond
    (instance? Double v) :double
    (or (instance? Long v) (instance? Integer v)) :long
    :else :object))

(defn- rule-column [slot [variable value]]
  (cond-> {:slot slot :variable variable :type (rule-type value)}
    (instance? Integer value) (assoc :boxed :int)))

(defn- rule-table?
  "Keep opaque objects and user lookups out of compiled plans."
  [table]
  (and (or (instance? clojure.lang.PersistentArrayMap table)
           (instance? clojure.lang.PersistentHashMap table))
       (every? boolean? (keys table))
       (every? #(or (nil? %)
                    (boolean? %)
                    (keyword? %)
                    (string? %)
                    (instance? Long %)
                    (instance? Double %))
               (vals table))))

(defn- lookup-type [table]
  (let [a (get table true)
        b (get table false)]
    (if (= (class a) (class b)) (rule-type a) :object)))

(defn- rule-steps
  "Expand a variadic double operation into a left fold. Each intermediate
  gets its own slot. In particular, a later double cannot authorize
  rounding an initial integer operation."
  [env ^long slot [[op & args] out]]
  (let [operand (fn [x]
                  (cond
                    (symbol? x) (env x)
                    (instance? Integer x) [:long :literal (long x)]
                    :else (expression env x)))
        [a b]   args
        compute (fn [i expr] {:op :compute :slot i :expr expr})]
    (when (and (shape/binding-var? out)
               (not (contains? env out)))
      (cond
        (and (arithmetic op)
             (<= 2 (count args) 8))
        (loop [left (operand a)
               more (next args)
               i    slot
               acc  []]
          (if (seq more)
            (recur [:double :slot i] (next more) (inc i)
                   (conj acc (compute i [:double op left
                                         (operand (first more))])))
            acc))

        (and (comparisons op)
             (= 2 (count args)))
        [(compute slot [:boolean op (operand a) (operand b)])]

        (and (= 'get op)
             (= 2 (count args))
             (rule-table? a)
             (= :boolean (first (env b))))
        [(compute slot [(lookup-type a) :lookup (env b) a])]))))

(defn rule-plan
  "Lower a bounded aggregate suffix to logical slots. Row and parameter
  pairs supply names and sample types only. Witnesses remain visible to
  the planner but need no loads after the distinctness proof."
  [rows parameters forms outputs ops invariant?]
  (let [fields (mapv rule-column (range) (concat rows parameters))
        input  {:op :rule-input
                :columns (subvec fields 0 (count rows))
                :parameters (subvec fields (count rows))
                :invariant? invariant?}]
    (loop [env   (into {} (map (fn [{:keys [slot type variable]}]
                                 [variable [type :slot slot]])) fields)
           steps []
           todo  (seq forms)]
      (if-let [[_ var :as form] (first todo)]
        (when-let [more (rule-steps env (+ (count fields) (count steps)) form)]
          (let [{:keys [slot expr]} (peek more)]
            (recur (assoc env var [(first expr) :slot slot])
                   (into steps more) (next todo))))
        (let [slots (mapv #(get-in env [% 2]) outputs)]
          (when (and (every? some? slots)
                     (<= (count ops) (count slots)))
            {:input input :operators steps
             :sink
             (if ops
               {:op :group-aggregate
                :outputs (mapv (fn [op slot]
                                 (case op
                                   nil [:key slot]
                                   sum [:sum slot]
                                   avg [:avg slot]
                                   count [:count]
                                   nil))
                               ops slots)
                :witnesses (subvec slots (count ops))}
               {:op :project :format :contributions :outputs slots})}))))))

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
                         (= type (numeric-type a b))))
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
         (<= (long (:capacity batch)) ColumnInput/ROWS))))

(defn- counts
  "The primitive count kernels consume one aggregate after zero to two
  keys. A joined count groups by the unique probe's payload."
  [types probe outputs tests]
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
               (or (seq groups) distinct (seq tests))
               (if probe
                 (and (nil? distinct)
                      (= [(:slot probe)] groups))
                 (or (every? #(= :string (types %)) groups)
                     (and (nil? distinct)
                          (= 1 (count groups))
                          (= :long (types (first groups)))))))
      {:kernel (if probe :joined-counts :counts)
       :groups groups :distinct distinct})))

(defn- reference-counts
  "A complete entity-ordered scan supplies both sides of the window.
  Each qualifying root with incoming facts defines one frequency."
  [columns types {:keys [entity reference window slot type]} outputs]
  (let [{date :slot :keys [lower upper]} window
        owner (second (first outputs))
        attrs (map :attribute columns)]
    (when (and (= 4 (count columns))
               (nil? (first attrs))
               (apply distinct? attrs)
               (= entity (:slot (first columns)))
               (distinct? entity date reference owner)
               (= :long (types entity) (types reference) (types owner) type)
               (#{:instant :long} (types date))
               (int? lower)
               (int? upper)
               (<= (long lower) (long upper))
               (nat-int? slot)
               (not (contains? types slot))
               (= [[:key owner] [:count] [:sum slot]] outputs))
      {:kernel :reference-counts :slots [entity date reference owner]
       :lower lower :upper upper})))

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
               (<= (long offset) (- (long max-window) (long limit)))
               (every? (set outputs) [primary tie])
               (or (nil? probe) (some #{(:slot probe)} outputs))
               (every? #(or (types %) (and probe (= % (:slot probe)))) outputs))
      {:kernel :top-k :primary primary :tie tie
       :desc (= :desc dir) :reverse (= :desc reverse)
       :offset offset :window (+ (long offset) (long limit))})))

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

(defn scalar-sum-inputs
  "Lower a single ungrouped double accumulator to a sum or dot product.
  Selection runs upstream. Any residual work needs the full row program."
  [{:keys [groups steps flat]}]
  (when (and (empty? groups)
             (= 1 (count flat)))
    (if (empty? steps)
      flat
      (let [{:keys [op slot expr]} (first steps)
            [_ f a b] expr]
        (when (and (= 1 (count steps))
                   (= :compute op)
                   (= slot (first flat))
                   (= '* f)
                   (= [:double :slot] (take 2 a) (take 2 b)))
          [(nth a 2) (nth b 2)])))))

(defn- hash-sink
  [columns types {:keys [key left build outputs]}]
  (when (and (= :tuple-input (:op left))
             (pos-int? (:width left))
             (nat-int? (:key left))
             (< (long (:key left)) (long (:width left)))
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
                       (if (= :reference-frequency (:op head))
                         (when (and (= 1 (count operators))
                                    (nil? weight))
                           (reference-counts columns types head outputs))
                         (or (when simple? (counts types probe outputs tests))
                             (aggregate types columns base body outputs))))
                     nil)]
          (merge base kernel))))))

(defn- rule-operand? [operand]
  (and (vector? operand)
       (= 3 (count operand))
       (#{:literal :slot} (second operand))))

(defn- check-rule-step
  "Only comparisons can define boolean slots. A missing lookup arm
  drops the contribution. Arithmetic uses the shared typed validator."
  [[types live :as state] {:keys [op slot expr] :as step}]
  (or (when (and (= op :compute)
                 (= slot (count types))
                 (vector? expr)
                 (= 4 (count expr)))
        (let [[kind action a b] expr]
          (cond
            (= action :lookup)
            (when (and (rule-operand? a)
                       (= [:boolean :slot (last a)] a)
                       (= :boolean (types (last a)))
                       (rule-table? b)
                       (= kind (lookup-type b)))
              [(assoc types slot kind) live])

            (and (rule-operand? a)
                 (rule-operand? b))
            (cond
              (and (= kind :boolean)
                   (comparisons action))
              (when-let [left (reads types a)]
                (when-let [right (reads types b)]
                  [(assoc types slot kind) (into (into live left) right)]))

              (and (= kind :double)
                   (arithmetic action))
              (check-step state step)))))
      (reduced nil)))

(defn- rule-output? [types output]
  (and (vector? output)
       (or (= output [:count])
           (and (= 2 (count output))
                (#{:key :sum :avg} (first output))
                (contains? types (second output))))))

(defn- analyze-rule
  [{:keys [input operators sink]}]
  (let [{:keys [columns parameters]} input
        fields (into columns parameters)
        types  (into {} (map (juxt :slot :type)) fields)
        {:keys [outputs witnesses]} sink
        group? (= :group-aggregate (:op sink))]
    (when (and (seq columns)
               (boolean? (:invariant? input))
               (every? shape/binding-var? (map :variable fields))
               (= (count fields) (count (set (map :variable fields))))
               (= (map :slot fields) (range (count fields)))
               (every? #(#{:long :double :object} (:type %)) fields)
               (every? #(or (nil? (:boxed %))
                            (and (= :int (:boxed %))
                                 (= :long (:type %)))) fields)
               (vector? operators)
               (vector? outputs)
               (seq outputs)
               (nil? (:weight sink)))
      (let [[final live] (reduce check-rule-step [types #{}] operators)
            guards (when final (filterv #(live (:slot %)) fields))]
        (when (and final
                   (seq guards)
                   (if group?
                     (and (every? #(rule-output? final %) outputs)
                          (every? final witnesses))
                     (and (= :project (:op sink))
                          (= :contributions (:format sink))
                          (every? final outputs))))
          (let [slots  (if group? (mapv second outputs) outputs)
                needed (into live slots)]
            {:kernel :rule-loop :steps operators :guards guards
             :loads (filterv #(needed (:slot %)) columns)
             :outputs slots
             :ops (when group?
                    (mapv (comp {:sum 'sum :avg 'avg :count 'count} first)
                          outputs))}))))))

(defn analyze
  "Validate the input and sink together. A batch edge carries the scan
  slots unchanged and supports only synchronous selection consumers."
  [{:keys [input operators sink] :as plan}]
  (case (:op input)
    (:unique-lookup :entity-lookup :value-lookup :bound-projection :bound-keys
     :ranked-relation :ordered-witnesses :ordered-index)
    (direct/analyze plan)
    (:empty :merged-datoms :native-components :posting-input
     :entity-rows :edge-relations :neighbor-rows
     :reference-domain)
    (when (or (nil? (:columns plan))
              (= :reference-counts (:kernel (analyze (:columns plan)))))
      (root/analyze plan))
    (:access-rows :entity-branches :join-prefix :pending-clauses)
    (alternative/analyze plan)
    (:ave-scan :eav-point :entity-domain :tuple-input) (index/analyze plan)
    :rule-input (analyze-rule plan)
    :batch-input
    (let [source (:source input)]
      (when (and (= {:op :emit-batch :layout :selection} (:sink source))
                 (empty? operators)
                 (#{:hash-join :collect-keys} (:op sink)))
        (analyze-scan (assoc source :sink sink) true)))
    (analyze-scan plan false)))

;;
;; Copyright (c) Huahai Yang. All rights reserved.
;; The use and distribution terms for this software are covered by the
;; Eclipse Public License 2.0 (https://opensource.org/license/epl-2-0)
;; which can be found in the file LICENSE at the root of this distribution.
;; By using this software in any fashion, you are agreeing to be bound by
;; the terms of this license.
;; You must not remove this notice, or any other, from this software.
;;
(ns ^:no-doc datalevin.query.execute.pipeline
  "Bind a physical pipeline to a borrowed layout once per execution."
  (:require
   [datalevin.query.parallel :as parallel]
   [datalevin.query.plan.index-ir :as index]
   [datalevin.query.plan.physical-ir :as ir])
  (:import
   [clojure.lang Numbers Util]
   [datalevin.cpp ColumnAggregate ColumnAggregate$Loop ColumnExpansion
    ColumnFilter ColumnHashJoin ColumnInput ColumnKernels
    ColumnKernels$Reduction ColumnScan ReferenceCounts]
   [datalevin.utl GroupedAggregate QueryKey$KeyAccumulator]
   [java.util List]
   [org.roaringbitmap.longlong Roaring64Bitmap]))

(def ^:dynamic *backend*
  "Use :interpreter for differential checks against generated loops."
  :jvm)

(def ^:private compiler
  (delay (requiring-resolve 'datalevin.query.execute.row-jvm/compile-block)))

(defn- accepts? [cmp a b]
  (let [order (Util/compare a b)]
    (case cmp
      <  (neg? order)
      <= (not (pos? order))
      >  (pos? order)
      >= (not (neg? order)))))

(defn- evaluate
  "Reference evaluation of the same typed arithmetic as the JVM backend."
  [^objects values [kind op x y]]
  (case op
    :slot    (aget values (int x))
    :literal x
    :lookup  (get y (evaluate values x))
    (< <= > >=) (accepts? op (evaluate values x) (evaluate values y))
    :choice
    (let [[cmp a b] x]
      (get y (accepts? cmp (evaluate values a) (evaluate values b))))
    (+ - *)
    (if (= kind :long)
      ;; Match row-jvm even when the compiler enables unchecked math.
      (let [a (long (evaluate values x))
            b (long (evaluate values y))]
        (case op
          + (Numbers/add a b)
          - (Numbers/minus a b)
          * (Numbers/multiply a b)))
      (let [a (double (evaluate values x))
            b (double (evaluate values y))]
        (case op
          + (+ a b)
          - (- a b)
          * (* a b))))))

(defn- run-steps [^objects values steps]
  (loop [steps (seq steps)]
    (if-let [{:keys [op slot expr comparison left right]} (first steps)]
      (case op
        :compute
        (when-some [v (evaluate values expr)]
          (aset values (int slot) v)
          (recur (next steps)))
        :filter
        (and (accepts? comparison (evaluate values left)
                       (evaluate values right))
             (recur (next steps))))
      true)))

(defn interpret-rule
  "Reference execution uses the original rows, including for packed
  plans. Test all speculative types before updating the group."
  [{:keys [columns parameters]} {:keys [steps loads outputs]} guards]
  (let [width (+ (count columns) (count parameters) (count steps))]
    (fn [^List rows attrs check ^GroupedAggregate sink slow & [params]]
      (let [values (object-array width)
            row    (object-array (count outputs))]
        (doseq [{:keys [slot variable]} parameters]
          (aset values (int slot) (get params variable)))
        (dotimes [i (.size rows)]
          (check)
          (let [^objects tuple (.get rows i)]
            (doseq [{:keys [slot variable]} loads]
              (aset values (int slot) (aget tuple (int (attrs variable)))))
            (if (every? (fn [[slot ^Class t]]
                          (.isInstance t (aget values (int slot))))
                        guards)
              (when (run-steps values steps)
                (dotimes [j (count outputs)]
                  (when-let [slot (outputs j)]
                    (aset row j (aget values (int slot)))))
                (.add sink row))
              (slow tuple))))))))

(defn- interpret
  [{:keys [physical probe build-slots steps loads adds long-key weight]}]
  (let [key   (when probe (physical (:key probe)))
        slots (concat (keys physical) (keys build-slots) (keep :slot steps)
                      (when probe [(:slot probe)]))
        width (inc (long (reduce max slots)))]
    (reify ColumnAggregate$Loop
      (reduce [_ batch output]
        (let [block  (.block batch)
              rows   (.rows batch)
              values (object-array width)]
          (dotimes [i (.size batch)]
            (let [row (aget rows i)
                  hit (when probe (.probe output (.longValue block key row)))]
              (when (or (nil? probe) (some? hit))
                (when probe (aset values (int (:slot probe)) hit))
                (doseq [{:keys [slot]} loads]
                  (aset values (int slot)
                        (if-some [c (build-slots slot)]
                          (.value (.build batch) c (aget (.hits batch) i))
                          (.value block (physical slot) row))))
                (when (run-steps values steps)
                  (let [group (if long-key
                                (.beginKey output (aget values (int long-key)))
                                (.begin output block row))]
                    (when weight (.countMatches group hit))
                    (doseq [[index slot kind] adds]
                      (let [v (aget values (int slot))]
                        (if (= kind :double)
                          (.addDouble group index v)
                          (.addValue group index v))))))))))))))

(def ^:private operations
  {:key GroupedAggregate/KEY :count GroupedAggregate/COUNT
   :sum GroupedAggregate/SUM :avg GroupedAggregate/AVG})

(defn- slot-type [^ColumnInput part slot]
  (let [kind (.kind part (int slot))]
    (cond
      (= ColumnInput/LONG kind) :long
      (= ColumnInput/DOUBLE kind) :double
      (= ColumnInput/INSTANT kind) :instant
      (pos? kind) :string)))

(defn- compatible? [part physical {:keys [slot type]}]
  (= type (slot-type part (physical slot))))

(defn leased-scan
  "Describe the logical fields of a general join target after admission.
  The first partition supplies types. Preparation checks all partitions."
  [attrs ^ints sources parts tests]
  (let [part    (first parts)
        columns (mapv (fn [slot attr]
                        {:slot slot :attribute attr
                         :type (slot-type part (aget sources (int slot)))})
                      (range) attrs)]
    {:input {:op :column-scan :columns columns} :operators tests}))

(defn block-filters
  "Bind selection slots and any query-local membership domain."
  ([logical tests] (block-filters logical tests nil))
  ([logical tests domains]
   (let [bind (fn [{:keys [slot comparison bound domain op]}]
                (if (= op :membership)
                  (ColumnFilter/member (logical slot) (get domains domain)
                                       parallel/check!)
                  (ColumnFilter. (logical slot) (name comparison) bound)))]
     (into-array ColumnFilter (map bind tests)))))

(defn- product-factor
  "The only computation is the output product, with one range operand."
  [steps outputs slot]
  (let [{:keys [op expr] target :slot} (first steps)
        [kind f a b] expr
        factor (cond
                 (= a [:double :slot slot]) b
                 (= b [:double :slot slot]) a)]
    (when (and (= 1 (count steps))
               (= :compute op)
               (= outputs [[:sum target]])
               (= :double kind)
               (= '* f)
               (= [:double :slot] (take 2 factor)))
      (nth factor 2))))

(defn- native-reduction
  "Cover every test, computation and output before replacing the row loop."
  [{:keys [kernel tests steps groups probe expand]} physical outputs]
  (when (and (= *backend* :jvm)
             (not probe)
             (not expand)
             (empty? groups)
             (<= 3 (count tests))
             (ColumnKernels/reductionAvailable))
    (let [numbers (filterv #(double? (:bound %)) tests)
          strings (filterv #(string? (:bound %)) tests)
          by-op   (group-by :comparison numbers)
          lo      (first (by-op '>=))
          hi      (first (by-op '<=))
          upper   (first (by-op '<))
          slot    (:slot lo)
          dict    (:slot (first strings))
          factor  (product-factor steps outputs slot)]
      (when (and (= 3 (count numbers))
                 (= (count tests) (+ 3 (count strings)))
                 lo
                 hi
                 upper
                 (= slot (:slot hi))
                 (every? #(= dict (:slot %)) strings)
                 (or (and (= kernel :counts)
                          (= outputs [[:count]]))
                     (and (= kernel :aggregate)
                          factor)))
        (ColumnKernels$Reduction.
          (physical slot) (physical (:slot upper))
          (if factor (physical factor) -1)
          (:bound lo) (:bound hi) (:bound upper)
          (physical dict -1) (block-filters physical strings))))))

(defn- flat-sums
  "Deduplicate double accumulators for small partition-local domains."
  [{:keys [probe expand adds]} parts slots]
  (when (and (= *backend* :jvm)
             slots
             (not probe)
             (not expand)
             (seq adds)
             (every? #(= :double (last %)) adds))
    (let [sums  (vec (distinct (map second adds)))
          width (inc (count sums))]
      (when (every? #(ColumnAggregate/fits % slots width) parts)
        sums))))

(defn- reduction
  [{:keys [long-key groups expand batch] :as analysis} physical parts outputs]
  (let [keys (when-not long-key (int-array (map physical groups)))]
    (when (or long-key (every? #(ColumnAggregate/supported % keys) parts))
      (let [native (native-reduction analysis physical outputs)
            flat   (when-not native (flat-sums analysis parts keys))
            bound  (assoc analysis :physical physical :flat flat)]
        (cond->
          {:program (when-not native
                      (case *backend*
                        :jvm (@compiler bound)
                        :interpreter (interpret bound)))
           :expand-key (when expand (physical (:key expand)))
           :capacity (:capacity batch)
           :keys (int-array groups) :key-slots keys
           :columns (int-array (map #(or (second %) 0) outputs))
           :operations (int-array (map (comp operations first) outputs))}
          native (assoc :native-reduction native)
          flat
          (assoc :width (inc (count flat))
                 :positions
                 (let [positions (zipmap flat (range 1 (inc (count flat))))]
                   (int-array (map #(positions (second %) 0) outputs)))))))))

(defn- ranking
  "A joined block appends its payload after all physical fields, even
  when the plan borrows only a subset of the retained projection."
  [{:keys [primary tie probe] :as analysis} physical parts outputs]
  (let [width (when probe
                (some (fn [^ColumnInput part]
                        (when (pos? (.blockCount part))
                          (.width (.block part 0))))
                      parts))
        slots (if probe (assoc physical (:slot probe) width) physical)]
    (when (or (nil? probe) width)
      (assoc (select-keys analysis [:desc :reverse :window :offset])
             :primary (physical primary) :tie (physical tie)
             :output (int-array (map slots outputs))))))

(defn- bind-sink
  [{:keys [kernel distinct groups] :as analysis} physical logical parts
   {:keys [format outputs]}]
  (case kernel
    :hash-join
    {:width (:width analysis) :left-key (:left-key analysis)
     :right-key (logical (:right-key analysis))}
    :collect-keys {:key (logical (:key analysis))}
    :project
    {:projection (when (= :tuples format)
                   (int-array (map logical outputs)))}
    :top-k (ranking analysis physical parts outputs)
    :counts
    {:first-key (physical (first groups) -1)
     :second-key (physical (second groups) -1)
     :distinct (physical distinct -1)
     :native-reduction (native-reduction analysis physical outputs)}
    :joined-counts {}
    :reference-counts
    (let [[entity & attrs :as slots] (mapv physical (:slots analysis))]
      (when (and (apply distinct? slots)
                 (every? nat-int? attrs)
                 (or (nat-int? entity)
                     (and (= ColumnInput/ENTITY entity)
                          (every? #(.dense ^ColumnInput %) parts))))
        {:slots (int-array slots)
         :lower (:lower analysis) :upper (:upper analysis)}))
    :aggregate (reduction analysis physical parts outputs)))

(defn- bound-test? [domains {:keys [op domain]}]
  (or (not= op :membership)
      (let [bitmap (get domains domain)]
        (and (instance? Roaring64Bitmap bitmap)
             (pos? (.getLongCardinality ^Roaring64Bitmap bitmap))))))

(defn prepare-index
  "Bind an index program once under the caller's schema revision guard."
  [plan schema]
  (when-let [analysis (ir/analyze plan)]
    (when-let [bound (index/bind-index schema analysis)]
      (assoc bound :kernel (:kernel analysis) :physical-ir plan))))

(defn prepare
  "Bind all slots once per lease. Validate every partition before
  compiling a loop or starting a specialized terminal kernel."
  ([plan sources parts] (prepare plan sources parts nil))
  ([{:keys [sink] :as plan} sources parts domains]
   (when-let [{:keys [kernel tests probe columns] :as analysis}
              (ir/analyze plan)]
     (let [slots    (mapv :slot columns)
           physical (zipmap slots sources)
           logical  (zipmap slots (range))]
       (when (and (seq columns)
                  (= (count columns) (count sources))
                  (every? (fn [part]
                            (every? #(compatible? part physical %) columns))
                          parts)
                  (every? #(bound-test? domains %) tests))
         (when-let [bound (bind-sink analysis physical logical parts sink)]
           (assoc bound
                  :kernel kernel
                  :filters (block-filters logical tests domains)
                  :sources sources
                  :join (:build probe)
                  :key-slot (when probe (physical (:key probe)))
                  :report (cond-> {:physical-ir plan}
                            (= :aggregate kernel)
                            (assoc :pipeline *backend*
                                   :filters (count tests))
                            (:native-reduction bound)
                            (assoc :pipeline :native)
                            (:positions bound)
                            (assoc :accumulators :flat)))))))))

(defn report!
  "Record only completed operators, without their borrowed inputs."
  [explain physical]
  (when explain
    (locking explain
      (vswap! explain update :column-pipelines (fnil conj []) physical))))

(defn hash-join
  "The join may decline a heterogeneous tuple input before emitting rows."
  [{:keys [width left-key sources right-key filters]} parts input sink]
  (ColumnHashJoin/join input width left-key parts sources right-key
                       filters sink parallel/check!))

(defn collect-keys
  "Consume matching offsets into one set across all partitions."
  [{:keys [sources filters key]} parts]
  (let [keys (QueryKey$KeyAccumulator.)]
    (doseq [part parts]
      (ColumnScan/addKeys part sources filters key keys parallel/check!))
    keys))

(defn reference-counts
  "Count in-window entities and add their root and fact totals by owner."
  [{:keys [slots lower upper]} parts estimate {:keys [threads messages]}]
  (ReferenceCounts/reduce parts slots lower upper (int estimate)
                          threads messages parallel/check!))

(defn scan
  "Consume one partition, keeping its dictionary codes private."
  [{:keys [program sources filters keys key-slots columns operations
           native-reduction positions width]}
   part check!]
  (let [out (GroupedAggregate. columns operations)]
    (cond
      native-reduction
      (.scan ^ColumnKernels$Reduction native-reduction part out check!)
      positions
      (ColumnAggregate/scanFlat program part sources filters keys key-slots
                                out check! positions width)
      :else
      (ColumnAggregate/scan program part sources filters keys key-slots
                            out check!))
    out))

(defn join
  "Share one build and one reduction across all input partitions."
  [{:keys [program sources filters keys columns operations
           expand-key capacity key-slots]} parts lookup check!]
  (let [out (GroupedAggregate. columns operations)]
    (if expand-key
      (.scan ^ColumnExpansion lookup program parts sources expand-key
             filters keys key-slots out capacity check!)
      (ColumnAggregate/join program parts sources filters lookup
                            keys key-slots out check!))
    out))

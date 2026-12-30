;;
;; Copyright (c) Huahai Yang. All rights reserved.
;; The use and distribution terms for this software are covered by the
;; Eclipse Public License 2.0 (https://opensource.org/license/epl-2-0)
;; which can be found in the file LICENSE at the root of this distribution.
;; By using this software in any fashion, you are agreeing to be bound by
;; the terms of this license.
;; You must not remove this notice, or any other, from this software.
;;
(ns ^:no-doc datalevin.query.plan.tuples
  "Lower consecutive tuple operators across optimizer stages. A step
  outside the IR ends the region and provides the next input layout."
  (:require
   [datalevin.db :as db]
   [datalevin.inline :as inl]
   [datalevin.pipe :as pipe]
   [datalevin.query.optimizer.options :as o]
   [datalevin.query.optimizer.tuple-pipeline :as opt]
   [datalevin.query.plan.columns :as cols]
   [datalevin.query.plan.index-ir :as index]
   [datalevin.query.plan.physical-ir :as ir]
   [datalevin.query.plan.scan :as scan]
   [datalevin.query.predicate :as pred]
   [datalevin.query.resolve :as resolve]
   [datalevin.query.shape :as shape]
   [datalevin.relation :as r]
   [datalevin.timeout :as timeout])
  (:import
   [datalevin.db DB]
   [datalevin.utl QueryKey$KeySet QueryKey$RowSet]
   [java.util Collection List]
   [org.eclipse.collections.impl.list.mutable FastList]))

(defn projection [attrs symbols]
  {:op :project-distinct :outputs (mapv attrs symbols)})

(defn- hash-instruction
  "Describe the equijoin layout. The bound step owns build execution,
  including any posting probes or sideways information passing."
  [{:keys [in-cols cols tgt-steps posting-target sip-domain-id link]}]
  (let [left   (cols/cols->attrs in-cols)
        right  (mapv cols/column-var (:cols (peek tgt-steps)))
        keys   (into [] (keep-indexed (fn [i v]
                                        (when-some [k (left v)] [k i])))
                     right)
        layout (into (mapv cols/column-var in-cols) (remove left) right)]
    (when (and (seq keys)
               (= (count left) (count in-cols))
               (apply distinct? right)
               (= layout (mapv cols/column-var cols)))
      (cond-> {:op :hash-join :input-width (count left)
               :build-width (count right) :keys keys}
        (or posting-target sip-domain-id (= :_ref (:type link)))
        (assoc :fixed-input? true)))))

(defn semi-join-access [step]
  (cond
    (:scan-key-index step) :scan
    (:distinct-probes? step) :distinct-index
    :else :index))

(defn- instruction [step step-type]
  (case (step-type step)
    :init (index/initial step)
    :merge (index/merge-lookup step)
    :link (index/value-lookup step)
    :hash-join (hash-instruction step)
    :semi-join
    (when (= (:in-cols step) (:cols step))
      (let [n (count (:in-cols step))]
        {:op :semi-join :input-width n
         :keys (vec (or (:key-indices step) (range n)))
         :access (semi-join-access step)}))
    :project-distinct
    (projection (cols/cols->attrs (:in-cols step)) (:variables step))
    :tuple-predicate
    (let [clause (:clause step)]
      (when (shape/scalar-comparison-predicate? clause)
        (let [[f & args] (first clause)
              slots      (cols/cols->attrs (:cols step))]
          {:op :tuple-filter :comparison f
           :args (mapv #(if (symbol? %) (slots %) :bound) args)})))
    nil))

(defn- program [instructions width sink]
  (let [plan (if width
               {:input {:op :tuple-input :width width}
                :operators instructions :sink sink}
               {:input (first instructions) :operators (subvec instructions 1)
                :sink sink})]
    (when (ir/analyze plan) plan)))

(defn describe [steps step-type]
  (when (and (seq steps)
             (= :init (step-type (first steps))))
    (program (mapv #(instruction % step-type) steps) nil {:op :tuples})))

(defn- optimize
  [ops params width sink {:keys [database bind-sink!]}]
  (when (and (o/enabled? :tuple-pipeline?)
             (instance? DB database)
             (or (= :project-distinct (:op sink))
                 (some #(= :project-distinct (:op %)) ops)))
    (when-let [[ops sink*]
               (opt/narrow (db/-schema database) ops params (or width 0) sink)]
      (when-let [plan (program ops width sink*)]
        (when (or (= sink sink*) bind-sink!)
          (when (not= sink sink*) (bind-sink! (:outputs sink*)))
          [plan ops])))))

(defn- push-filter [bind inst params [[test step] :as tail]]
  (let [f      (resolve/resolve-pred (:comparison test) {})
        [a b]  (rest (first (:clause step)))
        check  (if (= :bound (first (:args test)))
                 (fn [v] (f a v))
                 (fn [v] (f v b)))
        params (assoc-in params [:attrs-v 0 1 :pred]
                         (pred/shareable-predicate check))
        inst   (assoc-in inst [:fields 0 1 :pred] :bound)]
    (if (< 1 (count tail))
      (bind inst params (subvec tail 1))
      (bind inst params))))

(defn- bind-region
  [schedule steps start end ops sink {:keys [bind trace fuse?] :as options}]
  (let [start  (long start)
        width  (when (pos? start) (count (:cols (steps (dec start)))))
        sink   (if (= end (count steps)) sink {:op :tuples})
        params (subvec steps start end)]
    (if-let [original (program ops width sink)]
      (let [rewrite (optimize ops params width sink options)
            plan    (if rewrite (first rewrite) original)
            ops     (if rewrite (second rewrite) ops)
            fuse?   (and fuse?
                         (o/enabled? :tuple-pipeline?))]
        (loop [i      0
               out    schedule
               fused  []
               pushed []]
          (if (< i (count ops))
            (let [j     (long (if fuse? (opt/fusion-end ops i) (inc i)))
                  tail  (when (< (inc i) j)
                          (mapv vector (subvec ops (inc i) j)
                                (subvec params (inc i) j)))
                  push? (and tail
                             (instance? DB (:database options))
                             (opt/push-filter? ops width i (params i)))
                  param (params i)
                  param (if (:posting-filter param)
                          (scan/bind-postings (:database options) (ops i)
                                              param (:explain options))
                          param)
                  step  (cond
                          push?
                          (assoc (push-filter bind (ops i) param tail)
                                 :pushed-filter? true)
                          tail  (bind (ops i) param tail)
                          :else (bind (ops i) param))]
              (recur j (conj out step)
                     (cond-> fused
                       (and trace tail) (conj [(+ start i) (+ start j)]))
                     (cond-> pushed
                       (and trace push?) (conj (+ start i 1)))))
            (do
              (when trace
                (vswap! trace conj
                        (cond-> {:start start :end end :physical-ir plan}
                          rewrite (assoc :pruned? true)
                          (seq fused) (assoc :fused fused)
                          (seq pushed) (assoc :pushed-filters pushed))))
              out))))
      (into schedule params))))

(defn prepare
  "Validate regions before binding. Counted runs retain step boundaries."
  ([steps step-type sink bind trace]
   (prepare steps step-type sink {:bind bind :trace trace}))
  ([steps step-type sink options]
   (if-not (o/enabled? :tuples?)
     steps
     (let [n (count steps)]
       (loop [i   0
              ops []
              out []]
         (let [inst (when (< i n) (instruction (steps i) step-type))]
           (if inst
             (recur (inc i) (conj ops inst) out)
             (let [out (if (seq ops)
                         (bind-region out steps (- i (count ops)) i ops
                                      sink options)
                         out)]
               (if (= i n)
                 out
                 (recur (inc i) [] (conj out (steps i))))))))))))

(defn filter-rows
  "The resolver's argument arrays must be local to a partition."
  [attrs comparison values source sink]
  (let [pred (resolve/-call-fn {} (r/relation! attrs nil) comparison values)]
    (if sink
      (loop []
        (when-let [tuple (pipe/produce source)]
          (when (pred tuple) (.add ^Collection sink tuple))
          (recur)))
      (r/select-tuples pred source))))

(defn distinct-rows [attrs outputs source sink]
  (let [rows   (if sink (FastList.) source)
        _      (when sink (pipe/drain-to source rows))
        result (r/project-distinct (r/relation! attrs rows) outputs)]
    (if sink (pipe/add-batch sink (:tuples result)) (:tuples result))))

(defn- arguments [inst params]
  (let [values (rest (first (:clause params)))
        attrs  (into {} (keep (fn [[v slot]] (when (int? slot) [v slot])))
                     (map vector values (:args inst)))]
    [attrs (:comparison inst) values]))

(defn- comparison-predicate [[inst params]]
  (let [[attrs comparison values] (arguments inst params)
        [a b :as args]            (:args inst)]
    (if (= 2 (count args))
      (let [f (resolve/resolve-pred comparison {})]
        (cond
          (and (int? a) (int? b))
          (let [i (int a)
                j (int b)]
            (fn [^objects row] (f (aget row i) (aget row j))))
          (int? a)
          (let [i (int a)
                v (second values)]
            (fn [^objects row] (f (aget row i) v)))
          (int? b)
          (let [v (first values)
                j (int b)]
            (fn [^objects row] (f v (aget row j))))
          :else (fn [_] (f (first values) (second values)))))
      (resolve/-call-fn {} (r/relation! attrs nil) comparison values))))

(deftype RowSink [^Collection target pred ^ints slots seen
                  ^:unsynchronized-mutable ^objects scratch]
  Collection
  (add [_ tuple]
    (when (or (nil? pred) (pred tuple))
      (cond
        (nil? slots) (.add target tuple)
        (nil? scratch)
        (let [v (aget ^objects tuple (aget slots 0))]
          (when (.add ^QueryKey$KeySet seen v)
            (.add target (inl/array v))))
        :else
        (let [n (alength slots)]
          (dotimes [i n]
            (aset scratch i (aget ^objects tuple (aget slots i))))
          (when (.add ^QueryKey$RowSet seen scratch)
            (.add target scratch)
            (set! scratch (object-array n))))))
    true)
  (addAll [this rows]
    (if (instance? List rows)
      (let [^List rows rows]
        (dotimes [i (.size rows)]
          (timeout/check-every! i timeout/medium-mask
            (timeout/assert-time-left))
          (.add ^Collection this (.get rows i))))
      (doseq [row rows] (.add ^Collection this row)))
    true))

(defn- row-sink [tests slots target]
  (let [preds (mapv comparison-predicate tests)
        pred  (case (count preds)
                0 nil
                1 (first preds)
                (apply every-pred preds))
        seen  (case (count slots)
                0 nil
                1 (QueryKey$KeySet.)
                (QueryKey$RowSet. 16))]
    (RowSink. target pred (when slots (int-array slots)) seen
              (when (< 1 (count slots)) (object-array (count slots))))))

(defn- execute-one
  "Execute one instruction in the schedule, writing to an optional sink."
  [inst params db source sink counting? join!]
  (case (:op inst)
    (:hash-join :semi-join) (join! params db source sink)
    (:ave-scan :eav-point) (scan/init-execute db params sink counting? inst)
    :eav-lookup (scan/merge-execute db source sink params inst)
    :ave-lookup (scan/link-execute db source sink params inst)
    :tuple-filter
    (let [[attrs comparison values] (arguments inst params)]
      (filter-rows attrs comparison values source sink))
    :project-distinct
    (let [slots (:outputs inst)]
      (if (and sink
               (o/enabled? :tuple-pipeline?))
        (pipe/drain-to source (row-sink nil slots sink))
        (distinct-rows (zipmap slots slots) slots source sink)))))

(defn execute
  "A fused consumer sees either individual rows or whole producer batches.
  Allocate predicate scratch and distinct state per execution."
  [inst params tail db source sink counting? join!]
  (if tail
    (let [target (or sink (FastList.))
          slots  (:outputs (first (peek tail)))
          tests  (if slots (pop tail) tail)
          output (row-sink tests slots target)]
      ;; A partition is already a batch. Keep the native list lookup and
      ;; apply the fused tail to its result without repacking the input.
      (if (and source
               (nil? sink)
               (#{:eav-lookup :ave-lookup} (:op inst)))
        (when-let [rows (execute-one inst params db source nil false join!)]
          (pipe/add-batch output rows))
        (let [src (if (and source
                           (nil? sink))
                    (pipe/list-tuple-pipe source)
                    source)]
          (execute-one inst params db src output false join!)))
      target)
    (execute-one inst params db source sink counting? join!)))

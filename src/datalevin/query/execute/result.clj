;;
;; Copyright (c) Huahai Yang. All rights reserved.
;; The use and distribution terms for this software are covered by the
;; Eclipse Public License 2.0 (https://opensource.org/license/epl-2-0)
;; which can be found in the file LICENSE at the root of this distribution.
;; By using this software in any fashion, you are agreeing to be bound by
;; the terms of this license.
;; You must not remove this notice, or any other, from this software.
;;
(ns ^:no-doc datalevin.query.execute.result
  "Tuple collection, result projection, ordering, and execution explanations."
  (:refer-clojure :exclude [assoc])
  (:require
   [clojure.walk :as w]
   [datalevin.inline :refer [assoc]]
   [datalevin.parser :as dp]
   [datalevin.pull-api :as dpa]
   [datalevin.query-optimizer :as qo]
   [datalevin.query.access :as qaccess :refer [finite-limit?]]
   [datalevin.query.aggregate :as qagg]
   [datalevin.query.optimizer.range :as qor]
   [datalevin.query.explain :as qe]
   [datalevin.query.plan :as qplan]
   [datalevin.relation :as r]
   [datalevin.spill :as sp]
   [datalevin.util :as u :refer [cond+]])
  (:import
   [clojure.lang IPersistentCollection PersistentVector]
   [java.util Comparator List PriorityQueue]
   [datalevin.parser FindColl FindRel]
   [datalevin.utl UniqueVectorSet QueryKey]))

(def ^:dynamic *deferred-result-explain* nil)

(defn adaptive-limit-query?
  [parsed-q]
  (let [find          (:qfind parsed-q)
        find-elements (dp/find-elements find)]
    (and (instance? FindRel find)
         (nil? (:qwith parsed-q))
         (empty? (:qhaving parsed-q))
         (nil? (:qreturn-map parsed-q))
         (not-any? #(or (dp/aggregate? %) (dp/find-expr? %)
                        (dp/pull? %))
                   find-elements))))

(defn tuple->persistent-vector
  [^objects tuple]
  ;; PersistentVector/adopt avoids copying the query engine's immutable tuple
  ;; array, but its adopted array is the vector tail and therefore must not
  ;; exceed the 32-element branching width.
  (if (<= (alength tuple) 32)
    (PersistentVector/adopt tuple)
    (vec tuple)))

(def ^:private ^:const unique-vector-set-max-size 2000000)

(defn spillable-result-set
  [^List tuples]
  (let [size       (.size tuples)
        result-set (sp/new-spillable-set nil {:initial-capacity size})]
    (dotimes [i size]
      (.cons ^IPersistentCollection result-set
             (tuple->persistent-vector ^objects (.get tuples i))))
    result-set))

(defn indexed-unique-result-set
  [^List tuples]
  (let [size (.size tuples)]
    (if (and (<= size unique-vector-set-max-size)
             (let [runtime (Runtime/getRuntime)
                   used    (- (.totalMemory runtime) (.freeMemory runtime))
                   bytes   (+ (UniqueVectorSet/estimatedIndexBytes size)
                              (* 32 (long size)))]
               (>= (- (.maxMemory runtime) used) (* 2 bytes)))
             ;; Binary results need the shared content-key set.
             (not (QueryKey/tuplesContainBytes tuples)))
      (UniqueVectorSet/fromUniqueTuples tuples)
      (spillable-result-set tuples))))

(defn -collect-tuples
  [acc rel ^ints dst-idxs ^ints src-idxs]
  (let [n (alength src-idxs)]
    (->Eduction
      (comp
        (map (fn [^objects t1]
               (->Eduction
                 (map (fn [t2]
                        (let [res (aclone t1)]
                          (if (u/array? t2)
                            (dotimes [i n]
                              (aset res (aget dst-idxs i)
                                    (aget ^objects t2 (aget src-idxs i))))
                            (dotimes [i n]
                              (aset res (aget dst-idxs i)
                                    (get t2 (aget src-idxs i)))))
                          res)))
                 (:tuples rel))))
        cat)
      acc)))

(defn -collect
  ([context symbols]
   (let [rels (:rels context)]
     (-collect [(make-array Object (count symbols))] rels symbols)))
  ([acc rels symbols]
   (cond+
     :let [rel (first rels)]

     (nil? rel) acc

     (empty? (:tuples rel)) []

     :let [keep-attrs (select-keys (:attrs rel) symbols)]

     (empty? keep-attrs) (recur acc (next rels) symbols)

     :let [copy-pairs (keep-indexed
                        (fn [dst-idx sym]
                          (when-some [src-idx (get keep-attrs sym)]
                            [dst-idx src-idx]))
                        symbols)
           dst-idxs  (int-array (map first copy-pairs))
           src-idxs  (int-array (map second copy-pairs))]

     :else
     (recur (-collect-tuples acc rel dst-idxs src-idxs)
            (next rels) symbols))))

(defn- collect-exact-unique-relation
  [rels symbols]
  (let [symbols  (vec symbols)
        relevant (filterv
                   (fn [rel]
                     (some #(contains? (:attrs rel) %) symbols))
                   rels)]
    (when (= 1 (count relevant))
      (let [rel      (first relevant)
            expected (zipmap symbols (range))
            tuples   ^List (:tuples rel)]
        (when (and (= expected (:attrs rel))
                   (r/unique-on? rel symbols)
                   tuples
                   ;; Symbol-disjoint relations only affect a set-valued
                   ;; projection through emptiness. Nonempty ones may be
                   ;; ignored without changing the public result.
                   (every? r/rel-not-empty rels))
          (indexed-unique-result-set tuples))))))

(defn- projection-set [rels]
  ;; A product often pairs a large relation with singleton bindings. Use
  ;; its largest counted input as a bounded hint, since projection can
  ;; collapse many rows and lazy inputs must stay lazy.
  (let [capacity (reduce (fn [n {:keys [tuples]}]
                           (if (or (counted? tuples)
                                   (instance? java.util.RandomAccess tuples))
                             (max (long n) (min 1024 (count tuples)))
                             n))
                         16 rels)]
    (sp/new-spillable-set nil {:initial-capacity capacity})))

(defn collect
  [{:keys [result-set rels] :as context} symbols]
  (if (or (= result-set #{})
          (= (vec symbols) (:terminal-collected-symbols context)))
    context
    (assoc context :result-set
           (or (collect-exact-unique-relation rels symbols)
               (into (projection-set rels) (map tuple->persistent-vector)
                     (-collect context symbols))))))

(defn- typed-aget [a i]
  (aget ^objects a ^Long i))

(defn tuple-get [tuple]
  (if (u/array? tuple) typed-aget get))

(defn- map-projector
  "Compile labels once. Repeated labels keep their first position and
  take their last value, as in successive assoc calls."
  [symbols]
  (let [labels    (vec (distinct symbols))
        positions (zipmap symbols (range))
        indexes   (int-array (map positions labels))
        width     (alength indexes)
        template  (object-array (* 2 width))]
    (dotimes [i width]
      (aset template (* 2 i) (labels i)))
    (fn [tuple]
      (let [entries (aclone template)
            get-i   (tuple-get tuple)]
        (dotimes [i width]
          (aset entries (inc (* 2 i)) (get-i tuple (aget indexes i))))
        (clojure.lang.RT/mapUniqueKeys entries)))))

(defn tuples->return-map
  ([return-map tuples] (tuples->return-map return-map tuples nil))
  ([return-map tuples set-options]
   (tuples->return-map return-map tuples set-options false))
  ([return-map tuples set-options ordered?]
   (let [size (if (instance? java.util.Set tuples)
                (count tuples)
                (bounded-count 16 tuples))]
     (if (zero? (long size))
       (if ordered? [] #{})
       (let [project (map (map-projector (:symbols return-map)))
             options (assoc set-options :initial-capacity size)
             seen    (sp/new-spillable-set nil options)]
         ;; Keep query-key equality for both paths, including decimal scale
         ;; and signed zero. Only ordered results need a separate vector.
         (if ordered?
           (try
             (into [] (comp project (filter #(.add ^java.util.Set seen %)))
                   tuples)
             (finally (empty seen)))
           (try
             (into seen project tuples)
             (catch Throwable e
               (u/close-on-failure e #(empty seen))))))))))

(defn pull
  [find-elements context resultset]
  (let [resolved
        (for [find find-elements]
          (when (dp/pull? find)
            (let [db      (qagg/-context-resolve (:source find) context)
                  pattern (qagg/-context-resolve (:pattern find) context)]
              (dpa/parse-opts db pattern))))]
    (for [tuple resultset]
      (mapv
        (fn [parsed-opts el]
          (if parsed-opts (dpa/pull-impl parsed-opts el) el))
        resolved
        tuple))))

(defn pull-many
  "Materialize pulls for an already selected result window, preserving the
  tuple order and multiplicity. Each pull expression receives one ID batch."
  [find-elements context resultset]
  (if (seq resultset)
    (reduce-kv
      (fn [rows index find]
        (if (dp/pull? find)
          (let [db      (qagg/-context-resolve (:source find) context)
                pattern (qagg/-context-resolve (:pattern find) context)
                ids     (mapv #(nth % index) rows)
                pulled  (dpa/pull-many db pattern ids)]
            (mapv #(assoc %1 index %2) rows pulled))
          rows))
      (mapv vec resultset)
      (vec find-elements))
    []))

(defn- explain-graph
  "Show residual expressions without exposing scan closures or their factories."
  [graph]
  (w/postwalk
    (fn [x]
      (cond
        (fn? x) (or (::qor/residuals (meta x)) :opaque-predicate)
        (map? x) (apply dissoc x (for [[k v] x :when (nil? v)] k))
        :else x))
    graph))

(defn result-explain
  ([context result]
   (if *deferred-result-explain*
     (vreset! *deferred-result-explain*
              {:context context :result result})
     (do
       (result-explain context)
       (when qe/*explain*
         (vswap! qe/*explain* assoc :result result)))))
  ([{:keys [graph result-set plan opt-clauses late-clauses run?
            access-plans preferred-access-plan property-memo
            deferred-base-samples attribute-group-planning
            post-top-k-enrichment aggregate-enrichment access-path-execution
            explain-actual-result-size keyed-group-reduction
            terminal-result-collection unique-group-aggregation
            column-scan-plan triangle-join-plan fused-aggregation-plan
            fused-aggregation-fallback root-fallback executed-alternative]
     :as   context}]
   (when qe/*explain*
     (let [{:keys [^long planning-time ^long parsing-time ^long building-time]}
           @qe/*explain*
           memo-summary     (some-> property-memo qo/property-memo-summary)
           special-plan     (or column-scan-plan triangle-join-plan
                                fused-aggregation-plan)
           selected-summary (:selected memo-summary)
           runtime-post-top-k
           (:post-top-k-enrichment @qe/*explain*)
           conventional-cost
           (some #(when (= :conventional (:kind %)) (:cost %))
                 (:alternatives memo-summary))
           conventional-plan
           (when-not access-path-execution
             (w/postwalk
               (fn [e]
                 (if (qplan/plan? e)
                   (let [{:keys [steps] :as plan} e
                         physical (qplan/index-program steps)]
                     (cond->
                         (assoc plan :steps
                                (mapv #(qplan/step-explain % context) steps))
                       physical (assoc :physical-ir physical)
                       (and run?
                            qe/*intermediate-counts?*)
                       (assoc :actual-size
                              (get-in @(:intermediates context)
                                      [(:out (last steps))
                                       :tuples-count]))))
                   e)) plan))
           explained-plan   (or special-plan
                                access-path-execution
                                conventional-plan)
           executed-summary
           (cond
             (not run?)             {:kind :not-run}
             root-fallback
             (assoc (:selected (qo/property-memo-summary
                                 {:selected executed-alternative}))
                    :fallback root-fallback)
             access-path-execution
             (cond-> selected-summary
               (:fallback access-path-execution)
               (assoc :fallback (:fallback access-path-execution)))
             selected-summary       selected-summary
             :else                  {:kind :conventional})
           et
           (double (/ (- ^long (System/nanoTime)
                         (+ ^long qplan/*start-time* planning-time
                            parsing-time building-time))
                      1000000))
           bt               (double (/ building-time 1000000))
           plt              (double (/ planning-time 1000000))
           pat              (double (/ parsing-time 1000000))
           ppt
           (double (/ (+ parsing-time building-time planning-time) 1000000))]
       (when (and run?
                  qe/*intermediate-counts?*
                  (:intermediates context))
         (qe/note-intermediate-size!
           (:max-intermediate-size @(:intermediates context) 0)))
       (vswap! qe/*explain* assoc
               :actual-result-size (or explain-actual-result-size
                                       (count result-set))
               :parsing-time (format "%.3f" pat)
               :building-time (format "%.3f" bt)
               :planning-time (format "%.3f" plt)
               :prepare-time (format "%.3f" ppt)
               :execution-time (format "%.3f" et)
               :opt-clauses opt-clauses
               :query-graph (explain-graph graph)
               :plan explained-plan
               :deferred-base-samples deferred-base-samples
               :attribute-group-planning attribute-group-planning
               :post-top-k-enrichment (or runtime-post-top-k
                                          post-top-k-enrichment)
               :aggregate-enrichment
               (or (:aggregate-enrichment @qe/*explain*)
                   (:summary aggregate-enrichment))
               :keyed-group-reduction keyed-group-reduction
               :terminal-result-collection terminal-result-collection
               :unique-group-aggregation unique-group-aggregation
               :column-scan column-scan-plan
               :fused-aggregation fused-aggregation-plan
               :fused-aggregation-fallback fused-aggregation-fallback
               :late-clauses late-clauses
               :access-plans (mapv qaccess/plan-summary access-plans)
               :preferred-access-plan
               (some-> preferred-access-plan qaccess/plan-summary)
               :conventional-plan-cost conventional-cost
               :access-path-selected?
               (= :access (get-in memo-summary [:selected :kind]))
               :physical-plan-alternatives (:alternatives memo-summary)
               :physical-plan-subsets (:subsets memo-summary)
               :physical-plan-demand (:demand memo-summary)
               :physical-plan-rejections (:rejected memo-summary)
               :selected-plan-alternative selected-summary
               :recommended-plan-alternative selected-summary
               :executed-plan-alternative executed-summary)))))

(def ^:dynamic *compile-order-min*
  "Minimum materialized rows for a generated comparator. Nil disables it."
  65536)

(def ^:private compile-order
  (delay (requiring-resolve 'datalevin.query.compare-jvm/ordering)))

(defn order-comps
  ([tg find-vars order] (order-comps tg find-vars order nil))
  ([tg find-vars order check!] (order-comps tg find-vars order check! false))
  ([tg find-vars order check! compile?]
   (let [pairs     (vec (partition-all 2 order))
         n         (count pairs)
         idxs      (long-array n)
         ascending (boolean-array n)]
     (dotimes [i n]
       (let [[v direction] (pairs i)]
         (aset idxs i (long (if (integer? v)
                              v
                              (u/index-of #(= v %) find-vars))))
         (aset ascending i (identical? direction :asc))))
     (if (and compile?
              (<= 1 n 16))
       (@compile-order (identical? tg typed-aget) idxs ascending)
       (reify Comparator
         (compare [_ t1 t2]
           (loop [i 0]
             (if (< i n)
               (let [idx (aget idxs i)
                     _   (when check! (check!))
                     res (if (aget ascending i)
                           (compare (tg t1 idx) (tg t2 idx))
                           (compare (tg t2 idx) (tg t1 idx)))]
                 (when check! (check!))
                 (if (zero? res)
                   (recur (unchecked-inc-int i))
                   res))
               0))))))))

(defn result-window
  [result limit offset]
  (let [offset   (long (or offset 0))
        limited? (finite-limit? limit)]
    (if (or (pos? offset) limited?)
      (into []
            (cond-> (drop offset)
              limited? (comp (take limit)))
            result)
      result)))

(defn- top-k-result
  [^Comparator cmp result limit offset]
  (let [offset (long (or offset 0))
        limit  (long limit)]
    (cond
      (and (zero? limit) (zero? offset)) []
      ;; Only windows within the heap's int capacity need an exact sum.
      (> limit (- Integer/MAX_VALUE offset))
      (result-window (sort cmp result) limit offset)
      :else
      (let [window-end (+ offset limit)
            worst-first
            (reify Comparator
              (compare [_ a b] (.compare cmp b a)))
            ^PriorityQueue heap
            ;; A tiny result must not allocate limit+offset slots in advance.
            ;; Bounded source callers have admitted the actual result width.
            (PriorityQueue. 1 worst-first)]
        (doseq [tuple result]
          (if (< (.size heap) window-end)
            (.add heap tuple)
            (when (neg? (.compare cmp tuple (.peek heap)))
              (.poll heap)
              (.add heap tuple))))
        (result-window (sort cmp (seq heap)) limit offset)))))

(defn- compile-order? [result limit offset]
  ;; Small heaps usually do just one comparison per incoming tuple.
  (and *compile-order-min*
       (or (not (finite-limit? limit))
           (>= (long limit) (- 8192 (long (or offset 0)))))
       (or (counted? result)
           (instance? UniqueVectorSet result))
       (>= (count result) (long *compile-order-min*))
       (not (u/graal?))))

(defn order-result
  [find-vars result order limit offset]
  (if-let [rows (seq result)]
    (let [cmp (order-comps (tuple-get (first rows)) find-vars order nil
                           (compile-order? result limit offset))]
      (if (finite-limit? limit)
        (top-k-result cmp result limit offset)
        (result-window (sort cmp result) limit offset)))
    result))

(defn prepare-order
  "Retain column indexes and comparators, while accepting a fresh result and
  window on every execution. Both internal arrays and public tuples are valid."
  ([find-vars order] (prepare-order find-vars order nil))
  ([find-vars order {:keys [check! return-map]}]
   (let [get-column (if return-map
                      (fn [row i] (get row (nth (:symbols return-map) i)))
                      get)
         vector-cmp (delay (order-comps get-column find-vars order check!))
         array-cmp  (delay (order-comps typed-aget find-vars order check!))]
     (fn [result limit offset]
       (when check! (check!))
       (if-let [rows (seq result)]
         (let [cmp (if (and (nil? check!)
                            (nil? return-map)
                            (compile-order? result limit offset))
                     (order-comps (tuple-get (first rows)) find-vars order
                                  nil true)
                     (if (u/array? (first rows)) @array-cmp @vector-cmp))]
           (if (finite-limit? limit)
             (top-k-result cmp result limit offset)
             (result-window (sort cmp result) limit offset)))
         result)))))

(defn query-result-size
  [parsed-q result]
  (let [find (:qfind parsed-q)]
    (if (or (instance? FindRel find) (instance? FindColl find))
      (count result)
      (if (nil? result) 0 1))))

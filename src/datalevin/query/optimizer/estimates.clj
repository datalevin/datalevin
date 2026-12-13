;;
;; Copyright (c) Huahai Yang. All rights reserved.
;; The use and distribution terms for this software are covered by the
;; Eclipse Public License 2.0 (https://opensource.org/license/epl-2-0)
;; which can be found in the file LICENSE at the root of this distribution.
;; By using this software in any fashion, you are agreeing to be bound by
;; the terms of this license.
;; You must not remove this notice, or any other, from this software.
;;
(ns ^:no-doc datalevin.query.optimizer.estimates
  "Cost estimation"
  (:require
   [clojure.core.reducers :as rd]
   [clojure.walk :as w]
   [datalevin.constants :as c]
   [datalevin.util :as u]
   [datalevin.db :as db]
   [datalevin.custom-datalog :as cd]
   [datalevin.interface :refer [av-size]]
   [datalevin.lmdb :as lmdb]
   [datalevin.storage :as storage]
   [datalevin.join :as j]
   [datalevin.parser :as dp]
   [datalevin.pipe :as p]
   [datalevin.query.resolve :as qresolve]
   [datalevin.query-util :as qu])
  (:import
   [java.util BitSet HashMap IdentityHashMap List Random]
   [java.util.concurrent ThreadLocalRandom]
   [org.eclipse.collections.impl.set.mutable.primitive LongHashSet]
   [datalevin.db DB]
   [datalevin.storage Store]
   [datalevin.parser Variable ]))

(declare estimate-hash-join-cost estimate-link-cost)

(def ^:const ^long selective-rule-anchor-min-plan-size
  1000000)

(def ^:const ^long selective-rule-anchor-max-inline-size
  1000000)

(def ^:const ^long selective-rule-anchor-max-rule-size
  1000000)

(def ^:const ^long selective-rule-anchor-max-output-size
  2000000)

(defn variable-ref-count
  ^long [form sym]
  (let [n (volatile! 0)]
    (w/postwalk
      (fn [e]
        (when (and (instance? Variable e)
                   (= sym (:symbol e)))
          (vswap! n (fn [^long x] (unchecked-inc x))))
        e)
      form)
    (long @n)))

(defn relation-size
  ^long [rel]
  (if-some [^List tuples (:tuples rel)]
    (.size tuples)
    0))

(defn materialized-output-cost
  ^double [^long tuple-count ^long width]
  (* (double tuple-count)
     (+ (double c/magic-cost-hash-join-output-tuple)
        (* (double c/magic-cost-hash-join-output-cell)
           (double width)))))

(defn- collapse-rels-with-cost
  [rels new-rel]
  (loop [rels          rels
         new-rel       new-rel
         new-rel-attrs (:attrs new-rel)
         cost          0.0
         acc           (transient [])]
    (if-some [rel (first rels)]
      (if (not-empty (qu/intersect-keys new-rel-attrs (:attrs rel)))
        (let [joined    (j/hash-join rel new-rel)
              join-cost (estimate-hash-join-cost
                          (relation-size rel)
                          (relation-size new-rel)
                          (relation-size joined)
                          (count (:attrs joined)))]
          (recur (next rels) joined (:attrs joined)
                 (+ cost (double join-cost)) acc))
        (recur (next rels) new-rel new-rel-attrs cost (conj! acc rel)))
      [(persistent! (conj! acc new-rel)) cost])))

(defn materialize-pattern-with-cost
  [context source pattern ^long probe-count]
  (let [rel              (qresolve/lookup-pattern
                           (assoc context :rels-bound-cache (volatile! {}))
                           source pattern)
        tuple-count      (relation-size rel)
        lookup-cost      (estimate-link-cost probe-count tuple-count)
        output-cost      (materialized-output-cost
                           tuple-count (count (:attrs rel)))
        [rels join-cost] (collapse-rels-with-cost (:rels context) rel)]
    {:context (assoc context :rels rels)
     :cost    (+ (double lookup-cost) (double output-cost) (double join-cost))
     :stage   {:pattern      pattern
               :probes       probe-count
               :lookup-rows  tuple-count
               :lookup-cost  lookup-cost
               :output-cost  output-cost
               :join-cost    join-cost}}))

(defn- projected-bound-lookup-cost
  ^double [source attr ^long probe-count ^long output-count]
  (if (= 1 probe-count)
    (double (estimate-link-cost probe-count output-count))
    (let [scan-count (long (db/-count source [nil attr nil]))
          multi-cost (+ (* (double probe-count)
                           (double c/magic-cost-link-probe))
                        (* (double output-count)
                           (double c/magic-cost-link-retrieval))
                        (* (+ (double probe-count) (double output-count))
                           (double c/magic-cost-hash-join)))
          full-cost  (+ (* (double scan-count)
                           (double c/magic-cost-init-scan-e))
                        (* (+ (double probe-count) (double scan-count))
                           (double c/magic-cost-hash-join)))]
      (min multi-cost full-cost))))

(defn projected-pattern-materialization-cost
  ^double [source attr ^long probe-count ^long output-count]
  (+ (projected-bound-lookup-cost
       source attr probe-count output-count)
     ;; At least the newly produced entity/value column must be allocated.
     (materialized-output-cost output-count 1)))

(defn cap-output-count
  ^long [^long count ^long cap]
  (min count (unchecked-inc cap)))

(defn truncate-estimate
  "Truncate a floating-point estimate and cap it at Long/MAX_VALUE."
  ^long [^double x]
  (if (>= x (double Long/MAX_VALUE)) Long/MAX_VALUE (long x)))

(defn estimate-round ^long [x]
  (truncate-estimate (Math/ceil (double x))))

(defn add-plan-cost
  "Add integral plan costs, capping positive overflow."
  (^long [^long x ^long y]
   (if (and (pos? y)
            (> x (- Long/MAX_VALUE y)))
     Long/MAX_VALUE
     (+ x y)))
  (^long [^long x ^long y ^long z]
   (add-plan-cost (add-plan-cost x y) z)))

(def verified-non-empty-size
  (inc (long c/init-exec-size-threshold)))

(defn over-count-cap
  ^long [^long cap]
  (if (= cap Long/MAX_VALUE) Long/MAX_VALUE (unchecked-inc cap)))

(defn capped-tuple-count-sum
  ^long [^List tuples count-tuple ^long cap]
  (loop [i     0
         total 0]
    (if (< i (.size tuples))
      (let [n (max 0 (long (count-tuple (.get tuples i))))]
        (if (< (- cap total) n)
          (over-count-cap cap)
          (recur (unchecked-inc-int i) (+ total n))))
      total)))

(defn count-only-output-cap
  ^long [^double remaining-budget ^long input-size]
  (let [probe-cost (* (double input-size)
                      (double c/magic-cost-link-probe))
        available  (- remaining-budget probe-cost)]
    (if-not (pos? available)
      0
      (long
        (min (double (dec Long/MAX_VALUE))
             (Math/floor
               (/ available (double c/magic-cost-link-retrieval))))))))

(defn access-variable-domain-estimates
  [step join-candidates ^long range-rows]
  (let [access-var (first (:cols step))]
    (reduce
      (fn [domains {:keys [entity-var rows]}]
        (let [rows (long rows)]
          ;; The access variable already has the source range as its domain.
          ;; A residual attribute count is selectivity evidence, not a smaller
          ;; replacement domain for that same variable.
          (if (and entity-var
                   (not= access-var entity-var)
                   (pos? rows)
                   (< rows Long/MAX_VALUE))
            (update domains entity-var
                    (fn [current]
                      (if current (min (long current) rows) rows)))
            domains)))
      (if access-var {access-var range-rows} {})
      join-candidates)))

(defn scaled-row-estimate
  ^long [^long input-size ^double ratio]
  (if (or (zero? input-size) (not (pos? ratio)))
    0
    (long
      (min (double Long/MAX_VALUE)
           (Math/ceil (* (double input-size) ratio))))))

(defn estimate-row-evaluation-cost
  ^long
  [^long input-size]
  (estimate-round
    (* (double input-size) (double c/magic-cost-pred))))

(defn n-costly-preds
  [attrs-v]
  (reduce
    (fn [^long c [_ {:keys [pred range-pred?]}]]
      (if (and pred
               (not range-pred?)) (inc c) c))
    0 attrs-v))

(defn final-plan-size ^long
  [plan-trace]
  (if-let [{:keys [steps size]} (last plan-trace)]
    (long (or size
              (some-> steps first :mcount)
              1))
    0))

(defn estimated-plan-size
  [{:keys [plan result-set]}]
  (if (= result-set #{})
    0
    (reduce
      (fn [size [_src components]]
        (let [component-size
              (reduce
                (fn [size plan-trace]
                  (let [n (final-plan-size plan-trace)]
                    (if (zero? (long size))
                      n
                      (estimate-round (* (double size) n)))))
                0 components)]
          (if (zero? (long size))
            component-size
            (estimate-round (* (double size) (long component-size))))))
      0 plan)))

(defn top-k-enforcer-cost
  [^long rows demand]
  (if (and (pos? rows)
           (seq (:ordering demand)))
    (let [required-count (long (or (:required-count demand) rows))
          required       (max 1 required-count)
          retained       (long (max 2 (min rows required)))]
      (* (double rows)
         (/ (Math/log (double retained)) (Math/log 2.0))))
    0.0))

(defn selective-anchor-cost
  ^double [^long fanout]
  (+ (double (estimate-link-cost 1 fanout))
     (materialized-output-cost fanout 1)))

(defn reset-cost-planning
  [context]
  (-> context
      (assoc :opt-clauses nil
             :late-clauses nil
             :optimizable-or-joins nil
             :graph nil
             :plan nil
             :result-set nil)
      (dissoc :optimizable-not-joins
              :deferred-base-samples
              :attribute-group-planning
              :datalevin.query-optimizer/selective-preplanned?)))

(defn conventional-access-cost
  [access-plans]
  (reduce
    +
    0.0
    (vals
      (reduce
        (fn [costs {:keys [expr estimate]}]
          (if-some [cost (:conventional-cost estimate)]
            (let [logical-key (or (:covered-originals expr)
                                  (:covers expr))]
              (update costs logical-key
                      (fn [previous]
                        (if (some? previous)
                          (min (double previous) (double cost))
                          (double cost)))))
            costs))
        {}
        access-plans))))

(defn estimated-fragment-join-cost
  [joins operators initial-size]
  (first
    (reduce
      (fn [[cost size] [join operator]]
        (let [join-size     (max 0 (long (or (get-in join [:estimate :rows])
                                             size)))
              operator-cost (case (:type operator)
                              :hash-join
                              (estimate-hash-join-cost size join-size)

                              :index-join
                              (estimate-link-cost size join-size)

                              0.0)]
          [(+ (double cost) (double operator-cost)) join-size]))
      [0.0 (max 0 (long initial-size))]
      (map vector joins operators))))

(defn recount-node
  [{:keys [bound free] :as node}]
  (let [clauses (concat (map-indexed (fn [i clause] [:bound i clause]) bound)
                        (map-indexed (fn [i clause] [:free i clause]) free))]
    (if-let [[k i clause]
             (when (seq clauses)
               (apply min-key (fn [[_ _ clause]]
                                (long (or (:count clause) Long/MAX_VALUE)))
                      clauses))]
      (assoc node :mpath [k i]
                  :mcount (long (or (:count clause) Long/MAX_VALUE)))
      (assoc node :mpath nil :mcount Long/MAX_VALUE))))

(defn count-init-follows
  [^DB db tuples attr index]
  (let [store      (.-store db)
        ^List rows (p/remove-end-scan tuples)]
    (if-let [degrees (when (instance? Store store)
                       (storage/long-key-batch-counts store attr rows index))]
      (areduce degrees i total 0 (+ total (aget degrees i)))
      (let [counts (rd/map #(av-size store attr (aget ^objects % index)) rows)]
        ;; A write transaction belongs to the calling thread.
        (if (and (instance? Store store)
                 (lmdb/writing? (.-lmdb ^Store store)))
          (reduce + 0 counts)
          (rd/fold + counts))))))

(defn- repeated-probes?
  "The sample cursor already shares adjacent probes. Prefer native grouping
  only when the first 32 rows show substantial nonadjacent reuse."
  [^List rows index]
  (let [seen (LongHashSet. 32)]
    (loop [i       0
           prev    0
           repeats 0]
      (cond
        (>= repeats 6) true
        (= i 32)       false
        :else
        (let [v (aget ^objects (.get rows i) index)]
          (when (instance? Long v)
            (let [k (long v)]
              (recur (inc i) k
                     (if (or (.add seen k) (= k prev))
                       repeats
                       (inc repeats))))))))))

(defn- count-init-follows-summary
  [^DB db ^List rows attr index]
  (let [store   (.-store db)
        n       (.size rows)
        local?  (instance? Store store)
        degrees (when (and local?
                           (storage/batch-count-size? n)
                           (repeated-probes? rows index))
                  (storage/long-key-batch-counts store attr rows index))]
    (or (when (and local?
                   (>= n 32)
                   (nil? degrees))
          (storage/long-key-fanout-summary store attr rows index))
        (loop [i    0
               hits 0
               sum  0.0]
          (if (< i n)
            (let [degree (if degrees
                           (aget degrees i)
                           (let [^objects row (.get rows i)]
                             (long (av-size store attr (aget row index)))))]
              (recur (u/long-inc i) (if (pos? degree) (inc hits) hits)
                     (+ sum degree)))
            {:n n :sum sum :hits hits})))))

(defn sampled-link-ratio
  "Floor the observed mean by the one-sided 95% Wilson upper match rate
  times the attribute-wide mean degree of a matching key."
  ^double [^long n ^long hits ^double mean ^double matching-degree]
  (let [p     (/ (double hits) n)
        z     1.645
        q     (/ (* z z) n)
        upper (/ (+ p (* 0.5 q)
                    (* z (Math/sqrt (/ (+ (* p (- 1.0 p)) (* 0.25 q)) n))))
                 (+ 1.0 q))]
    (max mean (* upper matching-degree))))

(defn- stable-fanout?
  [n population sum bound floor]
  ;; Two-sided Hoeffding–Serfling interval, sharing 5% error across
  ;; the interim looks. Compare the guarded estimate at 10% tolerance.
  (let [n          (long n)
        population (long population)
        bound      (double bound)
        floor      (double floor)
        mean       (/ (double sum) n)
        radius     (* bound
                      (Math/sqrt (/ (* (- 1.0 (/ (double (dec n)) population))
                                       (if (> population 128) (Math/log 80.0)
                                         (Math/log 40.0)))
                                    (* 2.0 n))))
        ratio      (max floor mean)]
    (and (>= (max floor (- mean radius)) (* 0.90 ratio))
         (<= (max floor (min bound (+ mean radius))) (* 1.10 ratio)))))

(defn- bounded-fanout-summary
  [^DB db ^List rows attr index bound floor]
  (let [store       (.-store db)
        bound       (long bound)
        size        (.size rows)
        last-look   (if (> size 128) 128 32)
        seen        (BitSet. size)
        ;; Separate the target draws from the seeded source-row sampler.
        ^Random rng (if-some [seed u/*reservoir-sampling-seed*]
                      (Random. (bit-xor (long seed) 0x67cf529d))
                      (ThreadLocalRandom/current))]
    (loop [n   0
           sum 0.0]
      (let [rank         (loop [i (.nextInt rng size)]
                           (if (.get seen i) (recur (.nextInt rng size)) i))
            ^objects row (.get rows rank)
            d            (long (av-size store attr (aget row index)))
            count'       (inc n)
            total        (+ sum d)]
        (.set seen rank)
        (cond
          (and (<= d bound)
               (or (= count' 32) (= count' 128))
               (stable-fanout? count' size total bound floor))
          {:n count' :sum total}

          ;; Finish in source order after the last look or a contradicted bound.
          (or (> d bound) (= count' last-look))
          (loop [i   (.nextClearBit seen 0)
                 sum total]
            (if (< i size)
              (let [^objects t (.get rows i)]
                (recur (.nextClearBit seen (inc i))
                       (+ sum (double (av-size store attr (aget t index))))))
              {:n size :sum sum}))

          :else (recur count' total))))))

(defn- sampled-fanout-summary
  [^DB db ^List rows attr index floor]
  (cond
    (nil? floor) (count-init-follows-summary db rows attr index)

    ;; For a unique AV, every possible mean is already at or below the floor.
    (and (>= (double floor) 1.0)
         (:db/unique ((db/-schema db) attr)))
    {:n 0 :sum 0.0}

    :else
    (let [snapshot (db/runtime-opt db :sample-fanout-bounds)
          bound    (get (:attributes snapshot) attr)
          store    (.-store db)]
      (if (and (integer? bound)
               (<= 0 bound 4)
               (or (<= (long bound) (double floor)) (> (.size rows) 32))
               (= (:max-tx snapshot) (.-max-tx db))
               (instance? Store store)
               (not (db/pending-tx-cache? db))
               (not (lmdb/writing? (.-lmdb ^Store store))))
        (let [kv (.-lmdb ^Store store)]
          ;; A retained DB can share a live index with a newer DB. Read the
          ;; durable revision and the degree lookups in one native snapshot.
          (cd/with-snapshot kv
            (cond
              (not= (.-max-tx db) (storage/transaction-max-tx kv))
              (count-init-follows-summary db rows attr index)
              (<= (long bound) (double floor)) {:n 0 :sum 0.0}
              :else (bounded-fanout-summary db rows attr index bound floor))))
        (count-init-follows-summary db rows attr index)))))

(defn count-init-follows-summary-cached
  "Cache fanout probes by sample identity. Ordinary samples also report the
  number of matching keys. The bounded shortcut is certified for the
  guarded ratio and omits hits so its caller retains that guard."
  ([db cache tuples attr index]
   (count-init-follows-summary-cached db cache tuples attr index nil))
  ([^DB db ^IdentityHashMap cache tuples attr index floor]
   (let [^HashMap entries (or (.get cache tuples)
                              (let [m (HashMap.)]
                                (.put cache tuples m)
                                m))
         k                [::link-follow-summary attr index floor]]
     (or (.get entries k)
         (let [summary (sampled-fanout-summary
                         db (p/remove-end-scan tuples) attr index floor)]
           (.put entries k summary)
           summary)))))

(defn count-or-join-follows
  "Count the linked output of an or-join sample."
  [db sources rules ^IdentityHashMap build-cache tuples
   {:keys [clause bound-var free-vars tgt-attr]} bound-idx]
  (qresolve/or-join-count-built
    db tuples bound-idx tgt-attr
    (qresolve/or-join-build-cached build-cache sources rules tuples clause
                                   bound-var bound-idx free-vars)))

(defn estimate-link-cost
  [^long outer-size ^long result-size]
  (estimate-round
    (+ (* outer-size ^double c/magic-cost-link-probe)
       (* result-size ^double c/magic-cost-link-retrieval))))

(defn estimate-hash-join-cost
  "Price a hash join by its dominating input or output work. The legacy input
  coefficient is a monolithic operator estimate, so adding ordinary output
  work would double count it. A many-to-many join can emit enough tuples that
  allocation and column copies dominate that estimate, however."
  ([^long left-size ^long right-size]
   (estimate-round (* ^double c/magic-cost-hash-join
                      (+ (double left-size) right-size))))
  ([^long left-size ^long right-size ^long result-size ^long output-width]
   (let [input-cost  (* ^double c/magic-cost-hash-join
                        (+ (double left-size) right-size))
         output-cost (* result-size
                        (+ ^double c/magic-cost-hash-join-output-tuple
                           (* ^double c/magic-cost-hash-join-output-cell
                              output-width)))]
     (estimate-round
       (max input-cost output-cost)))))

(defn incoming-link-counts
  [nodes]
  (persistent!
    (reduce-kv
      (fn [counts _ {:keys [links]}]
        (reduce (fn [counts {:keys [tgt]}]
                  (assoc! counts tgt
                          (inc (long (get counts tgt 0)))))
                counts links))
      (transient {}) nodes)))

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
   [clojure.walk :as w]
   [datalevin.constants :as c]
   [datalevin.join :as j]
   [datalevin.parser :as dp]
   [datalevin.query.optimizer.degree :as degree]
   [datalevin.query.optimizer.lookup :as lookup]
   [datalevin.query.optimizer.pricing :as pricing]
   [datalevin.query.optimizer.producer-trace :as trace]
   [datalevin.query.resolve :as qresolve]
   [datalevin.query-util :as qu])
  (:import
   [java.util List]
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
          (when trace/*trial*
            (trace/charge! (+ (relation-size rel) (relation-size new-rel))
                           (relation-size joined)))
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
    (when trace/*trial*
      (trace/charge! tuple-count tuple-count))
    {:context (assoc context :rels rels)
     :cost    (+ (double lookup-cost) (double output-cost) (double join-cost))
     :stage   {:pattern      pattern
               :probes       probe-count
               :lookup-rows  tuple-count
               :lookup-cost  lookup-cost
               :output-cost  output-cost
               :join-cost    join-cost}}))

(defn bound-scan-cost
  "Price the scan once when comparing several probe output estimates."
  ^double [source attr ^long probes]
  (if-some [n (when (not= 1 probes)
                (lookup/scan-size source [nil attr nil] probes))]
    (lookup/scan-cost probes (long n))
    Double/POSITIVE_INFINITY))

(defn projected-pattern-materialization-cost
  (^double [source attr ^long probes ^long rows]
   (projected-pattern-materialization-cost
     (bound-scan-cost source attr probes) probes rows))
  (^double [^double scan-cost ^long probes ^long rows]
   (+ (if (= 1 probes)
        (double (estimate-link-cost probes rows))
        (min scan-cost (lookup/probe-cost probes rows)))
      ;; At least the newly produced entity/value column must be allocated.
      (materialized-output-cost rows 1))))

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
    (fn [^long c [_ {:keys [pred range-pred? comparison-range?]}]]
      (if (and pred
               (not comparison-range?)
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

(defn group-completion
  "Charge one group key per unordered witness, then sort the groups.
  A filter that can reorder batches must budget for ordinary replay."
  [^long rows {:keys [consumer estimated-groups reorder?]} ordered?]
  (let [runs?  (and ordered?
                    (not reorder?))
        groups (min rows (long (or estimated-groups rows)))]
    {:grouping (if runs?
                 0.0
                 (* (double rows) (double c/magic-cost-hash-join-output-cell)))
     :enforcer (if (and runs?
                        (= [(:key-column consumer) :asc] (:ordering consumer)))
                 0.0
                 (double (top-k-enforcer-cost groups consumer)))}))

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
  "Charge each logical function call once, independent of how many paths
  implement it or how cheaply they can execute a prefix."
  [expressions]
  (reduce + 0.0
          (vals (into {}
                      (keep (fn [{:keys [covered-originals covers
                                         conventional-cost]}]
                              (when conventional-cost
                                [(or covered-originals covers)
                                 conventional-cost])))
                      expressions))))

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

(defn count-init-follows [db tuples attr index]
  (degree/total db tuples attr index nil))

(defn count-init-follows-summary-cached
  ([db cache tuples attr index]
   (degree/summary-cached db cache tuples attr index nil nil))
  ([db cache tuples attr index floor]
   (degree/summary-cached db cache tuples attr index floor nil)))

(defn sampled-match-upper
  "One-sided 95% Wilson upper match rate for a nonempty sample."
  ^double [^long n ^long hits]
  (let [p (/ (double hits) n)
        z 1.645
        q (/ (* z z) n)]
    (/ (+ p (* 0.5 q)
          (* z (Math/sqrt (/ (+ (* p (- 1.0 p)) (* 0.25 q)) n))))
       (+ 1.0 q))))

(defn sampled-link-ratio
  "Floor the observed mean by the one-sided 95% Wilson upper match rate
  times the attribute-wide mean degree of a matching key."
  ^double [^long n ^long hits ^double mean ^double matching-degree]
  (max mean (* (sampled-match-upper n hits) matching-degree)))

(defn estimate-link-cost
  [^long outer-size ^long result-size]
  (estimate-round
    (+ (pricing/setup)
       (* outer-size ^double c/magic-cost-link-probe)
       (* result-size ^double c/magic-cost-link-retrieval))))

(defn posting-limit
  "Unbatched pipelines only support ordinary EAV lookups."
  ^long []
  (if (pos? (long c/query-pipe-batch-size))
    (long c/posting-membership-limit)
    0))

(defn- posting-work
  ^long [^long keys ^long entries ^long rows]
  (add-plan-cost
    (estimate-link-cost keys entries)
    (estimate-round
      (+ (* entries (double c/magic-cost-init-scan-e))
         (* rows (double c/magic-cost-link-probe))))))

(defn posting-filter-cost
  "Pay once to read the postings and build a set, then probe it per row."
  ^long [{:keys [values entries]} ^long rows]
  (posting-work (count values) entries rows))

(defn bound-posting-filter
  "Keep the largest build that still beats the alternative on this prefix.
  Search only for a selected filter, using the same rounded costs as DEO."
  [access ^long rows ^double lookup-cost]
  (let [keys  (count (:values access))
        limit (posting-limit)
        bound (loop [lo 0
                     hi limit]
                (if (< lo hi)
                  (let [mid (- hi (quot (- hi lo) 2))]
                    (if (< (double (posting-work keys mid rows)) lookup-cost)
                      (recur mid hi)
                      (recur lo (dec mid))))
                  lo))]
    (assoc access :max-entries bound)))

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

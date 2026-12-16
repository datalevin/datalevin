;;
;; Copyright (c) Huahai Yang. All rights reserved.
;; The use and distribution terms for this software are covered by the
;; Eclipse Public License 2.0 (https://opensource.org/license/epl-2-0)
;; which can be found in the file LICENSE at the root of this distribution.
;; By using this software in any fashion, you are agreeing to be bound by
;; the terms of this license.
;; You must not remove this notice, or any other, from this software.
;;
(ns ^:no-doc datalevin.query.optimizer.plan-build.join
  "Price and construct indexed, hash, semi, and or-join plan extensions."
  (:require
   [datalevin.constants :as c]
   [datalevin.db :as db]
   [datalevin.query.optimizer.estimates
    :refer [add-plan-cost count-init-follows count-init-follows-summary-cached
            count-or-join-follows sampled-link-ratio
            estimate-hash-join-cost estimate-link-cost
            estimate-round truncate-estimate]]
   [datalevin.query.optimizer.evidence :as evidence]
   [datalevin.query.optimizer.plan-build.scan
    :refer [col-var col-attr merge-cost-layout
            prepared-merge-scan-cost merge-scan-step]]
   [datalevin.query.optimizer.plan-cost
    :refer [estimate-scan-v-cost estimate-scan-v-size]]
   [datalevin.query.optimizer.predicate-probe :as predicate-probe]
   [datalevin.query.optimizer.range :as qr]
   [datalevin.query.plan :as qplan :refer [find-index]]
   [datalevin.util :as u])
  (:import
   [java.util HashMap HashSet IdentityHashMap List]
   [java.util.concurrent ConcurrentHashMap]))

(defn index-by-link
  [cols link-e link]
  (case (:type link)
    :ref     (or (find-index (:tgt link) cols)
                 (find-index (:attr link) cols))
    :_ref    (find-index link-e cols)
    :val-eq  (or (find-index (:var link) cols)
                 (find-index ((:attrs link) link-e) cols))
    ;; For or-join, return index where tgt will be after step adds free-vars
    ;; and tgt
    :or-join (+ (count cols) (count (:free-vars link)))))

(defn- enrich-cols
  [cols index attr]
  (let [pa (cols index)]
    (mapv (fn [e] (if (and (= e pa)
                           (set? e)) (conj e attr) e)) cols)))

(defn join-output-width
  "Count merge-join-cols' output without constructing merged column sets."
  [input-cols target-cols]
  (let [^HashSet input-vars (HashSet.)]
    (doseq [col input-cols] (.add input-vars (col-var col)))
    (reduce (fn [^long n col]
              (if (.contains input-vars (col-var col)) n (inc n)))
            (long (count input-cols)) target-cols)))

(defn- value-columns
  [base]
  (into [] (keep (fn [col]
                   (when-let [a (col-attr col)]
                     (when-let [v (col-var col)] [v a]))))
        (:cols (peek (:steps base)))))

(defn- dimension-range-keys
  "A ranged dimension can filter several referencing facts. Its own scan
  must supply no join keys other than the dimension entity itself."
  [base nodes]
  (let [[init merge] (:steps base)
        links        (:links (get nodes (first (:vars init))))]
    (when (and (seq links)
               (every? #(= :_ref (:type %)) links)
               (:mcount init)
               (seq (:range init))
               (nil? (:pred init))
               (not (:know-e? init))
               (every? #(not (:pred (second %))) (:attrs-v merge)))
      (let [rows (or (:result init) (:sample init))]
        (when (seq rows) rows)))))

(defn prepare-join-targets
  "Describe each base scan once for repeated use during join enumeration."
  ([bases] (prepare-join-targets bases nil))
  ([bases nodes]
   (update-vals bases
                (fn [base]
                  (let [layout (assoc base ::merge-layout
                                      (merge-cost-layout (:steps base))
                                           ::value-columns
                                      (value-columns base))]
                    (if-let [rows (dimension-range-keys base nodes)]
                      (assoc layout ::filtered-keys rows)
                      layout))))))

(defn multi-key-result-size
  "Estimate selectivity contributed by additional equality keys.
  Full independence is too aggressive for graph data, so each extra key
  contributes the square root of its observed value-domain cardinality."
  [db link-e link prev-plan new-base-plan result-size]
  (let [result-size (long result-size)
        in-cols     (:cols (peek (:steps prev-plan)))
        primary-var (case (:type link)
                      :val-eq (:var link)
                      :_ref   link-e
                      :ref    (:tgt link)
                      nil)
        columns     (or (::value-columns new-base-plan)
                        (value-columns new-base-plan))
        ;; With several target columns, index the input once instead of
        ;; resolving its column variables separately for each equality.
        input-vars  (when (< 1 (count columns))
                      (into #{} (map col-var) in-cols))
        divisor
        (double
          (reduce
            (fn [^double d [v a]]
              (if (and (not= v primary-var)
                       (if input-vars
                         (contains? input-vars v)
                         (some #(= v (col-var %)) in-cols)))
                (* d (Math/sqrt (double (max 1 (long (db/-cardinality db a))))))
                d))
            1.0 columns))]
    (if (> divisor 1.0)
      (max 1 (estimate-round (/ (double result-size) divisor)))
      result-size)))

(defn merge-join-cols
  "Merge input and target cols for hash join output, preserving input order.
   Returns [merged-cols new-vars]."
  [in-cols tgt-cols]
  (let [^HashMap tgt-map    (HashMap.)
        ^HashSet in-var-set (HashSet.)]
    (doseq [col tgt-cols]
      (.put tgt-map (col-var col) col))
    (let [merged-in
          (mapv
            (fn [col]
              (let [v (col-var col)]
                (.add in-var-set v)
                (if (.containsKey tgt-map v)
                  (let [tcol (.get tgt-map v)]
                    (cond
                      (set? col)  (if (set? tcol) (into col tcol) col)
                      (set? tcol) tcol
                      :else       v))
                  col)))
            in-cols)
          [new-cols new-vars]
          (loop [i        0
                 new-cols (transient [])
                 new-vars (transient #{})]
            (if (< i (count tgt-cols))
              (let [col (nth tgt-cols i)
                    v   (col-var col)]
                (if (.contains in-var-set v)
                  (recur (u/long-inc i) new-cols new-vars)
                  (recur (u/long-inc i) (conj! new-cols col)
                         (conj! new-vars v))))
              [(persistent! new-cols) (persistent! new-vars)]))]
      [(into merged-in new-cols) new-vars])))

(defn- link-step
  [type last-step index attr tgt new-key]
  (let [in      (:out last-step)
        out     (if (set? in) (set new-key) new-key)
        lcols   (:cols last-step)
        lstrata (:strata last-step)
        lseen   (:seen-or-joins last-step)
        fidx    (find-index tgt lcols)
        cols    (cond-> (enrich-cols lcols index attr)
                  (nil? fidx) (conj tgt))
        step    (qplan/->LinkStep type index attr tgt fidx in out cols
                                  (conj lstrata #{tgt}) lseen)
        tgt-idx (find-index tgt cols)
        step    (cond-> step
                  (and (#{:_ref :val-eq} type)
                       (some? tgt-idx))
                  (assoc :eav-provenance {tgt-idx {attr index}}))]
    [step
     (or fidx (dec (count cols)))]))

(defn- identity-link-step
  [last-step new-key]
  (let [in  (:out last-step)
        out (if (set? in) (set new-key) new-key)]
    (qplan/->IdentityStep in out (:cols last-step) (:strata last-step)
                      (:seen-or-joins last-step))))

(defn- rev-ref-plan
  [db last-step index {:keys [type attr tgt]} new-key new-steps]
  (let [[step n-index] (link-step type last-step index attr tgt new-key)]
    (if (<= (count new-steps) 1)
      [step]
      [step (merge-scan-step db step n-index new-key new-steps)])))

(defn- val-eq-plan
  [db last-step index {:keys [type attrs tgt]} new-key new-steps]
  (let [attr           (attrs tgt)
        [step n-index] (link-step type last-step index attr tgt new-key)]
    (if (<= (count new-steps) 1)
      [step]
      [step (merge-scan-step db step n-index new-key new-steps)])))

(defn hash-join-plan
  [_db {:keys [steps cost size]} link-e link new-key
   new-base-plan result-size]
  (let [last-step       (peek steps)
        in              (:out last-step)
        out             (if (set? in) (set new-key) new-key)
        lcols           (:cols last-step)
        lstrata         (:strata last-step)
        lseen           (:seen-or-joins last-step)
        tgt-steps       (:steps new-base-plan)
        in-size         (or size 0)
        tgt-size        (or (:size new-base-plan) 0)
        tgt-cols        (:cols (peek tgt-steps))
        [cols new-vars] (merge-join-cols lcols tgt-cols)
        step            (qplan/->HashJoinStep link link-e in out lcols cols
                                           (conj lstrata new-vars) lseen
                                           tgt-steps in-size tgt-size)
        base-cost       (or (:cost new-base-plan) 0)
        join-cost       (estimate-hash-join-cost
                          in-size tgt-size result-size (count cols))]
    (qplan/->Plan [step]
               (add-plan-cost cost base-cost join-cost)
               result-size
               (- ^long (find-index link-e (:strata last-step))))))

(defn semi-join-required-vars
  "For a single incoming link to a leaf, return the target variables that
  must already be present. An empty vector admits every prefix."
  [nodes incoming-counts required-vars source target base]
  (let [links (:links (nodes target))]
    (when (and base
               (= 1 (count links))
               (= source (:tgt (get links 0)))
               (= 1 (long (get incoming-counts target 0))))
      (into [] (comp (map col-var) (filter required-vars))
            (:cols (peek (:steps base)))))))

(defn prefix-supplies-vars? [input-cols variables]
  (every? (fn [v] (some #(= v (col-var %)) input-cols)) variables))

(defn semi-join-eligible?
  [nodes incoming-link-counts required-vars prev-plan link-e new-e link
   new-base-plan]
  (when (#{:ref :_ref :val-eq} (:type link))
    (when-some [vars (semi-join-required-vars
                       nodes incoming-link-counts required-vars
                       link-e new-e new-base-plan)]
      (prefix-supplies-vars? (:cols (peek (:steps prev-plan))) vars))))

(defn- or-join-plan*
  [db sources rules last-step
   {:keys [clause bound-var free-vars tgt tgt-attr]} new-key new-base]
  (let [in        (:out last-step)
        out       (if (set? in) (set new-key) new-key)
        lcols     (:cols last-step)
        lstrata   (:strata last-step)
        lseen     (:seen-or-joins last-step)
        bound-idx (find-index bound-var lcols)
        or-cols   (-> lcols (into free-vars) (conj tgt))
        or-seen   (conj lseen clause)
        or-step   (qplan/->OrJoinStep clause
                                   bound-var
                                   bound-idx
                                   free-vars
                                   tgt
                                   tgt-attr
                                   sources
                                   rules
                                   in out or-cols
                                   (conj lstrata #{tgt})
                                   or-seen)
        tgt-idx   (dec (count or-cols))
        free-idx  (find-index (first free-vars) or-cols)
        or-step   (cond-> or-step
                    (some? free-idx)
                    (assoc :eav-provenance
                           {tgt-idx {tgt-attr free-idx}}))]
    (if new-base
      (let [new-steps (:steps new-base)]
        [or-step (merge-scan-step db or-step tgt-idx new-key new-steps)])
      [or-step])))

(defn- append-key-sources [sources step]
  ;; Tuple positions are append-only. A later join can add an equivalent
  ;; attribute to an existing column without changing who supplied its keys.
  (let [cols  (:cols step)
        kind  (qplan/step-type step)
        owner (case kind
                :init  (first (:vars step))
                :merge (col-var (nth cols (:index step)))
                nil)]
    (reduce
      (fn [out i]
        (conj out
              (case kind
                :init  (when owner
                         (if (zero? (long i))
                           [:entity owner]
                           [:value owner (:attr step)]))
                :merge (when owner
                         (when-let [attr (col-attr (nth cols i))]
                           [:value owner attr]))
                :link  (when (and (:var step)
                                  (:attr step))
                         [:reverse (:var step) (:attr step)])
                nil)))
      sources (range (count sources) (count cols)))))

(defn- key-sources
  [plan]
  (or (::key-sources plan)
      (reduce append-key-sources [] (:steps plan))))

(defn inherit-key-sources
  "Carry the producer of each existing tuple slot into the next plan stage."
  [previous candidate]
  (assoc candidate ::key-sources
         (reduce
           append-key-sources
           (key-sources previous) (:steps candidate))))

(defrecord ^:private RatioEvidence [exact guarded])

(defn- record-ratio!
  "Keep the observed fanout of a directional edge for each producer. A
  producer without its own observation falls back to the most conservative
  one recorded, so the estimate does not depend on the order in which
  prefixes were costed."
  [^ConcurrentHashMap ratios k plan index ratio guarded]
  (let [source (get (key-sources plan) index)
        old    (.get ratios k)
        old    (when (instance? RatioEvidence old) old)]
    (.put ratios k
          (->RatioEvidence (assoc (:exact old) source ratio)
                           (assoc (:guarded old) source
                                  (or guarded ratio))))))

(defn- reusable-link-ratio
  [entry plan index]
  (if (instance? RatioEvidence entry)
    (let [producer                (get (key-sources plan) index)
          {:keys [exact guarded]} entry]
      (if (contains? exact producer)
        (get exact producer)
        (apply max (vals guarded))))
    entry))

(defn- link-ratio-key
  [link-e {:keys [type attr attrs tgt]}]
  (case type
    :val-eq [type (attrs link-e) (attrs tgt)]
    :_ref   [type attr]
    [type attr]))

(def ^:private ^:const min-dimension-hits 4)

(defn- estimate-link-size
  [db link-e {:keys [type attr attrs tgt var]} ^ConcurrentHashMap ratios
   ^IdentityHashMap build-cache prev-size prev-plan index]
  (let [prev-steps              (:steps prev-plan)
        attr                    (or attr (attrs tgt))
        ratio-key               (link-ratio-key link-e {:type  type
                                                        :attr  attr
                                                        :var   var
                                                        :attrs attrs
                                                        :tgt   tgt})
        {:keys [result sample]} (peek prev-steps)
        ^long ssize             (if sample (.size ^List sample) 0)
        ^long rsize             (if result (.size ^List result) 0)]
    (estimate-round
      (cond
        (< 0 ssize)
        (let [matching-degree (double (db/-default-ratio db attr))
              floor           (max matching-degree (double c/magic-link-ratio))
              {:keys [^long n ^double sum hits]}
              (count-init-follows-summary-cached
                db build-cache sample attr index floor)
              mean            (if (pos? n) (/ sum (double n)) 0.0)
              guarded         (max floor mean)
              ratio
              (if (and (some? hits)
                       (pos? n))
                (sampled-link-ratio n hits mean matching-degree)
                guarded)]
          (record-ratio! ratios ratio-key prev-plan index ratio
                         (when (< ratio guarded) guarded))
          ;; This lookup starts with the sampled dimension itself. Use its
          ;; observed match rate, retaining the degree guard for skew among
          ;; matching keys. Later producers still use the guarded evidence.
          (* (double prev-size)
             (if (and (::filtered-keys prev-plan)
                      (= :_ref type)
                      (zero? (long index))
                      hits
                      (>= (long hits) min-dimension-hits))
               (max mean (* (/ (double hits) n) matching-degree))
               ratio)))

        (< 0 rsize)
        (let [^long size (count-init-follows db result attr index)
              ratio      (/ size rsize)]
          (record-ratio! ratios ratio-key prev-plan index ratio nil)
          size)

        :else
        (if-some [entry (.get ratios ratio-key)]
          (* ^long prev-size
             (double (reusable-link-ratio entry prev-plan index)))
          (let [ratio (db/-default-ratio db attr)]
            (.put ratios ratio-key ratio)
            (* ^long prev-size ^double ratio)))))))

(defn- estimate-or-join-size
  [db sources rules ^ConcurrentHashMap ratios
   ^IdentityHashMap build-cache prev-plan link]
  (let [prev-size               (:size prev-plan)
        prev-steps              (:steps prev-plan)
        last-step               (peek prev-steps)
        bound-idx               (find-index (:bound-var link) (:cols last-step))
        ratio-key               [:or-join (:bound-var link) (:tgt link)
                                 (:tgt-attr link) (:clause link)]

        {:keys [result sample]} last-step
        ^long ssize             (if sample (.size ^List sample) 0)
        ^long rsize             (if result (.size ^List result) 0)]
    (estimate-round
      (cond
        (< 0 ssize)
        (let [^long size (count-or-join-follows db sources rules build-cache
                                                sample link bound-idx)
              ratio      (max (double (/ size ssize))
                              ^double c/magic-or-join-ratio)]
          (record-ratio! ratios ratio-key prev-plan bound-idx ratio nil)
          (* ^long prev-size ratio))

        (< 0 rsize)
        (let [^long size (count-or-join-follows db sources rules build-cache
                                                result link bound-idx)
              ratio      (/ size rsize)]
          (record-ratio! ratios ratio-key prev-plan bound-idx ratio nil)
          size)

        :else
        (if-some [entry (.get ratios ratio-key)]
          (* ^long prev-size
             (double (reusable-link-ratio entry prev-plan bound-idx)))
          (do (.put ratios ratio-key c/magic-or-join-ratio)
              (* ^long prev-size ^double c/magic-or-join-ratio)))))))

(defn- covered-reference-fraction
  "Estimate the fraction of source postings pointing into a target range.
  A complete target enumeration gives the posting total directly. Scale a
  sample by its range population only when several sampled keys have hits."
  [db build-cache attr init rows]
  (let [schema (db/-schema db)]
    (if (or (:db/noindex (schema attr))
            (= :db.cardinality/many (:db/cardinality (schema (:attr init)))))
      1.0
      (let [total (long (db/-count db [nil attr nil]))
            {:keys [n sum hits]}
            (count-init-follows-summary-cached db build-cache rows attr 0)]
        (cond
          (zero? total)  1.0
          (:result init) (min 1.0 (/ (double sum) total))
          (>= (long hits) min-dimension-hits)
          (min 1.0 (* (/ (double sum) (long n)) (/ (double (:mcount init))
                                                   total)))
          :else          1.0)))))

(defn- source-posting-prefix?
  "The source rows come from its base scan or one reverse lookup from the
  root. Later joins can multiply the same source row and bias its key mix."
  [prev-plan source]
  (when-let [step (first (:steps prev-plan))]
    (case (qplan/step-type step)
      :init (= source (first (:vars step)))
      :link (and (= :_ref (:type step))
                 (= source (:var step))
                 (= 1 (count (:in step))))
      false)))

(defn- sampled-singleton-reference
  "Price a forward check from the filtered root's own sampled foreign keys.
  The target scan must have produced its complete, single-entity domain."
  [prev-plan target index]
  (when (and (:value-scan-keys (first (:steps prev-plan)))
             (= 1 (count target))
             (some? index))
    (let [^List rows   (:sample (peek (:steps prev-plan)))
          ^List domain (:result (first target))]
      (when (and rows
                 (<= 16 (.size rows))
                 domain
                 (= 1 (.size domain)))
        (let [key  (aget ^objects (.get domain 0) 0)
              hits (reduce
                     (fn [^long hits row]
                       (if (= key (aget ^objects row (int index)))
                         (inc hits)
                         hits))
                     0 rows)]
          (sampled-link-ratio (.size rows) hits 0.0 1.0))))))

(defn- reference-filter-size
  [db source link ^ConcurrentHashMap ratios build-cache base prev-plan]
  (let [steps (:steps base)
        size  (estimate-scan-v-size (:size prev-plan) steps)
        rows  (::filtered-keys base)]
    (if (and rows
             (source-posting-prefix? prev-plan source))
      (let [attr     (:attr link)
            k        [::reference-filter attr (:tgt link)]
            fraction (or (.get ratios k)
                         (let [f (covered-reference-fraction
                                   db build-cache attr (first steps) rows)]
                           (.put ratios k f)
                           f))]
        ;; The fraction prices the initial restriction. Scalar lookups later
        ;; in the target still contribute their own measured yield.
        (if (pos? (long size))
          (max 1 (estimate-round (* (double size) (double fraction))))
          size))
      size)))

(defn- reverse-range-size
  [db dimension link ^ConcurrentHashMap ratios build-cache prev-plan index fact
   size]
  (let [root (first (:steps prev-plan))
        init (first (:steps fact))]
    (if (and (:range root)
             (:range init)
             (= :_ref (:type link))
             (= 0 index)
             (= :init (qplan/step-type root))
             (qplan/projected-init-key init)
             (let [props (get (db/-schema db) (:attr init))]
               (and (not= :db.cardinality/many (:db/cardinality props))
                    (qr/numeric-interval? (:db/valueType props)
                                          (:range init)))))
      ;; The postings cost their full fanout to read. Price the surviving
      ;; rows from the opposite orientation when we have key-coverage data.
      (if (::filtered-keys prev-plan)
        (min (long size)
             (long (reference-filter-size
                     db (:tgt link) (assoc link :tgt dimension)
                     ratios build-cache prev-plan fact)))
        ;; Without coverage evidence, use the range's share of the fact
        ;; column. This assumes the range is independent of the reference.
        (let [attr (:attr init)
              k    [::range-fraction attr (:range init)]
              frac (or (.get ratios k)
                       (let [total (max 1 (long (db/-count db [nil attr nil])))
                             f     (min 1.0 (/ (double (:mcount init)) total))]
                         (.put ratios k f)
                         f))]
          (estimate-round (* (double size) (double frac)))))
      size)))

(defn- primary-join-size
  [db sources rules link-e link ratios build-cache prev-plan index
   new-base-plan predicted]
  (let [prev-size (:size prev-plan)
        steps     (:steps new-base-plan)]
    (case (:type link)
      :ref
      (or predicted
          [nil (if-let [fraction (sampled-singleton-reference
                                   prev-plan steps index)]
                 (max 1 (estimate-round (* (double prev-size)
                                           (double fraction))))
                 (reference-filter-size
                   db link-e link ratios build-cache new-base-plan prev-plan))])

      :or-join
      (let [n (estimate-or-join-size
                db sources rules ratios build-cache prev-plan link)]
        [n n])

      ;; Reverse references and value equality pay for all visited entries.
      (let [visits (or (first predicted)
                       (estimate-link-size db link-e link ratios build-cache
                                           prev-size prev-plan index))
            floors (when (= :_ref (:type link))
                     (:fanout-count-floors prev-plan))
            visits (if floors
                     (max (long visits) (long (get floors (:attr link) 0)))
                     visits)]
        [visits (or (second predicted)
                    (reverse-range-size
                      db link-e link ratios build-cache prev-plan
                      index new-base-plan
                      (estimate-scan-v-size visits steps)))]))))

(defn estimate-join-size
  [db sources rules link-e link ratios build-cache prev-plan index
   new-base-plan]
  (let [predicted (evidence/join-sizes db link-e link (:size prev-plan)
                                       (:size new-base-plan))
        [visits rows :as primary]
        (primary-join-size db sources rules link-e link ratios build-cache
                           prev-plan index new-base-plan predicted)]
    (when (and evidence/*trace*
               (nil? predicted))
      (evidence/trace-native-join!
        db link-e link (:size prev-plan) (:size new-base-plan) primary))
    (case (:type link)
      (:ref :or-join) primary
      [visits (multi-key-result-size
                db link-e link prev-plan new-base-plan rows)])))

(defn- estimate-e-plan-cost
  [prev-size e-size cur-steps]
  (let [step1 (first cur-steps)]
    (if (= 1 (count cur-steps))
      (case (qplan/step-type step1)
        :identity 0
        :merge    (truncate-estimate (estimate-scan-v-cost step1 prev-size))
        (estimate-link-cost prev-size e-size))
      (add-plan-cost
        (estimate-link-cost prev-size e-size)
        (truncate-estimate (estimate-scan-v-cost (peek cur-steps) e-size))))))

(defn e-plan
  [db {:keys [steps cost size]} index link-e link new-key new-base-plan e-size
   result-size]
  (let [new-steps (:steps new-base-plan)
        last-step (peek steps)
        cur-steps
        (case (:type link)
          :ref    (if (seq new-steps)
                    [(merge-scan-step db last-step index new-key new-steps)]
                    [(identity-link-step last-step new-key)])
          :_ref   (rev-ref-plan db last-step index link new-key new-steps)
          :val-eq (val-eq-plan db last-step index link new-key new-steps))]
    (qplan/->Plan cur-steps
               (add-plan-cost cost
                              (estimate-e-plan-cost size e-size cur-steps))
               result-size
               (- ^long (find-index link-e (:strata last-step))))))

(defn indexed-join-cost
  "Price the indexed extension before allocating its link and merge steps."
  [prev-plan link new-base-plan e-size]
  (let [steps      (:steps new-base-plan)
        layout     (or (::merge-layout new-base-plan)
                       (when (seq steps) (merge-cost-layout steps)))
        input-cols (:cols (peek (:steps prev-plan)))
        size       (:size prev-plan)
        work
        (if (= :ref (:type link))
          (if (seq steps)
            (truncate-estimate
              (prepared-merge-scan-cost input-cols layout size))
            0)
          (add-plan-cost
            (estimate-link-cost size e-size)
            (if (< 1 (count steps))
              (let [target (:tgt link)
                    cols   (cond-> input-cols
                             (nil? (find-index target input-cols))
                             (conj target))]
                (truncate-estimate
                  (prepared-merge-scan-cost cols layout e-size)))
              0)))]
    (add-plan-cost (:cost prev-plan) work)))

(defn index-semi-join-plan
  [db prev-plan link-e link new-key new-base-plan e-size result-size]
  (let [last-step (peek (:steps prev-plan))
        index     (index-by-link (:cols last-step) link-e link)
        in-size   (:size prev-plan)]
    (when (< ^long in-size ^long result-size)
      (let [join-plan (e-plan db prev-plan index link-e link new-key
                              new-base-plan e-size result-size)
            in        (:out last-step)
            out       (if (set? in) (set new-key) new-key)
            cols      (:cols last-step)
            step      (qplan/->SemiJoinStep in out cols cols
                                         (:strata last-step)
                                         (:seen-or-joins last-step)
                                         (:steps join-plan))]
        (qplan/->Plan [step]
                   (:cost join-plan)
                   in-size
                   (:recency join-plan))))))

(defn or-join-plan
  [base-plans new-e db sources rules ratios build-cache prev-plan link
   last-step new-key link-e]
  (let [new-base  (base-plans [new-e])
        or-size   (estimate-or-join-size db sources rules ratios build-cache
                                         prev-plan link)
        cur-steps (or-join-plan* db sources rules last-step link new-key
                                 new-base)
        or-cost   (estimate-e-plan-cost (:size prev-plan) or-size cur-steps)]
    (qplan/->Plan cur-steps
               (add-plan-cost (:cost prev-plan) or-cost)
               or-size
               (- ^long (find-index link-e (:strata last-step))))))

(defn- target-plan-scans-attr?
  [steps attr]
  (boolean
    (some
      (fn [step]
        (case (qplan/step-type step)
          :init  (= attr (:attr step))
          :merge (boolean (some #(= attr (first %)) (:attrs-v step)))
          false))
      steps)))

(defn- reusable-domain-sip-candidate?
  [database or-step hash-step domain-var target-attr]
  (and target-attr
       (= domain-var (first (:free-vars or-step)))
       (some? (find-index domain-var (:in-cols hash-step)))
       (= :db.type/ref
          (get-in (db/-schema database) [target-attr :db/valueType]))
       (target-plan-scans-attr? (:tgt-steps hash-step) target-attr)))

(defn- reusable-domain-sip-candidate
  [database sources used hash-step]
  (when (and (identical? (get-in hash-step [:link :type]) :val-eq)
             (seq sources)
             (some? (:in-size hash-step))
             (some? (:tgt-size hash-step))
             (<= (long c/hash-join-min-input-size)
                 (long (:in-size hash-step)))
             (<= (long c/hash-join-min-input-size)
                 (long (:tgt-size hash-step))))
    (some
      (fn [col]
        (let [domain-var  (col-var col)
              target-attr (col-attr col)
              source      (get sources domain-var)
              source-id   (when source
                            [(:plan-index source) (:step-index source)])]
          (when (and source
                     (not (contains? used source-id))
                     (reusable-domain-sip-candidate?
                       database (:step source) hash-step domain-var
                       target-attr))
            {:domain-var  domain-var
             :target-attr target-attr
             :source      source
             :source-id   source-id})))
      (:cols (peek (:tgt-steps hash-step))))))

(defn annotate-sip-targets
  "Annotate hash joins that can reuse an earlier domain or read the target
   through reverse postings. Both decisions use the actual domain at runtime."
  [database plan-trace]
  (if (some nil? plan-trace)
    plan-trace
    (let [trace-vector? (vector? plan-trace)
          plan-trace    (vec plan-trace)
          positions
          (vec
            (mapcat
              (fn [plan-index plan]
                (map-indexed
                  (fn [step-index step]
                    {:plan-index plan-index
                     :step-index step-index
                     :step       step})
                  (:steps plan)))
              (range) plan-trace))
          annotated
          (-> (reduce
                (fn [{:keys [plan sources used] :as state}
                     {:keys [plan-index step-index step] :as position}]
                  (case (qplan/step-type step)
                    :or-join
                    (if-let [domain-var (first (:free-vars step))]
                      (assoc state :sources
                             (assoc sources domain-var position))
                      state)

                    :hash-join
                    (if-let [{:keys [domain-var target-attr source source-id]}
                             (reusable-domain-sip-candidate
                               database sources used step)]
                      (let [domain-id (Object.)
                            capture-step
                            (assoc (:step source)
                                   :sip-domain-id domain-id
                                   :sip-domain-var domain-var)
                            hash-step
                            (assoc step
                                   :sip-domain-id domain-id
                                   :sip-domain-var domain-var
                                   :sip-target-attr target-attr)]
                        {:plan (-> plan
                                   (assoc-in [(:plan-index source) :steps
                                              (:step-index source)]
                                             capture-step)
                                   (assoc-in [plan-index :steps step-index]
                                             (predicate-probe/annotate-target
                                               database hash-step)))
                         :sources sources
                         :used (conj used source-id)})
                      (assoc-in state [:plan plan-index :steps step-index]
                                (predicate-probe/annotate-target
                                  database step)))

                    state))
                {:plan plan-trace :sources {} :used #{}}
                positions)
              :plan)]
      (if trace-vector? annotated (seq annotated)))))

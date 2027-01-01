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
   [datalevin.query.optimizer.acquisition :as acq]
   [datalevin.query.optimizer.estimates
    :refer [add-plan-cost sampled-link-ratio sampled-match-upper
            estimate-hash-join-cost estimate-link-cost
            estimate-round truncate-estimate]]
   [datalevin.query.optimizer.evidence :as evidence]
   [datalevin.query.optimizer.plan-build.scan
    :refer [col-var col-attr merge-cost-layout string-points? string-range-init?
            prepared-merge-scan-cost merge-scan-step min-reference-sample]]
   [datalevin.query.optimizer.plan-cost
    :refer [estimate-scan-v-cost estimate-scan-v-size]]
   [datalevin.query.optimizer.population :as population]
   [datalevin.query.optimizer.predicate-probe :as predicate-probe]
   [datalevin.query.optimizer.range :as qr]
   [datalevin.query.plan :as qplan :refer [find-index]]
   [datalevin.util :as u])
  (:import
   [java.util ArrayList HashMap HashSet IdentityHashMap List]
   [java.util.concurrent ConcurrentHashMap]))

(defn key-variable
  "Identify the driving variable independently of physical column aliases.
  Different entities in a prefix can use the same attribute."
  [source link]
  (case (:type link)
    :ref (:tgt link)
    :_ref source
    :val-eq (:var link)
    :or-join (:bound-var link)
    :attribute-group (:owner link)))

(defn index-by-link [cols source link]
  (if (= :or-join (:type link))
    ;; The union appends its free variables before the target entity.
    (+ (count cols) (count (:free-vars link)))
    (find-index (key-variable source link) cols)))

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
  "Estimate coverage of an entity range. A complete set can also price
  a dimension with additional value joins before those keys are bound."
  [base nodes]
  (let [[init merge] (:steps base)
        links        (:links (get nodes (first (:vars init))))]
    (when (and (seq links)
               (or (every? #(= :_ref (:type %)) links)
                   (and (:result init)
                        (some #(= :_ref (:type %)) links)
                        (every? #(#{:_ref :val-eq} (:type %)) links)))
               (:mcount init)
               (seq (:range init))
               (nil? (:pred init))
               (not (:know-e? init))
               (every? #(not (:pred (second %))) (:attrs-v merge)))
      (let [rows (or (:result init) (:sample init))]
        (when (seq rows) rows)))))

(defn plan-bindings
  "Relation keys visible at the end of a plan. Attribute aliases identify
  storage columns but do not supply additional query variables."
  [plan]
  (or (::bindings plan)
      (into #{} (keep col-var) (:cols (peek (:steps plan))))))

(defn prepare-join-targets
  "Describe each base scan once for repeated use during join enumeration."
  ([bases] (prepare-join-targets bases nil))
  ([bases nodes]
   (let [ranges (into {} (for [base (vals bases)
                               :let [init (first (:steps base))]
                               :when (string-range-init? init)]
                           [(first (:vars init))
                            (select-keys init [:attr :range :pred :mcount])]))]
     (update-vals
       bases
       (fn [base]
         (let [rows (dimension-range-keys base nodes)
               init (first (:steps base))
               e    (first (:vars init))]
           (cond-> (assoc base
                          ::bindings (plan-bindings base)
                          ::merge-layout (merge-cost-layout (:steps base))
                          ::value-columns (value-columns base))
             (contains? ranges e) (assoc ::ranges ranges)
             ;; Beyond the linking field and one payload, other joins
             ;; can strongly condition the distribution of these values.
             (and (string-points? (:range init))
                  (<= (count (:attrs-v (second (:steps base)))) 2)
                  (qplan/projected-init-key init))
             (assoc ::point-union true)
             rows (assoc ::filtered-keys rows))))))))

(defn- multi-key-divisor
  "Estimate selectivity contributed by additional equality keys.
  Full independence is too aggressive for graph data, so each extra key
  contributes the square root of its observed value-domain cardinality."
  [db link-e link prev-plan new-base-plan ledger]
  (let [primary-var (case (:type link)
                      :val-eq (:var link)
                      :_ref   link-e
                      :ref    (:tgt link)
                      nil)
        columns     (or (::value-columns new-base-plan)
                        (value-columns new-base-plan))
        input-vars  (when (seq columns) (plan-bindings prev-plan))]
    (reduce
      (fn [^double d [v a]]
        (if (and (not= v primary-var)
                 (contains? input-vars v))
          (let [keys (evidence/distinct-values db ledger a v)]
            (* d (Math/sqrt (double (max 1 (long (or keys 1)))))))
          d))
      1.0 columns)))

(defn- corrected-size ^long [^long rows ^double divisor]
  (if (> divisor 1.0)
    (max 1 (estimate-round (/ (double rows) divisor)))
    rows))

(defn multi-key-result-size
  [db link-e link prev-plan new-base-plan result-size]
  (let [divisor (multi-key-divisor db link-e link prev-plan new-base-plan nil)]
    (corrected-size (long result-size) (double divisor))))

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
  must already be present. Include the logical variables even if an
  earlier projection omitted one of them from the target's output."
  [nodes incoming-counts required-vars source target base]
  (let [{:keys [links free]} (nodes target)]
    (when (and base
               (= 1 (count links))
               (= source (:tgt (get links 0)))
               (= 1 (long (get incoming-counts target 0))))
      (into [] (comp (filter required-vars) (distinct))
            (concat [target] (keep :var free)
                    (map col-var (:cols (peek (:steps base)))))))))

(defn prefix-supplies-vars? [input-cols variables]
  (every? (fn [v] (some #(= v (col-var %)) input-cols)) variables))

(defn- or-join-plan*
  [db sources rules last-step
   {:keys [clause bound-var free-vars tgt tgt-attr]} new-key new-base bound-idx]
  (let [in        (:out last-step)
        out       (if (set? in) (set new-key) new-key)
        lcols     (:cols last-step)
        lstrata   (:strata last-step)
        lseen     (:seen-or-joins last-step)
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

(defn pending-prefix
  "Project the slots needed to price a pending extension without binding
  physical steps. Keep each old producer and append only new variables.
  Samples on the previous step describe the input, not the new rows."
  [{:keys [previous choice size]}]
  (let [{:keys [link base kind]} choice
        {:keys [tgt attr attrs type]} link
        cols    (:cols (peek (:steps previous)))
        bound   (plan-bindings previous)
        sources (key-sources previous)
        hash?   (= kind :hash)
        semi?   (= kind :semi)
        append? (and tgt
                     (not semi?)
                     (not (contains? bound tgt)))
        values  (when (and (not semi?)
                           (or hash? (= type :ref) (next (:steps base))))
                  (or (::value-columns base) (value-columns base)))]
    (loop [cols    (if append? (conj cols tgt) cols)
           bound   (if append? (conj bound tgt) bound)
           sources (if append?
                     (conj sources (when-not hash?
                                     [:reverse tgt (or attr (get attrs tgt))]))
                     sources)
           more    (seq values)]
      (if-let [[v a] (first more)]
        (if (contains? bound v)
          (recur cols bound sources (next more))
          (recur (conj cols v) (conj bound v)
                 (conj sources (when-not hash? [:value tgt a]))
                 (next more)))
        {:steps [{:cols cols}] :size size :cost 0
         ::bindings bound ::key-sources sources}))))

(defrecord ^:private RatioEvidence [exact guarded fallback uniform?])

(defn- record-ratio!
  "Keep the observed fanout of a directional edge for each producer. A
  producer without its own observation falls back to the most conservative
  one recorded, so the estimate does not depend on the order in which
  prefixes were costed."
  [^ConcurrentHashMap ratios k plan index ratio guarded]
  (let [source (get (key-sources plan) index)
        old    (.get ratios k)
        old    (when (instance? RatioEvidence old) old)
        exact  (assoc (:exact old) source ratio)
        guards (assoc (:guarded old) source (or guarded ratio))
        ;; Many prefixes can reuse one observation. Only resolve the
        ;; producing slot when its rate can differ from the fallback.
        high   (reduce max (vals guards))]
    (.put ratios k (->RatioEvidence exact guards high
                                    (every? #(= high %) (vals exact))))))

(defn- reusable-link-ratio
  [entry plan index]
  (if (instance? RatioEvidence entry)
    (let [producer (get (key-sources plan) index)]
      (get (:exact entry) producer (:fallback entry)))
    entry))

(defn- link-ratio-key
  [link-e {:keys [type attr attrs tgt]}]
  (case type
    :val-eq [type (attrs link-e) (attrs tgt)]
    :_ref   [type attr]
    [type attr]))

(def ^:private ^:const min-dimension-hits 4)

(defn producer-ratio
  "Only the sampled dimension itself can use its observed match rate.
  Later producers retain the guarded estimate."
  [plan type index n hits mean matching-degree ratio]
  (if (and (::filtered-keys plan)
           (= :_ref type)
           (zero? (long index))
           hits
           (>= (long hits) min-dimension-hits))
    (max (double mean) (* (/ (double hits) (long n)) (double matching-degree)))
    ratio))

(defn- prior-size
  [db attr ^ConcurrentHashMap ratios ratio-key prev-plan index prev-size ledger]
  (if-some [entry (.get ratios ratio-key)]
    (let [ratio (reusable-link-ratio entry prev-plan index)]
      (when ledger (acq/ratio! ledger attr ratio))
      (* ^long prev-size (double ratio)))
    (let [ratio (evidence/fanout-prior db ledger attr ratios)]
      (.put ratios ratio-key ratio)
      (* ^long prev-size ratio))))

(defn remember-visits
  "Keep the complete posting total and its evidence on the measured root.
  Only the same producer rows can reuse it as an exact observation."
  [plan link index total ledger]
  (let [rows (:result (peek (:steps plan)))
        fact (when ledger (peek (:observations @ledger)))]
    (assoc plan ::measured-visits [link index rows total fact])))

(defn- complete-visits [ledger db cache plan link attr index]
  (let [[edge slot input total fact] (::measured-visits plan)
        rows                         (:result (peek (:steps plan)))]
    (if (and (= link edge)
             (= index slot)
             (identical? input rows)
             (or (nil? ledger) fact))
      (do (when ledger
            (acq/observe! ledger (assoc fact :method :reuse)
                          {:summary-reuses 1}))
          total)
      (acq/complete-total ledger db cache rows attr index))))

(defn- estimate-link-size*
  [db link-e {:keys [type attr attrs tgt] :as link} ^ConcurrentHashMap ratios
   ^IdentityHashMap build-cache prev-size prev-plan index ledger]
  (let [prev-steps              (:steps prev-plan)
        attr                    (or attr (attrs tgt))
        ratio-key               (link-ratio-key link-e link)
        {:keys [result sample]} (peek prev-steps)
        ^long ssize             (if sample (.size ^List sample) 0)
        ^long rsize             (if result (.size ^List result) 0)]
    (estimate-round
      (cond
        (< 0 ssize)
        (let [matching-degree (evidence/fanout-prior db ledger attr ratios)
              floor           (max matching-degree (double c/magic-link-ratio))
              summary         (acq/sample-degrees
                                ledger db build-cache sample attr index floor)
              n               (long (or (:n summary) 0))
              hits            (:hits summary)
              mean            (if (pos? n)
                                (/ (double (:sum summary)) (double n))
                                0.0)
              guarded         (max floor mean)
              ratio
              (if (and (some? hits)
                       (pos? n))
                (sampled-link-ratio n hits mean matching-degree)
                guarded)]
          (when summary
            (record-ratio! ratios ratio-key prev-plan index ratio
                           (when (< ratio guarded) guarded)))
          (* (double prev-size)
             (double (producer-ratio prev-plan type index n hits mean
                                     matching-degree ratio))))

        (< 0 rsize)
        (if-some [size (complete-visits ledger db build-cache prev-plan
                                        link attr index)]
          (do (record-ratio! ratios ratio-key prev-plan index
                             (/ (double size) rsize) nil)
              size)
          (prior-size db attr ratios ratio-key prev-plan index
                      prev-size ledger))

        :else
        (prior-size db attr ratios ratio-key prev-plan index
                      prev-size ledger)))))

(defn- estimate-link-size
  [db link-e link ratios build-cache prev-size prev-plan index]
  (estimate-link-size* db link-e link ratios build-cache prev-size prev-plan
                       index nil))

(defn- estimate-or-join-size
  [db sources rules ^ConcurrentHashMap ratios
   ^IdentityHashMap build-cache prev-plan link ledger]
  (let [prev-size               (:size prev-plan)
        prev-steps              (:steps prev-plan)
        last-step               (peek prev-steps)
        bound-idx               (find-index (:bound-var link) (:cols last-step))
        ratio-key               [:or-join (:bound-var link) (:tgt link)
                                 (:tgt-attr link) (:clause link)]

        {:keys [result sample]} last-step
        ^long ssize             (if sample (.size ^List sample) 0)
        ^long rsize             (if result (.size ^List result) 0)
        total
        (cond
          (pos? ssize) (acq/or-total ledger db sources rules build-cache
                                     sample link bound-idx :sample)
          (pos? rsize) (acq/or-total ledger db sources rules build-cache
                                     result link bound-idx :result))]
    (estimate-round
      (if-some [size total]
        (if (pos? ssize)
          (let [ratio (max (double (/ (long size) ssize))
                           ^double c/magic-or-join-ratio)]
            (record-ratio! ratios ratio-key prev-plan bound-idx ratio nil)
            (* ^long prev-size ratio))
          (do (record-ratio! ratios ratio-key prev-plan bound-idx
                             (/ (long size) rsize) nil)
              size))
        (if-some [entry (.get ratios ratio-key)]
          (let [ratio (reusable-link-ratio entry prev-plan bound-idx)]
            (when ledger (acq/ratio! ledger (:tgt-attr link) ratio))
            (* ^long prev-size (double ratio)))
          (do (.put ratios ratio-key c/magic-or-join-ratio)
              (* ^long prev-size ^double c/magic-or-join-ratio)))))))

(defn- covered-reference-fraction
  "Estimate the fraction of source postings pointing into a target range.
  A complete target enumeration gives the posting total directly. Scale a
  sample by its range population only when several sampled keys have hits."
  [db ratios build-cache attr init rows ledger side]
  (let [schema (db/-schema db)]
    (if (or (:db/noindex (schema attr))
            (= :db.cardinality/many (:db/cardinality (schema (:attr init)))))
      1.0
      (let [{:keys [n sum hits]}
            (acq/coverage ledger db build-cache rows attr side
                          (if (:result init) :result :sample))
            total (if n
                    (evidence/normalization-rows db ledger attr :coverage)
                    0)]
        (cond
          (zero? total)  1.0
          (:result init) (min 1.0 (/ (double sum) total))
          (>= (long hits) min-dimension-hits)
          (let [n          (long n)
                hits       (long hits)
                population (double (:mcount init))
                scale      (/ population total)
                mean       (/ (double sum) n)]
            ;; Keep the observed posting mass. Price only the extra matches
            ;; allowed by sampling uncertainty at the attribute-wide degree.
            (if (and (< hits n)
                     (< n population)
                     (< (* mean scale) 1.0))
              (let [extra (max 0.0 (- (sampled-match-upper n hits)
                                      (/ (double hits) n)))
                    prior (evidence/fanout-prior db ledger attr ratios)]
                (min 1.0 (* (+ mean (* extra prior)) scale)))
              (min 1.0 (* mean scale))))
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

(defn- scalar-prefix?
  "An intervening scalar lookup keeps the same source keys. Allow one
  expansion supplying the source itself, but none multiplying it."
  [prev-plan source]
  (let [[root & more] (::key-sources prev-plan)]
    (when (= :entity (first root))
      (let [links (remove #(= :value (first %)) more)]
        (if (seq links)
          (and (nil? (next links))
               (= :reverse (ffirst links))
               (= source (second (first links))))
          (= source (second root)))))))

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
                 (<= min-reference-sample (.size rows))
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

(defn- range-fraction
  [db ^ConcurrentHashMap ratios ledger init]
  (let [attr (:attr init)
        k    [::range-fraction attr (:val init) (:range init)]]
    (if-some [cached (.get ratios k)]
      (acq/reused-fraction ledger attr :range-fraction cached)
      (let [total (evidence/normalization-rows db ledger attr :range-fraction)
            f     (if (pos? total)
                    (min 1.0 (/ (double (:mcount init)) total))
                    1.0)]
        (.put ratios k f)
        f))))

(defn- projected-numeric-filter?
  "A single scalar restriction followed by an unfiltered projection.
  Other predicates can be correlated with the initial restriction."
  [db init projection]
  (and projection
       (or (number? (:val init)) (seq (:range init)))
       (:mcount init)
       (not (:know-e? init))
       (not (:pred init))
       (not-any? (comp :pred second) (:attrs-v projection))
       (let [props (get (db/-schema db) (:attr init))]
         (and (#{:db.type/long :db.type/double} (:db/valueType props))
              (not= :db.cardinality/many (:db/cardinality props))))))

(defn- reference-filter-size
  [db source link ^ConcurrentHashMap ratios build-cache base prev-plan
   ledger side]
  (let [steps (:steps base)
        init  (first steps)
        size  (estimate-scan-v-size (:size prev-plan) steps)
        rows  (::filtered-keys base)
        fraction
        (when (and (pos? (long size))
                   (or rows (projected-numeric-filter? db init (second steps)))
                   (not-any? (plan-bindings prev-plan)
                             (map first (::value-columns base))))
          ;; Never replace unavailable producer-specific coverage with a
          ;; global fraction for a different population.
          (cond
            (not rows) (range-fraction db ratios ledger init)
            (or (source-posting-prefix? prev-plan source)
                (and (:result init)
                     (scalar-prefix? prev-plan source)))
            (let [attr (:attr link)
                  k    [::reference-filter attr (:tgt link)]]
              (if-some [cached (.get ratios k)]
                (acq/reused-fraction ledger attr :coverage cached)
                (let [f (covered-reference-fraction
                          db ratios build-cache attr init rows ledger side)]
                  (.put ratios k f)
                  f)))))]
    ;; The projection yield and the initial restriction are separate.
    (if fraction
      (max 1 (estimate-round (* (double size) (double fraction))))
      size)))

(defn- scalar-string? [schema attr]
  (let [props (get schema attr)]
    (and (= :db.type/string (:db/valueType props))
         (not= :db.cardinality/many (:db/cardinality props)))))

(defn- conditional-fraction
  "Price a child range given a parent range. Check the parent on the
  retained child sample, then divide out the parent's prior selectivity.
  The sample cannot prove an empty join."
  [db ^ConcurrentHashMap ratios ledger fact dimension link fraction]
  (let [parent (get (::ranges fact) dimension)
        step   (peek (:steps fact))
        rows   (:sample step)
        n      (count rows)]
    (when (and parent
               (<= 32 n 256)
               (< 0.0 (double fraction) 1.0)
               (scalar-string? (db/-schema db) (:attr parent)))
      (let [attr (:attr parent)
            k    [::conditional dimension (:attr link) (:tgt link)]
            col  (find-index dimension (:cols step))]
        (if-some [cached (.get ratios k)]
          (acq/reused-fraction ledger attr :conditional cached)
          (when (and col
                     (= :db.type/ref
                        (:db/valueType (get (db/-schema db) (:attr link))))
                     (= (:attr link) (col-attr (nth (:cols step) col)))
                     (evidence/admit-positions?
                       db :range-overlap [(:attr link) attr] n))
            ;; The storage scan can sort its input. Keep the base sample
            ;; in its original order for the next candidate.
            (let [opts  {:pred (:pred parent) :skip? true}
                  input (ArrayList. ^List rows)
                  hits  (count (db/-eav-scan-v-list db input col [[attr opts]]))
                  prior (double (range-fraction db ratios ledger parent))
                  rate  (/ (inc hits) (+ n 2.0))
                  f     (if (< prior 1.0)
                          (min 1.0 (* (double fraction) (/ rate prior)))
                          (double fraction))]
              (when ledger
                (acq/observe!
                  ledger {:quantity :selectivity :kind :estimate :attr attr
                          :purpose :conditional :source :sample :value f
                          :scope (:scope @ledger) :revision (:revision @ledger)
                          :n n :hits hits}
                  {:acquired-rows n}))
              (.put ratios k f)
              f)))))))

(defn- point-union-size [^long input ^long size ^double rate first-range?]
  (let [rows  (estimate-round (* size rate))
        limit (long c/hash-join-min-input-size)]
    (cond
      (> rows input) rows
      (< input limit) (min size input)
      ;; Credit a selective first join when it opens up small indexed
      ;; probes downstream. Earlier expansions can bias the key population.
      (and first-range?
           (< rows limit)) rows
      :else size)))

(defn- reverse-range-size
  [db dimension link ^ConcurrentHashMap ratios build-cache prev-plan index fact
   size ledger]
  (let [root (first (:steps prev-plan))
        init (first (:steps fact))]
    (cond
      ;; Charge every posting visit separately from the surviving rows.
      (and (::point-union fact)
           (not= (:attr init)
                 (or (:attr link) (get-in link [:attrs (:tgt link)])))
           (scalar-string? (db/-schema db) (:attr init)))
      (point-union-size (:size prev-plan) size
                        (range-fraction db ratios ledger init)
                        (and (= :val-eq (:type link))
                             (vector? (:range root))
                             (= :init (qplan/step-type root))))

      (not= :_ref (:type link)) size

      ;; An exact driver still pays for every reverse posting. Price
      ;; subsequent joins using the sampled scalar filter on the target.
      (and (:result root)
           (= 0 index)
           (= 1 (count (:steps prev-plan)))
           (:value-scan-keys init)
           (:sample-hit-count init)
           (pos? (long (or (:sample-input-size init) 0))))
      (let [rate (sampled-match-upper (:sample-input-size init)
                                      (:sample-hit-count init))]
        (estimate-round (* (double size) rate)))

      (not (:range init)) size

      (and (::ranges fact)
           (source-posting-prefix? prev-plan dimension)
           (scalar-string? (db/-schema db) (:attr init)))
      (let [frac (range-fraction db ratios ledger init)
            rate (or (conditional-fraction db ratios ledger fact dimension
                                           link frac)
                     frac)]
        (estimate-round (* (double size) (double rate))))

      (and (:range root)
           (= 0 index)
           (= :init (qplan/step-type root))
           (qplan/projected-init-key init)
           (let [props (get (db/-schema db) (:attr init))]
             (and (not= :db.cardinality/many (:db/cardinality props))
                  (qr/numeric-interval? (:db/valueType props) (:range init)))))
      (if (::filtered-keys prev-plan)
        (min (long size)
             (long (reference-filter-size
                     db (:tgt link) (assoc link :tgt dimension)
                     ratios build-cache prev-plan fact ledger :producer)))
        (estimate-round
          (* (double size) (double (range-fraction db ratios ledger init)))))

      :else size)))

(defn- guarded-visits [prev-plan link visits]
  (if-let [floors (when (= :_ref (:type link))
                    (:fanout-count-floors prev-plan))]
    (max (long visits) (long (get floors (:attr link) 0)))
    visits))

(defn- visit-rate
  [entry previous step variable]
  (cond
    (not (instance? RatioEvidence entry)) entry
    (:uniform? entry) (:fallback entry)
    :else
    (let [index (find-index variable (:cols step))]
      (reusable-link-ratio entry previous index))))

(defn- visits-for-key
  [^java.util.Map ratios previous variable link k]
  (let [step (peek (:steps previous))
        rows (long (:size previous))]
    (cond
      (and (= :val-eq (:type link))
           (contains? (plan-bindings previous) (:tgt link))) rows
      (or (:result step) (:sample step)) 0
      :else
      (if-some [entry (.get ratios k)]
        (let [rate   (visit-rate entry previous step variable)
              visits (estimate-round (* rows (double rate)))]
          (guarded-visits previous link visits))
        0))))

(defn known-visits
  "Reuse first-hop ratios only where primary-join-size would use them.
  Sampled inputs and external estimates (nil ratios) can override a prior."
  ^long [ratios previous source link]
  (if (or (nil? ratios) (= :ref (:type link)))
    0
    (long (visits-for-key ratios previous (key-variable source link)
                          link (link-ratio-key source link)))))

(defn visit-estimator
  "Prepare the edge key once. Read the current producer evidence at use."
  [ratios source link]
  (let [k        (link-ratio-key source link)
        variable (key-variable source link)]
    (if ratios
      (fn [prefix] (visits-for-key ratios prefix variable link k))
      (constantly 0))))

(defn- primary-join-size
  [db sources rules link-e link ratios build-cache prev-plan index
   new-base-plan ledger]
  (let [prev-size (:size prev-plan)
        steps     (:steps new-base-plan)]
    (cond
      (= :ref (:type link))
      [nil (if-let [fraction (sampled-singleton-reference
                               prev-plan steps index)]
             (max 1 (estimate-round (* (double prev-size) (double fraction))))
             (reference-filter-size db link-e link ratios build-cache
                                    new-base-plan prev-plan ledger :target))]

      (= :or-join (:type link))
      (let [n (estimate-or-join-size db sources rules ratios build-cache
                                     prev-plan link ledger)]
        [n n])

      ;; With both endpoints bound, LinkStep tests one entity per row.
      ;; Use the same damped domain estimate as an extra equality key.
      (and (= :val-eq (:type link))
           (contains? (plan-bindings prev-plan) (:tgt link)))
      (let [attr   (get (:attrs link) (:tgt link))
            domain (when-not (= :db.cardinality/many
                                (:db/cardinality (get (db/-schema db) attr)))
                     (evidence/distinct-values db ledger attr (:var link)))
            rows   (corrected-size (long prev-size)
                                   (Math/sqrt (double (or domain 1))))]
        [prev-size (estimate-scan-v-size rows steps)])

      :else
      (let [raw    (if ledger
                     (estimate-link-size* db link-e link ratios build-cache
                                          prev-size prev-plan index ledger)
                     (estimate-link-size db link-e link ratios build-cache
                                         prev-size prev-plan index))
            visits (guarded-visits prev-plan link raw)]
        [visits (reverse-range-size db link-e link ratios build-cache prev-plan
                                    index new-base-plan
                                    (estimate-scan-v-size visits steps)
                                    ledger)]))))

(defn- plan-population [ctx plan]
  (let [step (peek (:steps plan))]
    (population/side ctx (:out step) (map col-var (:cols step))
                     (:seen-or-joins step))))

(defn prepare-population [ctx plan]
  (assoc plan ::population/context
         (assoc ctx :side (plan-population ctx plan))))

(defn extend-population
  "Extend only surviving prefixes. Reconstruct the emitted variables for
  deferred groups, or-joins and scans that elide predicate-only values."
  [ctx choice plan]
  (let [prefix (:side ctx)
        target (:side (::population/context (:base choice)))
        side   (if (and target
                        (not (:predicate-only-vars (peek (:steps plan)))))
                 (population/extend-side prefix target (= :semi (:kind choice)))
                 (merge (select-keys prefix [:existential])
                        (plan-population ctx plan)))]
    (assoc plan ::population/context (assoc ctx :side side))))

(defn join-ledger [db link-e link prev-plan new-base-plan]
  (let [ctx (::population/context new-base-plan)]
    (when (or ctx (evidence/detailed? db))
      (let [producer (when ctx
                       (or (:side (::population/context prev-plan))
                           (plan-population ctx prev-plan)))]
        (acq/join-context
          (evidence/join-request
            db link-e link (:size prev-plan) (:size new-base-plan)
            producer ctx))))))

(defn estimate-join-size
  [db sources rules link-e link ratios build-cache prev-plan index
   new-base-plan]
  (let [ledger    (join-ledger db link-e link prev-plan new-base-plan)
        ;; Standalone cost requests can lack a native search context.
        native    (when ratios
                    (primary-join-size db sources rules link-e link ratios
                                       build-cache prev-plan index new-base-plan
                                       ledger))
        divisor   (case (:type link)
                    (:ref :or-join) 1.0
                    (double (multi-key-divisor db link-e link prev-plan
                                               new-base-plan ledger)))
        _         (when (and ledger
                             (> divisor 1.0))
                    (vswap! ledger assoc :additional-key-divisor divisor))
        predicted (when ledger (evidence/join-sizes db @ledger))
        [visits rows :as primary] (or predicted native)]
    (when (and evidence/*trace*
               (nil? predicted))
      (evidence/trace-native-join!
        @ledger primary (evidence/price-origin prev-plan)))
    (evidence/inherit-price
      (case (:type link)
        (:ref :or-join) primary
        [(if predicted (guarded-visits prev-plan link visits) visits)
         (corrected-size (long rows) divisor)])
      (or predicted prev-plan))))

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
              ;; The cost only tests membership. Appending an already
              ;; bound target has no effect on the price.
              (let [cols (conj input-cols (:tgt link))]
                (truncate-estimate
                  (prepared-merge-scan-cost cols layout e-size)))
              0)))]
    (add-plan-cost (:cost prev-plan) work)))

(defn scan-semi-join-plan
  [previous new-key index base target cost]
  (let [{:keys [out cols strata seen-or-joins]} (peek (:steps previous))
        result (if (set? out) (set new-key) new-key)
        step   (qplan/->SemiJoinStep out result cols cols strata
                                     seen-or-joins (:steps base))]
    (qplan/->Plan [(assoc step :key-indices [index] :scan-key-index target)]
                  cost (:size previous) (:recency previous))))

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

(defn or-join-price
  "The union extends the prefix with its declared free variables and
  target before the target's attributes are read."
  [{:keys [steps size cost]} link base visits]
  (let [columns (into (:cols (peek steps)) (:free-vars link))
        lookup  (if base
                  (truncate-estimate
                    (prepared-merge-scan-cost
                      (conj columns (:tgt link))
                      (merge-cost-layout (:steps base)) visits))
                  0)]
    (add-plan-cost cost (estimate-link-cost size visits) lookup)))

(defn or-join-plan
  [db previous source output index
   {:keys [sources rules link target cost size]}]
  (let [last-step (peek (:steps previous))
        steps     (or-join-plan* db sources rules last-step link output
                                 target index)]
    (qplan/->Plan steps cost size
                  (- ^long (find-index source (:strata last-step))))))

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

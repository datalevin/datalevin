;;
;; Copyright (c) Huahai Yang. All rights reserved.
;; The use and distribution terms for this software are covered by the
;; Eclipse Public License 2.0 (https://opensource.org/license/epl-2-0)
;; which can be found in the file LICENSE at the root of this distribution.
;; By using this software in any fashion, you are agreeing to be bound by
;; the terms of this license.
;; You must not remove this notice, or any other, from this software.
;;
(ns ^:no-doc datalevin.query.optimizer.plan-build
  "Enumerate connected join plans and manage cached plans for query sources."
  (:require
   [datalevin.query.view :as view]
   [datalevin.query.optimizer.allowance :as allowance]
   [datalevin.constants :as c]
   [datalevin.db :as db]
   [datalevin.interface :as i]
   [datalevin.parser :as dp]
   [datalevin.query.aggregate :as agg]
   [datalevin.query.shape :as shape]
   [datalevin.query.optimizer.pricing :as pricing]
   [datalevin.query.optimizer.acquisition :as acq]
   [datalevin.query.optimizer.estimates
    :refer [add-plan-cost estimate-hash-join-cost estimate-link-cost
            incoming-link-counts posting-limit]]
   [datalevin.query.optimizer.evidence :as evidence]
   [datalevin.query.optimizer.existence-placement :as placement]
   [datalevin.query.optimizer.terminal-probe :as probe]
   [datalevin.query.optimizer.fanout-probe :as fanout]
   [datalevin.query.optimizer.graph :as qog]
   [datalevin.query.optimizer.join-enumeration :as enumeration]
   [datalevin.query.optimizer.memo :as memo]
   [datalevin.query.optimizer.memo.cost :as search]
   [datalevin.query.optimizer.plan-cost :as cost]
   [datalevin.query.optimizer.plan-build.deferred :as deferred]
   [datalevin.query.optimizer.plan-build.filters :as filters]
   [datalevin.query.optimizer.plan-build.join :as join]
   [datalevin.query.optimizer.plan-build.scan :as scan]
   [datalevin.query.optimizer.plan-build.siblings :as siblings]
   [datalevin.query.optimizer.population :as population]
   [datalevin.query.optimizer.requirements :as req]
   [datalevin.query.explain :as qe]
   [datalevin.query.plan :as qplan]
   [datalevin.query.plan-cache :as pc]
   [datalevin.query.predicate :as qpred]
   [datalevin.query.resolve :as qresolve]
   [datalevin.query.snapshot :as snapshot :refer [map+]]
   [datalevin.udf :as udf])
  (:import
   [java.util IdentityHashMap List]
   [java.util.concurrent ConcurrentHashMap]
   [java.util.concurrent.atomic AtomicLong]
   [datalevin.db DB]
   [datalevin.storage Store]
   [datalevin.utl DPKey LRUCache]
   [org.eclipse.collections.impl.list.mutable FastList]))

(defn- plan-materialized-vars
  "Variables whose values must survive their originating index scan. Base
   samples retain every value; this set only marks predicate-local values for
   removal when a base scan is fused into an expansion."
  [nodes required-vars]
  (let [clauses     (mapcat #(concat (:bound %) (:free %)) (vals nodes))
        occurrences (frequencies
                      (keep (fn [{:keys [var]}]
                              (when (shape/binding-var? var) var))
                            clauses))]
    (reduce-kv
      (fn [vars e {:keys [links]}]
        (cond-> (into vars (shape/collect-vars links))
          (shape/binding-var? e) (conj e)))
      (into (set required-vars)
            (keep (fn [[var n]] (when (< 1 ^long n) var)))
            occurrences)
      nodes)))

(defn- binary-plan*
  ([db sources rules bases ratios cache prev source target link output leaf?]
   (binary-plan* db sources rules bases ratios cache prev source target link
                 output leaf? #{}))
  ([db sources rules bases ratios cache prev source target link output
    leaf? live]
   (let [base (bases [target])]
     (if (= :or-join (:type link))
       (enumeration/or-join db sources rules ratios cache prev
                            source output link base live)
       (when-some [index (join/index-by-link (:cols (peek (:steps prev)))
                                             source link)]
         (or (when (and leaf?
                        (= 2 (count bases))
                        (= 2 (count output)))
               (enumeration/acquired-choice db source prev link index base
                                            live))
             (let [estimates (join/estimate-join-size
                               db sources rules source link ratios cache
                               prev index base)]
               (enumeration/select
                 (enumeration/alternatives output prev link index base
                                           estimates leaf? live)))))))))

(defn- materialize-join-choice
  [db prev-plan link-e new-key choice]
  (if (enumeration/choice? choice)
    (enumeration/materialize db prev-plan link-e new-key choice)
    choice))

(defrecord ^:private SearchEdge [source target source-id target-id links
                                 semi-vars])

(defn- bases-deliver?
  [bases bindings]
  (every? (fn [[[e] base]]
            (join/prefix-supplies-vars? (:cols (peek (:steps base)))
                                        (bindings e)))
          bases))

(defn- edge-demand
  "A leaf needs only consumer-visible variables. An empty vector allows
  an existence test, while nil keeps the bindings for subsequent joins."
  [nodes incoming required bindings source target base]
  (let [semi (join/semi-join-required-vars
               nodes incoming required source target base)]
    [semi (if semi (set semi) (bindings target))]))

(defn- prepare-edges
  "Compute demand once per edge from the logical clauses. Non-leaves
  also need the variables used by later links. Leaf eligibility still
  depends on the actual prefix."
  ([pairs node-ids nodes targets incoming required groups]
   (prepare-edges pairs node-ids nodes targets incoming required groups
                  (req/join-bindings nodes (keys nodes)
                                     (plan-materialized-vars nodes required))))
  ([pairs node-ids nodes targets incoming required groups bindings]
   (into []
         (keep
           (fn [[source target]]
             (when (or (get groups target)
                       (not (zero? (long (:mcount (nodes target))))))
               (let [[semi live] (edge-demand nodes incoming required bindings
                                              source target (targets [target]))]
                 (assoc (->SearchEdge
                          source target (get node-ids source)
                          (get node-ids target)
                          (filterv #(= target (:tgt %)) (:links (nodes source)))
                          semi)
                        :live live)))))
         pairs)))

(defn- binary-plan
  [db sources rules base-plans ratios build-cache prev-plan ^SearchEdge edge
   new-key]
  (let [last-step (peek (:steps prev-plan))
        seen      (:seen-or-joins last-step)
        semi-vars (.-semi-vars edge)
        live      (or (:live edge) (set semi-vars))]
    (reduce
      (fn [best link]
        (if (and (= :or-join (:type link))
                 (contains? seen (:clause link)))
          best
          (let [choice (binary-plan* db sources rules base-plans ratios
                                     build-cache
                                     prev-plan (.-source edge) (.-target edge)
                                     link new-key (some? semi-vars) live)]
            ;; Parallel links have the same recency. Prefer the later
            ;; link on a full tie, and skip links with no legal candidate.
            (cond
              (nil? choice) best
              (nil? best) choice
              :else (memo/merge-prefixes memo/prefer-prefix choice best)))))
      nil (.-links edge))))

(defn- frontier-mask
  ^long [^long members ^longs outgoing ^longs incoming]
  (loop [bits members,
         from 0,
         to   0]
    (if (zero? bits)
      (bit-and-not from to)
      (let [id (Long/numberOfTrailingZeros bits)]
        (recur (bit-and bits (unchecked-dec bits))
               (bit-or from (aget outgoing id))
               (bit-or to (aget incoming id)))))))

(defn- frontier-reducer
  "Visit edges whose source is in the prefix and whose target is outside,
  in the original edge order. One bit per edge suffices for small graphs."
  [edges node-ids]
  (if (and node-ids
           (<= (count edges) Long/SIZE))
    (let [outgoing (long-array (count node-ids))
          incoming (long-array (count node-ids))]
      (dotimes [i (count edges)]
        (let [^SearchEdge edge (nth edges i)
              s                (int (.-source-id edge))
              t                (int (.-target-id edge))]
          (aset-long outgoing s (bit-set (aget outgoing s) i))
          (aset-long incoming t (bit-set (aget incoming t) i))))
      (fn [f init ^DPKey key _]
        (loop [acc  init,
               bits (frontier-mask (.members key) outgoing incoming)]
          (if (zero? bits)
            acc
            (recur (f acc (nth edges (Long/numberOfTrailingZeros bits)))
                   (bit-and bits (unchecked-dec bits)))))))
    (fn [f init key members]
      (reduce (fn [acc ^SearchEdge edge]
                (if (if node-ids
                      (and (.contains ^DPKey key (int (.-source-id edge)))
                           (not (.contains ^DPKey key
                                           (int (.-target-id edge)))))
                      (and (members (.-source edge))
                           (not (members (.-target edge)))))
                  (f acc edge)
                  acc))
              init edges))))

(defrecord ^:private PendingExtension [cost size previous source output choice])

(defn- pending [previous source output choice]
  (let [entry (->PendingExtension (:cost choice) (:size choice)
                                  previous source output choice)]
    (cond-> entry
      (::memo/check-sites previous)
      (assoc ::memo/check-sites (::memo/check-sites previous))
      (:prefix-opportunity choice)
      (assoc :prefix-opportunity (:prefix-opportunity choice))
      (::memo/rival choice)
      (assoc ::memo/rival (pending previous source output
                                   (::memo/rival choice))))))

(defn- offer-extension
  "Allocate a pending extension only if it wins or can carry a useful
  property. The usual unordered loser needs no predecessor record."
  [current prev source output choice]
  (cond
    (nil? current) (pending prev source output choice)
    (identical? choice (memo/prefer-prefix current choice))
    (memo/retain-rival memo/prefer-prefix
                       (pending prev source output choice) current)
    (or (:prefix-opportunity choice)
        (::memo/rival choice)
        (memo/earlier-check? prev current)
        (< (long (:size choice)) (long (:size current))))
    (memo/retain-rival memo/prefer-prefix
                       current (pending prev source output choice))
    :else current))

(defn- unmet-count
  ^long [^long width ^DPKey key]
  (- width (Long/bitCount (.members key))))

(defn- layer-ranker [score targets previous]
  ;; The last extension has no suffix to compare.
  (when-let [key (ffirst previous)]
    (when (> (unmet-count (count targets) key) 1) score)))

(defn- rank-pair?
  "Skip the quote if the cheaper prefix also produces no more rows.
  Saved rivals can still compete with each other during the merge."
  [score a b]
  (or (nil? (::width (meta score)))
      (::memo/rival a)
      (::memo/rival b)
      (let [x (long (:size a))
            y (long (:size b))]
        (cond
          (< x y) (>= (long (:cost a)) (long (:cost b)))
          (> x y) (<= (long (:cost a)) (long (:cost b)))
          :else false))))

(defn- projected-savings
  "Allow one probe per saved row and unmet node. An unbuilt challenger
  can optimistically eliminate all remaining rows."
  ^double [^long n best other pending?]
  (let [rows  (if pending? 0 (long (:size other)))
        saved (- (long (:size best)) rows)
        extra (- (double (:cost other)) (double (:cost best)))]
    (- (* (double c/magic-cost-link-probe) n saved) extra)))

(defn- buy-comparison?
  [score key op best other]
  (if-let [width (::width (meta score))]
    (let [n       (unmet-count width key)
          pending (= op :extension-estimate)
          savings (projected-savings n best other pending)]
      (search/estimate? op savings n (if pending 1 2)))
    true))

(defn- within-rival-budget?
  "Compare extra prefix cost with the work saved on the suffix. Before
  subset pruning, retain the existing one-lookup allowance. An unpriced
  extension can save at most all of the incumbent's remaining work."
  [score key best other pending?]
  (if (and score
           (buy-comparison? score key (if pending?
                                        :extension-estimate
                                        :rival-estimate)
                            best other))
    (let [limit (long (score key best))]
      (if pending?
        (<= (long (:cost other)) limit)
        (<= (long (score key other)) limit)))
    (let [rows  (if pending? 0 (long (:size other)))
          saved (- (long (:size best)) rows)]
      (and (pos? saved)
           (<= (- (double (:cost other)) (double (:cost best)))
               (double (cost/estimate-scan-v-cost saved 1 0 0)))))))

(defn- ranked-choice [score key tie a b]
  (let [best  (tie a b)
        other (if (identical? best a) b a)]
    (if (buy-comparison? score key :subset-estimate best other)
      (let [x      (long (score key a))
            y      (if (> (long (:cost b)) x)
                     (long (:cost b))
                     (long (score key b)))
            winner (cond (< x y) a
                         (< y x) b
                         :else best)]
        (when (and evidence/*trace*
                   (not (identical? winner best)))
          (allowance/record! :subset :changed))
        winner)
      best)))

(defn- merge-ranked [score key tie left right]
  (let [prefer  #(ranked-choice score key tie %1 %2)
        smaller (if (and (::width (meta score))
                         (not (identical? tie memo/prefer-prefix)))
                  #(ranked-choice score key memo/prefer-prefix %1 %2)
                  prefer)]
    (memo/merge-prefixes prefer smaller left right)))

(defn- plans
  ([db sources rules node-ids visit-edges base-plans groups predecessors
    prev-plans ratios build-cache]
   (plans db sources rules node-ids visit-edges base-plans groups predecessors
          prev-plans ratios build-cache nil))
  ([db sources rules node-ids visit-edges base-plans groups predecessors
    prev-plans ratios build-cache score]
   (let [width (+ (count base-plans) (count groups))
         extend
         (fn [plans prev-key prev-key-set prev-plan]
           ;; Every outgoing edge checks the same prefix bindings.
           (let [useful?   (:prefix-opportunity prev-plan)
                 prev-plan (if (::join/bindings prev-plan)
                             prev-plan
                             (assoc prev-plan ::join/bindings
                                    (join/plan-bindings prev-plan)))]
             (visit-edges
               (fn [plans ^SearchEdge edge]
                 (let [link-e (.-source edge)
                       new-e  (.-target edge)]
                   (if (every?
                         (fn [required-e]
                           (if node-ids
                             (.contains ^DPKey prev-key
                                        (int (node-ids required-e)))
                             (prev-key-set required-e)))
                         (get predecessors new-e))
                     (let [plan-key  (if node-ids
                                       (.append ^DPKey prev-key
                                                (int (.-target-id edge)))
                                       (conj prev-key new-e))
                           cur-plan  (plans plan-key)
                           ;; Prefix cost alone cannot rule out a smaller
                           ;; intermediate when more joins remain.
                           eligible? (or (nil? cur-plan)
                                         useful?
                                         (<= (long (:cost prev-plan))
                                             (long (:cost cur-plan)))
                                         (memo/earlier-check?
                                           prev-plan cur-plan)
                                         (and (< (count (:output cur-plan))
                                                 width)
                                              (within-rival-budget?
                                                score plan-key cur-plan
                                                prev-plan true)))]
                       (if eligible?
                         (let [output (if node-ids
                                        (conj (:out (peek (:steps prev-plan)))
                                              new-e)
                                        plan-key)
                               choice (if-let [group (get groups new-e)]
                                        (enumeration/attribute-group
                                          prev-plan output group)
                                        (or (::priced-choice edge)
                                            (binary-plan
                                              db sources rules base-plans ratios
                                              build-cache
                                              prev-plan edge output)))]
                           (if choice
                             (let [entry
                                   (if (and score
                                            cur-plan
                                            (rank-pair? score cur-plan choice))
                                     (merge-ranked
                                       score plan-key memo/prefer-prefix
                                       cur-plan
                                       (pending prev-plan link-e output choice))
                                     (offer-extension
                                       cur-plan prev-plan link-e
                                       output choice))]
                               (if (identical? entry cur-plan)
                                 plans
                                 (assoc! plans plan-key entry)))
                             plans))
                         plans))
                     plans)))
               plans prev-key prev-key-set)))]
     (persistent!
       (reduce
         (fn [plans [key prefix]]
           (let [members (when-not node-ids (set key))
                 plans   (extend plans key members prefix)]
             (if-let [rival (::memo/rival prefix)]
               (extend plans key members (assoc rival ::secondary? true))
               plans)))
         (transient {}) prev-plans)))))

(def ^:private connected-pairs qog/connected-pairs)

(defn- dp-node-ids
  [component]
  (when (<= (count component) Long/SIZE)
    (into {} (map-indexed (fn [i e] [e i])) component)))

(defn- dp-key
  [node-ids entities ordered?]
  (if ordered?
    (reduce (fn [key e]
              (let [node (int (node-ids e))]
                (if key
                  (.append ^DPKey key node)
                  (DPKey/ordered node))))
            nil entities)
    (DPKey/canonical
      (reduce (fn [^long members e]
                (bit-set members (long (node-ids e))))
              0 entities))))

(defn- dp-initial-plans
  [base-plans node-ids]
  (persistent!
    (reduce-kv
      (fn [plans [e] plan]
        (assoc! plans (DPKey/ordered (int (node-ids e))) plan))
      (transient {}) base-plans)))

(defn- shrink-space
  ([plans node-ids] (shrink-space plans node-ids nil))
  ([plans node-ids score]
   (let [winners
         (persistent!
           (reduce
             (fn [m [k candidate]]
               (let [subset (if node-ids (.members ^DPKey k) (set k))
                     best   (get m subset)]
                 ;; Keep the last entry on a full tie.
                 (assoc! m subset
                         (cond
                           (nil? best) candidate
                           (and score
                                (rank-pair? score candidate best))
                           (merge-ranked score k memo/cheaper candidate best)
                           :else (memo/merge-prefixes memo/cheaper
                                                      candidate best)))))
             (transient {}) plans))]
     (persistent!
       (reduce-kv (fn [m subset best]
                    (assoc! m (if node-ids (DPKey/canonical (long subset))
                                subset) best))
                  (transient {}) winners)))))

(def ^:dynamic *remaining-work*
  "Layered search comparison. Bind nil for accumulated cost alone,
  :bound for one mandatory extension, :beam for all unmet nodes or
  :layer to include subset and rival comparisons. :priced buys those
  estimates only when the projected savings justify the planning work."
  nil)

(defn- rank-subsets? []
  (#{:layer :priced} *remaining-work*))

(defn- edge-price
  ^long [prefix ratios base ^SearchEdge edge]
  (let [source (.-source edge)]
    (loop [best Long/MAX_VALUE
           i    0]
      (if (or (zero? best) (= i (count (.-links edge))))
        best
        (let [link   (nth (.-links edge) i)
              visits (join/known-visits ratios prefix source link)
              work   (enumeration/extension-bound prefix link base visits)]
          (recur (min best work) (inc i)))))))

(defn- next-join-bound
  "Control for native prices, where the fixed setup charge is zero."
  [visit-edges targets ratios key prefix]
  (visit-edges (fn [^long best ^SearchEdge edge]
                 (min best (edge-price prefix ratios
                                       (targets [(.-target edge)]) edge)))
               Long/MAX_VALUE key nil))

(defn- target-price
  "All reverse and equality links into a target have the same hash and
  merge prices for a given visit count. Price the fewest visits once.
  Posting eligibility can depend on the individual link."
  [ratios base edges]
  (let [links (mapcat :links edges)
        ref   (some #(when (= :ref (:type %)) %) links)
        probe (some #(when (not= :ref (:type %)) %) links)]
    (cond
      (and ref
           (empty? (:steps base))) nil
      (::scan/posting-filter base)
      (fn [prefix]
        (reduce (fn [^long best edge]
                  (min best (edge-price prefix ratios base edge)))
                Long/MAX_VALUE edges))
      (nil? probe)
      (fn [prefix] (enumeration/extension-bound prefix ref base 0))
      :else
      (let [visits (vec (for [{:keys [source links]} edges
                              link links
                              :when (not= :ref (:type link))]
                          (join/visit-estimator ratios source link)))]
        (fn [prefix]
          (let [n (loop [i    0
                         best Long/MAX_VALUE]
                    (if (or (zero? best) (= i (count visits)))
                      best
                      (recur (inc i) (min best (long ((visits i) prefix))))))
                p (enumeration/extension-bound prefix probe base n)]
            (if ref
              (min p (enumeration/extension-bound prefix ref base 0))
              p)))))))

(defn- remaining-cost
  "Price each unmet node once at the current cardinality. Its cheapest
  incoming link may need a source we have yet to join. Assume that source
  is available, and reuse only the evidence already held by the planner."
  ^long [incoming prefix ^DPKey covered]
  (loop [i     0
         total 0]
    (if (= i (count incoming))
      total
      (let [[id price] (nth incoming i)]
        (recur (inc i)
               (if (.contains covered (int id))
                 total
                 (add-plan-cost total (long (price prefix)))))))))

(defn- prefix-ranker [visit-edges targets pairs ratios]
  (let [incoming
        (delay
          (into []
                (keep (fn [[id edges]]
                        (let [base (targets [(:target (first edges))])]
                          (when-let [price (target-price ratios base edges)]
                            [id price]))))
                (group-by :target-id pairs)))
        control? (= :bound *remaining-work*)
        score
        (fn [key entry]
          (let [prefix (join/pending-prefix entry)
                work   (if control?
                         (next-join-bound visit-edges targets ratios key prefix)
                         (remaining-cost @incoming prefix key))]
            (add-plan-cost (:cost entry) work)))]
    ;; Carry the width without forcing the delayed link estimators.
    (if (= :priced *remaining-work*)
      (with-meta score {::width (count targets)})
      score)))

(def ^:private ^:const beam-width 32)

(defn- buy-beam?
  "Price one possible replacement at the cut. The best discarded prefix
  must save enough over the last retained one to pay for the full sort."
  [ordered width size]
  (let [n      (unmet-count width (ffirst ordered))
        cutoff (val (nth ordered (dec beam-width)))
        ;; Even eliminating every cutoff row must pay for the ranking.
        limit  (* (double c/magic-cost-link-probe) n (long (:size cutoff)))]
    (if (> limit (search/estimate-price n size))
      (let [savings (reduce
                      (fn [^double best [_ entry]]
                        (max best (projected-savings n cutoff entry false)))
                      0.0 (drop beam-width ordered))]
        (search/estimate? :beam-estimate savings n size))
      (do (when evidence/*trace*
            (allowance/record! :beam-estimate :bypass))
          false))))

(defn- cheapest-prefixes [plans score]
  (let [width   (::width (meta score))
        ordered (when (or width (nil? score) evidence/*trace*)
                  (sort-by (comp :cost val) plans))]
    (if (and score
             (or (nil? width) (buy-beam? ordered width (count plans))))
      (let [rank (fn [[key entry :as pair]] [(score key entry) pair])
            kept (->> plans (map rank) (sort-by first)
                      (take beam-width) (mapv second))]
        (when evidence/*trace*
          (let [old (take beam-width ordered)]
            (allowance/record! :beam (if (= (set (map key kept))
                                            (set (map key old)))
                                      :unchanged :changed))))
        kept)
      (take beam-width ordered))))

(defn- limit-wide-layer
  ([plans] (limit-wide-layer plans nil))
  ([plans score]
   ;; Keep a bounded beam after switching to subsets. Compute each
   ;; frontier once and preserve traversal order on ties.
   (if (and (> (count plans) beam-width)
            (or (> (count plans) 128)
                (let [key (ffirst plans)]
                  (if (instance? DPKey key)
                    (not (.isOrdered ^DPKey key))
                    (set? key)))))
     (into (empty plans) (cheapest-prefixes plans score))
     plans)))

(defn- build-extension
  [db ^PendingExtension entry shrink?]
  (let [choice (.-choice entry)
        prev   (.-previous entry)]
    (when-let [bound (materialize-join-choice
                       db prev (.-source entry) (.-output entry) choice)]
      (let [plan (evidence/inherit-price
                   (join/inherit-key-sources prev bound)
                   (if (enumeration/choice? choice) choice prev))
            ctx  (::population/context prev)
            plan (if-let [entries (::placement/entries prev)]
                   (placement/track-prefix entries prev plan)
                   plan)]
        (cond-> (if ctx (join/extend-population ctx choice plan) plan)
          (:prefix-opportunity entry)
          (assoc :prefix-opportunity (:prefix-opportunity entry))
          ;; Extensions of the rival need a backpointer to the other order.
          (::secondary? prev) (assoc ::parent prev)
          shrink? (update :steps
                          (fn [ss]
                            (update-in ss [(dec (count ss)) :out] set))))))))

(defn- bind-prefixes
  ([db entry shrink?] (bind-prefixes db entry shrink? nil nil))
  ([db entry shrink? key score]
   (let [best  (build-extension db entry shrink?)
         other (::memo/rival entry)
         rival (when (and other
                          (or (nil? best)
                              (memo/prefix-opportunity other)
                              (memo/earlier-check? other entry)
                              (within-rival-budget? score key entry
                                                    other false)))
                 (build-extension db other shrink?))]
     (cond
       (nil? best) rival
       rival (assoc best ::memo/rival rival)
       :else best))))

(defn- finish-layer
  "Apply the order and width budgets before building steps. For a surviving
  subset keep at most one useful rival for the next extension."
  ([db layer node-ids order-limit budget?]
   (finish-layer db layer node-ids order-limit budget? nil))
  ([db layer node-ids order-limit budget? score]
   (let [shrink? (< (long order-limit) (count layer))
         subset  (when (and score
                            (rank-subsets?)
                            (or shrink?
                                (some-> ^DPKey (ffirst layer) .isOrdered
                                        false?)))
                   score)
         reduced (if shrink? (shrink-space layer node-ids subset) layer)
         kept    (if budget? (limit-wide-layer reduced score) reduced)
         plans   (persistent!
                   (reduce-kv
                     (fn [plans key entry]
                       (if-let [plan (bind-prefixes db entry shrink?
                                                    key subset)]
                         (assoc! plans key plan)
                         plans))
                     (transient (empty kept)) kept))]
     [plans (not (identical? kept reduced))])))

(defn- plan-tables
  "Return nil when a previously pruned search runs out of prefixes."
  [n initial-plans next-layer]
  (let [tables (doto (FastList. (int n)) (.add initial-plans))]
    (loop [depth   1
           pruned? false]
      (if (= depth n)
        tables
        (let [[layer cut?] (next-layer (.getLast tables))]
          (when-not (and pruned?
                         (empty? layer))
            (.add tables layer)
            (recur (inc depth) (or pruned? cut?))))))))

(defn- dp-table-key
  [table node-ids entities]
  (if node-ids
    (dp-key node-ids entities (.isOrdered ^DPKey (ffirst table)))
    entities))

(defn- execution-stage [plan root?]
  (cond-> (dissoc plan ::join/key-sources ::join/bindings
                  ::population/context ::placement/entries ::memo/check-sites
                  ::memo/rival ::secondary? ::parent)
    root? (dissoc ::join/merge-layout ::join/value-columns
                  ::join/filtered-keys ::join/ranges ::join/point-union
                  ::join/measured-visits)))

(defn- trace-finish
  [^List tables ^long n-1 node-ids finish]
  (loop [i     n-1
         plan  finish
         plans ()]
    (let [stage (execution-stage plan (zero? i))]
      (if (zero? i)
        (cons stage plans)
        (let [table (.get tables (dec i))
              in    (:in (first (:steps plan)))
              prev  (or (::parent plan)
                        (table (dp-table-key table node-ids in)))]
          (recur (dec i) prev (cons stage plans)))))))

(defn- trace-steps
  [^List tables ^long n-1 node-ids]
  (let [finals (vals (.get tables n-1))
        best   (reduce #(memo/merge-prefixes memo/cheaper %2 %1) finals)
        rival  (::memo/rival best)
        finish (if (memo/prefix-opportunity rival)
                 (enumeration/finish-grouping best rival)
                 best)]
    (trace-finish tables n-1 node-ids finish)))

(defn- dominated-reverse-sample? [child-base parent-base forward-link]
  (when (and child-base
             parent-base
             (seq (:sample (peek (:steps parent-base)))))
    (let [ceiling   (long (join/indexed-join-cost child-base forward-link
                                                  parent-base nil))
          remaining (- ceiling (long (:cost parent-base)))
          outer     (long (:size parent-base))]
      ;; Even at zero expansion the indexed join pays per outer row. A hash
      ;; join pays for the build-side base and both inputs. Preserve cost ties.
      (or (neg? remaining)
          (and (> (long (estimate-link-cost outer 0)) remaining)
               (or (< outer (long c/hash-join-min-input-size))
                   (> (long (estimate-hash-join-cost outer
                                                     (long (:size child-base))))
                      (- remaining (long (:cost child-base))))))))))

(defn- reference-pair-roots
  "With one reference between two entities the forward order is complete
  and needs no reverse fanout. Only that reverse order can use its sample."
  [nodes component bases]
  (let [[a b]   (seq component)
        a-links (:links (nodes a))
        b-links (:links (nodes b))
        a-link  (first a-links)
        b-link  (first b-links)]
    (if (and (= 1 (count a-links))
             (= 1 (count b-links))
             (= b (:tgt a-link))
             (= a (:tgt b-link))
             (= (:attr a-link) (:attr b-link)))
      (cond
        (and (= :ref (:type a-link))
             (= :_ref (:type b-link))
             (dominated-reverse-sample? (bases [a]) (bases [b]) a-link))
        (select-keys bases [[a]])

        (and (= :ref (:type b-link))
             (= :_ref (:type a-link))
             (dominated-reverse-sample? (bases [b]) (bases [a]) b-link))
        (select-keys bases [[b]])

        :else bases)
      bases)))

(defn- pair-driver
  "Only start with a root the ordinary planner would execute completely.
  Leave overlapping links, physical replay and custom evidence to search."
  [db nodes component]
  (let [[a b]  (sort-by #(:mcount (nodes %)) component)
        root   (nodes a)
        target (nodes b)
        link   (first (:links root))]
    (when (and (= 1 (count (:links root)) (count (:links target)))
               (= b (:tgt link))
               (#{:ref :_ref :val-eq} (:type link))
               (<= 1 (long (or (scan/exact-root-count root) 0))
                   (long c/init-exec-size-threshold))
               (scan/exact-root-count target)
               (db/local-db? db)
               (not (acq/configured? db))
               (not (evidence/estimator db)))
      a)))

(defn- pair-estimates
  "A forward lookup pays once per input. For an expansion, require the
  full degree total on the actual keys before stopping search."
  [db root link index ledger]
  (let [rows (:result (peek (:steps root)))
        n    (count rows)]
    (when (and rows
               (<= n (long c/init-exec-size-threshold)))
      (cond
        (= :ref (:type link)) [nil n]
        (zero? n) [0 0]
        :else
        (when-let [attr (or (:attr link) (get (:attrs link) (:tgt link)))]
          (when-some [total (acq/complete-total ledger db nil rows attr index)]
            [total total]))))))

(defn- bind-incumbent
  "Compare the remaining join against sampling or executing the other
  root and pricing another order. The first root has already executed."
  [db nodes root source base link index sizes [semi live]]
  (let [output  [source (:tgt link)]
        choices (enumeration/alternatives output root link index base sizes
                                          (some? semi) live)
        choice  (enumeration/select choices)]
    (when choice
      (let [target    (nodes (:tgt link))
            patterns  (search/pattern-count [(nodes source) target])
            price     (scan/acquisition-cost db target base)
            remaining (- (double (:cost choice)) (double (:cost root)))]
        (when-not (search/explore? :join-search remaining price patterns)
          (when-let [bound (enumeration/materialize
                             db root source output choice)]
            {:plan [(execution-stage root true) (execution-stage bound false)]
             :replan-acquisition price}))))))

(defn- prepare-base
  "Use the same population for pricing and evidence. Full search can
  inherit an already prepared root from this component's first pair."
  [populations base]
  (if (and populations
           base
           (nil? (::population/context base)))
    (join/prepare-population populations base)
    base))

(defn- start-pair
  "A failed binding or expensive continuation leaves both orders open.
  Pass the executed root and its measured expansion on to join search."
  [db nodes incoming required bindings materialized source populations]
  (let [link    (first (:links (nodes source)))
        target  (:tgt link)
        root    (prepare-base populations
                              (scan/base-plan db nodes source false true
                                              materialized))
        cols    (:cols (peek (:steps root)))
        index   (when root (join/index-by-link cols source link))
        base    (when (and index
                           (join/prefix-supplies-vars? cols (bindings source)))
                  (prepare-base populations
                                (scan/base-plan db nodes target false false
                                                materialized)))
        ledger  (when (and populations
                           base)
                  (join/join-ledger db source link root base))
        sizes   (when base (pair-estimates db root link index ledger))
        visits  (first sizes)]
    (when (and ledger
               sizes)
      (evidence/trace-native-join! @ledger sizes nil))
    (when root
      (let [choice (when sizes
                     (let [demand (edge-demand nodes incoming required bindings
                                               source target base)]
                       (bind-incumbent db nodes root source base link index
                                       sizes demand)))]
        (assoc choice :root
               (cond-> root
                 visits (join/remember-visits link index visits ledger)))))))

(defn- remaining-bases
  [db nodes component deferred materialized driver root]
  (if root
    (let [other (:tgt (first (:links (nodes driver))))
          base  (scan/base-plan db nodes other false true materialized)]
      (cond-> {[driver] root}
        base (assoc [other] base)))
    (scan/build-base-plans db nodes component deferred materialized)))

(defn- plan-component
  ([full? consumer witnesses checks db sources rules nodes incoming-link-counts
    required-vars component deferred]
   (plan-component full? consumer witnesses checks db sources rules nodes
                   incoming-link-counts required-vars component deferred
                   {} component nil))
  ([full? consumer witnesses checks db sources rules nodes incoming-link-counts
    required-vars component deferred groups dp-component entity-order]
   (let [n                 (count dp-component)
         ;; A deferred attribute scan still needs its owner after the join.
         required-vars     (into required-vars (map :owner) (vals groups))
         materialized-vars (plan-materialized-vars nodes required-vars)]
     ;; Both sampled join paths require a two-base component. Count
     ;; components here, separately from individual edge rejections.
     (when evidence/*trace*
       (swap! evidence/*trace* update-in [:component-sizes n] (fnil inc 0)))
     (if (= n 1)
       {:plan [(scan/base-plan db nodes (first component) true true
                               materialized-vars)]}
       (let [bindings    (req/join-bindings nodes component materialized-vars)
             populations (when witnesses
                           (population/context nodes component groups
                                               witnesses))
             ;; A paid replan must enumerate both orders.
             driver      (when (and (not full?)
                                    (= n 2)
                                    (empty? groups)
                                    (empty? deferred)
                                    (nil? consumer)
                                    (nil? checks)
                                    (nil? pricing/*profile*)
                                    (nil? memo/*select-plan*))
                           (pair-driver db nodes component))
             opening     (when driver
                           (start-pair db nodes incoming-link-counts
                                       required-vars bindings materialized-vars
                                       driver populations))
             incumbent   (:plan opening)
             base-plans  (when-not incumbent
                           (remaining-bases db nodes component deferred
                                            materialized-vars driver
                                            (:root opening)))
             base-plans  (fanout/guard-bases db nodes base-plans)
             ;; Strip population descriptions along with the other search
             ;; annotations when tracing the winning execution plan.
             base-plans  (if (and populations
                                  base-plans)
                           (update-vals base-plans
                                        (partial prepare-base populations))
                           base-plans)
             node-ids    (dp-node-ids dp-component)]
         (cond
           incumbent (dissoc opening :root)
           (or (empty? base-plans)
               (not (bases-deliver? base-plans bindings))) {:plan [nil]}
           :else
           (let [raw-pairs     (into (vec (connected-pairs nodes component))
                                     (map (fn [[id {:keys [owner]}]]
                                            [owner id]))
                                     groups)
                 targets       (join/prepare-join-targets base-plans nodes)
                 pairs         (prepare-edges raw-pairs node-ids nodes targets
                                              incoming-link-counts required-vars
                                              groups bindings)
                 predecessors  (when (seq entity-order)
                                 (into {}
                                       (map-indexed
                                         (fn [i e]
                                           [e (set (take i entity-order))]))
                                       entity-order))
                 initial-bases (cond
                                 (seq entity-order)
                                 (select-keys targets [[(first entity-order)]])

                                 ;; Reverse probes can be cheaper after
                                 ;; an existence check removes outer rows.
                                 (and (= n 2)
                                      (nil? checks)
                                      (empty? groups)
                                      (<= 2 (long c/plan-search-max)))
                                 (reference-pair-roots nodes component targets)

                                 :else targets)
                 initial-bases (if consumer
                                 (enumeration/ordered-bases
                                   db initial-bases consumer nodes)
                                 initial-bases)
                 initial-bases
                 (if (and checks
                          (< 1 (long placement/*max-orders*))
                          (empty? groups)
                          (or (< 3 n)
                              (< (long c/plan-search-max) (* n (dec n)))))
                   (let [entries (req/clause-entries #{} {} checks)]
                     (update-vals initial-bases
                                  (partial placement/track-prefix entries nil)))
                   initial-bases)
                 choices       (when (and (= n 2)
                                          (= 2 (count initial-bases))
                                          (nil? consumer)
                                          (nil? checks)
                                          (empty? groups)
                                          (<= 2 (long c/plan-search-max)))
                                 (enumeration/competing-orders
                                   db initial-bases pairs))
                 ;; A replay selects one of the two already priced
                 ;; directions. Keep the ordinary edge and binding path.
                 initial-bases
                 (if (and choices
                          (:replay-join pricing/*profile*)
                          (= 1 (count choices)))
                   (select-keys initial-bases [[(ffirst choices)]])
                   initial-bases)
                 visit-edges   (frontier-reducer
                                 (if choices
                                   (mapv #(assoc % ::priced-choice
                                                 (choices (:source %))) pairs)
                                   pairs)
                                 node-ids)
                 initial-plans (if node-ids
                                 (dp-initial-plans initial-bases node-ids)
                                 initial-bases)
                 n-1           (dec n)
                 pn            (min (long c/plan-search-max) (* n n-1))
                 rank?
                 (and *remaining-work*
                      (or (< 6 n)
                          (and (rank-subsets?)
                               (< 3 n)))
                      node-ids
                      (nil? entity-order)
                      (empty? groups)
                      (nil? checks)
                      (nil? consumer)
                      (nil? pricing/*profile*)
                      (every? (fn [edge]
                                (every? #(#{:ref :_ref :val-eq} (:type %))
                                        (:links edge)))
                              pairs))]
             (loop [budget? true]
               (let [ratios      (ConcurrentHashMap.)
                     build-cache (IdentityHashMap.)
                     score       (when (and budget?
                                            rank?)
                                   (prefix-ranker visit-edges targets pairs
                                                  ratios))
                     next-layer
                     (fn [previous]
                       (let [score  (when score
                                      (layer-ranker score targets previous))
                             subset (when (and score
                                               (rank-subsets?)
                                               (some-> ^DPKey (ffirst previous)
                                                       .isOrdered false?))
                                      score)
                             layer  (plans db sources rules node-ids visit-edges
                                           targets groups predecessors previous
                                           ratios build-cache subset)]
                         (finish-layer db layer node-ids pn budget? score)))
                     tables      (plan-tables n initial-plans next-layer)]
                 (cond
                   ;; Directed links and prerequisites can leave a cheap prefix
                   ;; without a legal completion. Retry with fresh search
                   ;; evidence.
                   (nil? tables) (recur false)
                   (empty? (.get ^List tables n-1)) {:plan [nil]}
                   :else
                   (let [finals    (vals (.get ^List tables n-1))
                         ordinary  (trace-steps tables n-1 node-ids)
                         free?     (and (empty? groups)
                                        (nil? entity-order))
                         rival     (when (and free?
                                              (= n 3)
                                              probe/*budget*
                                              (= 3 (count nodes))
                                              (= 1 (count sources)))
                                     (probe/rival-finish db ordinary finals))
                         trace     #(trace-finish tables n-1 node-ids %)
                         incumbent (or (when rival (trace rival))
                                       (when free?
                                         (siblings/prefer-filtered-sibling
                                           db sources rules base-plans ratios
                                           build-cache ordinary))
                                       ordinary)
                         incumbent
                         (if memo/*select-plan*
                           (memo/*select-plan*
                             [:join-order component] incumbent
                             (->> finals
                                  (mapcat memo/prefixes)
                                  (sort-by :cost)
                                  (map trace)
                                  (remove #(= incumbent %))
                                  distinct))
                           incumbent)]
                     (cond-> {:plan incumbent}
                       ;; Avoid replaying small joins whose prefixes
                       ;; fit the existing eager execution allowance.
                       (and checks
                            free?
                            (or (< 1 (count checks))
                                (next finals)
                                (::memo/rival (first finals)))
                            (some #(> (long (:size %))
                                      (long c/init-exec-size-threshold))
                                  incumbent))
                       (assoc :orders
                              (into [] (comp (mapcat memo/prefixes)
                                             (map trace))
                                    finals))))))))))))))

(def ^:private connected-components qog/connected-components)

(defn- replan-quote
  "Reopening a source plans every pattern again. Only unfinished joins
  offer savings. Their roots must run again on a hit, so include them in
  the execution ceiling. Keep only prices and the reader revision."
  [db nodes selected]
  (when (some :replan-acquisition selected)
    (let [pending (filter :replan-acquisition selected)]
      {:revision    (evidence/revision db)
       :patterns    (search/pattern-count (vals nodes))
       :acquisition (reduce (fn [^double n component]
                              (+ n (double (:replan-acquisition component))))
                            0.0 pending)
       :work        (reduce (fn [^double n component]
                              (+ n (cost/final-plan-cost (:plan component))))
                            0.0 pending)})))

(defn- plan-components
  [db sources rules nodes required-vars projected-vars witnesses consumer
   checks full?]
  (let [cc              (connected-components nodes)
        hint            (when (and consumer
                                   (= 1 (count cc)))
                          (enumeration/grouping-hint db nodes consumer))
        checks          (when (= 1 (count cc)) checks)
        plan-component  (partial plan-component full? hint witnesses checks)
        incoming-counts (incoming-link-counts nodes)
        components      (mapv
                          (fn [component]
                            [component
                             (deferred/deferred-base-sample-entities
                               db nodes component projected-vars)])
                          cc)
        deferred        (into #{} (mapcat second) components)
        alternatives
        (if (= 1 (count components))
          (let [[component deferred] (first components)]
            [(deferred/component-plan-alternatives
               plan-component
               db sources rules nodes incoming-counts required-vars
               component deferred)])
          (map+ (bound-fn [[component deferred]]
                  (deferred/component-plan-alternatives
                    plan-component
                    db sources rules nodes incoming-counts required-vars
                    component deferred))
                components))
        prepare         #(->> %
                              (deferred/order-local-filter-alternative db)
                              (deferred/order-reference-filter-alternative db))
        alternatives    (mapv prepare alternatives)
        {:keys [plan orders]} (first alternatives)
        choice          (when (seq orders)
                          (let [scalar? shape/scalar-comparison-predicate?
                                select  (cond
                                          (not (scalar? (first checks)))
                                          placement/select-order
                                          (and (not (scalar? (second checks)))
                                               (<= (count checks) 2))
                                          placement/select-prefix
                                          :else
                                          placement/select-filtered-order)]
                            (select db plan
                                    (map #(:plan (prepare {:plan %})) orders)
                                    checks)))
        selected        (if choice [choice] alternatives)
        plans           (mapv #(->> (vec (:plan %))
                                    (scan/select-initial-scan db nodes)
                                    (join/annotate-sip-targets db))
                              selected)
        finish          (when hint (peek (first plans)))]
    (when evidence/*trace*
      (when-let [reason (cond
                          (next cc) :multiple-components
                          (nil? checks) :no-check
                          (empty? orders) :no-retained-orders
                          (not (shape/scalar-comparison-predicate?
                                 (first checks))) :non-scalar
                          (nil? choice) :no-candidate)]
        (swap! evidence/*trace* update-in [:prefix-exclusions reason]
               (fnil inc 0))))
    {:plans
     (if (and finish
              (:estimated-groups hint)
              (not (:group-estimate finish))
              (not (:prefix-opportunity finish)))
       (assoc-in plans [0 (dec (count (first plans))) :group-estimate]
                 (select-keys hint [:consumer :estimated-groups]))
       plans)
     :replan (replan-quote db nodes selected)
     :decision (:decision choice)
     :deferred deferred
     :attribute-group-planning
     (not-empty (mapv :attribute-group-planning
                      (filter :attribute-group-planning alternatives)))}))

(defn- strip-step-result
  "Plan entries survive writes. An executable result belongs to its read view,
   and each sampled step can hold a list of tuple arrays. Keep its cardinality
   for costing. Consumers needing actual keys can sample the current DB."
  [step]
  (let [sample-size (when (instance? List (:sample step))
                      (.size ^List (:sample step)))
        step        (cond-> step
                      (contains? step :tgt-steps)
                      (update :tgt-steps (fn [steps]
                                           (mapv strip-step-result steps)))

                      (contains? step :join-steps)
                      (update :join-steps (fn [steps]
                                            (mapv strip-step-result steps)))

                      sample-size
                      (assoc :sample-size sample-size))]
    (cond-> (assoc step :result nil :sample nil)
      (#{:or-join :not-join} (qplan/step-type step))
      (assoc :sources nil :rules nil))))

(defn- strip-result
  [plans]
  (mapv (fn [plan-vec]
          (mapv #(update % :steps (fn [steps]
                                    (mapv strip-step-result steps)))
                plan-vec))
        plans))

(defn- per-query-step?
  [step]
  (or (:pred step) (some (comp :pred second) (:attrs-v step))
      (#{:or-join :not-join} (qplan/step-type step))
      (some per-query-step? (:tgt-steps step))
      (some per-query-step? (:join-steps step))))

(defn- bind-plan-sources
  "Bind execution sources and fork the argument buffers of cached predicates."
  [plans sources rules]
  (letfn [(bind-step [step]
            (cond-> step
              (:pred step) (update :pred qpred/fork-for-query)
              (some (comp :pred second) (:attrs-v step))
              (update :attrs-v
                      (fn [attrs]
                        (mapv (fn [[a opts :as entry]]
                                (if (:pred opts)
                                  [a (update opts :pred qpred/fork-for-query)]
                                  entry)) attrs)))
              (#{:or-join :not-join} (qplan/step-type step))
              (assoc :sources sources :rules rules)
              (contains? step :tgt-steps)
              (update :tgt-steps #(mapv bind-step %))
              (contains? step :join-steps)
              (update :join-steps #(mapv bind-step %))))]
    (mapv (fn [component]
            (mapv #(update % :steps (fn [steps] (mapv bind-step steps)))
                  component))
          plans)))

(defrecord ^:private PlanSource
    [store-key owner schema opts runtime-opts udf-generation])

(defn- plan-source
  [^DB database]
  (let [store (.-store database)]
    (->PlanSource (pc/store-key store)
                  (view/environment (.-lmdb ^Store store))
                  (i/schema store) (i/opts store) (db/runtime-opts database)
                  (udf/generation (db/udf-registry database)))))

(defn- current-plan-source?
  [^PlanSource saved ^DB database]
  (let [store (.-store database)]
    (and (not (i/closed? store))
         (view/same-environment? (.-owner saved) (.-lmdb ^Store store))
         (identical? (.-schema saved) (i/schema store))
         (identical? (.-opts saved) (i/opts store))
         (identical? (.-runtime-opts saved) (db/runtime-opts database))
         (= (.-udf-generation saved)
            (udf/generation (db/udf-registry database))))))

(defn- plan-sources [sources]
  (into {} (map (fn [[source database]]
                  [source (when (instance? DB database)
                            (plan-source database))]))
        sources))

(defn- current-plan-sources?
  [saved sources]
  (and (= (count saved) (count sources))
       (reduce-kv
         (fn [_ source state]
           (let [database (get sources source)]
             (if (and (contains? sources source)
                      (if state
                        (and (instance? DB database)
                             (current-plan-source? state database))
                        (not (instance? DB database))))
               true
               (reduced false))))
         true saved)))

(defn- source-revisions
  "Keep prices for a pinned query on the same revisions as its evidence.
  A writer or simulated overlay has no stable revision for plan reuse."
  [sources]
  (reduce-kv
    (fn [revisions source database]
      (if (instance? DB database)
        (if-some [revision (evidence/revision database)]
          (assoc revisions source revision)
          (reduced nil))
        revisions))
    {} sources))

(defn- plan-runtime-key [parsed-q rules sources]
  (let [qualified (:qwhere-qualified-fns parsed-q)
        runtime   (if (or rules (seq qualified))
                    [qresolve/*resolver-mode* rules qualified]
                    qresolve/*resolver-mode*)]
    ;; A replay must neither consume nor publish ordinary cached plans.
    (when-not pricing/*profile*
      (if (snapshot/scoped?)
        (when-let [revisions (source-revisions sources)]
          [runtime revisions])
        runtime))))

(defn- function-bindings [parsed-q]
  (when-not (qresolve/server-safe-resolver?)
    (when-let [names (seq (:qwhere-qualified-fns parsed-q))]
      (into {} (map (fn [sym] [sym (qresolve/resolve-sym sym)])) names))))

(defn- reusable-expression?
  "Value-based scan filters. Other callables can observe object identity,
  dynamic bindings or mutable captures and require a fresh plan."
  [expr]
  (cond
    (list? expr)
    (and (contains? '#{like not-like = == not= != < <= > >= and or not
                       even? odd? pos? neg? zero?} (first expr))
         (every? reusable-expression? (rest expr)))
    (vector? expr)
    (= :datalevin.query.optimizer.range/prefix-domain (first expr))
    (map? expr) (and (every? #{:escape} (keys expr))
                     (every? #(or (nil? %) (char? %) (false? %)) (vals expr)))
    :else (or (nil? expr) (symbol? expr) (keyword? expr) (string? expr)
              (boolean? expr) (char? expr) (number? expr))))

(defn- clause-key [{:keys [pred] :as clause}]
  (if-let [forms (:datalevin.query.optimizer.range/residuals (meta pred))]
    (if (every? reusable-expression? forms)
      (assoc clause :pred forms)
      clause)
    clause))

(defn- node-key [node]
  (reduce (fn [node k]
            (if (some :pred (get node k))
              (update node k #(mapv clause-key %))
              node))
          node [:bound :free]))

(defn- cache-data? [x]
  (cond
    (map? x) (reduce-kv (fn [_ k v]
                          (if (and (cache-data? k)
                                   (cache-data? v))
                            true
                            (reduced false)))
                        true x)
    (vector? x) (loop [i 0]
                  (or (= i (count x))
                      (and (cache-data? (nth x i))
                           (recur (inc i)))))
    (coll? x) (every? cache-data? x)
    (ifn? x) (or (symbol? x) (keyword? x))
    :else true))

(defn- assoc-source-plan
  [context src plans deferred attribute-group-planning decision]
  (when-let [prefix (:prefix-acquisition decision)]
    (when qe/*explain*
      (vswap! qe/*explain* assoc :prefix-acquisition
              (assoc prefix :cache-hit? (:cache-hit? decision)))))
  (let [context (cond-> (assoc-in context [:plan src] plans)
                  decision (assoc ::decision decision))
        context
        (if (seq deferred)
          (assoc-in context [:deferred-base-samples src]
                    (vec (sort-by str deferred)))
          (let [remaining (not-empty
                            (dissoc (:deferred-base-samples context) src))]
            (cond-> (dissoc context :deferred-base-samples)
              remaining (assoc :deferred-base-samples remaining))))]
    (if (seq attribute-group-planning)
      (assoc-in context [:attribute-group-planning src]
                attribute-group-planning)
      (let [remaining (not-empty
                        (dissoc (:attribute-group-planning context) src))]
        (cond-> (dissoc context :attribute-group-planning)
          remaining (assoc :attribute-group-planning remaining))))))

(defn resolve-original-clauses
  "Exhausting the legal prefixes says nothing about the answer. Restore
  every clause, including predicates absorbed into the graph, on the
  original inputs. Discard partial plans for all sources."
  [context]
  (assoc context :plan nil :graph nil :opt-clauses []
         :optimizable-or-joins [] :optimizable-not-joins []
         :late-clauses (get-in context [:parsed-q :qorig-where])))

(defn- placement-context? [{:keys [sources rels parsed-q]} src]
  (let [database (sources src)]
    (and (= '$ src)
         (empty? rels)
         (instance? DB database)
         (not (db/writing? database))
         (not (db/pending-tx-cache? database))
         (every? #(or (instance? datalevin.parser.Pattern %)
                      (instance? datalevin.parser.Not %)
                      (and (instance? datalevin.parser.Predicate %)
                           (shape/scalar-comparison-predicate? (dp/source %))))
                 (:qwhere parsed-q)))))

(defn- prefix-filters
  "Limit trials to numeric comparisons with a known cost for any remaining
  existence check. Never run arbitrary user calls on a speculative prefix."
  [database nodes clauses checks]
  (let [schema   (db/-schema database)
        numeric? (into (set (keys nodes))
                       (keep (fn [{:keys [attr var]}]
                               (when (#{:db.type/ref :db.type/long}
                                       (:db/valueType (schema attr)))
                                 var)))
                       (mapcat :free (vals nodes)))
        [head inputs body :as check]
        (some-> (first checks) shape/strip-clause-source)]
    (when (and (instance? Store (:store database))
               (not (acq/provider database))
               (not (evidence/estimator database))
               (every? (fn [clause]
                         (and (shape/scalar-comparison-predicate? clause)
                              (= 3 (count (first clause)))
                              (every? numeric? (rest (first clause)))))
                       clauses)
               (or (< 1 (count clauses))
                   (< 1 (count checks))
                   (empty? checks)
                   (and (= 1 (count checks))
                        (= 'not-join head)
                        (= 3 (count check))
                        (shape/eav-pattern? body)
                        (= inputs [(first body)])
                        (contains? nodes (first body))
                        (schema (second body))
                        (not= :db.cardinality/many
                              (:db/cardinality (schema (second body)))))))
      (into (vec clauses) checks))))

(defn- order-checks
  "Compare keyed checks and numeric filters on retained join orders."
  [{:keys [graph late-clauses optimizable-not-joins] :as context} src nodes]
  (let [n      (count optimizable-not-joins)
        orders (long placement/*max-orders*)
        scalar (and (seq late-clauses)
                    (< 2 (count nodes))
                    (< 1 orders))]
    (when (and (or scalar
                   (and (empty? late-clauses)
                        (pos? n)
                        (or (< 1 orders)
                            (and (= 1 orders)
                                 (< 1 n)))))
               (= placement/*strategy* :cost)
               (< 1 (count nodes))
               (= 1 (count graph))
               (placement-context? context src))
      (if scalar
        (prefix-filters (get-in context [:sources src]) nodes
                        late-clauses optimizable-not-joins)
        optimizable-not-joins))))

(defn- plan-entry
  [bindings sources {:keys [plans replan] :as choice}]
  (cond-> {:bindings   bindings
           :sources    sources
           :store-keys (into [] (keep :store-key) (vals sources))
           :bind-sources?
           (boolean (some per-query-step?
                          (mapcat :steps (mapcat identity plans))))
           :plans      (strip-result plans)
           :decision   (:decision choice)
           :deferred   (:deferred choice)
           :attribute-group-planning (:attribute-group-planning choice)}
    replan (assoc :replan (assoc replan :ticket (atom false)
                                        :hits (AtomicLong.)))))

(defn- replan-action
  "Only stable readers refresh estimates or accumulate hits toward a search.
  A writer can reuse the plan even though it has no revision to compare."
  [db {:keys [revision work acquisition patterns hits]}]
  (when-some [current (evidence/revision db)]
    (cond
      (not= revision current) :refresh
      (search/explore? :replan-search
                       (* (double work) (.incrementAndGet ^AtomicLong hits))
                       (double acquisition) (long patterns)) :explore)))

(defn- claim-replan [db {:keys [ticket] :as replan}]
  (when-not @ticket
    (when-let [action (replan-action db replan)]
      (when (compare-and-set! ticket false true)
        action))))

(defn- publish-plan!
  [^LRUCache cache k cached refresh bindings state sources choice]
  (let [entry (if (and (not (allowance/constrained?))
                       (placement/cacheable-decision? (:decision choice)))
                (plan-entry bindings state choice)
                ;; Retire the paid quote even if we cannot keep the new plan.
                (when refresh (dissoc cached :replan)))]
    (when entry
      ;; A concurrent miss must not overwrite a promoted entry.
      (pc/put! cache k entry
               #(and (identical? cached (.get cache k))
                     (current-plan-sources? state sources))))))

(defn build-plan
  "Generate a query plan that looks like this:

  [{:op :init :attr :name :val \"Tom\" :out #{?e} :vars [?e]
    :cols [?e]}
   {:op :merge-scan  :attrs [:age :friend] :preds [(< ?a 20) nil]
    :vars [?a ?f] :in #{?e} :index 0 :out #{?e} :cols [?e :age :friend]}
   {:op :link :attr :friend :var ?e1 :in #{?e} :index 2
    :out #{?e ?e1} :cols [?e :age :friend ?e1]}
   {:op :merge-scan :attrs [:name] :preds [nil] :vars [?n] :index 3
    :in #{?e ?e1} :out #{?e ?e1} :cols [?e :age :friend ?e1 :name]}]

  :op here means step type.
  :result-set will be #{} if there is any clause that matches nothing."
  [{:keys [graph sources rules parsed-q] :as context}]
  (if graph
    (let [runtime-key (plan-runtime-key parsed-q rules sources)
          bindings    (function-bindings parsed-q)]
      (unreduced
        (reduce-kv
          (fn [c src nodes]
            (let [^DB db         (sources src)
                  consumer       (req/for-source context src)
                  required-vars  (:required consumer)
                  projected-vars (:find consumer)
                  witnesses
                  (when (and (< 1 (count nodes))
                             (evidence/detailed? db))
                    (population/witnesses (req/result parsed-q consumer)))
                  group
                  (when (and agg/*unique-group-aggregation?*
                             (nil? (:datalevin.query.execute/result-policy
                                     context))
                             (< 1 (count nodes))
                             (= 1 (count graph))
                             (empty? (:rels context))
                             (empty? (:late-clauses context))
                             (empty? (:optimizable-not-joins context)))
                    (req/grouped-count parsed-q))
                  ;; A materialization bound is only valid on the reader
                  ;; that established it. Unpinned plans cannot use it.
                  group-key
                  (when group
                    (cond-> [group (> (long c/query-pipe-batch-size) 1)]
                      (some #(scan/membership-shape? (:key group) %)
                            (vals nodes))
                      (conj (evidence/revision db)
                            c/hash-join-max-probe-keys)))
                  checks         (order-checks context src nodes)
                  check-key      (when checks
                                   [checks (placement/settings)
                                    c/plan-search-max
                                    (or (evidence/revision db)
                                        (i/max-tx (.-store db)))])
                  k              [(pc/store-key (.-store db))
                                  (update-vals nodes node-key) required-vars
                                  projected-vars runtime-key witnesses
                                  group-key check-key (posting-limit)
                                  (if (= :priced *remaining-work*)
                                    [:priced search/*planning-per-target*]
                                    *remaining-work*)]
                  cache          pc/*plan-cache*
                  cacheable?     (and runtime-key
                                      (not (allowance/constrained?))
                                      (cache-data? k))
                  cached         (when cacheable? (.get ^LRUCache cache k))
                  hit?           (and cached
                                      (= (:bindings cached) bindings)
                                      (current-plan-sources?
                                        (:sources cached) sources))
                  ;; Other readers can run the stripped plan while one
                  ;; caller refreshes the estimates or explores both orders.
                  replan         (when hit? (:replan cached))
                  refresh        (when replan (claim-replan db replan))]
              (allowance/record! :plan-cache
                                 (cond refresh :replan
                                       hit? :hit
                                       cacheable? :miss
                                       :else :skip))
              (if (and hit?
                       (not refresh))
                (assoc-source-plan
                  c src
                  (if (:bind-sources? cached)
                    (bind-plan-sources (:plans cached) sources rules)
                    (:plans cached))
                  (:deferred cached)
                  (:attribute-group-planning cached)
                  (some-> (:decision cached) (assoc :cache-hit? true)))
                (try
                  (let [source-state (plan-sources sources)
                        nodes        (scan/update-nodes db nodes src group)
                        ;; Pass fresh observations to the offline counter
                        ;; through this invocation, outside the plan cache.
                        stamp        (when (::scan/retain? parsed-q)
                                       (view/capture db))
                        c            (cond-> c
                                       stamp
                                       (assoc-in [::base-scans src]
                                                 {:database db :stamp stamp
                                                  :graph (graph src)
                                                  :nodes nodes}))]
                    ;; A zero count has already been verified against the actual
                    ;; index by scan-evidence. Since every graph node is
                    ;; conjunctive, no sampling or enumeration can make
                    ;; this component satisfiable.
                    (if (some #(zero? (long (:mcount %))) (vals nodes))
                      (reduced (assoc c :result-set #{}))
                      (let [{:keys [plans deferred decision
                                    attribute-group-planning]
                             :as choice}
                            (if (< 1 (count nodes))
                              (plan-components
                                db sources rules nodes required-vars
                                projected-vars witnesses group checks
                                (= refresh :explore))
                              {:plans
                               [[(scan/base-plan
                                   db nodes (ffirst nodes) true true
                                   (plan-materialized-vars
                                     nodes required-vars))]]
                               :deferred                 #{}
                               :attribute-group-planning nil})]
                        (if (some #(some nil? %) plans)
                          (reduced (resolve-original-clauses context))
                          (do (when cacheable?
                                (publish-plan! cache k cached refresh bindings
                                               source-state sources choice))
                              (assoc-source-plan
                                c src plans deferred
                                attribute-group-planning
                                (some-> decision
                                        (assoc :cache-hit? false))))))))
                  (finally
                    ;; Only an unfinished attempt can reuse the old ticket.
                    (when (and refresh
                               (identical? cached (.get ^LRUCache cache k)))
                      (reset! (:ticket replan) false)))))))
          context graph)))
    context))

(defn- existence-placement
  [{:keys [parsed-q sources rules] :as context} src plans clauses]
  (let [database (sources src)
        fallback {:site     (dec (count plans))
                  :strategy :late
                  :reason   :unsupported-context}
        decision (::decision context)]
    (cond
      (not (placement-context? context src)) fallback
      (and (:order decision)
           (= clauses (:optimizable-not-joins context))
           (placement/valid-site? plans clauses decision))
      (dissoc decision :prefix-acquisition)
      :else
      (let [store      (.-store ^DB database)
            ;; Scoped keys already identify every input's native reader.
            tx         (when-not (snapshot/scoped?) (i/max-tx store))
            runtime    (plan-runtime-key parsed-q rules sources)
            cache      pc/*plan-cache*
            key
            [::existence-placement (pc/store-key store) tx
             (select-keys parsed-q [:qorig-where :qorig-find :qwith]) clauses
             (mapv
               (fn [p]
                 [(:cost p) (:size p)
                  (mapv (fn [s] [(qplan/step-type s) (:cols s) (:attr s)
                                 (:index s)
                                (mapv first (:attrs-v s))]) (:steps p))])
               plans)
             runtime (placement/settings)]
            bindings   (function-bindings parsed-q)
            cacheable? (and runtime
                            (not (allowance/constrained?))
                            (cache-data? key))
            cached     (when cacheable? (.get ^LRUCache cache key))]
        (if (and cached
                 (= (:bindings cached) bindings)
                 (current-plan-sources? (:sources cached) sources))
          (assoc (:decision cached) :cache-hit? true)
          (let [state    (plan-sources sources)
                decision (placement/select database plans clauses)]
            (when (and cacheable?
                       (not (allowance/constrained?))
                       (placement/cacheable-decision? decision))
              (pc/put!
                cache key
                {:bindings   bindings
                 :sources    state
                 :store-keys (into [] (keep :store-key) (vals state))
                 :decision   decision}
                #(and (or (nil? tx) (= tx (i/max-tx store)))
                      (current-plan-sources? state sources))))
            (assoc decision :cache-hit? false)))))))

(defn plan-not-joins
  "Schedule scalar comparisons at their first bound site, then place keyed
  existence checks by estimated total work. Unlinked clauses stay late."
  [context]
  (let [prefix (:prefix-acquisition (::decision context))
        spent  (long (or (:sample-work prefix) 0))
        place  (if (and (nil? placement/*budget*)
                        (not (:cache-hit? (::decision context)))
                        (pos? spent)
                        (seq (:optimizable-not-joins context)))
                 (fn [ctx src plans clauses]
                   (binding [placement/*max-rows*
                             (- (long placement/*max-rows*) spent)]
                     (existence-placement ctx src plans clauses)))
                 existence-placement)]
    (dissoc (filters/plan-not-joins context place) ::decision)))

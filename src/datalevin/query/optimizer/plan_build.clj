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
   [datalevin.constants :as c]
   [datalevin.db :as db]
   [datalevin.interface :as i]
   [datalevin.parser :as dp]
   [datalevin.query-util :as qu]
   [datalevin.query.optimizer.estimates
    :refer [estimate-hash-join-cost estimate-link-cost incoming-link-counts]]
   [datalevin.query.optimizer.existence :as existence]
   [datalevin.query.optimizer.existence-placement :as placement]
   [datalevin.query.optimizer.terminal-probe :as probe]
   [datalevin.query.optimizer.fanout-probe :as fanout]
   [datalevin.query.optimizer.graph :as qog]
   [datalevin.query.optimizer.plan-build.deferred :as deferred]
   [datalevin.query.optimizer.plan-build.filters :as filters]
   [datalevin.query.optimizer.plan-build.join :as join]
   [datalevin.query.optimizer.plan-build.scan :as scan]
   [datalevin.query.optimizer.plan-build.siblings :as siblings]
   [datalevin.query.plan :as qplan]
   [datalevin.query.plan-cache :as pc]
   [datalevin.query.predicate :as qpred]
   [datalevin.query.resolve :as qresolve]
   [datalevin.udf :as udf]
   [datalevin.util :as u :refer [map+]])
  (:import
   [java.lang.ref WeakReference]
   [java.util IdentityHashMap List]
   [java.util.concurrent ConcurrentHashMap]
   [datalevin.db DB]
   [datalevin.storage Store]
   [datalevin.utl DPKey LRUCache]
   [org.eclipse.collections.impl.list.mutable FastList]))

(defonce ^:private plan-cache-provider* (atom nil))

(defn set-plan-cache-provider!
  [f]
  (reset! plan-cache-provider* f))

(def ^:private fallback-plan-cache (LRUCache. c/query-result-cache-size))

(defn- plan-cache ^LRUCache []
  (if-let [f @plan-cache-provider*] (f) fallback-plan-cache))

(defn merge-pred-options
  [v clause]
  (scan/merge-pred-options v clause))

(defn ^:no-doc initialization-step
  "Emit the existing native initialization for one complete fixed attribute.
  This is pure: no metadata refresh, statistics, cache, sampling or read is
  needed to choose between a single pattern's physical alternatives. The
  caller validates its schema and supplies nil for an unobserved value."
  [entity attribute value-variable]
  (scan/initialization-step entity attribute value-variable))

(defn ^:no-doc entity-lookup-step
  "Emit the native merge scan for a single attribute over an entity-key spool.
  Like initialization-step this is pure; schema and read ownership stay with
  the caller. nil value-variable means each matching entry needs no payload."
  [entity attribute value-variable]
  (scan/entity-lookup-step entity attribute value-variable))

(defn ^:no-doc value-lookup-step
  "Emit the native equal-value link over a distinct value-key spool. The
  caller admits keys, validates the pinned schema and owns read execution."
  [entity attribute value-variable]
  (scan/value-lookup-step entity attribute value-variable))

(defn writing?
  [db]
  (scan/writing? db))

(defn multi-key-result-size
  "Estimate selectivity contributed by additional equality keys.
  Full independence is too aggressive for graph data, so each extra key
  contributes the square root of its observed value-domain cardinality."
  [db link-e link prev-plan new-base-plan result-size]
  (join/multi-key-result-size db link-e link prev-plan new-base-plan result-size))

(def find-index qplan/find-index)

;; These private entry points are used by the sibling optimizer tests.
#_{:clj-kondo/ignore [:unused-private-var]}
(def ^:private base-plan scan/base-plan)
#_{:clj-kondo/ignore [:unused-private-var]}
(def ^:private merge-scan-step scan/merge-scan-step)
#_{:clj-kondo/ignore [:unused-private-var]}
(def ^:private e-plan join/e-plan)
#_{:clj-kondo/ignore [:unused-private-var]}
(def ^:private indexed-join-cost join/indexed-join-cost)
#_{:clj-kondo/ignore [:unused-private-var]}
(def ^:private merge-join-cols join/merge-join-cols)
#_{:clj-kondo/ignore [:unused-private-var]}
(def ^:private join-output-width join/join-output-width)
#_{:clj-kondo/ignore [:unused-private-var]}
(def ^:private order-local-filters deferred/order-local-filters)

(defn- plan-materialized-vars
  "Variables whose values must survive their originating index scan. Base
   samples retain every value; this set only marks predicate-local values for
   removal when a base scan is fused into an expansion."
  [nodes required-vars]
  (let [clauses      (mapcat #(concat (:bound %) (:free %)) (vals nodes))
        occurrences (frequencies
                      (keep (fn [{:keys [var]}]
                              (when (qu/binding-var? var) var))
                            clauses))]
    (reduce-kv
      (fn [vars e {:keys [links]}]
        (cond-> (into vars (qu/collect-vars links))
          (qu/binding-var? e) (conj e)))
      (into (set required-vars)
            (keep (fn [[var n]] (when (< 1 ^long n) var)))
            occurrences)
      nodes)))

(defrecord ^:private JoinChoice
    [cost size recency kind link index base e-size result-size])

(defn- compare-plans
  "Compare two plans. Prefer lower cost, then lower size as tiebreaker."
  [p1 p2]
  (let [c1 ^long (:cost p1)
        c2 ^long (:cost p2)]
    (if (= c1 c2)
      (if (< ^long (:size p2) ^long (:size p1)) p2 p1)
      (if (< ^long c2 ^long c1) p2 p1))))

(defn- binary-plan*
  [db sources rules base-plans ratios build-cache prev-plan link-e new-e link
   new-key semi-join?]
  (let [last-step (peek (:steps prev-plan))
        index     (join/index-by-link (:cols last-step) link-e link)
        link-type (:type link)]
    (if (identical? :or-join link-type)
      (join/or-join-plan
        base-plans new-e db sources rules ratios build-cache
        prev-plan link last-step new-key link-e)
      (let [new-base     (base-plans [new-e])
            [e-size result-size]
            (join/estimate-join-size
              db sources rules link-e link ratios build-cache prev-plan
              index new-base)
            indexed-cost (join/indexed-join-cost prev-plan link new-base e-size)
            hash-cost    (when (and (#{:_ref :val-eq} link-type) new-base
                                    (<= ^long c/hash-join-min-input-size
                                        ^long (:size prev-plan)))
                           (+ (long (:cost prev-plan))
                              (long (or (:cost new-base) 0))
                              (long (estimate-hash-join-cost
                                      (or (:size prev-plan) 0)
                                      (or (:size new-base) 0) result-size
                                      (join/join-output-width
                                        (:cols last-step)
                                        (:cols (peek (:steps new-base))))))))
            hash?        (and hash-cost
                              (< (long hash-cost) (long indexed-cost)))
            semi?        (and semi-join?
                              (< (long (:size prev-plan)) (long result-size)))]
        ;; Equal-cost regular joins keep the indexed path. An eligible semi
        ;; join has that same cost and a smaller size, so it wins the same tie.
        (->JoinChoice (if hash? hash-cost indexed-cost)
                      (if (and semi? (not hash?)) (:size prev-plan) result-size)
                      (- ^long (find-index link-e (:strata last-step)))
                      (cond hash? :hash semi? :semi :else :indexed)
                      link index new-base e-size result-size)))))

(defn- materialize-join-choice
  [db prev-plan link-e new-key choice]
  (if (instance? JoinChoice choice)
    (let [{:keys [kind link index base e-size result-size]} choice]
      (case kind
        :hash    (join/hash-join-plan
                   db prev-plan link-e link new-key base result-size)
        :semi    (join/index-semi-join-plan
                   db prev-plan link-e link new-key base e-size result-size)
        :indexed (join/e-plan
                   db prev-plan index link-e link new-key base e-size
                   result-size)))
    choice))

(defn- binary-plan
  [db sources rules nodes incoming-link-counts required-vars base-plans ratios
   build-cache prev-plan link-e new-e new-key]
  ;; A nil base plan can mean either a deliberately property-free link target
  ;; or an unsatisfiable node. Only the former may use IdentityStep.
  (when-not (zero? (long (get-in nodes [new-e :mcount])))
    (let [last-step     (peek (:steps prev-plan))
          seen-or-joins (or (:seen-or-joins last-step) #{})
          links         (get-in nodes [link-e :links])
          candidate-key (juxt :recency :cost :size)]
      (reduce
        (fn [best link]
          (if (and (= new-e (:tgt link))
                   (or (not= :or-join (:type link))
                       (not (contains? seen-or-joins (:clause link)))))
            (let [new-base  (base-plans [new-e])
                  semi-join?
                  (join/semi-join-eligible?
                    nodes incoming-link-counts required-vars prev-plan
                    link-e new-e link new-base)
                  candidate (binary-plan* db sources rules base-plans ratios
                                          build-cache prev-plan link-e new-e link
                                          new-key semi-join?)]
              (if best
                (u/min-key-comp candidate-key best candidate)
                candidate))
            best))
        nil links))))

(defrecord ^:private PendingExtension [cost size previous source output choice])

(defn- plans
  [db sources rules nodes node-ids incoming-link-counts required-vars pairs
   base-plans groups predecessors prev-plans ratios build-cache]
  (persistent!
    (reduce
      (fn [plans [prev-key prev-plan]]
        (let [prev-key-set (when-not node-ids (set prev-key))]
          (reduce
            (fn [plans [link-e new-e link-id new-id]]
              (if (and
                    (if node-ids
                      (and (.contains ^DPKey prev-key (int link-id))
                           (not (.contains ^DPKey prev-key (int new-id))))
                      (and (prev-key-set link-e) (not (prev-key-set new-e))))
                    (every?
                      (fn [required-e]
                        (if node-ids
                          (.contains ^DPKey prev-key
                                     (int (node-ids required-e)))
                          (prev-key-set required-e)))
                      (get predecessors new-e)))
                (let [plan-key (if node-ids
                                 (.append ^DPKey prev-key (int new-id))
                                 (conj prev-key new-e))
                      cur-plan (plans plan-key)
                      ;; Extensions add nonnegative cost. Keep equal costs:
                      ;; a zero-cost extension can still win on size.
                      eligible? (or (nil? cur-plan)
                                    (<= (long (:cost prev-plan)) (long (:cost cur-plan))))]
                  (if eligible?
                    (let [output (if node-ids
                                   (conj (:out (peek (:steps prev-plan))) new-e)
                                   plan-key)
                          choice (if-let [group (get groups new-e)]
                                   (scan/attribute-group-plan prev-plan output group)
                                   (binary-plan
                                     db sources rules nodes incoming-link-counts
                                     required-vars base-plans ratios build-cache
                                     prev-plan link-e new-e output))]
                      (if (and choice (or (nil? cur-plan)
                                          (identical? choice (compare-plans cur-plan choice))))
                        (assoc! plans plan-key
                                (->PendingExtension (:cost choice) (:size choice)
                                                    prev-plan link-e output choice))
                        plans))
                    plans))
                plans))
            plans pairs)))
      (transient {}) prev-plans)))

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

(defn- dp-pairs
  [pairs node-ids]
  (mapv (fn [[link-e new-e]]
          [link-e new-e (node-ids link-e) (node-ids new-e)])
        pairs))

(defn- shrink-space
  [plans node-ids]
  (persistent!
    (reduce-kv
      (fn [m k ps]
        (assoc! m (if node-ids (DPKey/canonical (long k)) k)
                (peek (apply min-key (fn [p] (:cost (peek p))) ps))))
      (transient {})
      (group-by (fn [p]
                  (if node-ids
                    (.members ^DPKey (nth p 0))
                    (set (nth p 0))))
                plans))))

(defn- limit-wide-layer [plans]
  ;; Rank the layer after merging equivalent prefixes. Stable sorting preserves
  ;; the existing traversal order for equal accumulated costs.
  (if (> (count plans) 128)
    (into (empty plans) (take 32 (sort-by (comp :cost val) plans)))
    plans))

(defn- finish-layer
  "Apply both existing reductions to costed extensions before building their
  steps. The next layer needs layout and key provenance only for survivors."
  [db layer node-ids order-limit budget?]
  (let [shrink?  (< (long order-limit) (count layer))
        reduced  (if shrink? (shrink-space layer node-ids) layer)
        kept     (if budget? (limit-wide-layer reduced) reduced)
        plans    (update-vals
                   kept
                   (fn [^PendingExtension entry]
                     (let [prev (.-previous entry)
                           plan (join/inherit-key-sources
                                  prev (materialize-join-choice
                                         db prev (.-source entry) (.-output entry)
                                         (.-choice entry)))]
                       (if shrink?
                         (update plan :steps
                                 (fn [ss]
                                   (if (= 1 (count ss))
                                     [(update (first ss) :out set)]
                                     [(first ss) (update (peek ss) :out set)])))
                         plan))))]
    [plans (not (identical? kept reduced))]))

(defn- plan-tables
  "Return nil when a previously pruned search runs out of prefixes."
  [n initial-plans next-layer]
  (let [tables (doto (FastList. (int n)) (.add initial-plans))]
    (loop [depth 1 pruned? false]
      (if (= depth n)
        tables
        (let [[layer cut?] (next-layer (.getLast tables))]
          (when-not (and pruned? (empty? layer))
            (.add tables layer)
            (recur (inc depth) (or pruned? cut?))))))))

(defn- dp-table-key
  [table node-ids entities]
  (if node-ids
    (dp-key node-ids entities (.isOrdered ^DPKey (ffirst table)))
    entities))

(defn- trace-finish
  [^List tables ^long n-1 node-ids finish]
  (reduce
    (fn [plans i]
      (let [table (.get tables i)
            in    (:in (first (:steps (first plans))))]
        (cons (dissoc (table (dp-table-key table node-ids in)) ::join/key-sources) plans)))
    [(dissoc finish ::join/key-sources)]
    (range (dec n-1) -1 -1)))

(defn- trace-steps
  [^List tables ^long n-1 node-ids]
  (trace-finish tables n-1 node-ids (apply min-key :cost (vals (.get tables n-1)))))

(defn- dominated-reverse-sample? [child-base parent-base forward-link]
  (when (and child-base parent-base (seq (:sample (peek (:steps parent-base)))))
    (let [ceiling   (long (join/indexed-join-cost child-base forward-link parent-base nil))
          remaining (- ceiling (long (:cost parent-base)))
          outer     (long (:size parent-base))]
      ;; Even at zero expansion the indexed join pays per outer row. A hash
      ;; join pays for the build-side base and both inputs. Preserve cost ties.
      (or (neg? remaining)
          (and (> (long (estimate-link-cost outer 0)) remaining)
               (or (< outer (long c/hash-join-min-input-size))
                   (> (long (estimate-hash-join-cost outer (long (:size child-base))))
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
    (if (and (= 1 (count a-links)) (= 1 (count b-links))
             (= b (:tgt a-link)) (= a (:tgt b-link))
             (= (:attr a-link) (:attr b-link)))
      (cond
        (and (= :ref (:type a-link)) (= :_ref (:type b-link))
             (dominated-reverse-sample? (bases [a]) (bases [b]) a-link))
        (select-keys bases [[a]])

        (and (= :ref (:type b-link)) (= :_ref (:type a-link))
             (dominated-reverse-sample? (bases [b]) (bases [a]) b-link))
        (select-keys bases [[b]])

        :else bases)
      bases)))

(defn- plan-component
  ([db sources rules nodes incoming-link-counts required-vars component deferred]
   (plan-component db sources rules nodes incoming-link-counts required-vars
                   component deferred {} component nil))
  ([db sources rules nodes incoming-link-counts required-vars component deferred
    groups dp-component]
   (plan-component db sources rules nodes incoming-link-counts required-vars
                   component deferred groups dp-component nil))
  ([db sources rules nodes incoming-link-counts required-vars component deferred
    groups dp-component entity-order]
   (let [n                 (count dp-component)
         materialized-vars (plan-materialized-vars nodes required-vars)]
     (if (= n 1)
       [(scan/base-plan db nodes (first component) true true materialized-vars)]
       (let [base-plans (scan/build-base-plans
                          db nodes component deferred materialized-vars)
             base-plans (fanout/guard-bases db nodes base-plans)
             node-ids   (dp-node-ids dp-component)]
         (if (empty? base-plans)
           [nil]
           (let [raw-pairs     (into (vec (connected-pairs nodes component))
                                     (map (fn [[id {:keys [owner]}]]
                                            [owner id]))
                                     groups)
                 pairs         (if node-ids
                                 (dp-pairs raw-pairs node-ids)
                                 raw-pairs)
                 targets       (join/prepare-join-targets base-plans)
                 predecessors  (when (seq entity-order)
                                 (into {}
                                       (map-indexed
                                         (fn [i e]
                                           [e (set (take i entity-order))]))
                                       entity-order))
                 initial-bases (cond
                                 (seq entity-order)
                                 (select-keys base-plans [[(first entity-order)]])

                                 (and (= n 2) (empty? groups) (<= 2 (long c/plan-search-max)))
                                 (reference-pair-roots nodes component base-plans)

                                 :else base-plans)
                 initial-plans (if node-ids
                                 (dp-initial-plans initial-bases node-ids)
                                 initial-bases)
                 n-1           (dec n)
                 pn            (min (long c/plan-search-max) (* n n-1))]
             (loop [budget? true]
               (let [ratios      (ConcurrentHashMap.)
                     build-cache (IdentityHashMap.)
                     next-layer  (fn [previous]
                                   (let [layer (plans db sources rules nodes node-ids
                                                      incoming-link-counts required-vars pairs
                                                      targets groups predecessors previous
                                                      ratios build-cache)]
                                     (finish-layer db layer node-ids pn budget?)))
                     tables      (plan-tables n initial-plans next-layer)]
                 (cond
                   ;; Directed links and prerequisites can leave a cheap prefix
                   ;; without a legal completion. Retry with fresh search evidence.
                   (nil? tables) (recur false)
                   (empty? (.getLast ^FastList tables)) [nil]
                   :else
                   (let [incumbent (trace-steps tables n-1 node-ids)]
                     (if-let [rival (when (and (= n 3) probe/*budget* (= 3 (count nodes))
                                               (= 1 (count sources)) (empty? groups)
                                               (nil? entity-order))
                                      (probe/rival-finish db incumbent (vals (.getLast ^FastList tables))))]
                       (trace-finish tables n-1 node-ids rival)
                       (or (when (and (empty? groups) (nil? entity-order))
                             (siblings/prefer-filtered-sibling
                               db sources rules base-plans ratios build-cache incumbent))
                           incumbent)))))))))))))

(def ^:private connected-components qog/connected-components)

(defn build-plan*
  [db sources rules nodes required-vars projected-vars]
  (let [cc              (connected-components nodes)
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
        alternatives
        (mapv #(->> %
                    (deferred/order-local-filter-alternative db)
                    (deferred/order-reference-filter-alternative db)) alternatives)]
    {:plans    (mapv #(join/annotate-sip-targets db (vec (:plan %)))
                     alternatives)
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
        step (cond-> step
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
                  ;; The shared info holder identifies this open environment,
                  ;; and survives mark-write/transfer. Do not retain a writer
                  ;; or a closed environment through a cached plan.
                  (WeakReference. (i/kv-info (.-lmdb ^Store store)))
                  (i/schema store) (i/opts store) (db/runtime-opts database)
                  (udf/generation (db/udf-registry database)))))

(defn- current-plan-source?
  [^PlanSource saved ^DB database]
  (let [store (.-store database)]
    (and (not (i/closed? store))
         (identical? (.get ^WeakReference (.-owner saved))
                      (i/kv-info (.-lmdb ^Store store)))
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

(defn- plan-runtime-key [parsed-q rules]
  (let [qualified (:qwhere-qualified-fns parsed-q)]
    (if (or rules (seq qualified))
      [qresolve/*resolver-mode* rules qualified]
      qresolve/*resolver-mode*)))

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
    (coll? x) (every? cache-data? x)
    (ifn? x) (or (symbol? x) (keyword? x))
    :else true))

(defn- assoc-source-plan
  [context src plans deferred attribute-group-planning]
  (let [context (assoc-in context [:plan src] plans)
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
    (let [runtime-key (plan-runtime-key parsed-q rules)
          bindings    (function-bindings parsed-q)]
      (unreduced
        (reduce-kv
          (fn [c src nodes]
            (let [^DB db         (sources src)
                  required-vars  (filters/required-plan-vars context src)
                  projected-vars (set (dp/find-vars (:qfind parsed-q)))
                  k              [(pc/store-key (.-store db))
                                  (update-vals nodes node-key) required-vars
                                  projected-vars runtime-key]
                  cache          (plan-cache)
                  cacheable?     (cache-data? k)
                  cached         (when cacheable? (.get ^LRUCache cache k))]
              (if (and cached (= (:bindings cached) bindings)
                       (current-plan-sources? (:sources cached) sources))
                (assoc-source-plan
                  c src
                  (if (:bind-sources? cached)
                    (bind-plan-sources (:plans cached) sources rules)
                    (:plans cached))
                  (:deferred cached)
                  (:attribute-group-planning cached))
                (let [source-state (plan-sources sources)
                      nodes        (scan/update-nodes db nodes)]
                  ;; A zero count has already been verified against the actual
                  ;; index by zero-count-clause-size. Since every graph node is
                  ;; conjunctive, no base sampling or join enumeration can make
                  ;; this source component satisfiable.
                  (if (some #(zero? (long (:mcount %))) (vals nodes))
                    (reduced (assoc c :result-set #{}))
                    (let [{:keys [plans deferred attribute-group-planning]}
                          (if (< 1 (count nodes))
                            (build-plan* db sources rules nodes required-vars
                                         projected-vars)
                            {:plans
                             [[(scan/base-plan
                                 db nodes (ffirst nodes) true true
                                 (plan-materialized-vars
                                   nodes required-vars))]]
                             :deferred                 #{}
                             :attribute-group-planning nil})]
                      (if (some #(some nil? %) plans)
                        (reduced (assoc c :result-set #{}))
                        (do (when cacheable?
                              (pc/put!
                                cache k
                                {:bindings   bindings
                                 :sources    source-state
                                 :store-keys (into [] (keep :store-key)
                                                   (vals source-state))
                                 :bind-sources?
                                 (boolean
                                   (some per-query-step?
                                         (mapcat :steps
                                                 (mapcat identity plans))))
                                 :plans      (strip-result plans)
                                 :deferred   deferred
                                 :attribute-group-planning
                                 attribute-group-planning}
                                #(current-plan-sources? source-state sources)))
                            (assoc-source-plan
                              c src plans deferred
                              attribute-group-planning)))))))))
          context graph)))
    context))

(defn- existence-placement
  [{:keys [parsed-q sources rules rels]} src plans clauses]
  (let [database (sources src)
        fallback {:site     (dec (count plans))
                  :strategy :late
                  :reason   :unsupported-context}
        simple?  (every?
                   #(or (instance? datalevin.parser.Pattern %)
                        (instance? datalevin.parser.Not %)
                        (and (instance? datalevin.parser.Predicate %)
                             (existence/simple-predicate? (dp/source %))))
                   (:qwhere parsed-q))]
    (if-not (and (= '$ src)
                 (empty? rels)
                 (instance? DB database)
                 simple?
                 (not (writing? database))
                 (not (db/pending-tx-cache? database)))
      fallback
      (let [store  (.-store ^DB database)
            tx     (i/max-tx store)
            cache  (plan-cache)
            key
            [::existence-placement (pc/store-key store) tx
             (select-keys parsed-q [:qorig-where :qorig-find :qwith]) clauses
             (mapv
               (fn [p]
                 [(:cost p) (:size p)
                  (mapv (fn [s] [(qplan/step-type s) (:cols s) (:attr s) (:index s)
                                (mapv first (:attrs-v s))]) (:steps p))])
               plans)
             (plan-runtime-key parsed-q rules) (placement/settings)]
            bindings (function-bindings parsed-q)
            cacheable? (cache-data? key)
            cached (when cacheable? (.get ^LRUCache cache key))]
        (if (and cached (= (:bindings cached) bindings)
                 (current-plan-sources? (:sources cached) sources))
          (assoc (:decision cached) :cache-hit? true)
          (let [state    (plan-sources sources)
                decision (placement/select database plans clauses)]
            (when cacheable?
              (pc/put!
                cache key
                {:bindings   bindings
                 :sources    state
                 :store-keys (into [] (keep :store-key) (vals state))
                 :decision   decision}
                #(and (= tx (i/max-tx store))
                      (current-plan-sources? state sources))))
            (assoc decision :cache-hit? false)))))))

(defn plan-not-joins
  "Schedule scalar comparisons at their first bound site, then place keyed
  existence checks by estimated total work. Unlinked clauses stay late."
  [context]
  (filters/plan-not-joins context existence-placement))

;;
;; Copyright (c) Huahai Yang. All rights reserved.
;; The use and distribution terms for this software are covered by the
;; Eclipse Public License 2.0 (https://opensource.org/license/epl-2-0)
;; which can be found in the file LICENSE at the root of this distribution.
;; By using this software in any fashion, you are agreeing to be bound by
;; the terms of this license.
;; You must not remove this notice, or any other, from this software.
;;
(ns ^:no-doc datalevin.query.execute
  "Query execution orchestration, access paths, and terminal collection."
  (:refer-clojure :exclude [update assoc])
  (:require
   [datalevin.query.optimizer.allowance :as allowance]
   [datalevin.built-ins :as built-ins]
   [datalevin.db :as db]
   [datalevin.inline :as inl :refer [update assoc]]
   [datalevin.parser :as dp]
   [datalevin.query-optimizer :as qo]
   [datalevin.query.optimizer.options :as o]
   [datalevin.query.shape :as shape]
   [datalevin.query-util :as qu]
   [datalevin.query.access :as qaccess]
   [datalevin.query.access.ave :as qave]
   [datalevin.query.access.fulltext :as qfulltext]
   [datalevin.query.access.function :as qfunction]
   [datalevin.query.access.idoc :as qidoc]
   [datalevin.query.access.vector :as qvector]
   [datalevin.query.aggregate :as qagg]
   [datalevin.query.execute.bound-limit :as bound-limit]
   [datalevin.query.execute.bound-top-k :as bound-top-k]
   [datalevin.query.execute.column-scan :as column-scan]
   [datalevin.query.execute.column-top-k :as column-top-k]
   [datalevin.query.execute.counts :as counts]
   [datalevin.query.execute.posting :as posting]
   [datalevin.query.optimizer.posting :as posting-plan]
   [datalevin.query.optimizer.pricing :as pricing]
   [datalevin.query.execute.factored-count :as factored]
   [datalevin.query.execute.fused-aggregate :as fused]
   [datalevin.query.execute.enrichment :as enrichment
    :refer [plan-post-top-k-enrichment]]
   [datalevin.query.execute.group-reduction
    :refer [plan-keyed-group-reduction resolve-terminal-keyed-group-reduction]]
   [datalevin.query.execute.late :as late
    :refer [cheaper-late-producer isolated-range-context
            isolated-union-context late-or-join-branch-selector
            sort-planned-late-clauses]]
   [datalevin.query.execute.point-lookup :as point-lookup
    :refer [explain-point-lookup-projection-plan! eligible-projection
            point-lookup-projection-shape]]
   [datalevin.query.execute.ordered-count :as ordered-count]
   [datalevin.query.execute.ordered-minimum :as ordered-minimum]
   [datalevin.query.execute.ordered-range :as ordered-range]
   [datalevin.query.execute.result :as result
    :refer [*deferred-result-explain* adaptive-limit-query?
            indexed-unique-result-set order-comps order-result pull pull-many
            query-result-size result-window spillable-result-set tuple-get]]
   [datalevin.query.execute.rewrite :as rewrite]
   [datalevin.query.execute.shared-neighbor :as shared-neighbor]
   [datalevin.query.execute.triangle :as triangle]
   [datalevin.query.optimizer.access-plan :as access-plan]
   [datalevin.query.optimizer.aggregate :as aggregate-plan]
   [datalevin.query.optimizer.offline-count :as offline-count]
   [datalevin.query.optimizer.plan-build :as build]
   [datalevin.query.optimizer.memo :as memo]
   [datalevin.query.optimizer.memo.choice :as mc]
   [datalevin.query.optimizer.root :as root]
   [datalevin.query.optimizer.join-columns :as join-columns]
   [datalevin.query.optimizer.requirements :as req]
   [datalevin.query.optimizer.terminal-probe :as probe]
   [datalevin.query.optimizer.ordered-minimum :as minimum-plan]
   [datalevin.query.optimizer.or-branches :as or-branches]
   [datalevin.query.optimizer.existence :as existence]
   [datalevin.query.optimizer.existence-placement :as placement]
   [datalevin.query.parallel :as parallel]
   [datalevin.query.explain :as qe]
   [datalevin.query.plan :as qplan]
   [datalevin.query.plan.count :as plan-count]
   [datalevin.query.plan.count-bitmap :as plan-count-bitmap]
   [datalevin.query.plan.grouped-reference :as plan-grouped-reference]
   [datalevin.query.plan.tuples :as tuples]
   [datalevin.query.resolve :as qresolve]
   [datalevin.query.snapshot :refer [map+]]
   [datalevin.relation :as r]
   [datalevin.rules :as rules]
   [datalevin.rules.scalar :as scalar]
   [datalevin.timeout :as timeout]
   [datalevin.util :as u :refer [concatv raise]])
  (:import
   [datalevin.utl GroupedAggregate]
   [java.util Collection HashSet List]
   [datalevin.parser BindScalar FindColl FindRel FindScalar FindTuple Variable]
   [org.eclipse.collections.impl.list.mutable FastList]))

(declare access-batch-query access-outer-query
         execute-query execute-planned-query)

(defn prepare-query [parsed]
  (let [query (-> parsed
                  point-lookup/prepare-query
                  minimum-plan/prepare-query
                  or-branches/prepare-query
                  rewrite/prepare-query)]
    ;; Share the same direct plan as prepared reads. Delay the decision so
    ;; explain and replay can still enumerate ordinary access alternatives.
    (if (and (:qlimit query)
             (seq (:qorder query)))
      (vary-meta query assoc
                 ::ordered-query query
                 ::ordered-reader
                 (delay (ordered-range/prepared-executor query)))
      query)))

(def ^:private function-access-method
  (qfunction/access-method {:fulltext qfulltext/access-method
                            :idoc     qidoc/access-method
                            :vector   qvector/access-method}))

(def ^:private default-access-methods
  [qave/access-method function-access-method])

(def ^:dynamic *access-methods*
  "Physical access methods considered during query planning."
  default-access-methods)

(def ^:dynamic ^:private *access-execution* nil)

(def ^:dynamic ^:private *result-processor* nil)

(definterface IProjectedDistinctSink
  (^Object finishResult []))

(deftype ProjectedDistinctSink [^ints idxs
                                ^:unsynchronized-mutable ^HashSet seen
                                ^:unsynchronized-mutable ^FastList projected
                                ^:unsynchronized-mutable ^objects scratch
                                ^:unsynchronized-mutable lookup
                                ^:unsynchronized-mutable ^boolean distinct-batch
                                ^:unsynchronized-mutable ^boolean proven-unique
                                ^longs input-count]
  IProjectedDistinctSink
  (finishResult [_]
    (let [^FastList tuples projected
          result-set       (if proven-unique
                             (indexed-unique-result-set tuples)
                             (spillable-result-set tuples))]
      (set! seen nil)
      (set! scratch nil)
      (set! lookup nil)
      (.clear tuples)
      (set! projected nil)
      result-set))

  qplan/ITerminalDistinctSink
  (-bind-projection! [_ slots]
    (dotimes [i (alength idxs)]
      (aset-int idxs i (int (nth slots i)))))
  (-add-distinct-batch! [_ tuples]
    (let [^List tuples tuples
          n            (.size tuples)
          previous     (aget input-count 0)]
      (aset-long input-count 0
                 (unchecked-add previous (long n)))
      (when (or distinct-batch (pos? previous))
        ;; Each batch is internally distinct, but separate batches are not
        ;; guaranteed disjoint. The spillable fallback performs the union.
        (set! proven-unique (boolean false)))
      (set! distinct-batch (boolean true))
      (if (zero? (.size projected))
        (if (instance? FastList tuples)
          (set! projected tuples)
          (.addAll projected tuples))
        (.addAll projected tuples))
      true))

  Collection
  (add [_ tuple]
    (let [^objects tuple tuple
          width          (alength idxs)]
      (when distinct-batch
        (set! proven-unique (boolean false)))
      (aset-long input-count 0 (unchecked-inc (aget input-count 0)))
      (if (= 1 width)
        (let [value (aget tuple (aget idxs 0))]
          (when (.add seen value)
            (.add projected (inl/array value))))
        (do
          (dotimes [i width]
            (aset scratch i (aget tuple (aget idxs i))))
          (r/reset-array-lookup! lookup scratch)
          (when-not (.contains seen lookup)
            (let [key (aclone scratch)]
              (.add seen (r/wrap-array key))
              (.add projected key)))))
      true))
  (addAll [this tuples]
    (if (instance? List tuples)
      (let [^List tuples tuples]
        (dotimes [i (.size tuples)]
          (.add ^Collection this (.get tuples i))))
      (doseq [tuple tuples]
        (.add ^Collection this tuple)))
    true)
  (size [_]
    (int (min Integer/MAX_VALUE (aget input-count 0)))))

(defn- projected-distinct-sink
  [{:keys [outputs]}]
  (let [input-count (long-array 1)
        idxs        (int-array outputs)
        width       (alength idxs)]
    {:sink        (ProjectedDistinctSink.
                    idxs (HashSet.) (FastList.)
                    (when (< 1 width) (object-array width))
                    (when (< 1 width) (r/array-lookup))
                    (boolean false) (boolean true) input-count)
     :input-count input-count}))

(defn- terminal-collection-symbols
  [{:keys [parsed-q rels late-clauses result-set]
    :as context}]
  (when (and (nil? result-set)
             (empty? rels)
             (empty? late-clauses)
             (nil? (:post-top-k-enrichment context)))
    (let [{:keys [qfind qwith qhaving qreturn-map]} parsed-q]
      (when (and (instance? FindRel qfind)
                 (nil? qwith)
                 (empty? qhaving)
                 (nil? qreturn-map)
                 (seq (:elements qfind)))
        ;; A variable-only projection satisfies the adaptive find restrictions.
        (reduce (fn [vars element]
                  (if (instance? Variable element)
                    (conj vars (:symbol element))
                    (reduced nil)))
                [] (:elements qfind))))))

(defn- root-access-demand
  [parsed-q]
  (let [ordering      (:qorder parsed-q)
        query-limit   (:qlimit parsed-q)
        finite-limit  (when (and (some? query-limit)
                                 (not= -1 query-limit))
                        query-limit)
        required-vars (req/basis parsed-q)]
    (cond
      (and (seq ordering)
           (some? finite-limit)
           (pos? (long finite-limit)))
      (assoc
        (qaccess/top-k-demand ordering (:qoffset parsed-q) finite-limit)
        :required-vars required-vars)

      (and (empty? ordering)
           (some? finite-limit)
           (pos? (long finite-limit))
           (adaptive-limit-query? parsed-q))
      (qaccess/limit-demand
        (:qoffset parsed-q) finite-limit :exact required-vars)

      :else
      (qaccess/complete-demand
        ordering (:qoffset parsed-q) finite-limit :exact required-vars))))

(defn- requires-datom-resolution?
  [inputs]
  ;; Native tuple plans require direct access to every input's local store.
  ;; Resolve remote inputs on the thread that owns their connection.
  (some #(and (db/db? %)
              (not (db/native-tuples? %)))
        inputs))

(defn- discover-access-plans
  [parsed-q inputs]
  (when-not (requires-datom-resolution? inputs)
    (let [root-demand  (root-access-demand parsed-q)
          input-values (delay (qaccess/scalar-input-values parsed-q inputs))
          planning-context
          {:parsed-q     parsed-q
           :inputs       inputs
           :input-values input-values
           :demand       root-demand}]
      (mapv
        (fn [{:keys [expr path bounds work] :as plan}]
          (let [bounds (or bounds (qaccess/source-bounds))
                access-source
                (or (:access-source plan)
                    (qaccess/resolve-source
                      @input-values (:source expr))
                    (get-in path [:options :db]))]
            (cond->
                (assoc plan
                       :demand root-demand
                       :bounds bounds
                       :access-source access-source
                       :query parsed-q
                       :inputs inputs)
              (empty? (:requires expr))
              (assoc :step
                     (qplan/access-step
                       expr path root-demand bounds work []
                       access-source)))))
        (qaccess/access-plans
          *access-methods* planning-context)))))

(defn- prepare-access-plans
  [context plans]
  (if (or (empty? plans) (:prepared? (first plans)))
    plans
    (let [query                  (:access-query context)
          inputs                 (:inputs (first plans))
          sample-cost-budget     (qo/access-sample-cost-budget context)]
      (mapv
        (fn [plan]
          (if (:unavailable? plan)
            (assoc plan :prepared? true)
            (cond->
                (assoc plan :prepared? true)
              (:correlated? plan)
              (assoc :outer-query (access-outer-query query plan)))))
        (qo/plan-access-joins query inputs plans sample-cost-budget)))))

(defn- attach-access-plans
  [context plans]
  (assoc context
         :access-plans plans
         :access-demand (some-> plans first :demand)
         :preferred-access-plan (qaccess/best-plan plans)))

(defn- build-explain
  []
  (when qe/*explain*
    (let [{:keys [^long parsing-time]} @qe/*explain*]
      (vswap! qe/*explain* assoc :building-time
              (- ^long (System/nanoTime)
                 (+ ^long qplan/*start-time* parsing-time))))))

(defn- planning
  [context]
  (-> (if (:datalevin.query-optimizer/selective-preplanned? context)
        (dissoc context
                :datalevin.query-optimizer/selective-preplanned?)
        (-> context
            qo/build-graph
            ((fn [c] (build-explain) c))
            qo/build-plan
            qo/plan-not-joins))
      sort-planned-late-clauses
      plan-keyed-group-reduction
      plan-post-top-k-enrichment
      ((fn [context]
         (if (seq (:access-plans context))
           (let [plans (prepare-access-plans context
                                             (:access-plans context))]
             (-> context
                 (attach-access-plans plans)
                 (qo/build-property-memo)))
           context)))))

(defn- recursive-input-plan
  "Only a complete scan followed by row filters can supply both the
   recurrence and the original set of matching positions."
  [{:keys [late-clauses] :as context} db steps]
  (when (and (seq (:rules context))
             (o/enabled? :compile-recursive-loops?)
             (shape/list-clause? (first late-clauses))
             (shape/list-clause? (second late-clauses))
             (empty? (:rels context))
             (empty? (:access-plans context))
             (nil? (:keyed-group-reduction context))
             (nil? (:post-top-k-enrichment context))
             (nil? (::result-policy context))
             (seq steps))
    (let [{:keys [vars attr] :as init} (first steps)]
      (when (and (= :init (qplan/step-type init))
                 (= 2 (count vars))
                 (= (zipmap vars [0 1]) (qplan/cols->attrs (:cols init)))
                 (every? #(nil? (get init %))
                         [:know-e? :pred :val :range :result])
                 (every? #(= :tuple-predicate (qplan/step-type %))
                         (next steps)))
        (scalar/input-plan context db attr vars)))))

(defn- recursive-terminal-plan
  "The position is unique. A fresh scalar binding can only remove rows,
   so projecting it with the position preserves that proof."
  [{:keys [parsed-q late-clauses] :as context} rel]
  (let [{:keys [qfind qwith qhaving qreturn-map]} parsed-q
        clause (nth late-clauses 2 nil)]
    (when (and (r/rel-not-empty rel)
               (= 3 (count late-clauses))
               (shape/function-clause? clause)
               (= 2 (count clause))
               (instance? FindRel qfind)
               (every? #(instance? Variable %) (:elements qfind))
               (empty? qhaving)
               (nil? qreturn-map))
      (let [[[f & args] out] clause
            attrs            (:attrs rel)
            inputs           (shape/collect-fn-arg-vars args)
            find             (vec (dp/find-vars qfind))
            syms             (into find (map :symbol) qwith)
            cols             (assoc attrs out (count attrs))]
        (when (and (or (fn? f)
                       (and (symbol? f)
                            (not (shape/free-var? f))))
                   (shape/binding-var? out)
                   (not (contains? attrs out))
                   (seq inputs)
                   (every? attrs inputs)
                   (every? cols syms)
                   (some #{out} find)
                   (apply distinct? syms)
                   (r/unique-on? rel find))
          (mc/prefer :recursive-terminal
                     {:call    (qresolve/-call-fn context rel f args)
                      :indexes (int-array (map cols syms))
                      :symbols syms
                      :with?   (some? qwith)}
                     nil))))))

(defn- bind-recursive-result
  "Wait for the checked loop to succeed before invoking user code.
   A type miss or overflow must never cause callbacks to run twice."
  [context rel {:keys [call ^ints indexes symbols with?]}]
  (let [^List tuples (:tuples rel)
        width        (alength indexes)
        bound        (count (:attrs rel))
        rows         (FastList. (.size tuples))]
    (dotimes [i (.size tuples)]
      (timeout/check-every! i timeout/short-mask (timeout/assert-time-left))
      (let [^objects tuple (.get tuples i)
            value          (call tuple)]
        (when (some? value)
          (let [row (object-array width)]
            (dotimes [j width]
              (let [k (aget indexes j)]
                (aset row j (if (= k bound) value (aget tuple k)))))
            ;; For :with the result processor takes a subvector of each
            ;; distinct row and never needs a set index.
            (.add rows (if with? (result/tuple->persistent-vector row) row))))))
    (assoc context
           :rels [] :late-clauses []
           :terminal-collected-symbols symbols
           :terminal-result-collection
           {:mode          :recursive-scalar
            :symbols       symbols
            :input-tuples  (.size tuples)
            :result-tuples (.size rows)}
           :result-set (if with? rows (indexed-unique-result-set rows)))))

(defn- execute-recursive-input
  [{:keys [late-clauses] :as context} db steps plan]
  (let [init     (first steps)
        input    (qplan/step-execute init db nil)
        ;; Retain the unfiltered input. The ordinary plan still executes
        ;; all predicates, and its result is the fallback on a type miss.
        prepared (assoc steps 0 (assoc init :result input))
        selected (qplan/execute-steps context db prepared)
        rows     (when (r/rel-not-empty selected)
                   (scalar/project-input plan input (:tuples selected)))]
    (if rows
      (do
        (when qe/*explain*
          (vswap! qe/*explain* update :late-clause-decisions
                  (fnil conj []) {:strategy :recursive-input-projection
                                  :attribute (:attr init)
                                  :clauses (vec (take 2 late-clauses))}))
        (if-let [terminal (recursive-terminal-plan context rows)]
          (bind-recursive-result context rows terminal)
          (assoc context :rels [rows]
                 :late-clauses (vec (drop 2 late-clauses)))))
      (assoc context :rels [selected]))))

(defn- execute-materialized-plan
  [{:keys [plan sources components] :as context}]
  (if (= 1 (count components))
    (let [{:keys [source component]} (first components)
          db        (sources source)
          all-steps (vec (mapcat :steps (nth (plan source) component)))
          execute-rel
          #(if-let [pair (recursive-input-plan context db all-steps)]
             (execute-recursive-input context db all-steps pair)
             (update context :rels qresolve/collapse-rels
                     (qplan/execute-steps context db all-steps)))]
      (if-let [symbols (terminal-collection-symbols context)]
        (let [attrs (qplan/step-attrs all-steps)]
          (if (every? #(contains? attrs %) symbols)
            (let [sink-ir (tuples/projection attrs symbols)
                  {:keys [sink input-count]}
                  (projected-distinct-sink sink-ir)]
              (if-let [physical-operator
                       (qplan/execute-steps-into
                         context db all-steps sink symbols sink-ir)]
                (let [result-set
                      (.finishResult ^IProjectedDistinctSink sink)
                      candidate-pairs (:candidate-pairs physical-operator)
                      collection
                      (cond->
                        {:mode          :projected-distinct
                         :symbols       symbols
                         :input-tuples  (long
                                          (or candidate-pairs
                                              (aget ^longs input-count 0)))
                         :result-tuples (count result-set)}
                        (#{:dense-eav-composition :unique-projection}
                          (:operator physical-operator))
                        (assoc :physical-operator physical-operator))]
                  (assoc context
                         :result-set result-set
                         :terminal-collected-symbols symbols
                         :terminal-result-collection collection))
                (execute-rel)))
            (execute-rel)))
        (execute-rel)))
    (reduce
      (fn [c r] (update c :rels qresolve/collapse-rels r))
      context
      (->> components
           (map+ (fn [{:keys [source component]}]
                   (qplan/execute-steps
                     context (sources source)
                     (mapcat :steps (nth (plan source) component)))))
           (sort-by #(count (:tuples %)))))))

(declare prepare-context)

(def ^:dynamic ^:private *specialize?* true)

(defn- original-clauses [context]
  ;; Every implementation declined, including the bound component layout.
  ;; Reuse the inputs and reader, but discard decisions about those columns.
  (-> context
      build/resolve-original-clauses
      (dissoc :property-memo :components :post-top-k-enrichment
              :keyed-group-reduction :range-proven-prefixes)
      sort-planned-late-clauses))

(defn- select-root
  "Expose the chosen layout to plan inspection. Execution dispatches only
  on the kernel bound by the optimizer."
  [context memo]
  (let [original                     (when-not memo (original-clauses context))
        memo
        (or memo (root/plan original (req/terminal (:parsed-q original)) false))
        {:keys [kernel choice kind]} (get-in memo [:selected :plan])
        summary                      (:summary choice)
        planned                      (assoc context :property-memo memo)]
    (when qe/*explain*
      (allowance/record! :native-root (or kernel :original-clauses)))
    (when (and qe/*explain*
               (= :factored-aggregate kernel))
      (let [provided (get-in memo [:selected :properties :contributions])]
        (vswap! qe/*explain* assoc-in [:consumer-requirements :branches]
                (mapv (fn [{:keys [per attr var] :as branch}]
                        (assoc branch :delivers (get provided [per attr var])))
                      (:factors choice)))))
    (case kernel
      ;; Unresolved dependencies may be invalid user clauses. Let the
      ;; ordinary resolver diagnose them without claiming a proven layout.
      nil (assoc original :components [])
      (:empty :merged-datoms :conventional) (assoc choice :property-memo memo)
      :project (assoc planned ::column-scan/plan choice
                      :column-scan-plan summary)
      :graph (assoc planned ::triangle/plan choice
                    (if (#{:triangle-join :generic-join} kind)
                      :triangle-join-plan :fused-aggregation-plan)
                    summary)
      (assoc planned
             (case kernel
               :factored-aggregate ::factored/plan
               :grouped-reference ::plan-grouped-reference/plan
               :shared-neighbor-count ::shared-neighbor/plan
               (:aggregate :fused-aggregate) ::fused/plan
               ::counts/plan)
             choice :fused-aggregation-plan summary))))

(defn- conventional-root [context]
  (let [demand (req/terminal (:parsed-q context))]
    (select-root context (root/plan context demand false))))

(defn- execute-columns [context {:keys [physical-ir symbols] :as plan}]
  (when-let [rows (column-scan/execute plan)]
    (let [tuples? (= :tuples (get-in physical-ir [:sink :format]))]
      (assoc context :rels [] :late-clauses []
             :terminal-collected-symbols symbols
             :column-values? (not tuples?)
             :result-set (if tuples? (indexed-unique-result-set rows) rows)))))

(defn- retry-root
  "A bound database plan can carry materialized rows from an older reader.
  Rebuild once without shortcuts. Relation inputs can replay in place."
  [context kernel choice reason]
  (allowance/record! :root-retry kernel)
  (let [retry  (if (:database choice)
                 (binding [*specialize?* false]
                   (prepare-context (:parsed-q context)
                                    (into [(:database choice)]
                                          (:input-values choice))
                                    [] false nil))
                 (-> context
                     (dissoc ::triangle/plan ::column-scan/plan ::factored/plan
                             ::shared-neighbor/plan :triangle-join-plan
                             :column-scan-plan :fused-aggregation-plan
                             :property-memo)
                     (cond-> (:early? choice) planning)
                     conventional-root))
        ready  (assoc retry :run? true)
        result (if (= #{} (:result-set ready))
                 ready
                 (execute-materialized-plan ready))]
    (cond-> (assoc result :property-memo (:property-memo context)
                   :executed-alternative (qo/selected-alternative ready)
                   :root-fallback (or reason :unavailable))
      reason (assoc :fused-aggregation-fallback reason))))

(defn execute-plan [context]
  (let [{:keys [kernel choice] :as plan}
        (:plan (qo/selected-alternative context))]
    (case (or kernel (when (:merged-datoms? context) :merged-datoms))
      :empty context
      :posting (posting/execute context plan)
      :merged-datoms
      (binding [qu/*implicit-source* (get (:sources context) '$)
                o/*options*
                (o/overriding {:singleton-domain-scan? false})]
        (reduce qresolve/resolve-clause context (:late-clauses context)))
      :conventional (execute-materialized-plan context)
      ;; An access fragment can delegate its residual to a native plan.
      nil (execute-materialized-plan
            (if (:components context) context (conventional-root context)))
      (let [result
            (case kernel
              :graph (triangle/execute context choice)
              :shared-neighbor-count (shared-neighbor/execute context choice)
              :factored-aggregate (factored/execute context choice)
              :grouped-reference (plan-grouped-reference/execute context choice)
              :project (execute-columns context choice)
              (:aggregate :fused-aggregate) (fused/execute context choice)
              (:counts :joined-counts :distinct-keys :posting-counts)
              (counts/execute context choice))]
        (if (and result
                 (nil? (:fallback result)))
          result
          (retry-root context kernel choice (:fallback result)))))))

(defn- resolve-late-clause
  [context clause]
  (cond
    (= clause (get-in context [:keyed-group-reduction :clause]))
    (resolve-terminal-keyed-group-reduction context clause)

    (shape/or-join-form? clause)
    (binding [qresolve/*or-join-branch-selector*
              (late-or-join-branch-selector clause)]
      (qresolve/resolve-clause context clause))

    :else
    (qresolve/resolve-clause context clause)))

(defn- resolve-recursive-pair [context pending]
  (when (and (o/enabled? :compile-recursive-loops?)
             (< 1 (count pending))
             (shape/list-clause? (first pending))
             (nil? (:keyed-group-reduction context)))
    (let [[a b] pending]
      (when-let [pair (scalar/evaluate-pair context a b)]
        (when qe/*explain*
          (vswap! qe/*explain* update :late-clause-decisions
                  (fnil conj []) {:strategy :fused-recursive-loop
                                  :clauses [a b]}))
        {:idxs [0 1]
         :context (update context :rels qresolve/collapse-rels pair)}))))

(def ^:dynamic *scalar-compile-min*
  "Minimum rows for compiling a run of ordinary scalar clauses."
  65536)

(def ^:private scalar-compiler
  (delay (requiring-resolve 'datalevin.query.execute.row-jvm/compile-program)))

(defn- scalar-clause? [form]
  (and (or (shape/predicate-clause? form)
           (and (shape/function-clause? form)
                (= 2 (count form))
                (shape/binding-var? (second form))))
       (list? (first form))
       (seq (shape/collect-vars (first form)))
       (#{'+ '- '* 'inc 'dec '< '<= '> '>= 'subs} (ffirst form))))

(defn- scalar-rows
  "Return materialized rows or the count fed to a private accumulator.
  On a type miss discard both and replay the original relation."
  [^List tuples width size ^java.util.function.ToIntFunction program
   ^GroupedAggregate groups]
  (let [out     (when-not groups (FastList.))
        scratch (object-array size)
        n       (.size tuples)]
    (loop [i        0
           rejected 0]
      (if (= i n)
        (if groups (- n rejected) out)
        (let [^objects row (.get tuples i)]
          (timeout/check-every! i (parallel/check!))
          (System/arraycopy row 0 scratch 0 width)
          (case (.applyAsInt program scratch)
            0 (recur (inc i) (inc rejected))
            1 (do (if groups
                    (.add groups scratch)
                    (.add ^FastList out
                          (if (= width size) row (aclone scratch))))
                  (recur (inc i) rejected))
            nil))))))

(defn- scalar-result
  [context rel cols program forms terminal?]
  (let [demand (when (and terminal?
                          *specialize?*
                          (nil? (::result-policy context))
                          (o/enabled? :unique-group-aggregation?))
                 (aggregate-plan/scalar-group-demand context cols))
        {:keys [^GroupedAggregate groups witness]}
        (when demand (qagg/scalar-groups context rel cols demand))
        ;; Replay partial operations in clause order on a guard miss or
        ;; error. A later row may fail an earlier clause first.
        output
        (try
          (scalar-rows (:tuples rel) (count (:attrs rel)) (count cols)
                       program groups)
          (catch StringIndexOutOfBoundsException _ nil)
          (catch ArithmeticException _ nil)
          (catch ClassCastException e (when-not groups (throw e)))
          (catch NullPointerException e (when-not groups (throw e))))]
    (when output
      (when qe/*explain*
        (vswap! qe/*explain* update :late-clause-decisions
                (fnil conj []) {:strategy :compiled-scalar :clauses forms}))
      {:idxs (range (count forms))
       :context
       (if groups
         (assoc context :rels []
                :fused-aggregation
                (cond-> {:input-tuples output
                         :group-count  (.groupCount groups)
                         :aggregation  :compiled-scalar
                         :rows         (map vec (.results groups))}
                  witness (assoc :verified-witness witness)))
         (assoc context
                :rels-bound-cache (volatile! {})
                :rels [(r/with-unique-keys-from
                         (r/relation! cols output) rel)]))})))

(defn- scalar-run
  [{:keys [rels prepare-call] :as context} pending]
  (when (and *scalar-compile-min*
             (< 1 (count pending))
             (nil? prepare-call)
             (= 1 (count rels))
             (shape/call-clause? (first pending))
             (not (u/graal?)))
    (let [{:keys [attrs tuples] :as rel} (first rels)
          width (count attrs)]
      (when (and (instance? List tuples)
                 (pos? (.size ^List tuples))
                 (>= (.size ^List tuples) (long *scalar-compile-min*))
                 (= (set (vals attrs)) (set (range width))))
        (let [forms (vec (take 16 (take-while scalar-clause? pending)))
              outs  (keep second forms)
              cols  (into attrs (zipmap outs (iterate inc width)))]
          (when (and (< 1 (count forms))
                     (= (count cols) (+ width (count outs)))
                     (or (qresolve/server-safe-resolver?)
                         (not-any? qresolve/resolve-sym
                                   (shape/collect-vars forms))))
            (let [^objects row (.get ^List tuples 0)
                  kinds        {Long :long Double :double String :string}
                  types        (into {} (for [[v col] attrs]
                                          [v (kinds (class (aget row col)))]))
                  ops
                  (mapv (fn [[call out]] [out (cols out) call]) forms)]
              (when-let [program (@scalar-compiler attrs types ops)]
                (scalar-result context rel cols program forms
                               (= (count forms) (count pending)))))))))))

(defn- resolve-late-clauses
  [context clauses]
  (loop [context           context
         pending           (vec clauses)
         executed          []
         candidate-values  nil
         candidates-ready? false]
    (when qe/*explain*
      (doseq [rel (:rels context)]
        (qe/note-intermediate-size! (count (:tuples rel)))))
    (if (empty? pending)
      (assoc context :late-clauses executed)
      (let [plan-candidates?
            (and (o/enabled? :singleton-domain-scan?)
                 (not candidates-ready?)
                 (< 1 (count pending))
                 (qresolve/singleton-domain-planning-input? context))
            candidate-values
            (if plan-candidates?
              (qresolve/singleton-domain-candidate-values context clauses)
              candidate-values)
            candidates-ready? (or candidates-ready? plan-candidates?)
            clause            (first pending)
            choice            (cheaper-late-producer context pending)
            selected-idxs     (or (:idxs choice) [0])
            kernel            (:kernel choice)
            specialization
            (when (= [0] selected-idxs)
              (or
                (resolve-recursive-pair context pending)
                (scalar-run context pending)
                (qresolve/resolve-bound-value-presence-prefix context pending 0)
                (when (seq candidate-values)
                  (qresolve/resolve-singleton-domain-scan
                    context pending 0 candidate-values))))
            consumed-idxs     (or (:idxs specialization) selected-idxs)
            selected-clauses  (mapv pending consumed-idxs)]
        (when-let [decision (:decision choice)]
          (when qe/*explain*
            (vswap! qe/*explain* update :late-clause-decisions
                    (fnil conj []) decision)))
        (recur (if specialization
                 (:context specialization)
                 (case kernel
                   :indexed-union
                   (isolated-union-context context (:producer choice))

                   :indexed-range
                   (isolated-range-context context (:producer choice))

                   (resolve-late-clause context clause)))
               (u/remove-idxs (set consumed-idxs) pending)
               (into executed selected-clauses)
               candidate-values candidates-ready?)))))

(defn- resolve-pre-top-k-late-clauses
  [{:keys [late-clauses post-top-k-enrichment] :as context}]
  (if-let [deferred (seq (:clauses post-top-k-enrichment))]
    (let [deferred (set deferred)
          resolved (resolve-late-clauses
                     context (into [] (remove deferred) late-clauses))]
      (assoc resolved :all-late-clauses late-clauses))
    (resolve-late-clauses context late-clauses)))

(defn- plan-explain
  []
  (when qe/*explain*
    (let [{:keys [^long parsing-time ^long building-time]} @qe/*explain*]
      (vswap! qe/*explain* assoc :planning-time
              (- ^long (System/nanoTime)
                 (+ ^long qplan/*start-time* parsing-time building-time))))))

(defn- schedule-step [step]
  ;; Preserve data needed to inspect dependencies without exposing closures,
  ;; sources, samples or materialized rows.
  (cond-> (assoc (select-keys step [:clause :attr :range :index :cols])
                 :op (qplan/step-type step))
    (:attrs-v step) (assoc :attributes (mapv first (:attrs-v step)))
    (:tgt-steps step) (assoc :target (mapv schedule-step (:tgt-steps step)))
    (:join-steps step)
    (assoc :access (tuples/semi-join-access step)
           :target (mapv schedule-step (:join-steps step)))))

(defn- explain-schedule! [{:keys [plan rels parsed-q result-set]}]
  (let [components (for [[_ components] plan
                         stages components]
                     (mapv schedule-step (mapcat :steps stages)))]
    (vswap! qe/*explain* update :clause-schedule assoc
            :where (:qorig-where parsed-q)
            :proved-empty? (= #{} result-set)
            :relations (mapv #(set (keys (:attrs %))) rels)
            :components (vec components))))

(defn -q [context run?]
  (binding [qu/*implicit-source* (get (:sources context) '$)]
    (let [specialize? (and *specialize?*
                           (nil? (::result-policy context))
                           (= *access-methods* default-access-methods))
          demand      (req/terminal (:parsed-q context))
          initial     (when (and specialize?
                                 (nil? (:result-set context)))
                        (or (root/standalone-rule context demand)
                            (root/filtered-product context demand)))
          context     (if initial
                        context
                        (qo/materialize-selective-value-lookups context))
          early       (or initial
                          (when (and specialize?
                                     (nil? (:result-set context)))
                            (root/indexed-graph context demand)))
          planned     (if early
                        (do (build-explain) (select-root context early))
                        (planning context))
          context     (cond
                        (:property-memo planned)
                        (if (and specialize?
                                 (seq (:access-plans planned))
                                 (nil? (:result-set planned)))
                          (let [memo (root/extend-access planned)]
                            (if (and memo
                                     (nil? (get-in memo
                                                   [:selected :plan :kernel])))
                              (assoc planned :property-memo memo)
                              (select-root planned memo)))
                          planned)
                        (= #{} (:result-set planned))
                        (conventional-root planned)
                        :else
                        (select-root planned
                                     (root/plan planned demand specialize?)))]
      (plan-explain)
      (when (and qe/*explain*
                 (:clause-schedule @qe/*explain*))
        (explain-schedule! context))
      (if (and run?
               (not= #{} (:result-set context)))
        (resolve-pre-top-k-late-clauses (execute-plan context))
        context))))

(defprotocol IPostProcess
  (-post-process [find return-map tuples]))

(extend-protocol IPostProcess
  FindRel
  (-post-process [_ return-map tuples]
    (if (nil? return-map)
      tuples
      (result/tuples->return-map return-map tuples)))

  FindColl
  (-post-process [_ _ tuples]
    (into [] (map first) tuples))

  FindScalar
  (-post-process [_ _ tuples]
    (ffirst tuples))

  FindTuple
  (-post-process [_ return-map tuples]
    (if (some? return-map)
      (first (result/tuples->return-map return-map [(first tuples)]))
      (first tuples))))

(defn- access-outer-query
  [parsed-q {:keys [outer-cols outer-joins]}]
  (let [where      (mapv :clause outer-joins)
        orig-where (mapv :orig-clause outer-joins)]
    (assoc parsed-q
           :qfind       (dp/parse-find outer-cols)
           :qorig-find  outer-cols
           :qwith       nil
           :qreturn-map nil
           :qwhere      where
           :qorig-where orig-where
           :qhaving     nil
           :qorder      nil
           :qlimit      nil
           :qoffset     nil)))

(defn- access-batch-query
  [parsed-q {:keys [expr joins outer-joins step fragment-cols]} adaptive?]
  (let [covered-clauses   (or (:covers expr) #{})
        covered-originals (or (:covered-originals expr) #{})
        fragment-clauses  (into #{} (map :clause) joins)
        fragment-originals
        (into #{}
              (map #(nth (:qorig-where parsed-q) (:clause-idx %)))
              joins)
        outer-clauses     (into #{} (map :clause) outer-joins)
        outer-originals   (into #{} (map :orig-clause) outer-joins)
        cols              (or fragment-cols (:cols step))]
    (cond->
        (-> parsed-q
            (update :qin conj (dp/parse-binding [cols]))
            (update :qwhere
                    #(into []
                           (remove
                             (some-fn covered-clauses fragment-clauses
                                      outer-clauses))
                           %))
            (update :qorig-where
                    #(into []
                           (remove
                             (some-fn covered-originals fragment-originals
                                      outer-originals))
                           %)))
      adaptive? (assoc :qorder nil :qlimit nil :qoffset nil))))

(defn- project-access-relation
  [relation cols]
  (let [attrs                  (:attrs relation)
        ^java.util.List tuples (:tuples relation)
        n                      (.size tuples)
        output-attrs           (qplan/cols->attrs cols)]
    ;; Some joins report only the looked-up side's schema when their result is
    ;; empty. Preserve the fragment's declared schema without trying to project
    ;; columns from an empty intermediate.
    (if (zero? n)
      (r/relation! output-attrs (FastList.))
      (let [indices    (mapv attrs cols)
            missing    (into []
                             (keep-indexed
                               (fn [i idx]
                                 (when (nil? idx) (nth cols i))))
                             indices)

            _          (when (seq missing)
                         (raise "Access fragment lost projected columns"
                                {:missing   missing
                                 :available (keys attrs)
                                 :projected cols}))

            projected  (FastList. n)
            ^ints idxs (int-array indices)
            width      (alength idxs)]
        (dotimes [i n]
          (let [^objects tuple  (.get tuples i)
                ^objects output (object-array width)]
            (dotimes [j width]
              (aset output j (aget tuple (aget idxs j))))
            (.add projected output)))
        (r/relation! output-attrs projected)))))

(defn- execute-index-fragment-join
  [parsed-q source-db relation clause-idx output-cols]
  (let [pattern (shape/pattern-form
                  (nth (:qorig-where parsed-q) clause-idx))
        ^java.util.List tuples
        (:tuples relation)
        joined  (FastList.)]
    (dotimes [i (.size tuples)]
      (let [tuple   (.get tuples i)
            one     (r/relation! (:attrs relation)
                                 (doto (FastList.) (.add tuple)))
            context (assoc (qplan/make-context parsed-q false)
                           :rels [one])
            lookup  (qresolve/lookup-pattern context source-db pattern)]
        ;; A bound index lookup can legitimately miss for an individual
        ;; access tuple. `lookup-pattern` represents that as a relation with a
        ;; nil tuple list; it is an empty join result, not an input to
        ;; `prod-rel`.
        (when (some? (:tuples lookup))
          (let [result    (reduce r/prod-rel
                                  (qresolve/collapse-rels [one] lookup))
                projected (project-access-relation result output-cols)]
            (.addAll joined ^java.util.Collection (:tuples projected))))))
    (r/relation! (qplan/cols->attrs output-cols) joined)))

(defn- execute-hash-fragment-join
  [parsed-q source-db relation clause-idx output-cols]
  (let [pattern (shape/pattern-form
                  (nth (:qorig-where parsed-q) clause-idx))
        context (assoc (qplan/make-context parsed-q false)
                       :rels [relation])
        lookup  (qresolve/lookup-pattern context source-db pattern)]
    (if (some? (:tuples lookup))
      (let [result (reduce r/prod-rel
                           (qresolve/collapse-rels [relation] lookup))]
        (project-access-relation result output-cols))
      (r/relation! (qplan/cols->attrs output-cols) (FastList.)))))

(defn- execute-access-fragment
  [parsed-q source-db {:keys [program]} tuples]
  (let [{:keys [columns steps]} program]
    (if (seq steps)
      (:tuples
        (reduce
          (fn [relation {:keys [op clause columns]}]
            (case op
              :index-join
              (execute-index-fragment-join
                parsed-q source-db relation clause columns)
              :hash-join
              (execute-hash-fragment-join
                parsed-q source-db relation clause columns)))
          (r/relation! (qplan/cols->attrs columns) tuples)
          steps))
      tuples)))

(defn- past-top-k-boundary?
  [path demand find-vars order rows frontier window-end]
  (let [window-end (long window-end)]
    (when (and frontier
               (<= window-end (long (count rows))))
      (let [cmp          (order-comps (tuple-get (first rows)) find-vars order)
            cutoff-row   (nth (sort cmp rows) (unchecked-dec window-end))
            order-var    (first order)
            order-idx    (u/index-of #(= order-var %) find-vars)
            cutoff-value (nth cutoff-row order-idx)]
        (qaccess/frontier-satisfies?
          path demand frontier
          {:row           cutoff-row
           :find-vars     find-vars
           :ordering      order
           :primary-value cutoff-value})))))

(def ^:private access-subquery-explain-keys
  [:actual-result-size :execution-time :plan :late-clauses
   :late-clause-decisions :late-or-join-branch-decisions
   :post-top-k-enrichment :reusable-sip-domains])

(defn- record-access-execution!
  [key value]
  (when *access-execution*
    (vswap! *access-execution* update key (fnil conj []) value)))

(defn- execute-access-subquery
  [phase execute]
  (if *access-execution*
    (let [explain (volatile! {:parsing-time  0
                              :building-time 0
                              :planning-time 0})
          result
          (binding [qe/*explain*       explain
                    qplan/*start-time* (System/nanoTime)]
            (execute))]
      (record-access-execution!
        :subqueries
        (assoc (select-keys @explain access-subquery-explain-keys)
               :phase phase))
      result)
    (execute)))

(defn- execute-access-batch
  [parsed-q batch-query inputs source-db access-plan tuples batch]
  (let [fragment-tuples (execute-access-fragment
                          parsed-q source-db access-plan tuples)
        result          (execute-access-subquery
                          :residual
                          #(execute-query
                             batch-query
                             (conj (vec inputs) fragment-tuples)))]
    (record-access-execution!
      :batches
      (assoc batch
             :candidate-count (.size ^java.util.List tuples)
             :candidate-work (long (or (:candidate-work batch)
                                       (.size ^java.util.List tuples)))
             :fragment-result-count
             (.size ^java.util.List fragment-tuples)
             :residual-result-count
             (query-result-size batch-query result)))
    result))

(defn- execute-access-fallback
  [fallback inputs reason]
  (when *access-execution*
    (vswap! *access-execution* assoc :fallback
            {:kind :conventional :reason reason}))
  (execute-access-subquery
    :fallback
    #(execute-planned-query
       (assoc (:context fallback) :run? true) inputs)))

(defn- access-source-db
  [step inputs]
  (or (:access-source step)
      (first (filter db/db? inputs))))

(defn- execute-complete-access-source
  [source source-db input]
  (if *access-execution*
    (let [candidate-work (volatile! 0)
          tuples
          (binding [qplan/*access-batch-observer*
                    #(vswap! candidate-work
                             (fn [^long total]
                               (unchecked-add
                                 total (qaccess/batch-work %))))]
            (qplan/step-execute source source-db input))]
      [tuples @candidate-work])
    [(qplan/step-execute source source-db input) nil]))

(defn- pushdown-query
  "Shared batch-scanning pipeline for adaptive top-k and limit pushdown.

  `strategy` supplies the mode-specific pieces:
    `:scanned-by`    `:tuples` or `:work`, the sample scan accounting unit
    `:done?`         `(fn [rows frontier window-end] ...)`
    `:finish`        `(fn [rows] ...)`
    `:retry-empty?`  continue past empty non-exhausted batches with work
    `:empty-window?` short-circuit to an empty result when window-end is 0"
  [parsed-q inputs
   {:keys [source residual-query demand work fallback access-plan]}
   {:keys [scanned-by done? finish retry-empty? empty-window?]}]
  (let [path           (:path source)
        source-db      (access-source-db source inputs)
        batch-query    residual-query
        window-end     (long (:required-count demand))
        work-budget    (:max-candidates work)
        budgeted?      (some? work-budget)
        sample-batch   (:sample-batch source)
        sample-tuples  (:tuples sample-batch)
        sample-count   (long (if sample-tuples
                               (.size ^java.util.List sample-tuples)
                               0))
        sample-work    (long (if sample-batch
                               (qaccess/batch-work sample-batch)
                               0))
        sample-scanned (case scanned-by
                         :tuples sample-count
                         :work   sample-work)
        sample-rows
        (if (pos? sample-count)
          (into #{}
                (execute-access-batch
                  parsed-q batch-query inputs source-db access-plan
                  sample-tuples
                  {:source         :planning-sample
                   :candidate-work sample-work
                   :exhausted?     (:exhausted? sample-batch)}))
          #{})
        sample-done?   (or (:exhausted? sample-batch)
                           (done? sample-rows (:frontier sample-batch)
                                  window-end))
        attempt-work
        (cond-> work
          (and budgeted?
               (pos? (long work-budget)))
          (assoc :batch-size
                 (min (long (or (:batch-size work) work-budget))
                      (long work-budget)))

          sample-batch
          (assoc :resume  (:frontier sample-batch)
                 :emitted sample-scanned))
        initial        (if sample-batch 1 0)
        stop           (access-plan/window-stop work initial sample-scanned)
        fallback-query #(execute-access-fallback fallback inputs %)]
    (cond
      (and empty-window?
           (zero? window-end))
      []

      sample-done?
      (finish sample-rows)

      stop (fallback-query stop)

      :else
      (let [cursor (qaccess/open-access
                     path demand (:bounds source) attempt-work source-db nil)]
        (try
          (loop [rows    sample-rows
                 batches initial
                 scanned sample-scanned]
            (if-let [reason (access-plan/window-stop work batches scanned)]
              (fallback-query reason)
              (let [{:keys [tuples frontier exhausted?] :as batch}
                    (qaccess/next-batch cursor)
                    batch-work (long (qaccess/batch-work batch))
                    scanned    (+ (long scanned) batch-work)]
                (if (zero? (.size ^java.util.List tuples))
                  (if exhausted?
                    (finish rows)
                    (if (and retry-empty?
                             (pos? batch-work))
                      (recur rows (unchecked-inc-int batches) scanned)
                      (fallback-query :empty-batch)))
                  (let [batch-result
                        (execute-access-batch
                          parsed-q batch-query inputs source-db access-plan
                          tuples
                          {:source         :access-cursor
                           :candidate-work batch-work
                           :exhausted?     exhausted?})
                        rows (into rows batch-result)]
                    (if (or exhausted?
                            (done? rows frontier window-end))
                      (finish rows)
                      (recur rows
                             (unchecked-inc-int batches)
                             scanned)))))))
          (finally
            (qaccess/close-cursor cursor)))))))

(defn- top-k-pushdown-query
  [parsed-q inputs plan]
  (let [find-elements  (dp/find-elements (:qfind parsed-q))
        deferred-pull? (some dp/pull? find-elements)
        ;; Select distinct entity/value tuples before pulling. Deduplicating
        ;; pulled maps here would collapse different entities with equal data.
        candidate-find
        (when deferred-pull?
          (dp/->FindRel
            (mapv #(if (dp/pull? %) (:variable %) %)
                  find-elements)))
        candidate-query
        (if deferred-pull?
          (assoc parsed-q :qfind candidate-find
                 :qorig-find (vec (dp/find-vars candidate-find)))
          parsed-q)
        plan
        (cond-> plan
          deferred-pull?
          (update :residual-query assoc
                  :qfind candidate-find
                  :qorig-find (:qorig-find candidate-query)))
        pull-context
        (when deferred-pull?
          (qresolve/resolve-ins
            (qplan/make-context parsed-q false) inputs))
        find-vars      (dp/find-vars (:qfind parsed-q))
        demand         (:demand plan)
        order          (:ordering demand)
        limit          (:limit demand)
        offset         (:offset demand)
        path           (:path (:source plan))]
    (pushdown-query
      candidate-query inputs plan
      {:scanned-by    :tuples
       :done?         (fn [rows frontier window-end]
                        (past-top-k-boundary?
                          path demand find-vars order rows frontier window-end))
       :finish        (fn [rows]
                        (let [selected (order-result find-vars rows order
                                                     limit offset)]
                          (if deferred-pull?
                            (pull-many find-elements pull-context selected)
                            selected)))
       :retry-empty?  false
       :empty-window? false})))

(defn- limit-pushdown-query
  [parsed-q inputs plan]
  (let [demand (:demand plan)
        limit  (:limit demand)
        offset (:offset demand)]
    (pushdown-query
      parsed-q inputs plan
      {:scanned-by    :work
       :done?         (fn [rows _frontier window-end]
                        (<= (long window-end) (long (count rows))))
       :finish        (fn [rows] (result-window rows limit offset))
       :retry-empty?  true
       :empty-window? true})))

(defn- candidate-relation
  [candidate-vars rows]
  (let [tuples (FastList. (count rows))]
    (doseq [row rows]
      (.add tuples (object-array row)))
    (r/relation! (zipmap candidate-vars (range)) tuples)))

(defn- apply-post-top-k-enrichment
  [parsed-q context]
  (if-let [{:keys [clauses candidate-vars ordering offset limit] :as plan}
           (:post-top-k-enrichment context)]
    (let [candidate-context (result/collect context candidate-vars)
          candidates        (:result-set candidate-context)
          selected          (order-result candidate-vars candidates ordering
                                          limit offset)
          seeded            (assoc candidate-context
                                   :rels [(candidate-relation
                                           candidate-vars selected)]
                                   :result-set nil
                                   :late-clauses [])
          resolved          (binding [qu/*implicit-source*
                                      (get (:sources context) '$)]
                              (resolve-late-clauses seeded clauses))
          diagnostic        (assoc plan
                                   :candidate-count (count candidates)
                                   :selected-count (count selected))]
      [(assoc parsed-q :qoffset 0)
       (assoc resolved
              :late-clauses (or (:all-late-clauses context)
                                (:late-clauses context))
              :post-top-k-enrichment diagnostic)])
    [parsed-q context]))

(defn- aggregate-results
  [find-elements context tuples]
  (if-let [options (::result-policy context)]
    (qagg/aggregate find-elements context tuples
                    (:check! options) (:wrap-aggregate options))
    (qagg/aggregate find-elements context tuples)))

(defn- post-process-results
  [find return-map context ordered? tuples]
  (if-let [post-process (:post-process (::result-policy context))]
    (post-process find return-map tuples ordered?)
    (if (and ordered?
             return-map
             (instance? FindRel find))
      (result/tuples->return-map return-map tuples nil true)
      (-post-process find return-map tuples))))

(defn ^:no-doc result-processor
  "Compile shared result processing. An explicit bounded caller may supply
  aggregate cancellation/workspace hooks and an owned post-processing policy;
  ordinary queries use the existing operators and result representations."
  ([parsed-q] (result-processor parsed-q nil))
  ([parsed-q options]
   (let [find          (:qfind parsed-q)
         find-elements (dp/find-elements find)
         with          (:qwith parsed-q)
         having        (:qhaving parsed-q)
         keep-group?   (qagg/compile-having having find-elements options)
         find-vars     (dp/find-vars find)
         find-width    (count find-vars)
         all-vars      (concatv find-vars (map :symbol with))
         aggregate?    (some #(or (dp/aggregate? %) (dp/find-expr? %))
                             find-elements)
         count-plan    (when (and aggregate?
                                  (nil? options))
                         (aggregate-plan/distinct-count-plan parsed-q))
         pull?         (some dp/pull? find-elements)
         return-map    (:qreturn-map parsed-q)
         ;; Collection shaping removes the tuple columns, and pull replaces IDs
         ;; with maps. Select their order/window while the sort keys still
         ;; exist.
         select-before-projection?
         (or (instance? FindColl find)
             (and (instance? FindRel find)
                  pull?
                  (:qorder parsed-q)))
         order
         (when (:qorder parsed-q)
           (result/prepare-order find-vars (:qorder parsed-q)
                                 (cond-> options
                                   (not select-before-projection?)
                                   (assoc :return-map return-map))))]
     (fn [parsed-q context]
       (let [simplified         (when (and (seq count-plan)
                                           (nil? (::result-policy context)))
                                  (aggregate-plan/simplify-distinct-counts
                                    find-elements count-plan
                                    (:sources context)))
             aggregate-elements (or (:elements simplified) find-elements)

             _
             (when (and qe/*explain*
                        simplified)
               (vswap! qe/*explain* assoc :aggregate-count-rewrites
                       (:rewrites simplified)))

             context            (if options
                                  (assoc context ::result-policy options)
                                  context)
             fused-result       (:fused-aggregation context)
             reduced
             (or (when fused-result
                   (cond-> fused-result
                     (and keep-group?
                          (not (:having-applied? fused-result)))
                     (update :rows #(filter keep-group? %))))
                 (when (and aggregate?
                            (nil? (::result-policy context))
                            (nil? (:result-set context))
                            (= 1 (count (:rels context))))
                   (let [rel (first (:rels context))]
                     (or (when (o/enabled? :unique-group-aggregation?)
                           (ordered-count/aggregate parsed-q context rel))
                         (qagg/aggregate-relation
                           aggregate-elements context rel all-vars
                           keep-group?)))))
             context
             (if reduced
               (assoc context
                      :explain-actual-result-size (:input-tuples reduced)
                      :unique-group-aggregation (dissoc reduced :rows))
               (result/collect context all-vars))
             result
             (cond->> (if reduced (:rows reduced) (:result-set context))
               ;; Find expressions can consume several input columns while
               ;; producing one result column. Remove only the :with columns.
               (and with
                    (nil? reduced)) (mapv #(subvec % 0 find-width))

               (and aggregate?
                    (nil? reduced))
               (aggregate-results aggregate-elements context)

               (and keep-group?
                    (nil? reduced))
               (filter keep-group?)

               (and select-before-projection?
                    order)
               ;; Return maps can collapse equal pulls or duplicate column
               ;; names.
               ;; Apply their window after shaping and deduplication.
               (#(order % (when-not return-map (:qlimit parsed-q))
                        (if return-map 0 (:qoffset parsed-q))))

               (and select-before-projection?
                    (nil? order))
               (#(result-window % (:qlimit parsed-q) (:qoffset parsed-q)))

               pull?
               (pull find-elements context)

               (not (:column-values? context))
               (post-process-results
                 find return-map context
                 (boolean (and select-before-projection?
                               order))))
             final
             (cond
               select-before-projection?
               (if return-map
                 (result-window result (:qlimit parsed-q) (:qoffset parsed-q))
                 result)

               (instance? FindRel find)
               (if (and order
                        (not (ordered-count/satisfies-order?
                               reduced (:qorder parsed-q) find-vars)))
                 (order result (:qlimit parsed-q) (:qoffset parsed-q))
                 (result-window result (:qlimit parsed-q) (:qoffset parsed-q)))

               :else result)]
         (result/result-explain context final)
         final)))))

(defn- finish-query
  [parsed-q context]
  (if-let [{:keys [outer-query source-vars summary]}
           (:aggregate-enrichment context)]
    (let [selected (finish-query (:parsed-q context)
                                 (dissoc context :aggregate-enrichment))
          inputs   (conj (mapv (:sources context) source-vars) selected)
          result   (binding [qe/*explain*              nil
                             *result-processor*        nil
                             *deferred-result-explain* nil]
                     (execute-query outer-query inputs))]
      (when qe/*explain*
        (vswap! qe/*explain* assoc :aggregate-enrichment
                (assoc summary :selected-count (count selected)) :result
                result))
      result)
    (let [[parsed-q context] (apply-post-top-k-enrichment parsed-q context)
          [original process] *result-processor*
          ;; Rewrites and access subqueries can change the projection. Only the
          ;; matching result shape may reuse this processor; windows stay
          ;; dynamic.
          reusable?
          (and process
               (identical? (:qfind original) (:qfind parsed-q))
               (identical? (:qwith original) (:qwith parsed-q))
               (identical? (:qhaving original) (:qhaving parsed-q))
               (identical? (:qreturn-map original) (:qreturn-map parsed-q))
               (identical? (:qorder original) (:qorder parsed-q)))]
      ((if reusable? process (result-processor parsed-q)) parsed-q context))))

(defn- run-planned-context
  [{:keys [result-set sources] :as context}]
  (binding [qu/*implicit-source* (get sources '$)]
    (if (= result-set #{})
      context
      (let [context (execute-plan context)]
        (resolve-pre-top-k-late-clauses context)))))

(defn- execute-planned-query
  [context inputs]
  (let [parsed-q (:parsed-q context)
        udf-db   (first (filter db/-searchable? inputs))]
    (binding [built-ins/*udf-db* udf-db]
      (finish-query parsed-q (run-planned-context context)))))

(defn- prepare-patterns [context]
  (let [prepared (-> context
                     (qo/materialize-input-bound-patterns)
                     (rewrite/resolve-redudants))]
    (when (and qe/*explain*
               (:clause-schedule @qe/*explain*))
      (vswap! qe/*explain* update :clause-schedule assoc
              :before (get-in context [:parsed-q :qorig-where])
              :empty-preparation? (boolean (some r/rel-empty (:rels prepared)))
              :after (get-in prepared [:parsed-q :qorig-where])))
    prepared))

(defn- prepare-context
  "Run the shared context preparation pipeline. `execute?` selects execution
   vs planning mode for `make-context` and `-q`."
  [parsed-q inputs access-plans execute? access-query]
  ;; Access clauses address the query before input substitution and
  ;; rule rewriting. Retain that scope independently of the paths.
  (let [context (-> (qplan/make-context parsed-q execute?)
                    (cond-> (seq access-plans)
                      (assoc :access-query access-query))
                    (attach-access-plans access-plans)
                    (qresolve/resolve-ins inputs)
                    (existence/key-negations))]
    (u/cond+
      (requires-datom-resolution? inputs)
      (let [context (rules/rewrite context)
            _       (build-explain)
            clauses (late/sort-late-clauses
                      (qresolve/bound-vars context) (:rules context)
                      (get-in context [:parsed-q :qorig-where])
                      (:sources context))
            context (conventional-root
                      (assoc context :late-clauses clauses
                             :merged-datoms? true))]
        (plan-explain)
        (if execute? (execute-plan context) context))
      :let [memo (when (and (:posting-trial pricing/*profile*)
                            *specialize?*
                            (nil? (::result-policy context)))
                   (posting-plan/plan context))]
      memo
      (do (build-explain)
          (plan-explain)
          (cond-> (assoc context :property-memo memo)
            execute? execute-plan))
      :else
      (-> context
          (rewrite/share-independent-relations)
          (rewrite/materialize-independent-subqueries)
          (prepare-patterns)
          (rules/rewrite)
          (enrichment/plan-aggregate-enrichment)
          (qo/push-down-equality-disjunctions)
          (or-branches/rewrite)
          (qo/rewrite-unused-vars)
          (existence/rewrite)
          (-q execute?)))))

(defn- execute-query
  ([parsed-q inputs]
   (execute-query parsed-q inputs []))
  ([original inputs access-plans]
   (let [[parsed-q inputs] (qo/plugin-inputs original inputs)
         udf-db            (first (filter db/-searchable? inputs))
         context
         (binding [built-ins/*udf-db* udf-db]
           (prepare-context parsed-q inputs access-plans true original))]
     (binding [built-ins/*udf-db* udf-db]
       (finish-query parsed-q context)))))

(defn- access-query-plan
  [original inputs access-plans]
  (let [[parsed-q inputs] (qo/plugin-inputs original inputs)
        udf-db            (first (filter db/-searchable? inputs))]
    (binding [built-ins/*udf-db* udf-db]
      (prepare-context parsed-q inputs access-plans false original))))

(defmulti ^:private execute-alternative
  (fn [_parsed-q _inputs _access-plans alternative]
    (:kind alternative)))

(defmethod execute-alternative :access
  [parsed-q inputs _access-plans alternative]
  (let [{:keys [mode source outer-query access-plan] :as plan}
        (:plan alternative)
        adaptive?      (#{:adaptive-top-k :adaptive-limit} mode)
        residual-query (access-batch-query parsed-q access-plan adaptive?)
        outer-query    (or outer-query
                           (when (:correlated? access-plan)
                             (access-outer-query parsed-q access-plan)))
        plan           (assoc plan
                              :residual-query residual-query
                              :outer-query outer-query)]
    (case mode
      :adaptive-top-k
      (top-k-pushdown-query parsed-q inputs plan)

      :adaptive-limit
      (limit-pushdown-query parsed-q inputs plan)

      :correlated-complete
      (let [source-db (access-source-db source inputs)
            outer     (execute-access-subquery
                        :outer #(execute-query outer-query inputs))
            [tuples candidate-work]
            (execute-complete-access-source source source-db outer)]
        (execute-access-batch
          parsed-q residual-query inputs source-db access-plan tuples
          {:source         :correlated-access
           :candidate-work candidate-work
           :exhausted?     true}))

      :complete
      (let [source-db (access-source-db source inputs)
            [tuples candidate-work]
            (execute-complete-access-source source source-db nil)]
        (execute-access-batch
          parsed-q residual-query inputs source-db access-plan tuples
          {:source         :complete-access
           :candidate-work candidate-work
           :exhausted?     true}))

      (do
        (when *access-execution*
          (vswap! *access-execution* assoc :fallback
                  {:kind :conventional :reason :unsupported-access-mode}))
        (execute-access-subquery
          :fallback #(execute-query parsed-q inputs))))))

(defmethod execute-alternative :conventional
  [_parsed-q inputs _access-plans alternative]
  (execute-planned-query
    (assoc (get-in alternative [:plan :context]) :run? true) inputs))

(defmethod execute-alternative :default
  [parsed-q inputs access-plans _alternative]
  (execute-query parsed-q inputs access-plans))

(defn- access-execution-plan
  [context alternative execution actual-size]
  (let [{:keys [mode source access-plan operators fragment-cols]}
        (:plan alternative)
        batches (:batches execution)
        sum-batches
        (fn [key]
          (reduce + 0 (map #(long (or (get % key) 0)) batches)))]
    (cond->
        {:kind                  :access
         :mode                  mode
         :steps                 [(qplan/step-explain source context)]
         :access-plan           (qaccess/plan-summary access-plan)
         :physical-ir           (get-in alternative [:plan :physical-ir])
         :operators             operators
         :fragment-cols         fragment-cols
         :cost                  (:cost alternative)
         :size                  (:size alternative)
         :actual-size           actual-size
         :candidate-count       (sum-batches :candidate-count)
         :candidate-work        (sum-batches :candidate-work)
         :fragment-result-count (sum-batches :fragment-result-count)
         :residual-result-count (sum-batches :residual-result-count)
         :batches               (vec batches)
         :subqueries            (vec (:subqueries execution))}
      (:fallback execution) (assoc :fallback (:fallback execution)))))

(defn- window-input-index
  [qin sym]
  (loop [i        0,
         bindings (seq qin)]
    (when bindings
      (let [binding (first bindings)]
        (if (and (instance? BindScalar binding)
                 (= sym (:symbol (:variable binding))))
          i
          (recur (inc i) (next bindings)))))))

(defn resolve-window
  "Substitute dynamic :limit/:offset variables from :in scalar inputs.
  Returns the parsed query unchanged when both are integer literals."
  [parsed-q inputs]
  (let [limit  (:qlimit parsed-q)
        offset (:qoffset parsed-q)]
    (if (or (symbol? limit) (symbol? offset))
      (let [resolve
            (fn [v label positive?]
              (if (symbol? v)
                (let [idx (window-input-index (:qin parsed-q) v)
                      x   (when idx (nth inputs idx nil))]
                  (when-not idx
                    (raise
                      "Dynamic window variable must be a scalar :in binding"
                      {:error :prepared/query-inputs :variable v}))
                  (when-not (and (integer? x)
                                 (if positive?
                                   (pos? (long x))
                                   (<= 0 (long x))))
                    (raise (str "Dynamic " label " must be "
                                (if positive? "a positive" "a nonnegative")
                                " integer")
                           {:error :prepared/query-inputs :variable v
                            :value x}))
                  (long x))
                v))]
        (assoc parsed-q
               :qlimit (resolve limit "limit" true)
               :qoffset (resolve offset "offset" false)))
      parsed-q)))

(defn- finish-prefix [query db rows]
  (binding [qe/*explain*              nil
            *deferred-result-explain* nil]
    (finish-query query
                  (assoc (qplan/make-context query true)
                         :sources {'$ db} :rels [rows]))))

(defn- execute-fragment-choice
  [parsed-q inputs planned-context]
  (let [alternative (qo/selected-alternative planned-context)]
    (if qe/*explain*
      (if (= :access (:kind alternative))
        (let [execution   (volatile! {:batches [] :subqueries []})
              result
              (binding [qe/*explain*       nil
                        *access-execution* execution]
                (execute-alternative
                  parsed-q inputs (:access-plans planned-context)
                  alternative))
              actual-size (query-result-size parsed-q result)
              explained-context
              (assoc planned-context
                     :run? true
                     :explain-actual-result-size actual-size
                     :access-path-execution
                     (access-execution-plan
                       planned-context alternative @execution
                       actual-size))]
          (result/result-explain explained-context result)
          result)
        (let [deferred         (volatile! nil)
              result
              (binding [*deferred-result-explain* deferred]
                (execute-alternative
                  parsed-q inputs (:access-plans planned-context)
                  alternative))
              executed-context (:context @deferred)]
          (result/result-explain
            (assoc executed-context
                   :property-memo (:property-memo planned-context))
            result)
          result))
      (execute-alternative
        parsed-q inputs (:access-plans planned-context)
        alternative))))

(defn- execute-access-choice [parsed inputs context]
  (if (get-in context [:property-memo :selected :plan :kernel])
    (execute-planned-query (assoc context :run? true) inputs)
    (execute-fragment-choice parsed inputs context)))

(defn- offer-page
  "Compare an eligible page while its columns are leased. Keep the
  prepared access plan for a loss or a runtime decline, without retaining
  borrowed columns or repeating discovery and evidence acquisition."
  [parsed inputs page fallback planned!]
  (if-let [paths (not-empty (discover-access-plans parsed inputs))]
    (let [context  (access-query-plan parsed inputs paths)
          ordinary (:property-memo context)
          compared (memo/compare-window ordinary page)
          accept?  (= (get-in page [:selected :kind])
                      (get-in compared [:selected :kind]))]
      (vreset! fallback
               (if (and compared
                        (not accept?))
                 (assoc context :property-memo compared)
                 context))
      (when (and accept? planned!) (planned! compared))
      accept?)
    (do (when planned! (planned! page)) true)))

(defn- try-direct
  "Publish only a proved result. Reuse a competing plan after a decline."
  [parsed inputs run? kind]
  (when (= default-access-methods *access-methods*)
    (let [explain  qe/*explain*
          selected (when explain (volatile! nil))
          fallback (when (= kind :column-top-k) (volatile! nil))
          planned! (when explain
                     (fn [memo]
                       (vreset! selected memo)
                       (when-not (and fallback @fallback)
                         (vswap! explain assoc :building-time 0))
                       (plan-explain)))
          trial    (case kind
                     :ordered-minimum
                     (ordered-minimum/probe parsed inputs run? planned!)
                     :bound-limit
                     (bound-limit/attempt parsed inputs run? planned!)
                     :column-top-k
                     (column-top-k/attempt
                       parsed inputs run?
                       #(offer-page parsed inputs % fallback planned!))
                     :bound-top-k
                     (bound-top-k/attempt parsed inputs run?
                                          finish-prefix planned!))]
      (when explain
        (allowance/record!
          kind (cond
                 (nil? trial) (if (and fallback @fallback)
                                :retained-incumbent :declined)
                 (not run?) :planned
                 (or (:row trial) (some? (:result trial))) :completed
                 :else :restart)))
      (if trial
        (let [summary (dissoc trial :result :row)
              row     (:row trial)
              result  (if row
                        (-post-process (:qfind parsed) nil [row])
                        (:result trial))]
          (when explain (vswap! explain assoc kind summary))
          (when (or (not run?) (some? result))
            (when explain
              (result/result-explain
                (assoc (if (and fallback @fallback)
                         (select-keys @fallback
                                      [:access-plans :preferred-access-plan
                                       :graph])
                         {:graph {}})
                       :run? run? :property-memo @selected
                       :explain-actual-result-size (if row 1 (count result))))
              (vswap! explain assoc :plan summary)
              (when run? (vswap! explain assoc :result result)))
            (if run? result trial)))
        (when-let [context (and fallback @fallback)]
          (if run?
            (execute-access-choice parsed inputs context)
            (result/result-explain context)))))))

(defn- try-window [parsed inputs run?]
  (when (:qlimit parsed)
    (try-direct parsed inputs run?
                (cond
                  (empty? (:qorder parsed)) :bound-limit
                  (= 1 (count inputs))      :column-top-k
                  :else                     :bound-top-k))))

(defn- resolve-root
  "Use the same discovery order for execution and plan-only explain.
  A declined trial continues under the original deadline and budgets."
  [parsed-q inputs run?]
  (or (try-window parsed-q inputs run?)
      (let [plans (discover-access-plans parsed-q inputs)]
        (if (seq plans)
          (let [planned (access-query-plan parsed-q inputs plans)]
            (if run?
              (execute-access-choice parsed-q inputs planned)
              (result/result-explain planned)))
          (or (try-direct parsed-q inputs run? :ordered-minimum)
              (if run?
                (execute-query parsed-q inputs plans)
                (result/result-explain
                  (access-query-plan parsed-q inputs plans))))))))

(defn- cached-range-reader [parsed inputs]
  (let [m        (meta parsed)
        original (::ordered-query m)]
    (when (and original
               (nil? mc/*select-plan*)
               (nil? pricing/*profile*)
               (not (allowance/constrained?))
               (= (count inputs) (count (:qin original)))
               ;; Only window substitution may change the parsed query.
               ;; Other rewrites can also carry the original metadata.
               (or (= original parsed)
                   (= (resolve-window original inputs) parsed)))
      @(::ordered-reader m))))

(defn- run-root [parsed-q inputs point-reader range-reader processor]
  (let [parsed-q (resolve-window parsed-q inputs)
        result   (cond
                   point-reader (point-reader inputs)
                   (and (:qlimit parsed-q)
                        (seq (:qorder parsed-q))
                        (not qe/*explain*)
                        (= default-access-methods *access-methods*))
                   (if-let [reader (or range-reader
                                       (cached-range-reader parsed-q inputs))]
                     (reader parsed-q inputs)
                     point-lookup/unsupported)
                   :else point-lookup/unsupported)]
    (if (identical? result point-lookup/unsupported)
      ;; Only general planning needs speculative work and join budgets.
      (binding [allowance/*account* (allowance/account)
                placement/*budget* (placement/query-budget)
                probe/*budget*     (probe/query-budget inputs)
                *result-processor* processor]
        (join-columns/execute inputs #(resolve-root parsed-q inputs true)))
      (do
        (allowance/record! (if point-reader :point-lookup :ordered-range)
                           :proved)
        result))))

(defn q*
  ([parsed-q inputs]
   (q* parsed-q inputs (point-lookup/reader parsed-q)))
  ([parsed-q inputs point-reader]
   (q* parsed-q inputs point-reader nil nil))
  ([parsed-q inputs point-reader range-reader processor]
   ;; Without a local timeout the existing deadline already applies.
   (if-some [ms (:qtimeout parsed-q)]
     (binding [timeout/*deadline* (timeout/effective-deadline ms)]
       (run-root parsed-q inputs point-reader range-reader processor))
     (run-root parsed-q inputs point-reader range-reader processor))))

(defn query-runner
  "Retain result processing, point projections and simple ordered range plans.
  General plans continue to use current inputs, sources and optimizer settings."
  [parsed-q]
  (let [point-reader (point-lookup/reader parsed-q)
        range-reader (when-not point-reader
                       (let [m (meta parsed-q)]
                         (if (= parsed-q (::ordered-query m))
                           @(::ordered-reader m)
                           (ordered-range/prepared-executor parsed-q))))
        processor    [parsed-q (result-processor parsed-q)]]
    (fn [inputs]
      (q* parsed-q inputs point-reader range-reader processor))))

(defn mark-parsing-finished!
  []
  (when qe/*explain*
    (vswap! qe/*explain* assoc :parsing-time
            (- (System/nanoTime) ^long qplan/*start-time*))))

(defn- plan-resolved-context
  [parsed-q inputs]
  (let [original (resolve-window parsed-q inputs)
        plans    (discover-access-plans original inputs)]
    (access-query-plan original inputs plans)))

(defn plan-context*
  [parsed-q inputs]
  (binding [allowance/*account* (allowance/account)
            placement/*budget* (placement/query-budget)
            probe/*budget*     (probe/query-budget inputs)
            timeout/*deadline* (timeout/effective-deadline
                                 (:qtimeout parsed-q))]
    (plan-resolved-context parsed-q inputs)))

(defn plan*
  [parsed-q inputs]
  (let [shape (point-lookup-projection-shape parsed-q)]
    (if-let [eligible (when shape (eligible-projection shape inputs))]
      (do (allowance/record! :point-lookup :proved)
          (explain-point-lookup-projection-plan! parsed-q eligible))
      (binding [allowance/*account* (allowance/account)
                placement/*budget* (placement/query-budget)
                probe/*budget*     (probe/query-budget inputs)
                timeout/*deadline* (timeout/effective-deadline
                                     (:qtimeout parsed-q))]
        (resolve-root (resolve-window parsed-q inputs) inputs false)))))

(defn- relation-product-count
  [rels]
  (reduce
    (fn [^long total rel]
      (Math/multiplyExact total
                          (long (.size ^java.util.List (:tuples rel)))))
    1 rels))

(defn count-component
  "A refused build has no partial result. Zero is a complete count."
  [source {:keys [selected fallback]}]
  (letfn [(run [{:keys [kind plan]}]
            (case kind
              :steps (qplan/count-steps source (:steps plan))
              :suffix (qplan/count-suffix source plan)
              :bitmap (plan-count-bitmap/execute source plan qplan/step-execute)
              :bridge (plan-count/execute-bridge source plan qplan/step-execute)
              :anchor (plan-count/execute-anchored
                        source plan qplan/step-execute)))]
    (or (run selected) (run fallback))))

(defn count-plan*
  "Count tuples produced by the optimized where-clause plan without retaining
  its final output. Late clauses are applied to bounded batches so generated
  cardinality probes do not retain the complete intermediate relation."
  [parsed-q inputs]
  ;; A result-producing root can bypass the binary steps entirely.
  (binding [*specialize?*             false
            o/*options*                (o/overriding {:live-projection? false})
            allowance/*account*        (allowance/account)
            placement/*budget*         (placement/query-budget)
            probe/*budget*             (probe/query-budget inputs)
            timeout/*deadline*         (timeout/effective-deadline
                                         (:qtimeout parsed-q))]
    (let [udf-db (first (filter db/-searchable? inputs))]
      (binding [built-ins/*udf-db* udf-db]
        (let [{:keys [plan graph sources late-clauses rels result-set]
               :as   context}
              (plan-resolved-context (offline-count/assignment-query parsed-q)
                                     inputs)
              component-plans
              (vec
                (for [[src components] plan
                      plans            components]
                  [(sources src) (vec (mapcat :steps plans))
                   plans (get graph src)
                   (get-in context [::build/base-scans src])]))]
          (cond
            (= result-set #{}) 0

            (seq rels)
            (raise "Streaming plan count does not support input relations"
                   {:relation-count (count rels)})

            (seq late-clauses)
            (do
              (when-not (= 1 (count component-plans))
                (raise
                  "Streaming late-clause count requires one connected plan"
                  {:component-count (count component-plans)
                   :late-clauses    late-clauses}))
              (let [[source steps] (first component-plans)
                    attrs          (qplan/step-attrs steps)]
                (qplan/reduce-step-batches
                  source steps 16384
                  (fn [^long total tuples]
                    (let [resolved
                          (binding [qu/*implicit-source* (get sources '$)]
                            (reduce
                              qresolve/resolve-clause
                              (assoc context
                                     :rels [(r/relation! attrs tuples)])
                              late-clauses))]
                      (Math/addExact total
                                     (long (relation-product-count
                                             (:rels resolved))))))
                  0)))

            :else
            (reduce
              (fn [^long total ^long component-count]
                (Math/multiplyExact total component-count))
              1
              (for [[source steps stages nodes scans] component-plans]
                (let [estimates (into {}
                                      (map (fn [{:keys [steps size cost]}]
                                             [(:out (peek steps))
                                              {:size size :cost cost}]))
                                      stages)
                      choice    (offline-count/plan
                                  source nodes steps estimates scans)]
                  (count-component source choice))))))))))

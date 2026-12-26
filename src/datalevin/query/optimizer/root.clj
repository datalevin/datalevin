;;
;; Copyright (c) Huahai Yang. All rights reserved.
;; The use and distribution terms for this software are covered by the
;; Eclipse Public License 2.0 (https://opensource.org/license/epl-2-0)
;; which can be found in the file LICENSE at the root of this distribution.
;; By using this software in any fashion, you are agreeing to be bound by
;; the terms of this license.
;; You must not remove this notice, or any other, from this software.
;;
(ns ^:no-doc datalevin.query.optimizer.root
  "Compare producers of one native query result. The final result processor
  supplies ordering and the window for complete inputs."
  (:require
   [datalevin.query.aggregate :as agg]
   [datalevin.query.execute.column-scan :as column]
   [datalevin.query.execute.counts :as counts]
   [datalevin.query.execute.factored-count :as factored]
   [datalevin.query.execute.fused-aggregate :as fused]
   [datalevin.query.execute.shared-neighbor :as shared]
   [datalevin.query.execute.triangle :as triangle]
   [datalevin.query.optimizer.aggregate :as aggregate]
   [datalevin.query.optimizer.allowance :as allowance]
   [datalevin.query.optimizer.cyclic :as cyclic]
   [datalevin.query.optimizer.delivery :as delivery]
   [datalevin.query.optimizer.estimates :as estimates]
   [datalevin.query.optimizer.factored :as factored-plan]
   [datalevin.query.optimizer.grouped-reference :as reference]
   [datalevin.query.optimizer.live-projection :as projection]
   [datalevin.query.optimizer.memo :as memo]
   [datalevin.query.optimizer.plan-cost :as cost]
   [datalevin.query.optimizer.properties :as props]
   [datalevin.query.optimizer.requirements :as req]
   [datalevin.query.optimizer.shared-neighbor :as neighbor]
   [datalevin.query.plan.alternative-ir :as alternative]
   [datalevin.query.plan.root-ir :as ir])
  (:import
   [datalevin.parser RuleExpr]
   [org.eclipse.collections.impl.list.mutable FastList]))

(defn- candidates [_ {:keys [context choices incumbent]}]
  (let [raw (delivery/rows (req/basis (:parsed-q context)))]
    (into (if incumbent [] [(memo/->Candidate :conventional raw nil)])
          (map (fn [choice]
                 (memo/->Candidate (get-in choice [:summary :operator])
                                   (delivery/properties choice) choice)))
          choices)))

(defn- input-rows [{:keys [input-rows estimated-input estimated-window
                           edge-count]}]
  (if (sequential? input-rows)
    (reduce + 0.0 input-rows)
    (or input-rows estimated-input estimated-window edge-count 0)))

(defn- relation-rows
  "Use only already counted relation inputs. Never realize a lazy source."
  ^long [context]
  (if (or (seq (:plan context)) (= #{} (:result-set context)))
    0
    (reduce (fn [^long n rows]
              (if (or (instance? FastList rows)
                      (and (coll? rows)
                           (counted? rows)
                           (not (record? rows))))
                (+ n (count rows))
                n))
            0 (vals (:sources context)))))

(defn- existence-checks
  "An aggregate retaining only the driver witness pays one scan and
  existence checks. No later posting value has to be expanded."
  [{:keys [plan late-clauses]} demand]
  (when (and (:reduction demand)
             (empty? late-clauses)
             (= 1 (count plan))
             (= 1 (count (get plan '$)))
             (= 1 (count (get-in plan ['$ 0]))))
    (let [[init merge :as steps] (get-in plan ['$ 0 0 :steps])
          fields                 (:attrs-v merge)]
      (when (and (= 2 (count steps))
                 (= 2 (count (:vars init)))
                 (:mcount init)
                 (nil? (:pred init))
                 (seq fields)
                 (every? (fn [[_ {:keys [skip? pred fidx]}]]
                           (and skip?
                                (nil? pred)
                                (nil? fidx)))
                         fields))
        (* (double (:mcount init)) (inc (count fields)))))))

(defn- conventional-price
  [context demand rows size scans estimate]
  (let [finish (if estimate
                 (estimates/group-completion
                   (long (or (:witness-rows estimate) size))
                   estimate (:ordered? estimate))
                 {:enforcer (estimates/top-k-enforcer-cost size demand)})
        charge (+ (double (:enforcer finish))
                  (double (or (:grouping finish) 0)))]
    (if-some [checks (existence-checks context demand)]
      {:size size :cost (+ (double checks) charge)
       :cost-breakdown (assoc finish :checks checks)}
      (let [base   (double (cost/estimated-plan-cost context))
            late   (cost/estimated-late-cost context rows [])
            access (+ base (double scans) (double (:cost late)))
            output (estimates/materialized-output-cost
                     (max (long (:output-size late)) (long scans))
                     (count (:basis demand)))]
        {:size size :cost (+ access output charge)
         :cost-breakdown (assoc finish :access access :materialize output)}))))

(defn- price
  [{:keys [kind payload]} demand {:keys [context scan-rows group-estimate]}]
  (let [summary (:summary payload)
        plan    (cond-> {:kind kind :choice payload}
                  (nil? payload) (assoc :context context)
                  (#{:counts :fused-aggregate :triangle-count :triangle-join}
                    kind)
                  (assoc :mode (or (:access summary) (:aggregation summary))))
        rows    (long (estimates/estimated-plan-size context))
        scans   (long (or scan-rows 0))
        size    (if (and (:reduction demand)
                         (empty? (:group-by demand))) 1 (max rows scans))]
    (cond
      (:factors payload)
      (assoc (props/aggregate-price demand payload) :plan plan)

      payload
      (let [visits (double (or (:cost summary) (input-rows summary)))
            groups (min size (long (or (:estimated-groups group-estimate)
                                       size)))
            sort   (double (estimates/top-k-enforcer-cost groups demand))]
        {:plan plan :size size :cost (+ visits sort)
         :cost-breakdown {:access visits :enforcer sort}})

      :else
      (assoc (conventional-price context demand rows size scans group-estimate)
             :plan plan))))

(defn- ordinary [context]
  (-> context projection/plan aggregate/plan-local-minima))

(defn- lower [{:keys [kind choice context]}]
  (case kind
    :conventional (ir/ordinary context)
    :column-scan (:physical-ir choice)
    :counts (:physical-ir choice)
    :fused-aggregate (or (:physical-ir choice) (ir/fused choice))
    :grouped-reference (ir/references choice)
    :shared-neighbor-count (ir/neighbors choice)
    (:generic-count :generic-join :triangle-count :triangle-join)
    (ir/graph choice)
    (when (:factors choice) (alternative/factored choice))))

(defn- bind-root
  [{:keys [choice physical-ir context] :as plan}
   {:keys [kernel components symbols columns layout] :as analysis}]
  (let [bound
        (case kernel
          :empty context
          :merged-datoms
          (assoc context :late-clauses
                 (mapv (vec (:late-clauses context)) (:positions analysis)))
          :conventional (assoc (ordinary context) :components components)
          :factored-aggregate
          (props/bind-aggregate
            (assoc choice :physical-ir physical-ir) analysis)
          :graph
          (when (and (= (:access analysis) (:access choice))
                     (= (:domain-variable analysis)
                        (get-in choice [:summary :domain-variable])))
            (cond-> (assoc choice :symbols symbols)
              columns (assoc :columns columns)))
          :shared-neighbor-count (merge choice layout)
          :grouped-reference choice
          :fused-aggregate
          (assoc choice :aggregate-columns
                 (int-array (map second (:outputs analysis))))
          (:project :counts :joined-counts :distinct-keys :posting-counts
           :aggregate)
          (assoc choice :physical-ir physical-ir)
          nil)]
    (when bound
      (assoc (dissoc plan :context) :choice bound :kernel kernel))))

(def ^:private family
  {:generate candidates :price price :lower lower :bind bind-root
   :bound-properties delivery/bound-properties
   :lower-conventional? true})

(defn- optimize [context demand product choices scan-rows]
  (let [incumbent (::incumbent context)
        context   (dissoc context ::incumbent)
        factors   (:factors product)
        needs    #(req/branch-needs demand (:per %) (:var %))
        demand   (cond-> (req/with-result-processor demand (:parsed-q context))
                   product (assoc :required-vars #{(:per (first factors))}
                                  :contributions
                                  (req/contributions factors needs)))
        evidence {:context context :choices choices :incumbent incumbent
                  :group-estimate
                  (when (and agg/*unique-group-aggregation?*
                             (:reduction demand)
                             (seq (:group-by demand)))
                    (memo/group-estimate (:parsed-q context) (:plan context)))
                  :scan-rows (or scan-rows (relation-rows context))}]
    (if incumbent
      (if (seq choices)
        (memo/extend-root incumbent demand evidence family)
        incumbent)
      (memo/optimize (props/logical-plan-key (:graph context))
                     demand evidence family))))

(defn- graph-choices [context early?]
  (when triangle/*enabled?*
    (let [ctx     (assoc context ::cyclic/push-domains?
                         triangle/*push-domains?*)
          choices (if early?
                    (when-let [choice (cyclic/indexed-plan ctx)] [choice])
                    (cyclic/plans ctx))]
      (if agg/*unique-group-aggregation?*
        choices
        (filter #(#{:triangle-join :generic-join}
                   (get-in % [:summary :operator]))
                choices)))))

(defn standalone-rule
  "After expansion a lone rule has no join partner, scan or alternate
  placement. Price and lower the ordinary root with the rule left late."
  [{:keys [parsed-q rels access-plans rules] :as context} demand]
  (when (and (seq rules)
             (= 1 (count (:qwhere parsed-q)))
             (instance? RuleExpr (first (:qwhere parsed-q)))
             (empty? rels)
             (empty? access-plans)
             (nil? (:reduction demand)))
    (let [planned (assoc context :graph {} :opt-clauses []
                         :late-clauses (:qorig-where parsed-q))]
      (optimize planned demand nil nil nil))))

(defn filtered-product
  "Consider independent products before a selective lookup replaces the
  original patterns with a relation and hides the witness structure."
  [context demand]
  (when (and agg/*unique-group-aggregation?*
             factored/*enabled?*
             (seq (:aggregates demand))
             (some #(contains? (get-in % [:pattern 2]) :value)
                   (get-in context [:parsed-q :qwhere])))
    (when-let [choice (factored-plan/plan context)]
      (when (:selector choice)
        (let [product (assoc choice :early? true)
              rows    (max 1 (long (:selector-rows choice)))
              memo    (optimize context demand product [product] rows)]
          (when (= :factored-aggregate (get-in memo [:selected :plan :kernel]))
            memo))))))

(defn indexed-graph
  "An indexed graph may avoid enumerating the binary join orders."
  [context demand]
  (when-let [choice (first (graph-choices context true))]
    (let [rows (when (empty? (:plan context))
                 (reduce + 0 (vals (:sizes choice))))
          memo (optimize context demand nil [choice] rows)]
      (when (= :graph (get-in memo [:selected :plan :kernel]))
        memo))))

(defn plan [context demand specialize?]
  (let [reduce? (and specialize?
                     agg/*unique-group-aggregation?*
                     (seq (:aggregates demand)))
        product (when (and reduce?
                           factored/*enabled?*)
                  (factored-plan/plan context))
        choices (when specialize?
                  (concat
                    (when reduce? (counts/plans context))
                    (when reduce? (fused/plans context))
                    (remove nil?
                            [(when reduce? (reference/plan context))
                             product
                             (when (and reduce?
                                        shared/*enabled?*)
                               (neighbor/plan context))
                             (when (nil? (:result-set context))
                               (column/plan context))])
                    (graph-choices context false)))]
    (optimize context demand product choices nil)))

(defn extend-access
  "A native AVE path covers ordinary clauses. Offer the same clauses
  to native generators without a second ordinary price. Source functions
  and approximate paths require their own residual executor."
  [{:keys [access-plans access-query parsed-q property-memo] :as context}]
  (let [request (:demand property-memo)]
    (if (and (seq access-plans)
             (every? #(= :ave (get-in % [:expr :method])) access-plans)
             (= :exact (:quality request))
             (= (req/terminal parsed-q) (req/terminal access-query)))
      (let [native (-> context
                       (dissoc :access-plans :access-demand :property-memo
                               :preferred-access-plan)
                       (assoc ::incumbent property-memo))
            demand (assoc (req/terminal parsed-q)
                          :complete? (boolean (:complete? request)))
            result (plan native demand true)]
        (allowance/record!
          :access-root
          (cond
            (nil? result) :invalid-delivery
            (identical? result property-memo) :no-native-offer
            (get-in result [:selected :plan :kernel]) :native
            :else :retained-incumbent))
        result)
      (do (allowance/record! :access-root :separate-consumer)
          property-memo))))

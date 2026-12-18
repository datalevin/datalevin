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
   [datalevin.query.execute.shared-neighbor :as neighbor]
   [datalevin.query.execute.triangle :as triangle]
   [datalevin.query.optimizer.aggregate :as aggregate]
   [datalevin.query.optimizer.estimates :as estimates]
   [datalevin.query.optimizer.grouped-reference :as reference]
   [datalevin.query.optimizer.live-projection :as projection]
   [datalevin.query.optimizer.memo :as memo]
   [datalevin.query.optimizer.plan-cost :as cost]
   [datalevin.query.optimizer.properties :as props]
   [datalevin.query.optimizer.requirements :as req]
   [datalevin.query.plan.alternative-ir :as alternative]
   [datalevin.query.plan.root-ir :as ir]))

(defn- raw-properties [{:keys [basis ordering contributions reduction]}]
  (cond-> {:complete? true :quality :exact :bindings basis :ordering ordering}
    reduction (assoc :reduction reduction)
    contributions (assoc :contributions contributions)))

(defn- reduced-properties
  "The matcher has proved the correspondence between variables and input
  slots. Check the operations, grouping and hidden witnesses independently."
  [{:keys [aggregates group-by] :as demand} operations hidden]
  (let [outputs (mapv (fn [op agg] {:fn op :var (:var agg)})
                      operations aggregates)]
    (assoc (raw-properties demand)
           :bindings group-by
           :reduction {:group-by group-by :with hidden :aggregates outputs})))

(defn- delivered
  [{:keys [with required-vars] :as demand}
   {:keys [symbols factors aggregates residual physical-ir summary] :as choice}]
  (case (:operator summary)
    :column-scan
    (assoc (raw-properties demand) :bindings (set symbols))

    (:triangle-join :generic-join)
    (let [bindings (into (set symbols)
                         (mapcat #(:provides (req/clause-deps {} %)))
                         residual)]
      (assoc (raw-properties demand) :bindings bindings))

    (:triangle-count :generic-count)
    (assoc (raw-properties demand)
           :bindings #{}
           :reduction {:group-by #{} :with (set (next symbols))
                       :aggregates [{:fn 'count :var (first symbols)}]})

    :counts
    (let [op (first (peek (get-in physical-ir [:sink :outputs])))]
      (reduced-properties demand [(symbol op)] #{}))

    :fused-aggregate
    (let [program (or physical-ir (ir/fused choice))
          ops     (into [] (comp (map first) (remove #{:key}) (map symbol))
                        (get-in program [:sink :outputs]))]
      (reduced-properties demand ops with))

    :grouped-reference
    (reduced-properties demand '[count-distinct count] #{})

    :shared-neighbor-count
    (reduced-properties demand '[count] #{})

    (when factors
      (assoc (reduced-properties demand (mapv first aggregates) with)
             :bindings required-vars
             :contributions (req/contributions factors :delivers)))))

(defn- candidates [demand {:keys [choices]}]
  (into [(memo/->Candidate :conventional (raw-properties demand) nil)]
        (map (fn [choice]
               (memo/->Candidate (get-in choice [:summary :operator])
                                 (delivered demand choice) choice)))
        choices))

(defn- input-rows [{:keys [input-rows estimated-input estimated-window
                           edge-count]}]
  (if (sequential? input-rows)
    (reduce + 0.0 input-rows)
    (or input-rows estimated-input estimated-window edge-count 0)))

(defn- price
  [{:keys [kind payload] :as candidate} demand
   {:keys [context product choices]}]
  (let [summary (:summary payload)
        plan    (cond-> {:kind kind :choice payload}
                  (nil? payload) (assoc :context context))
        rows    (long (estimates/estimated-plan-size context))
        size    (if (and (:reduction demand)
                         (empty? (:group-by demand))) 1 rows)]
    (cond
      (and product
           (or (nil? payload)
               (identical? product payload)))
      (assoc (props/aggregate-price candidate demand product) :plan plan)

      payload
      (let [visits (double (or (:cost summary) (input-rows summary)))
            sort   (double (estimates/top-k-enforcer-cost size demand))]
        {:plan plan :size size :cost (+ visits sort)
         :cost-breakdown {:access visits :enforcer sort}})

      :else
      (let [base   (double (cost/estimated-plan-cost context))
            late   (cost/estimated-late-cost context rows [])
            ;; A relation source, or a graph before binary enumeration,
            ;; has no component trace. Account for its input traversal.
            scans  (reduce max 0.0 (map #(input-rows (:summary %)) choices))
            access (max (double scans) (+ base (double (:cost late))))
            output (estimates/materialized-output-cost
                     (max rows (long scans)) (count (:basis demand)))
            sort   (double (estimates/top-k-enforcer-cost size demand))
            prior  (some #(get-in % [:summary :conventional-cost]) choices)]
        {:plan plan
         :size size :cost (+ (double (or prior (+ access output))) sort)
         :cost-breakdown (if prior
                           {:access prior :enforcer sort}
                           {:access access :materialize output
                            :enforcer sort})}))))

(defn- ordinary [context]
  (-> context projection/plan aggregate/plan-local-minima))

(defn- lower [{:keys [kind choice context]}]
  (case kind
    :conventional (ir/components (:plan context))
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
          :conventional (assoc (ordinary context) :components components)
          :factored-aggregate
          (props/bind-aggregate (assoc choice :physical-ir physical-ir) analysis)
          :graph (cond-> (assoc choice :symbols symbols)
                   columns (assoc :columns columns))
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
   :lower-conventional? true})

(defn- optimize [context demand product choices]
  (let [factors  (:factors product)
        demand   (cond-> demand
                   product (assoc :required-vars #{(:per (first factors))}
                                  :contributions
                                  (req/contributions factors :needs)))
        evidence {:context context :product product :choices choices}]
    (memo/optimize (props/logical-plan-key (:graph context))
                   demand evidence family)))

(defn- graph-choice [choice]
  (when (or agg/*unique-group-aggregation?*
            (#{:triangle-join :generic-join}
              (get-in choice [:summary :operator])))
    choice))

(defn early
  "An indexed graph may avoid enumerating the binary join orders. If its
  implementation declines, resume normal planning on the original input."
  [context demand]
  (when-let [choice (graph-choice (triangle/indexed-plan context))]
    (let [memo (optimize context demand nil [choice])]
      (when (= :graph (get-in memo [:selected :plan :kernel]))
        memo))))

(defn plan [context demand specialize?]
  (let [reduce? (and specialize?
                     agg/*unique-group-aggregation?*
                     (seq (:aggregates demand)))
        product (when reduce? (factored/plan context))
        choices (when specialize?
                  (remove nil?
                          [(when reduce? (counts/plan context))
                           (when reduce? (fused/plan context))
                           (when reduce? (reference/plan context))
                           product
                           (when reduce? (neighbor/plan context))
                           (when (nil? (:result-set context))
                             (column/plan context))
                           (graph-choice (triangle/plan context))]))]
    (optimize context demand product choices)))

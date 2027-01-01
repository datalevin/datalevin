;;
;; Copyright (c) Huahai Yang. All rights reserved.
;; The use and distribution terms for this software are covered by the
;; Eclipse Public License 2.0 (https://opensource.org/license/epl-2-0)
;; which can be found in the file LICENSE at the root of this distribution.
;; By using this software in any fashion, you are agreeing to be bound by
;; the terms of this license.
;; You must not remove this notice, or any other, from this software.
;;
(ns ^:no-doc datalevin.query.optimizer.direct
  "Plan queries whose implementation can be proved from a single source
  before enumerating joins. A decline resumes general planning."
  (:require
   [datalevin.constants :as c]
   [datalevin.parser :as dp]
   [datalevin.query.optimizer.allowance :as allowance]
   [datalevin.query.optimizer.estimates :as estimates]
   [datalevin.query.optimizer.memo :as memo]
   [datalevin.query.optimizer.memo.cost :as cost]
   [datalevin.query.optimizer.requirements :as req]
   [datalevin.query.plan.columns :as cols]
   [datalevin.query.plan.direct-ir :as ir])
  (:import
   [datalevin.parser Pattern]))

(defn- positional [props columns]
  (when (every? symbol? columns)
    (assoc props :bindings (set columns) :tuple-columns columns)))

(defn- order-keys [ordering columns]
  (mapv (fn [[key dir]]
          [(if (integer? key) (get columns key) key) dir])
        (partition 2 ordering)))

(defn- properties
  [kind {:keys [offset limit ordering sink slot-vars vars projection
                direction leading] :as shape}]
  (let [full {:quality :exact :complete? true}
        page {:quality :exact :complete? false :ordering ordering
              :window [(or offset 0) limit]}]
    (case kind
      :point-lookup-projection
      (positional full (mapv :value (:projections shape)))

      :ordered-minimum
      (assoc full :bindings #{}
             :reduction (req/reduced-output
                          (mapv #(vector 'min (:v %)) (:roots shape)) #{}))

      :bound-limit (positional page (:find shape))

      :ordered-range
      (when (= [(second vars) direction] (vec (take 2 ordering)))
        (positional page (mapv #(get vars %) projection)))

      :bound-top-k
      ;; The ordinary result processor orders the entire final tie.
      (when (= [leading direction] (first (order-keys ordering (:find shape))))
        (assoc page :bindings (into (:bound shape) (:outputs shape))))

      :column-top-k
      (let [field  #(get slot-vars %)
            output (mapv field (:outputs sink))
            order  (mapv (fn [[slot dir]] [(field slot) dir]) (:order sink))]
        (when (and (= order (order-keys ordering output))
                   (= (:window page) [(:offset sink) (:limit sink)]))
          (positional page output))))))

(defn- generate [demand {:keys [kind shape]}]
  (let [direct (memo/->Candidate kind (properties kind shape) shape)]
    (cond-> [direct]
      (:chain shape)
      (conj (memo/->Candidate :conventional (:properties direct) nil))

      (= :bound-top-k kind)
      (conj (memo/->Candidate
              :conventional
              {:quality :exact :complete? true :bindings (:basis demand)
               :ordering (:ordering demand)}
              nil)))))

(defn- prefix-price
  "Compare enriching every candidate with ordering one key per candidate
  and enriching a tie-complete prefix. Spend at most the saved work on
  wider prefixes when the initial result is too short."
  [kind {:keys [attrs required candidates limit] :as shape}]
  (let [cell         (double c/magic-cost-hash-join-output-cell)
        lookup       (+ (double c/magic-cost-merge-scan-v)
                        (* cell (count attrs)))
        conventional (* (double candidates) lookup)]
    (if (= kind :conventional)
      {:plan nil :size limit :cost conventional
       :cost-breakdown {:lookup conventional}}
      (let [order  (estimates/materialized-output-cost candidates 1)
            visits (* (double required) lookup)
            budget (if (pos? lookup)
                     (long (/ (- conventional order) lookup))
                     0)]
        {:size limit :cost (+ order visits)
         :cost-breakdown {:order order :lookup visits}
         :plan {:kind kind :shape shape
                :work {:budget budget :ordering-cost order
                       :conventional-cost conventional}}}))))

(defn- chain-price [kind {:keys [chain steps] :as shape}]
  ;; Price the same two indexed traversals for both routes. Charge only
  ;; the direct route for retaining every path before distinctness.
  (let [m      (long (:intermediates chain))
        paths  (long (:path-bound chain))
        lookup (+ (double (estimates/estimate-link-cost 1 m))
                  (double (estimates/estimate-link-cost m paths)))]
    (if (= kind :conventional)
      (let [plan (cost/planning-cost (count steps))]
        {:size paths :plan nil :cost (+ lookup plan)
         :cost-breakdown {:lookup lookup :planning plan}})
      (let [rows (+ (estimates/materialized-output-cost m 2)
                    (estimates/materialized-output-cost paths 3))]
        {:size paths :plan {:kind kind :shape shape} :cost (+ lookup rows)
         :cost-breakdown {:lookup lookup :materialize rows}}))))

(defn- price [{:keys [kind]} _ {:keys [shape]}]
  (cond
    (:chain shape) (chain-price kind shape)
    (#{:bound-top-k :conventional} kind)
    (prefix-price kind shape)
    :else
    (let [{:keys [rows roots limit target projections]} shape
          size (long (or limit (when (= :posting (:batch shape)) rows) 1))
          work (case kind
                 :column-top-k {:scan rows}
                 :ordered-minimum {:seeks (count roots)}
                 :point-lookup-projection
                 {:lookup (+ (if (:identity shape) 1 0)
                             (* size (count (or (:steps shape) projections))))}
                 :bound-limit {:lookup target}
                 :ordered-range {:scan (+ (double size)
                                          (double (or (:offset shape) 0)))})]
      {:size size :cost (reduce + 0.0 (vals work)) :cost-breakdown work
       :plan (cond-> {:kind kind :shape shape}
               (= :bound-limit kind) (assoc :mode :adaptive-limit))})))

(defn- lower [{:keys [kind shape]}]
  (case kind
    :point-lookup-projection (ir/point shape)
    :bound-limit (ir/bound-limit shape)
    :bound-top-k (ir/bound-top-k shape)
    :ordered-minimum (ir/minima (:roots shape))
    :ordered-range (ir/ordered-range shape)
    :column-top-k (:physical-ir shape)))

(defn- probe-payload
  "Follow the physical build path from the variable at the probe key."
  [nodes vars join {:keys [slot key build]}]
  (let [start (get vars key)
        path  (:path build)]
    (when (and (= slot (count vars))
               (= key (:slot join))
               (= start (:key join))
               (= path (:path join)))
      (let [payload
            (reduce (fn [v attr]
                      (let [[field & others] (nodes v)]
                        (if (and (nil? others)
                                 (= attr (:attr field)))
                          (:variable field)
                          (reduced nil))))
                    start path)]
        (when (= payload (:payload join)) payload)))))

(defn- bound-page
  "The lease supplies columns by position. Resolve each physical field
  against the query, including any payload reached through a unique probe."
  [{:keys [scan-fields slot-vars join] :as shape} sink
   {:keys [columns probe]}]
  (let [nodes   (group-by :entity scan-fields)
        values  (set (map :variable scan-fields))
        [root & more] (remove values (keys nodes))
        facts   (nodes root)
        fields  (into {} (map (juxt :attr :variable)) facts)
        attrs   (mapv :attribute columns)
        entity? (nil? (first attrs))
        scan    (if entity? (subvec attrs 1) attrs)
        vars    (mapv (assoc fields nil root) attrs)
        actual  (cond-> vars
                  probe (conj (probe-payload nodes vars join probe)))]
    (when (and root
               (nil? more)
               (every? some? scan-fields)
               (= (count values) (count scan-fields)
                  (+ (count scan) (count (:path join))))
               (= (count facts) (count fields) (count scan))
               (= (set scan) (set (keys fields)))
               (= scan (:attrs shape scan))
               (= entity? (:entity? shape entity?))
               (= (range (count columns)) (map :slot columns))
               (every? #(contains? % :attribute) columns)
               (= (some? probe) (some? join))
               (every? symbol? actual)
               (= actual slot-vars))
      (assoc shape :slot-vars actual :sink sink))))

(defn- bound-shape [kind shape {:keys [input sink]} analysis]
  (case kind
    :column-top-k (bound-page shape sink analysis)
    :ordered-minimum
    (assoc shape :roots (mapv #(hash-map :v %) (:outputs sink)))
    :point-lookup-projection (assoc shape :projections (:projections analysis))
    :ordered-range (merge shape analysis (select-keys input [:direction])
                          (select-keys sink [:offset :limit]))
    (:bound-limit :bound-top-k)
    (merge shape analysis (select-keys sink [:offset :limit]))))

(defn- bind-plan [{:keys [kind shape work physical-ir] :as plan} analysis]
  (when (and (= (if (= kind :column-top-k) :top-k kind) (:kernel analysis))
             (or (nil? work)
                 (<= (long (:required shape)) (long (:budget work)))))
    (when-let [actual (bound-shape kind shape physical-ir analysis)]
      (assoc (dissoc plan :shape :work) :layout (merge analysis work)
             :delivery (properties kind actual)))))

(def ^:private family
  {:generate generate :price price :lower lower :bind bind-plan
   :bound-properties :delivery})

(defn choose
  "Called inside the source lease. The selected program must run under
  that same lease. Retain no partially filled result on a runtime decline."
  [parsed kind shape]
  (let [columns (vec (dp/find-vars (:qfind parsed)))
        demand  (cond-> (dissoc (req/terminal parsed) :complete?)
                  (not (#{:ordered-minimum :bound-top-k} kind))
                  (assoc :tuple-columns columns))
        shape   (cond-> shape
                  (= kind :bound-top-k) (assoc :find columns)
                  (= kind :column-top-k)
                  (assoc :scan-fields
                         (mapv cols/scan-pattern
                               (filter #(instance? Pattern %)
                                       (:qwhere parsed)))))
        memo    (memo/optimize :query demand {:kind kind :shape shape} family)]
    ;; Reserve only after proving eligibility. Neither a point lookup
    ;; nor a leased page offered to the memo is a speculative prefix.
    (when (and (= kind (get-in memo [:selected :kind]))
               (or (not (#{:bound-limit :bound-top-k :ordered-minimum} kind))
                   (allowance/admit! :trials kind 1)))
      memo)))

(defn layout [memo] (get-in memo [:selected :plan :layout]))

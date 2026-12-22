;;
;; Copyright (c) Huahai Yang. All rights reserved.
;; The use and distribution terms for this software are covered by the
;; Eclipse Public License 2.0 (https://opensource.org/license/epl-2-0)
;; which can be found in the file LICENSE at the root of this distribution.
;; By using this software in any fashion, you are agreeing to be bound by
;; the terms of this license.
;; You must not remove this notice, or any other, from this software.
;;
(ns ^:no-doc datalevin.query.optimizer.properties
  "Compare physical alternatives within one logical subset. Preserve
  the bindings and scoped contributions needed by downstream consumers."
  (:require
   [clojure.set :as set]
   [datalevin.constants :as c]
   [datalevin.parser :as dp]
   [datalevin.query.access :as qaccess]
   [datalevin.query.optimizer.access-plan :as access
    :refer [access-join-from-bound check-access-bindings]]
   [datalevin.query.optimizer.delivery :as delivery]
   [datalevin.query.optimizer.estimates
    :refer [conventional-access-cost estimate-hash-join-cost
            estimate-link-cost estimate-round estimated-fragment-join-cost
            estimated-plan-size top-k-enforcer-cost]]
   [datalevin.query.optimizer.memo :as memo]
   [datalevin.query.optimizer.plan-cost
    :refer [estimated-late-cost estimated-plan-cost]]
   [datalevin.query.optimizer.requirements :as req]
   [datalevin.query.plan :as qplan]
   [datalevin.query.plan.alternative-ir :as alternative]
   [datalevin.query.plan.root-ir :as root]))

(defn logical-plan-key
  [graph]
  (into #{}
        (mapcat (fn [[src nodes]]
                  (map #(vector src %) (keys nodes))))
        graph))

(defn- conventional-price
  [context properties demand observations]
  (let [plan-size     (estimated-plan-size context)
        base-cost     (estimated-plan-cost context)
        late          (estimated-late-cost context plan-size observations)
        size          (:output-size late)
        late-cost     (:cost late)
        access-cost   (conventional-access-cost (map :expr observations))
        effective-late-cost
        (max (double late-cost) (double access-cost))
        enforcer-cost (top-k-enforcer-cost size demand)
        cost          (+ (double base-cost)
                         effective-late-cost
                         (double enforcer-cost))
        plan          (qplan/->ConventionalRootPlan
                        context properties cost size)]
    {:plan plan :cost cost :size size
     :cost-breakdown {:base              base-cost
                      :late              late-cost
                      :access-expression access-cost
                      :effective-late    effective-late-cost
                      :late-stages       (:stages late)
                      :enforcer          enforcer-cost}}))

(defn- access-mode
  [{:keys [ordering capabilities]} {:keys [demand correlated?]}]
  (cond
    correlated? :correlated-complete
    (qaccess/adaptive-top-k-properties? ordering capabilities demand)
    :adaptive-top-k
    (qaccess/adaptive-limit-properties? capabilities demand)
    :adaptive-limit
    :else :complete))

(defn- adaptive-mode? [mode]
  (or (= mode :adaptive-top-k) (= mode :adaptive-limit)))

(defn- root-access-properties
  "Cursor capabilities belong to the fragment. An adaptive root applies
  its own window even when it exhausts the cursor or restarts."
  [fragment mode {:keys [demand] :as path}]
  (let [adaptive? (adaptive-mode? mode)
        complete? (and (not adaptive?)
                       (:complete? fragment))
        order     (:ordering demand)
        bindings  (into (:bindings fragment)
                        (:remaining-vars (::access/boundary path)))
        caps      (set/difference (:capabilities fragment)
                                  qaccess/top-k-proof-capabilities)
        props     (qplan/->PhysicalProperties
                    (when (seq order) order) false (boolean complete?)
                    (:quality fragment)
                    (cond-> (disj caps :complete)
                      complete?   (conj :complete)
                      (seq order) (conj :top-k-enforced)))]
    (cond-> (assoc props :bindings
                   (set/intersection bindings (:required-vars demand)))
      adaptive? (assoc :window [(or (:offset demand) 0) (:limit demand)])
      (and adaptive?
           (::output-columns path))
      (assoc :tuple-columns (::output-columns path)))))

(defn- fragment-output-cols
  [step joins]
  (reduce
    (fn [cols join]
      (into cols (remove (set cols)) (:produces-cols join)))
    (vec (:cols step))
    joins))

(defn- access-price
  [logical-key fallback properties access-plan fragment mode]
  (let [{:keys [step demand work estimate
                correlated? outer-query outer-estimate]}
        access-plan

        fragment-plan       (:plan fragment)
        fragment-properties (:properties fragment)
        joins               (:joins fragment-plan)
        operators           (:operators fragment-plan)
        fragment-cols       (fragment-output-cols step joins)
        access-plan         (assoc access-plan
                                   :joins joins
                                   :operators operators
                                   :fragment-cols fragment-cols
                                   :fragment-properties fragment-properties
                                   :fragment-cost (:cost fragment)
                                   :fragment-size (:size fragment))
        adaptive?           (adaptive-mode? mode)
        per-open-cost
        (double
          (if adaptive?
            (:cost estimate)
            (or (:upper-cost estimate) (:cost estimate))))
        per-open-rows
        (long
          (or (if adaptive?
                (:rows estimate)
                (qaccess/estimate-output-rows estimate))
              0))
        outer-rows          (long (if correlated?
                                    (or (:rows outer-estimate) 1)
                                    1))
        modeled-joins?      (some #(= :indexed-join (:operation %))
                                  (:join-stages estimate))
        all-joins           (or (:joins access-plan) [])
        candidate-rows      per-open-rows
        unmodeled-join-cost
        (if modeled-joins?
          0.0
          (estimated-fragment-join-cost
            all-joins
            (repeat {:type :index-join})
            candidate-rows))
        selected-index-cost
        (estimated-fragment-join-cost
          joins
          (repeat {:type :index-join})
          candidate-rows)
        selected-physical-cost
        (estimated-fragment-join-cost joins operators candidate-rows)
        physical-adjustment (- (double selected-physical-cost)
                               (double selected-index-cost))
        access-cost
        (+ (double (if correlated? (or (:cost outer-estimate) 0.0) 0.0))
           (* (double outer-rows)
              (+ per-open-cost
                 (double unmodeled-join-cost)
                 physical-adjustment)))
        rows                (long (* outer-rows per-open-rows))
        estimated-size
        (estimate-round
          (* (double rows)
             (double (or (:yield estimate) 1.0))))
        size                (max 0 (long estimated-size))
        enforcer-cost       (top-k-enforcer-cost size demand)
        restart             (if (and (= mode :adaptive-top-k)
                                     (access/forced-restart? access-plan))
                              (double (:cost fallback)) 0.0)
        cost                (+ (double access-cost) (double enforcer-cost)
                               restart)
        plan                (assoc
                              (qplan/->AccessRootPlan
                                mode step nil demand work properties
                                cost size fallback)
                              :access-plan access-plan
                              :outer-query outer-query
                              :logical-key logical-key
                              :joins joins
                              :operators operators
                              :fragment-cols fragment-cols
                              :fragment-properties fragment-properties)]
    {:plan plan :size size :cost cost
     :cost-breakdown
     {:point               (:point-cost estimate)
      :upper-bound         (:upper-cost estimate)
      :required-count      (:required-count demand)
      :outer               (when correlated? outer-estimate)
      :access              access-cost
      :fragment            (:cost fragment)
      :unmodeled-joins     unmodeled-join-cost
      :physical-adjustment physical-adjustment
      :restart             restart
      :enforcer            enforcer-cost
      :selected            cost
      :stages              (:join-stages estimate)}}))

(def properties-satisfy? memo/properties-satisfy?)
(def alternative-satisfies? memo/alternative-satisfies?)
(def retain-property-alternative memo/retain-property-alternative)

(defn- transfer-order
  [properties {:keys [type preserves-outer-order? ordering]}]
  (if (or (= type :filter)
          (and (= type :index-join)
               preserves-outer-order?))
    properties
    ;; A new order can establish its own groups. Never inherit groups,
    ;; predictions or continuation proofs across a reorder.
    (let [sort? (= type :sort)
          caps  (set/difference (or (:capabilities properties) #{})
                                qaccess/top-k-proof-capabilities)]
      (-> properties
          (dissoc :grouping :opportunity)
          (assoc :ordering (when sort? ordering)
                 :resumable? false
                 :capabilities (if sort?
                                 (conj caps :top-k-enforced)
                                 (disj caps :top-k-enforced)))))))

(defn propagate-physical-properties
  "Index and hash joins extend their input bindings. Only an ordered
  implementation can keep the input's ordering and resumability."
  [properties {:keys [type produces] :as operator}]
  (cond-> (transfer-order properties operator)
    (and (#{:index-join :hash-join} type)
         (seq produces))
    (update :bindings (fnil into #{}) produces)))

(defn aggregate-price
  [demand {:keys [smallest attrs scan-size grouped? selector-rows]}]
  (let [;; Even an empty selector pays for the seek.
        inputs    (max 1 (long (or selector-rows smallest)))
        checks    (* (double inputs) (count attrs))
        rows      (if grouped? inputs 1)
        sort-cost (double (top-k-enforcer-cost rows demand))
        work      {:visits (if selector-rows
                             (min checks (double scan-size))
                             (double scan-size))
                   :states (min (long smallest) inputs)}]
    {:size rows
     :cost (reduce (fn [^double c x] (+ c (double x))) sort-cost (vals work))
     :cost-breakdown (assoc work :enforcer sort-cost)}))

(defn bind-aggregate
  "Allocate only the winning layout. Schema IDs stay out of the program."
  [{:keys [schema] :as plan}
   {:keys [width slots order numeric offsets columns grouped?]}]
  (let [branches (mapv #(assoc (schema %)
                               :offset (slots %)
                               :numeric? (boolean (numeric %)))
                       order)]
    (-> plan
        (dissoc :schema :order :numeric)
        (assoc-in [:summary :physical-ir] (:physical-ir plan))
        (assoc :branches branches :columns columns :grouped? grouped?
               :checks (long-array (map slots order))
               :width width :offsets (long-array offsets)))))

(defn- access-fragment-properties
  [path step]
  (assoc (qplan/->PhysicalProperties
           (:ordering path)
           (contains? (:capabilities path) :resumable)
           (contains? (:capabilities path) :complete)
           (:quality path)
           (:capabilities path))
         :bindings (set (:cols step))))

(defn- conventional-evidence?
  "Only a legal source can supply logical work or observed residual yield.
  A physical path's estimated execution cost belongs to that path alone."
  [demand {:keys [expr estimate path step] :as source}]
  (and (or (:conventional-cost expr)
           (= :sampled (:confidence estimate)))
       (let [props (access-fragment-properties path step)
             mode  (access-mode props source)]
         (memo/alternative-satisfies?
           {:properties (root-access-properties props mode source)}
           demand))))

(defn- add-subset-alternative
  [subsets alternative]
  (update subsets (:logical-key alternative)
          #(retain-property-alternative (or % []) alternative)))

(defn- access-subset-alternatives
  [{:keys [access-id expr path demand estimate step joins join-candidates]}]
  (let [joins       (vec (or join-candidates joins))
        properties  (access-fragment-properties path step)
        source-key  (set (:covers expr))
        adaptive?   (qaccess/adaptive-demand? path demand)
        estimated-source-size
        (long
          (if adaptive?
            (or (:rows estimate) 0)
            (qaccess/estimate-output-rows estimate)))
        source-size (max 0 estimated-source-size)
        source-scan-rows
        (long
          (if adaptive?
            (or (:remaining-point-scan-rows estimate)
                (:point-scan-rows estimate)
                source-size)
            (qaccess/estimate-scan-rows estimate)))
        source-cost
        (double
          (if (pos? source-scan-rows)
            (+ (double (or (:startup estimate) 0.0))
               (* (double source-scan-rows)
                  (double (or (:per-row estimate) 0.0))))
            0.0))
        source
        (qplan/->PlanAlternative
          :access-fragment source-key properties
          {:access-id access-id :source step :joins [] :operators []}
          source-cost source-size nil)]
    (loop [queue      [#{}]
           memo       {#{} [source]}
           expansions 0]
      (if (or (empty? queue)
              (>= (long expansions) (long c/plan-search-max)))
        (mapcat val memo)
        (let [used     (first queue)
              queue    (subvec queue 1)
              frontier (get memo used)
              bound    (into (set (:cols step))
                               (mapcat :vars)
                               (map joins used))
              eligible
              (keep-indexed
                (fn [i candidate]
                  (when-not (contains? used i)
                    (when-let [join
                               (access-join-from-bound bound candidate)]
                      [i join])))
                joins)
              [memo queue]
              (reduce
                (fn [[memo queue] [i {:keys [estimate] :as join}]]
                  (let [used'    (conj used i)
                        logical-key
                        (into source-key
                              (map (comp :clause joins))
                              used')
                        candidates
                        (mapcat
                          (fn [{:keys [properties plan cost size]}]
                            (let [estimated-join-size
                                  (long (or (:rows estimate) size))
                                  join-size (max 0 estimated-join-size)
                                  index-op
                                  {:type                   :index-join
                                   :preserves-outer-order? true}
                                  hash-op   {:type :hash-join}
                                  alternative
                                  (fn [operator operator-cost]
                                    (qplan/->PlanAlternative
                                      :access-fragment logical-key
                                      (propagate-physical-properties
                                        properties
                                        (assoc operator
                                               :produces (:produces-cols join)))
                                      (-> plan
                                          (update :joins conj join)
                                          (update :operators conj operator))
                                      (+ (double cost)
                                         (double operator-cost))
                                      join-size nil))]
                              [(alternative
                                 index-op
                                 (estimate-link-cost size join-size))
                               (alternative
                                 hash-op
                                 (estimate-hash-join-cost size join-size))]))
                          frontier)
                        previous (get memo used' [])
                        retained
                        (reduce retain-property-alternative
                                previous candidates)]
                    (if (= previous retained)
                      [memo queue]
                      [(assoc memo used' retained)
                       (conj queue used')])))
                [memo queue] eligible)]
          (recur queue memo (unchecked-inc expansions)))))))

(defn- access-subset-memo
  [access-plans]
  (reduce
    (fn [subsets alternative]
      (add-subset-alternative subsets alternative))
    {}
    (mapcat access-subset-alternatives access-plans)))

(defn- executable-access-fragments
  [subsets {:keys [access-id] :as access-plan}]
  (let [source-key (set (get-in access-plan [:expr :covers]))]
    (->> subsets
         (mapcat val)
         (filter #(and (= access-id (get-in % [:plan :access-id]))
                       (set/subset? source-key (:logical-key %))))
         ;; Prefer a more complete physical fragment when costs and properties
         ;; tie, while still retaining executable roots for smaller subsets.
         (sort-by #(count (:logical-key %)) >)
         vec)))

(defn- access-candidates
  [_demand {:keys [baseline executable subsets]}]
  (into [(memo/->Candidate :conventional baseline nil)]
        (mapcat
          (fn [path]
            (map (fn [{:keys [properties] :as fragment}]
                   (let [mode (access-mode properties path)]
                     (memo/->Candidate
                       :access
                       (root-access-properties properties mode path)
                       [path fragment mode])))
                 (executable-access-fragments subsets path))))
        executable))

(defn- price-root
  [{:keys [payload properties]} _ {:keys [key conventional]}]
  (if payload
    (let [[path fragment mode] payload]
      (access-price key (:plan @conventional) properties path fragment mode))
    @conventional))

(defn- bind-access
  "Reconstruct the root guarantee from the cursor and the bound join
  schedule. A hash step must invalidate the cursor's order proof."
  [{:keys [mode access-plan fragment-cols] :as plan}
   {:keys [kernel columns steps] :as program}]
  (let [{:keys [path step joins query]} access-plan]
    (when (and (= :access-fragment kernel)
               (= columns (:cols step))
               (= (count steps) (count joins))
               (= fragment-cols (:columns (peek steps) columns))
               (every? (fn [[join {:keys [clause]}]]
                         (and (= clause (:clause-idx join))
                              (or (nil? query)
                                  (= (:clause join)
                                     (get (:qwhere query) clause)))))
                       (map vector joins steps)))
      (let [fragment
            (reduce (fn [props {:keys [op columns]}]
                      (propagate-physical-properties
                        props {:type op :produces columns
                               :preserves-outer-order? (= :index-join op)}))
                    (access-fragment-properties path step) steps)]
        (when (= mode (access-mode fragment access-plan))
          (-> plan
              (assoc-in [:access-plan :program] program)
              (assoc :delivery
                     (root-access-properties fragment mode access-plan))))))))

(def ^:private access-family
  {:generate access-candidates
   :price    price-root
   :lower    alternative/access
   :bind     bind-access
   :bound-properties :delivery})

(def ^:private fallback-family
  {:lower (comp root/ordinary :context)
   :bind  (fn [plan program]
            (assoc-in plan [:context :components] (:components program)))})

(defn- bind-access-root
  "The incumbent is also the restart target of every adaptive access path.
  Bind its component schedule once after selection and share that plan."
  [{:keys [selected] :as memo}]
  (let [plan     (:plan selected)
        fallback (memo/bind-plan (or (:fallback plan) plan) fallback-family)
        attach   (fn [alternative]
                   (if (= :conventional (:kind alternative))
                     (assoc alternative :plan fallback)
                     (assoc-in alternative [:plan :fallback] fallback)))]
    (assoc memo :selected (attach selected)
           :alternatives (mapv attach (:alternatives memo))
           :frontier (mapv attach (:frontier memo)))))

(defn- prepare-access [parsed path]
  ;; The residual query projects in find order. Derive its layout once per
  ;; path, independently of the consumer and of the cursor's column order.
  (let [path (dissoc (check-access-bindings parsed path) ::output-columns)]
    (cond-> path
      parsed (assoc :query parsed)
      (and parsed
           (get-in path [:demand :required-count]))
      (assoc ::output-columns (vec (dp/find-vars (:qfind parsed)))))))

(defn build-property-memo
  "For access queries, retain conventional and physical access alternatives
   until the query's binding, ordering and quality demands are applied."
  [{:keys [access-plans access-demand graph] :as context}]
  (if (seq access-plans)
    (let [logical-key  (logical-plan-key graph)
          parsed       (or (:access-query context)
                           (:parsed-q context)
                           (:query (first access-plans)))
          request      (or access-demand (:demand (first access-plans)))
          demand       (if (and (:required-count request)
                                parsed)
                         (req/with-result-processor request parsed)
                         request)
          executable   (into []
                             (comp
                               (map #(prepare-access parsed %))
                               (filter #(and (:step %)
                                             (not (:unavailable? %))))
                               (map-indexed #(assoc %2 :access-id %1)))
                             access-plans)
          bindings     (if (= #{} (:result-set context))
                         (:required-vars demand)
                         (:bindings (delivery/ordinary-rows context)))
          baseline
          (assoc (qplan/->PhysicalProperties
                   (:ordering demand) false true :exact
                   #{:complete :top-k-enforced})
                 :bindings (set/intersection bindings (:required-vars demand)))
          observations (filterv #(conventional-evidence? demand %) executable)
          subsets      (access-subset-memo executable)
          evidence     {:key logical-key :executable executable
                        :baseline baseline :subsets subsets
                        :conventional
                        (delay (conventional-price context baseline demand
                                                   observations))}
          memo         (memo/optimize logical-key demand evidence
                                      access-family)]
      (cond-> (assoc context :access-plans executable)
        memo (assoc :property-memo
                    (assoc (bind-access-root memo) :subsets subsets))))
    context))

(defn selected-alternative
  [context]
  (get-in context [:property-memo :selected]))

(defn property-memo-summary
  [{:keys [logical-key demand alternatives selected subsets rejected]}]
  (let [summary (fn [{:keys [kind properties cost size cost-breakdown plan]}]
                  (let [vertex (get-in plan [:choice :summary
                                             :domain-variable])]
                    (cond-> {:kind kind :properties properties
                             :fragment-properties (:fragment-properties plan)
                             :cost cost :size size :mode (:mode plan)
                             :operators (:operators plan)
                             :fragment-cols (:fragment-cols plan)
                             :cost-breakdown cost-breakdown}
                      vertex (assoc :domain-variable vertex))))]
    {:logical-key  logical-key
     :demand       demand
     :alternatives (mapv summary alternatives)
     :rejected     rejected
     :selected     (when selected
                     (let [program (get-in selected [:plan :physical-ir])]
                       (cond-> (summary selected)
                         program (assoc :physical-ir program))))
     :subsets
     (into {}
           (map (fn [[logical-key alternatives]]
                  [logical-key (mapv summary alternatives)]))
           subsets)}))

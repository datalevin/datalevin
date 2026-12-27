;;
;; Copyright (c) Huahai Yang. All rights reserved.
;; The use and distribution terms for this software are covered by the
;; Eclipse Public License 2.0 (https://opensource.org/license/epl-2-0)
;; which can be found in the file LICENSE at the root of this distribution.
;; By using this software in any fashion, you are agreeing to be bound by
;; the terms of this license.
;; You must not remove this notice, or any other, from this software.
;;
(ns ^:no-doc datalevin.query.optimizer.plan-build.deferred
  "Select and order attribute scans that may be deferred within a join plan."
  (:require
   [clojure.set :as set]
   [datalevin.constants :as c]
   [datalevin.db :as db]
   [datalevin.query.shape :as shape]
   [datalevin.query.optimizer.acquisition :as acq]
   [datalevin.query.optimizer.evidence :as evidence]
   [datalevin.query.optimizer.memo :as memo]
   [datalevin.query.optimizer.delivery :as delivery]
   [datalevin.query.optimizer.estimates
    :refer [add-plan-cost estimate-round final-plan-size]]
   [datalevin.query.optimizer.plan-build.scan
    :refer [aid exact-root-count recount-node root-sample-batch]]
   [datalevin.query.optimizer.plan-cost
    :refer [estimate-scan-v-cost fast-clause-count final-plan-cost]]
   [datalevin.query.optimizer.reference-filters :as reference-filters]
   [datalevin.query.plan :as qplan]
   [datalevin.util :as u]))

(def ^:private ^:const ^long max-deferred-attribute-groups 4)

(def ^:private ^:const ^long max-deferred-attribute-plan-nodes 10)

(defn- component-connection-vars
  [nodes component]
  (into (set component)
        (comp
          (mapcat #(get-in nodes [% :links]))
          (keep :var))
        component))

(defn- movable-attribute-clause?
  [db connection-vars {:keys [attr var val]}]
  (and (shape/binding-var? var)
       (not (shape/placeholder? var))
       (not (contains? connection-vars var))
       (nil? val)
       (not= :db.cardinality/many
             (get-in (db/-schema db) [attr :db/cardinality]))))

(defn- attribute-group-role
  [{:keys [range pred]}]
  (if (or range pred) :local-filter :projection))

(defn- attribute-clause-selectivity
  [db {:keys [attr range] :as clause}]
  (if range
    (let [total   (long (fast-clause-count db nil {:attr attr}
                                           Long/MAX_VALUE))
          matched (long (fast-clause-count db nil clause Long/MAX_VALUE))]
      (if (pos? total)
        (max (double c/magic-scan-ratio)
             (min 1.0 (/ (double matched) (double total))))
        0.0))
    ;; A projection can still reject an entity missing the property, and a
    ;; residual predicate can be selective. Without a representative sample,
    ;; treating either as a reducer would make deferral look artificially
    ;; attractive. The complete-plan comparison therefore prices it as
    ;; cardinality preserving.
    1.0))

(defn- classify-attribute-groups
  "Split movable cardinality-one EAV clauses from their entity nodes. Groups
  are dependency nodes in the join DP, so their placement is costed against
  the complete component rather than decided at the originating scan."
  [db nodes component already-late-attrs]
  (when (< 1 (count component))
    (let [connection-vars (component-connection-vars nodes component)
          candidates
          (into {}
                (keep
                  (fn [e]
                    (let [{:keys [free mcount]} (get nodes e)
                          clauses
                          (filterv
                            #(and (not (contains? already-late-attrs
                                                  (:attr %)))
                                  (movable-attribute-clause?
                                    db connection-vars %))
                            free)]
                      (when (and (not (int? e))
                                 (< (long c/init-exec-size-threshold)
                                    (long mcount))
                                 (seq clauses))
                        [e clauses]))))
                component)
          raw-groups
          (for [[e clauses]    (sort-by (comp str key) candidates)
                [role grouped] (sort-by
                                 (comp str key)
                                 (group-by attribute-group-role clauses))]
            (let [id [:datalevin.query.optimizer.plan-build/attribute-group
                      e role]]
              [id {:id      id
                   :owner   e
                   :role    role
                   :clauses (vec (sort-by (comp (aid db) :attr) grouped))
                   :selectivity
                   (reduce * 1.0
                           (map #(attribute-clause-selectivity db %)
                                grouped))}]))
          groups          (into {} raw-groups)
          node-count      (+ (count component) (count groups))]
      (when (and (seq groups)
                 (<= (count groups) max-deferred-attribute-groups)
                 (<= node-count max-deferred-attribute-plan-nodes))
        (let [nodes'
              (reduce-kv
                (fn [nodes e clauses]
                  (let [deferred (set clauses)]
                    (update nodes e
                            (fn [node]
                              (-> node
                                  (update :free
                                          (fn [free]
                                            (filterv
                                              #(not (contains? deferred %))
                                              free)))
                                  (recount-node e))))))
                nodes candidates)]
          {:nodes     nodes'
           :groups    groups
           :component (into (vec component) (map first raw-groups))})))))

(defn- selective-anchor-node? [node]
  (and (seq (:bound node))
       (= 1 (exact-root-count node))))

(defn- small-reference-root?
  "One batch can supply the actual link keys from a selective root."
  [{:keys [bound links] :as node}]
  (and (seq bound)
       (<= 1 (long (or (exact-root-count node) 0)) (long root-sample-batch))
       (next (filter #(= :ref (:type %)) links))))

(defn- reference-bridge? [db free]
  (and (next free)
       (every? (fn [{:keys [attr pred range]}]
                 (let [props (get (db/-schema db) attr)]
                   (and (nil? pred)
                        (nil? range)
                        (= :db.type/ref (:db/valueType props))
                        (not= :db.cardinality/many (:db/cardinality props)))))
               free)))

(defn- projection-only-clause?
  [db projected-vars connection-vars {:keys [attr var val range pred]}]
  (and (shape/binding-var? var)
       (contains? projected-vars var)
       (not (contains? connection-vars var))
       (nil? val)
       (nil? range)
       (nil? pred)
       (not= :db.cardinality/many
             (get-in (db/-schema db) [attr :db/cardinality]))))

(defn- small-anchored-path?
  "A known entity supplies its complete first hop. On a short forward path
  with one indexed clause per node, global samples describe competing
  starts but tell us little about the keys reached from this entity."
  [nodes component]
  (when (<= 2 (count component) 3)
    (when-let [start (some #(when (int? %) %) component)]
      (let [limit (long c/init-exec-size-threshold)]
        (loop [e         start
               remaining (disj (set component) start)]
          (let [{:keys [bound free links] :as node} (get nodes e)
                {:keys [var pred]} (first free)
                n (exact-root-count node)]
            (and (empty? bound)
                 (= 1 (count free))
                 (nil? pred)
                 n
                 (if (= e start)
                   (<= 1 (long n) limit)
                   (and (not (int? e))
                        (> (long n) limit)))
                 (if (empty? remaining)
                   (and (= 1 (count links))
                        (= :_ref (:type (first links))))
                   (and (contains? remaining var)
                        (some #(and (= :ref (:type %))
                                    (= var (:tgt %))) links)
                        (recur var (disj remaining var)))))))))))

(defn- small-star-center [nodes component]
  ;; All keys of this starting scan will be available for degree probes.
  (when (< 2 (count component))
    (some (fn [e]
            (let [{:keys [links] :as node} (nodes e)]
              (when (and (= (count links) (dec (count component)))
                         (every? #(= :_ref (:type %)) links)
                         (<= 1 (long (or (exact-root-count node) 0))
                             (long c/init-exec-size-threshold)))
                e)))
          component)))

(defn- broad-star-leaf?
  "Global samples of a large leaf say little about the center's keys.
  Keep sampling if another filter or join could shrink the scan."
  [center {:keys [links free mpath] :as node}]
  (and center
       (seq links)
       (every? (fn [{:keys [type tgt var]}]
                 (case type
                   :ref (= center tgt)
                   :val-eq (= center var)
                   false))
               links)
       (<= (* 16 (long c/init-exec-size-threshold))
           (long (or (exact-root-count node) 0)))
       (every? #(or (identical? % (get-in node mpath))
                    (and (nil? (:range %))
                         (nil? (:pred %))))
               free)))

(defn deferred-base-sample-entities
  "Defer global samples for broad projections behind an exact singleton,
  unfiltered reference bridges with a small root, or broad scans on a
  short anchored path or star. All scans still compete in join enumeration."
  [db nodes component projected-vars]
  (let [path?   (small-anchored-path? nodes component)
        center  (small-star-center nodes component)
        bridge? (some #(small-reference-root? (get nodes %)) component)
        anchor? (some #(selective-anchor-node? (get nodes %)) component)]
    (if (or path?
            center
            bridge?
            anchor?)
      (let [connection-vars (when anchor?
                              (component-connection-vars nodes component))]
        (into #{}
              (filter
                (fn [e]
                  (let [{:keys [bound free] :as node} (get nodes e)]
                    (and (empty? bound)
                         (< (long c/init-exec-size-threshold)
                            (long (or (exact-root-count node) 0)))
                         (seq free)
                         (or path?
                             (broad-star-leaf? center node)
                             (and bridge?
                                  (reference-bridge? db free))
                             (and anchor?
                                  (every?
                                    #(projection-only-clause?
                                       db projected-vars connection-vars %)
                                    free)))
                         (or (nil? (acq/policy db))
                             (= :defer
                                (acq/decide
                                  db (acq/star-request
                                       db e node (evidence/revision db)
                                       (exact-root-count node))
                                  :defer #{:defer :sample})))))))
              component))
      #{})))

(defn- attribute-group-placements
  [plan-trace]
  (loop [plans      plan-trace
         step-index (long 0)
         hash-count (long 0)
         placements {}]
    (if-let [{:keys [steps size]} (first plans)]
      (let [[step-index hash-count placements]
            (reduce
              (fn [[step-index hash-count placements] step]
                [(u/long-inc (long step-index))
                 (if (= :hash-join (qplan/step-type step))
                   (u/long-inc (long hash-count))
                   (long hash-count))
                 (if-let [id (:attribute-group step)]
                   (assoc placements id
                          {:step-index step-index
                           :after-hash-join? (pos? (long hash-count))
                           :estimated-output size})
                   placements)])
              [step-index hash-count placements] steps)]
        (recur (next plans) (long step-index) (long hash-count) placements))
      placements)))

(defn- hash-join-plan-trace?
  [plan-trace]
  (boolean (some #(= :hash-join (qplan/step-type %))
                 (mapcat :steps plan-trace))))

(defn- post-hash-merge-attrs
  [plan-trace]
  (loop [steps       (seq (mapcat :steps plan-trace))
         after-hash? false
         attrs       #{}]
    (if-let [step (first steps)]
      (let [step-type (qplan/step-type step)]
        (recur (next steps)
               (or after-hash? (= :hash-join step-type))
               (if (and after-hash?
                        (= :merge step-type))
                 (into attrs (map first) (:attrs-v step))
                 attrs)))
      attrs)))

(defn- plan-entity-order
  [plan-trace component]
  (let [entities (set component)
        order
        (reduce
          (fn [order {:keys [steps]}]
            (let [out   (set (:out (peek steps)))
                  seen  (set order)
                  added (sort-by str (set/difference
                                       (set/intersection entities out)
                                       seen))]
              (into order added)))
          [] plan-trace)]
    (if (= (count order) (count component)) order (vec component))))

(defn- attribute-group-potential-savings
  "Estimate an optimistic bound on work removable from existing fused merge
  scans. Late group scans are deliberately priced at zero here; if even this
  bound is immaterial, expanding the placement state space cannot pay."
  [plan-trace groups]
  (let [candidate-attrs (into #{} (mapcat #(map :attr (:clauses %)))
                              (vals groups))
        candidate-vars  (into #{} (mapcat #(map :var (:clauses %)))
                              (vals groups))]
    (loop [plans         plan-trace
           previous-size (long 0)
           seen          #{}
           savings       (double 0.0)]
      (if-let [{:keys [steps size]} (first plans)]
        (let [input-size (max previous-size (long (or size 0)))
              [seen savings]
              (reduce
                (fn [[seen savings] step]
                  (if (= :merge (qplan/step-type step))
                    (let [attrs-v   (:attrs-v step)
                          movable   (into #{}
                                          (comp (map first)
                                                (filter candidate-attrs))
                                          attrs-v)
                          remaining (filterv
                                      #(not (contains? movable (first %)))
                                      attrs-v)
                          remaining-vars
                          (filterv #(not (contains? candidate-vars %))
                                   (:vars step))
                          full-cost (double
                                      (estimate-scan-v-cost
                                        step input-size))
                          remaining-cost
                          (if (seq remaining)
                            (double
                              (estimate-scan-v-cost
                                (assoc step :attrs-v remaining
                                            :vars remaining-vars)
                                input-size))
                            0.0)]
                      [(into seen movable)
                       (+ (double savings)
                          (max 0.0 (- full-cost remaining-cost)))])
                    [seen savings]))
                [seen savings] steps)]
          (recur (next plans) (long (or size previous-size)) seen
                 (double savings)))
        (if (= seen candidate-attrs)
          savings
          Double/POSITIVE_INFINITY)))))

(defn- unplanned-attribute-group-summary
  [groups]
  (mapv
    (fn [[id {:keys [owner role clauses selectivity]}]]
      {:id id
       :owner owner
       :role role
       :attrs (mapv :attr clauses)
       :vars (mapv :var clauses)
       :estimated-selectivity selectivity})
    (sort-by (comp str key) groups)))

(defn- component-bindings [trace]
  (set (keys (qplan/cols->attrs (:cols (peek (:steps (last trace))))))))

(defn- choose-component
  "Deferring a filter can drop rows even if nobody projects its value.
  Require every removed group exactly once as well as the final bindings."
  [eager grouped groups margin]
  (let [vars     (component-bindings eager)
        demand   {:required-vars vars :quality :exact :complete? true}
        present  (keep :attribute-group (mapcat :steps grouped))
        valid?   (and (seq grouped)
                      (not-any? nil? grouped)
                      (= (count groups) (count present))
                      (= (set (keys groups)) (set present)))
        base     {:kind :eager :properties (delivery/rows vars)
                  :cost (final-plan-cost eager)}
        rival    (when valid?
                   {:kind :deferred
                    :properties (delivery/rows (component-bindings grouped))
                    :cost (final-plan-cost grouped)})]
    (:kind (memo/choose-realized demand base (if rival [rival] [])
                                 (double margin)))))

(defn component-plan-alternatives
  [plan-component db sources rules nodes incoming-counts required-vars
   component deferred]
  (let [{eager :plan :as eager-choice}
        (plan-component db sources rules nodes incoming-counts
                        required-vars component deferred)
        classified (when (and (not-any? nil? eager)
                              (hash-join-plan-trace? eager))
                     (classify-attribute-groups
                       db nodes component (post-hash-merge-attrs eager)))]
    (if-not classified
      eager-choice
      (let [eager-cost   (final-plan-cost eager)
            potential    (attribute-group-potential-savings
                           eager (:groups classified))
            min-saving   (* (double eager-cost)
                            (double c/deferred-eav-min-cost-improvement))]
        (if (< (double potential) min-saving)
          {:plan eager
           :replan-acquisition (:replan-acquisition eager-choice)
           :attribute-group-planning
           {:groups   (unplanned-attribute-group-summary (:groups classified))
            :alternatives
            [{:kind :eager
              :cost eager-cost
              :size (final-plan-size eager)}
             {:kind              :deferred
              :planned?          false
              :optimistic-cost   (max 0.0 (- (double eager-cost)
                                             (double potential)))
              :potential-savings potential}]
            :selected :eager
            :reason   :insufficient-potential-savings}}
          (let [{grouped :plan}
                (plan-component
                  db sources rules (:nodes classified) incoming-counts
                  required-vars component deferred (:groups classified)
                  (:component classified)
                  (plan-entity-order eager component))
                grouped-placements (attribute-group-placements grouped)
                grouped-valid?     (and (not (some nil? grouped))
                                        (some :after-hash-join?
                                              (vals grouped-placements)))
                grouped-cost       (when grouped-valid?
                                     (final-plan-cost grouped))
                selected-kind      (if grouped-valid?
                                     (choose-component
                                       eager grouped (:groups classified)
                                       min-saving)
                                     :eager)
                selected           (if (= :deferred selected-kind)
                                     grouped
                                     eager)
                placements         (when (= :deferred selected-kind)
                                     grouped-placements)
                group-summary
                (mapv
                  (fn [[id {:keys [owner role clauses selectivity]}]]
                    (merge {:id                    id
                            :owner                 owner
                            :role                  role
                            :attrs                 (mapv :attr clauses)
                            :vars                  (mapv :var clauses)
                            :estimated-selectivity selectivity}
                           (get placements id)))
                  (sort-by (comp str key) (:groups classified)))]
            {:plan selected
             :replan-acquisition (when (= :eager selected-kind)
                                   (:replan-acquisition eager-choice))
             :attribute-group-planning
             {:groups   group-summary
              :alternatives
              (cond-> [{:kind :eager
                        :cost eager-cost
                        :size (final-plan-size eager)}]
                grouped-valid?
                (conj {:kind :deferred
                       :cost grouped-cost
                       :size (final-plan-size grouped)}))
              :selected selected-kind}}))))))

(defn- swap-column-index
  [index a b]
  (cond (= index a) b (= index b) a :else index))

(defn- swap-step-columns
  "Retarget native operators after exchanging two columns in their input."
  [step a b]
  (let [swap-index #(swap-column-index % a b)
        swap-cols  (fn [cols] (assoc (vec cols) a (nth cols b) b (nth cols a)))
        swap-attrs (fn [attrs]
                     (mapv (fn [[attr opts]]
                             [attr (cond-> opts (some? (:fidx opts))
                                     (update :fidx swap-index))]) attrs))]
    (cond-> (update step :cols swap-cols)
      (some? (:index step)) (update :index swap-index)
      (some? (:fidx step)) (update :fidx swap-index)
      (:posting-guard-index step) (update :posting-guard-index swap-index)
      (:in-cols step) (update :in-cols swap-cols)
      (:attrs-v step) (update :attrs-v swap-attrs)
      (:cost-attrs-v step) (update :cost-attrs-v swap-attrs)
      (:eav-provenance step)
      (update :eav-provenance
              (fn [provenance]
                (into {} (map (fn [[entity attrs]]
                               [(swap-index entity)
                                (into {} (map (fn [[attr value]]
                                                [attr (swap-index value)]))
                                      attrs)]))
                      provenance))))))

(defn- movable-attribute
  [step ^long width]
  (when (and (= :merge (qplan/step-type step))
             (= width (count (:cols step)))
             (= 1 (count (:vars step)) (count (:attrs-v step)))
             (not (:result step))
             (not (:sample step)))
    (let [[_ options :as entry] (first (:attrs-v step))]
      (when (and (not (:skip? options))
                 (nil? (:fidx options)))
        entry))))

(defn- movable-range-filter?
  [db [pa po] [fa fo]]
  (and (nil? (:pred po))
       (:range-pred? fo)
       (:pred fo)
       (not= pa fa)
       ;; A residual predicate could throw on rows that previously lacked
       ;; the projected value. Only native typed ranges are total here.
       (let [schema (db/-schema db)
             field  (get schema fa)]
         (and (contains? #{:db.type/string :db.type/long :db.type/ref
                           :db.type/float :db.type/double :db.type/bigint
                           :db.type/bigdec :db.type/instant :db.type/uuid}
                         (:db/valueType field))
              (not= :db.cardinality/many (:db/cardinality field))
              (not= :db.cardinality/many (:db/cardinality (get schema pa)))))))

(defn- swappable-tail?
  [tail prefix]
  ;; A valid width does not establish the identities of the moved slots.
  (let [preserves? #(= prefix (vec (take (count prefix) %)))]
    (every? (fn [plan]
              (every? (fn [step]
                        (and (#{:merge :link :hash-join} (qplan/step-type step))
                             (preserves? (:cols step))
                             (or (nil? (:in-cols step))
                                 (preserves? (:in-cols step)))
                             (not (:result step))
                             (not (:sample step))))
                      (:steps plan)))
            tail)))

(defn- reorder-profitable-filter
  [trace idx input projection filter-step n m]
  ;; The filter scans n rows in either order. Only the projection changes cost.
  (let [old-projection (estimate-round (estimate-scan-v-cost projection n))
        filter-cost    (estimate-round (estimate-scan-v-cost filter-step n))
        new-projection (estimate-round (estimate-scan-v-cost projection m))
        saving         (- old-projection new-projection)]
    (when (> (double saving)
             (* (+ (double old-projection) filter-cost)
                (double c/deferred-eav-min-cost-improvement)))
      (let [idx  (long idx)
            a    (count (:cols input))
            b    (inc a)
            tail (subvec trace (inc idx))]
        (when (and (= (:cols input) (vec (take a (:cols projection))))
                   (= (:cols projection) (vec (take b (:cols filter-step))))
                   (swappable-tail? tail (:cols filter-step)))
          (let [previous (nth trace (dec idx))
                current  (nth trace idx)
                before   (:steps previous)
                early
                (assoc (dissoc filter-step :eav-provenance)
                       :in (:in projection) :out (:out projection)
                       :cols (conj (:cols input)
                                   (nth (:cols filter-step) b))
                       :strata (conj (:strata input)
                                     (set (:vars filter-step))))
                fetch
                (assoc (dissoc projection :eav-provenance)
                       :in (:in filter-step) :out (:out filter-step)
                       :cols (assoc (:cols filter-step)
                                    a (nth (:cols filter-step) b)
                                    b (nth (:cols filter-step) a))
                       :strata (conj (:strata early)
                                     (set (:vars projection))))]
            (into (conj (assoc
                          (subvec trace 0 idx) (dec idx)
                          (-> previous
                              (assoc :steps (assoc (vec before)
                                                   (dec (count before))
                                                   early)
                                     :size m)
                              (update :cost
                                      #(add-plan-cost
                                         % (- filter-cost old-projection)))))
                        (-> current
                            (assoc :steps [fetch])
                            (update :cost #(- (long %) saving))))
                  (map (fn [plan]
                         (-> plan
                             (update :cost #(- (long %) saving))
                             (update :steps
                                     #(mapv (fn [step]
                                              (swap-step-columns step a b))
                                            %)))))
                  tail)))))))

(defn- filter-before-projection
  "Move an adjacent scalar range scan before same-entity payload retrieval.
  Retain its value and remap later operators, so neither attribute is reread."
  [db trace ^long idx]
  (let [current (nth trace idx)
        steps   (:steps current)]
    (when (and (= 1 (count steps))
               (= :local-filter (:attribute-group-role (first steps))))
      (let [previous (nth trace (dec idx))
            before   (:steps previous)
            n        (long (or (:size previous) 0))
            m        (long (or (:size current) n))]
        (when (and (< (long c/init-exec-size-threshold) n)
                   (< m n)
                   (< 1 (count before)))
          (let [input       (nth before (- (count before) 2))
                projection  (peek before)
                filter-step (first steps)
                a           (count (:cols input))]
            (when (= :link (qplan/step-type input))
              (when-let [projected (movable-attribute projection (inc a))]
                (when-let [filtered (movable-attribute filter-step (+ a 2))]
                  (when (and (= (:index projection) (:index filter-step))
                             (< (long (:index projection)) a)
                             (movable-range-filter? db projected filtered))
                    (reorder-profitable-filter trace idx input projection
                                               filter-step
                                               n m)))))))))))

(defn order-local-filters
  [db trace]
  (loop [trace (vec trace)
         idx   1]
    (if (< idx (count trace))
      (recur (or (filter-before-projection db trace idx) trace) (inc idx))
      trace)))

(defn order-local-filter-alternative
  [db {:keys [plan attribute-group-planning] :as alternative}]
  (if (and (= :deferred (:selected attribute-group-planning))
           (some #(= :local-filter (:role %))
                 (:groups attribute-group-planning)))
    (let [ordered (order-local-filters db plan)]
      (if (= ordered plan)
        alternative
        (let [placements (attribute-group-placements ordered)
              cost       (final-plan-cost ordered)]
          (-> alternative
              (assoc :plan ordered)
              (update-in [:attribute-group-planning :groups]
                         #(mapv
                            (fn [group]
                              (merge group (get placements (:id group))))
                            %))
              (update-in [:attribute-group-planning :alternatives]
                         #(mapv
                            (fn [candidate]
                              (cond-> candidate
                                (= :deferred (:kind candidate))
                                (assoc :cost cost)))
                            %))))))
    alternative))

(defn order-reference-filter-alternative
  [db {:keys [plan attribute-group-planning] :as alternative}]
  (let [ordered (reference-filters/order-filters db plan)]
    (cond-> (assoc alternative :plan ordered)
      (and attribute-group-planning
           (not= ordered plan))
      (update :attribute-group-planning
              (fn [summary]
                (let [placements (attribute-group-placements ordered)]
                  (-> summary
                      (update :groups
                              #(mapv
                                 (fn [group]
                                   (merge group (get placements (:id group))))
                                 %))
                      (update :alternatives
                              #(mapv
                                 (fn [candidate]
                                   (cond-> candidate
                                     (= (:selected summary) (:kind candidate))
                                     (assoc :cost (final-plan-cost ordered))))
                                 %)))))))))

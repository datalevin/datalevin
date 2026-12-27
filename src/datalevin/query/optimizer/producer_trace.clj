;;
;; Copyright (c) Huahai Yang. All rights reserved.
;; The use and distribution terms for this software are covered by the
;; Eclipse Public License 2.0 (https://opensource.org/license/epl-2-0)
;; which can be found in the file LICENSE at the root of this distribution.
;; By using this software in any fashion, you are agreeing to be bound by
;; the terms of this license.
;; You must not remove this notice, or any other, from this software.
;;
(ns ^:no-doc datalevin.query.optimizer.producer-trace
  "Explain initial producer choices without retaining plans, data or
  executable predicates. Planning workers share one trace per invocation.")

(def ^:dynamic *trace* nil)
(def ^:dynamic *trial* nil)

(def ^:private no-work {:rows-read 0 :rows-materialized 0})

(defn new-trace []
  (atom {:decisions [] :omitted 0 :work no-work}))

(defn- append-decision [{:keys [decisions] :as trace} entry]
  (let [trace (cond-> trace
                (:work entry)
                (update :work (partial merge-with +) (:work entry)))]
    (if (< (count decisions) 256)
      (update trace :decisions conj (assoc entry :id (inc (count decisions))))
      (update trace :omitted inc))))

(defn- record!
  "Keep trial totals even when the corresponding decision is omitted."
  [decision]
  (let [parent (when *trial* (:trial-id @*trial*))
        entry  (cond-> decision parent (assoc :trial-id parent))
        trace  (swap! *trace* append-decision entry)]
    (+ (count (:decisions trace)) (long (:omitted trace)))))

(defn- outcome [memo alternative selected?]
  (cond
    selected? :selected
    (nil? alternative) :unsupported-lowering
    (= (:cost alternative) (get-in memo [:selected :cost])) :tie
    (some #(identical? alternative %) (:frontier memo)) :higher-cost
    :else :dominated))

(defn spans!
  [source entity deferred? choices memo proposed]
  (let [winner (get-in memo [:selected :plan :idxs])
        priced (into {} (map (juxt #(get-in % [:plan :idxs]) identity))
                     (:alternatives memo))]
    (record!
      {:stage :choose-span :source source :entity entity :deferred? deferred?
       :alternatives
       (mapv (fn [{:keys [selected-idxs selected-clauses]}]
               (let [[k i clause] (first selected-clauses)
                     alt          (priced selected-idxs)
                     path         [k i]]
                 {:path path :attr (:attr clause) :cost (:cost alt)
                  :outcome (if (= path (:path proposed))
                             :proposed
                             (outcome memo alt (= winner selected-idxs)))}))
             choices)})))

(defn bases! [entity group base proposed scan bounded primary retained]
  (let [ordered (fn [kind plan]
                  (cond-> {:kind kind :attr (:attr proposed)
                           :outcome (cond
                                      (nil? plan) :declined
                                      (or (identical? primary plan)
                                          (identical? retained plan)) :retained
                                      (= (:cost plan) (:cost retained)) :tie
                                      :else :dominated)}
                    plan (assoc :cost (:cost plan) :size (:size plan))))]
    (record!
      {:stage :initial-producers :entity entity :group group
       :alternatives
       (cond-> [{:kind :initial-scan :attr (:attr (first (:steps base)))
                 :cost (:cost base) :size (:size base)
                 :outcome (if (identical? base primary) :retained :dominated)}
                (ordered (:kind proposed) scan)]
         scan (conj (cond-> (ordered :group-membership bounded)
                      bounded (assoc :membership (:membership bounded)))))})))

(defn grouping! [ordinary grouped plain ordered wins?]
  (let [hint  (:prefix-opportunity grouped)
        total (fn [plan finish]
                (+ (double (:cost plan)) (double (:grouping finish))
                   (double (:enforcer finish))))
        tie?  (= (total ordinary plain) (total grouped ordered))]
    (record!
      {:stage :grouped-finish
       :group (get-in hint [:consumer :key])
       :estimated-groups (:estimated-groups hint)
       :alternatives
       (mapv (fn [kind plan finish selected?]
               {:kind kind :size (:size plan) :cost (total plan finish)
                :cost-breakdown (assoc finish :prefix (:cost plan))
                :outcome (cond selected? :selected
                               tie? :tie
                               :else :higher-cost)})
             [:unordered (if (:reorder? hint) :replay :ordered)]
             [ordinary grouped] [plain ordered] [(not wins?) wins?])})))

(defn- describe [{:keys [pattern entity-sym source-sym] :as candidate}]
  (cond-> (select-keys candidate
                       [:clause-idx :rule :saving :fanout :trial-kind])
    pattern (assoc :entity entity-sym :source source-sym
                   :attr (second pattern))))

(defn skip! [kind candidate reason]
  (record! {:stage :trial-eligibility :kind kind
            :alternatives [(assoc (describe candidate) :outcome reason)]})
  nil)

(defn trials!
  "Report priority in the scheduler's actual tie order. A later value
  lookup can still run if the chosen trial fails."
  [kind candidates memo]
  (let [winner (get-in memo [:selected :plan :producer :candidate])
        slot   (juxt :trial-kind :idx)
        priced (into #{} (map #(slot (get-in % [:plan :producer :candidate])))
                     (:alternatives memo))]
    (record!
      {:stage :next-trial :kind kind
       :alternatives
       (mapv (fn [{:keys [key trial-kind] :as candidate}]
               (assoc (describe candidate) :outcome
                      (cond
                        (identical? candidate winner) :selected
                        (not (priced (slot candidate))) :unsupported-lowering
                        (= (or trial-kind kind) :rule-trial) :not-tried
                        (and key
                             (= trial-kind (:trial-kind winner))
                             (= key (:key winner))) :duplicate
                        :else :deferred)))
             candidates)})))

(defn start-trial [candidate]
  (let [anchor (:anchor candidate)
        id     (or (::trial-id candidate)
                   (record! {:stage :domain-trial
                             :source (:src anchor) :entity (:entity anchor)
                             :attr (:attr anchor)
                             :target (get-in candidate [:target :attr])}))]
    (atom {:trial-id id :work no-work})))

(defmacro with-trial
  "Scope work to one speculative attempt, including its residual planning.
  The ordinary path executes the call directly."
  [candidate call]
  `(if *trace*
     (binding [*trial* (start-trial ~candidate)]
       ~call)
     ~call))

(defn charge!
  "Count logical input and output rows at materialization boundaries."
  [^long read ^long produced]
  (swap! *trial* update :work
         (fn [{:keys [rows-read rows-materialized]}]
           {:rows-read (+ (long rows-read) read)
            :rows-materialized (+ (long rows-materialized) produced)})))

(defn residual!
  [kind memo decline]
  (let [winner (:kind (:selected memo))
        priced (into {} (map (juxt :kind identity)) (:alternatives memo))
        errors (into {} (map (juxt :kind :reason)) (:rejected memo))]
    (record!
      {:stage :choose-residual :kind kind :work (:work @*trial*)
       :alternatives
       (mapv (fn [k]
               (let [alt (priced k)]
                 (merge {:kind k
                         :outcome (or (errors k)
                                      (when (= kind k) decline)
                                      (outcome memo alt (= k winner)))}
                        (select-keys alt [:cost :size :cost-breakdown]))))
             [:conventional kind])})))

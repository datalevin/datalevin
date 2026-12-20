;;
;; Copyright (c) Huahai Yang. All rights reserved.
;; The use and distribution terms for this software are covered by the
;; Eclipse Public License 2.0 (https://opensource.org/license/epl-2-0)
;; which can be found in the file LICENSE at the root of this distribution.
;; By using this software in any fashion, you are agreeing to be bound by
;; the terms of this license.
;; You must not remove this notice, or any other, from this software.
;;
(ns ^:no-doc datalevin.query.optimizer.posting
  "Controlled demand experiment on input-bound native postings."
  (:require
   [datalevin.constants :as c]
   [datalevin.db :as db]
   [datalevin.query.execute.posting :as posting]
   [datalevin.query.optimizer.acquisition :as acq]
   [datalevin.query.optimizer.delivery :as delivery]
   [datalevin.query.optimizer.evidence :as evidence]
   [datalevin.query.optimizer.join-acquisition :as acquisition]
   [datalevin.query.optimizer.memo :as memo]
   [datalevin.query.optimizer.pricing :as pricing]
   [datalevin.query.optimizer.requirements :as req]
   [datalevin.query.plan :as plan]
   [datalevin.query.plan.root-ir :as ir]
   [datalevin.query.shape :as shape])
  (:import
   [datalevin.db DB]
   [datalevin.parser FindRel]))

(set! *warn-on-reflection* true)
(set! *unchecked-math* :warn-on-boxed)

(defn- layout
  "Every producer column remains in the basis. A fresh witness is local
  to the residual before its consumer asks for a contribution."
  [{:keys [qorig-where qorig-find qfind qhaving qorder qwith] :as parsed}
   attrs]
  (when (and (instance? FindRel qfind)
             (empty? qhaving)
             (empty? qorder)
             (= 2 (count qorig-where))
             (vector? (first qorig-where))
             (= 3 (count (first qorig-where)))
             (shape/scalar-comparison-predicate? (second qorig-where)))
    (let [[[key attr v] [expr]] qorig-where
          [op arg bound]        expr
          columns               (vec (sort-by attrs (keys attrs)))
          hidden                (mapv :symbol qwith)
          demand                (req/terminal parsed)
          needs                 (req/branch-needs demand key v)
          need
          (cond
            (and (= needs #{:existence})
                 (= qorig-find columns))
            :existence

            (and (= needs #{:multiplicity})
                 (or (and (= qorig-find (conj columns (list 'count v)))
                          (empty? hidden))
                     (and (= qorig-find (conj columns (list 'count key)))
                          (= hidden [v]))))
            :multiplicity

            (and (empty? (:aggregates demand))
                 (= (into (vec qorig-find) hidden) (conj columns v)))
            :bindings)]
      (when (and need
                 (contains? attrs key)
                 (not (contains? attrs v))
                 (= (range (count attrs)) (map attrs columns))
                 (every? shape/binding-var? columns)
                 (keyword? attr)
                 (shape/binding-var? v)
                 (= 3 (count expr))
                 (= v arg)
                 (int? bound)
                 (contains? '#{< <= > >=} op))
        {:columns columns :outputs (into (vec qorig-find) hidden)
         :attr attr :key-slot (attrs key) :value v :test [op bound]
         :need need :hidden (set hidden)
         :demand (req/with-result-processor demand parsed)}))))

(defn- inputs [tuples {:keys [columns key-slot]}]
  ;; Normalize exact duplicates before partitioning. Equal lookup keys
  ;; with different retained columns are different input positions.
  (let [width (count columns)
        rows  (into [] (comp (map vec) (distinct)) tuples)]
    (when (and (seq rows)
               (every? #(and (= width (count %))
                             (every? (fn [v] (instance? Long v)) %)
                             (pos? (long (get % key-slot)))) rows))
      rows)))

(defn- indexed-work
  ^double [^double positions ^double visits ^double cells]
  (+ (* positions (double c/magic-cost-merge-scan-v))
     (* visits (+ (double c/magic-cost-pred)
                  (double c/magic-cost-link-retrieval)))
     (* cells (double c/magic-cost-hash-join-output-cell))))

(defn- prices
  "First-hit work includes unsuccessful searches. A hash build scans
  the attribute once, testing each posting for a requested key once."
  [need input population {:keys [visits first-hit matches]}]
  (let [n      (double (:positions input))
        tested (double (if (= need :existence) first-hit visits))
        cells  (if (= need :bindings) (* n (double matches)) 0.0)]
    {:indexed (indexed-work n (* n tested) cells)
     :hash    (+ n (* cells (double c/magic-cost-hash-join-output-cell))
                 (* (double population) (double c/magic-cost-init-scan-e))
                 (* (double visits) (long (:keys input))
                    (double c/magic-cost-pred)))}))

(defn- choose
  [database spec input population]
  (let [{:keys [short long-state accuracy positions budget expansion? reuse?
                retain-limit]}
        (:posting-trial pricing/*profile*)
        n        (count input)
        batch    (min n (long positions))
        share    (/ (double batch) n)
        need     (if expansion? :bindings (:need spec))
        shape    {:positions n
                  :keys (count (into #{} (map #(get % (:key-slot spec)))
                                     input))}
        low      (prices need shape population short)
        high     (prices need shape population long-state)
        ;; Observe full posting lengths regardless of demand.
        average  (fn [k]
                   (* 0.5 batch (+ (double (k short)) (double (k long-state)))))
        q        (indexed-work (double batch) (average :visits)
                               (if (= (:need spec) :bindings)
                                 (average :matches) 0.0))
        offer    (pricing/quote {:method :posting-trial :positions batch}
                                q 2 2)
        progress (when reuse? #(* (- 1.0 share) (double %)))
        pick     (acquisition/signal-decision
                   low high accuracy progress offer)
        sample   (when (= :posting-trial (:action pick))
                   (posting/trial database spec (subvec input 0 batch) budget))
        complete (when-let [resume (:resume sample)]
                   (resume database spec input))
        signal   (when complete
                   (let [cut (* 0.5 batch (+ (double (:visits short))
                                             (double (:visits long-state))))]
                     (if (< (double (:visits sample)) cut) :short :long)))
        keep?    (and progress
                      complete
                      (<= (count (:rows complete))
                          (long (or retain-limit Long/MAX_VALUE))))
        costs    (acquisition/signal-prices low high accuracy signal nil)
        ;; The forecast used a proportional prefix. Charge the remaining
        ;; plan using only the work the verified rows actually replace.
        saved    (when keep?
                   (indexed-work
                     (double batch) (double (:required-visits complete))
                     (if (= :bindings (:need spec))
                       (double (count (:rows complete))) 0.0)))
        priced   (if keep?
                   (update costs :indexed #(max 0.0 (- (double %)
                                                       (double saved))))
                   costs)]
    (cond-> (assoc pick :prices priced)
      sample (assoc :trial (assoc (dissoc sample :resume) :signal signal))
      keep? (assoc :resume (:resume sample)
                   :credit (- (double (:indexed costs))
                              (double (:indexed priced))))
      (and progress
           complete
           (not keep?)) (assoc :fallback :retention-limit))))

(defn- properties [{:keys [columns need hidden value key-slot outputs]}]
  (if (= :multiplicity need)
    (let [counted (if (seq hidden) (columns key-slot) value)
          layout  (conj (mapv #(vector :key %) columns) ['count counted])]
      (assoc (delivery/rows (set columns))
             :reduction (req/reduced-output layout hidden)))
    (assoc (delivery/rows (set outputs)) :tuple-columns outputs)))

(defn- candidates [_ {:keys [spec prices]}]
  (mapv #(memo/->Candidate % (properties spec) nil) (keys prices)))

(defn- price [{:keys [kind]} _ {:keys [spec input prices]}]
  {:plan {:method kind :spec spec :input input}
   :cost (prices kind) :size (count input)})

(defn- bind-posting [{:keys [method spec physical-ir] :as plan} analysis]
  (when (and (= method (:method analysis))
             (= physical-ir (ir/posting method spec)))
    (assoc plan :kernel :posting)))

(def ^:private family
  {:generate candidates :price price
   :lower #(ir/posting (:method %) (:spec %))
   :bind bind-posting :bound-properties #(properties (:spec %))})

(defn- optimize [database spec input revision]
  (let [attr     (:attr spec)
        observed (evidence/planner-count database nil {:attr attr}
                                         Long/MAX_VALUE)
        decision (if (= 0 (evidence/exact-count observed))
                   {:action :execute :reason :exact-zero
                    :incumbent :empty :prices {:empty 0.0}}
                   (choose database spec input (evidence/scan-size observed)))
        demand   (:demand spec)
        memo     (memo/optimize [:posting attr] demand
                                {:spec spec :input input
                                 :prices (:prices decision)} family)]
    (when memo
      (let [winner (get-in memo [:selected :kind])
            resume (when (= winner :indexed) (:resume decision))
            choice (assoc (dissoc decision :resume)
                          :winner winner :revision revision :attr attr
                          :need (:need spec)
                          :credit (if resume (:credit decision) 0.0))]
        (when evidence/*trace* (evidence/trace-posting! choice))
        (when plan/*explain*
          (vswap! plan/*explain* assoc :posting-acquisition choice))
        (update-in memo [:selected :plan] assoc
                   :decision choice :resume resume)))))

(defn- valid-state? [{:keys [visits first-hit matches]}]
  (and (every? #(and (number? %)
                     (Double/isFinite (double %))) [visits first-hit matches])
       (<= 0.0 (double matches) (double visits))
       (<= 0.0 (double first-hit) (double visits))))

(defn- supported-model?
  [{:keys [positions budget accuracy short long-state retain-limit]}]
  (and (pos-int? positions)
       (nat-int? budget)
       (or (nil? retain-limit) (nat-int? retain-limit))
       (number? accuracy)
       (<= 0.5 (double accuracy) 1.0)
       (valid-state? short)
       (valid-state? long-state)
       (< (double (:visits short)) (double (:visits long-state)))))

(defn plan [{:keys [sources parsed-q rels rules access-plans]}]
  (let [database (sources '$)
        rel      (first rels)]
    (when (and (= 1 (count sources))
               (= 1 (count rels))
               (empty? rules)
               (empty? access-plans)
               (supported-model? (:posting-trial pricing/*profile*))
               (instance? DB database)
               (db/standalone-local-kv database)
               (not (acq/configured? database))
               (not (evidence/estimator database)))
      (when-let [revision (evidence/revision database)]
        (when-let [spec (layout parsed-q (:attrs rel))]
          (let [props (get (db/-schema database) (:attr spec))]
            (when (and (:db/aid props)
                       (= :db.type/long (:db/valueType props))
                       (= :db.cardinality/many (:db/cardinality props))
                       (not (:db/noindex props)))
              (when-let [rows (inputs (:tuples rel) spec)]
                (optimize database spec rows revision)))))))))

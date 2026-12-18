;;
;; Copyright (c) Huahai Yang. All rights reserved.
;; The use and distribution terms for this software are covered by the
;; Eclipse Public License 2.0 (https://opensource.org/license/epl-2-0)
;; which can be found in the file LICENSE at the root of this distribution.
;; By using this software in any fashion, you are agreeing to be bound by
;; the terms of this license.
;; You must not remove this notice, or any other, from this software.
;;
(ns ^:no-doc datalevin.query.optimizer.existence-placement
  "Bounded work samples for placing keyed existence filters."
  (:require
   [datalevin.bits :as bits]
   [datalevin.constants :as c]
   [datalevin.db :as db]
   [datalevin.interface :as i]
   [datalevin.query.optimizer.memo :as memo]
   [datalevin.query.optimizer.requirements :as req]
   [datalevin.query.plan :as plan]
   [datalevin.query.plan.columns :as cols]
   [datalevin.query.resolve :as resolve]
   [datalevin.query.shape :as shape]
   [datalevin.relation :as r]
   [datalevin.join :as join]
   [datalevin.storage.scan :as scan]
   [datalevin.timeout :as timeout]
   [datalevin.util :as u])
  (:import
   [java.util Collection List]
   [org.eclipse.collections.impl.list.mutable FastList]))

(def ^:dynamic *strategy* :cost)
(def ^:dynamic *sample-size* 128)
(def ^:dynamic *max-orders* 2)
(def ^:dynamic *max-rows* 32768)
(def ^:dynamic *min-improvement* 1.15)

(defn settings
  []
  [*strategy* *sample-size* *max-rows* *min-improvement* *max-orders*
   c/init-exec-size-threshold
   c/magic-cost-link-probe c/magic-cost-link-retrieval
   c/magic-cost-merge-scan-v c/magic-cost-pred c/magic-cost-init-scan-e])

(defn- unsupported!
  ([] (unsupported! :unsupported-step))
  ([reason] (throw (ex-info "Existence placement sample unavailable"
                           {::unavailable true :reason reason}))))

(defn- charge!
  [budget ^long n]
  (timeout/assert-time-left)
  (let [used (+ (long @budget) n)]
    (when (> used (long *max-rows*)) (unsupported! :sample-budget))
    (vreset! budget used)))

(defn- bounded
  [^List tuples]
  (if (<= (.size tuples) (long *sample-size*)) tuples
      (FastList.
        ^Collection (mapv
                      #(.get tuples (int %))
                      (u/reservoir-sampling (.size tuples) *sample-size*)))))

(defn- sampled-props
  [database attr]
  (let [props (get (db/-schema database) attr)]
    (when-not (and props
                   (not (:db/noindex props))
                   (#{:db.type/long :db.type/ref :db.type/boolean
                      :db.type/string
                      :db.type/instant :db.type/double :db.type/float}
                     (:db/valueType props)))
      (unsupported! :unsupported-attribute))
    props))

(defn- facts
  "Controlled cursors admit each row before decoding. Giant/custom values and
  oversized fanout abandon the estimate and unwind the native reader."
  [database attr values entity? budget]
  (let [schema (db/-schema database)
        props  (sampled-props database attr)

        _      (when (some #(and (string? %) (> (count %) 128)) values)
                 (unsupported!))

        keys   (FastList.
                 ^Collection (mapv #(object-array [%]) (distinct values)))
        output (FastList.)
        policy {:schema       schema
                :check!       timeout/assert-time-left
                :unsupported! unsupported!
                :admit-row!   (fn [])
                :with-key!
                (fn [key read!]
                  (charge! budget 1)
                  (if entity?
                    (read! {})
                    (read! {:index-range
                            [(scan/ave-key-range
                               (:db/aid props) (:db/valueType props)
                               [[:closed (aget ^objects key 0)]
                                [:closed (aget ^objects key 0)]]) :avg]})))
                :visit-value!
                (fn [raw _ emit]
                  (charge! budget 1)
                  (when (or (> (.remaining ^java.nio.ByteBuffer raw) 512)
                            (not= c/normal (bits/avg->giant-id raw)))
                    (unsupported! :giant-or-oversized-value))
                  (emit (bits/avg->inline-value raw)))}]
    (if entity?
      (db/-lookup-tuples-controlled database output attr keys true policy)
      (db/-value-tuples-controlled database output attr keys policy))
    output))

(defn- lookup
  [database rel entity attr value budget]
  (let [_           (sampled-props database attr)
        attrs       (:attrs rel)
        tuples      ^List (:tuples rel)
        entity?     (contains? attrs entity)
        key         (if entity? entity value)
        _           (when-not (contains? attrs key)
                      (unsupported! :unbound-sample-key))
        _           (when (= entity value)
                      (unsupported! :repeated-sample-key))
        keys        (mapv #(aget ^objects % (int (attrs key))) tuples)
        ;; Limit the input cohort before a wide indexed expansion. Actual row
        ;; admission still enforces the bound if counted metadata is stale.
        n
        (long (if entity?
                (.size tuples)
                (loop [n     0
                       total 0]
                  (if (< n (.size tuples))
                    (let [_   (charge! budget 1)
                          cnt (long (i/av-size
                                      (:store database) attr (nth keys n)))]
                      (if (> (+ total cnt)
                             (min 4096 (max 1 (quot (long *max-rows*) 4))))
                        (max 1 n)
                        (recur (inc n) (+ total cnt))))
                    n))))
        input       (if (= n (.size tuples)) rel
                        (assoc rel :tuples (FastList. (.subList tuples 0 n))))
        keys        (subvec keys 0 n)
        ^List found (facts database attr keys entity? budget)
        produced    (if entity? value entity)
        free?       (shape/binding-var? produced)
        fact-attrs  (if entity? {entity 0} {value 0})
        fact-attrs  (if free? (assoc fact-attrs produced 1) fact-attrs)
        ^List found
        (if (or free? (= produced '_) (shape/placeholder? produced))
          found
          (FastList. ^Collection (filterv #(= produced (aget ^objects % 1))
                                          found)))
        ;; Bound the join's multiplicity before allocating output tuples.
        frequencies (frequencies keys)
        pairs       (reduce
                      +
                      0 (map #(long (get frequencies (aget ^objects % 0) 0))
                             found))
        _           (charge! budget pairs)
        result      (join/hash-join input (r/relation! fact-attrs found))
        work        (+ (* n (double (if entity?
                                      c/magic-cost-merge-scan-v
                                      c/magic-cost-link-probe)))
                       (* (long pairs) (double c/magic-cost-link-retrieval)))]
    {:rel result :input n :work work}))

(defn- predicate
  [rel clause budget]
  (charge! budget (.size ^List (:tuples rel)))
  (let [result (resolve/filter-by-pred {:rels [rel]} clause)]
    {:rel  (first (:rels result))
     :work (* (.size ^List (:tuples rel)) (double c/magic-cost-pred))}))

(declare filter-existence)

(defn- body
  [database rel clauses budget]
  (reduce
    (fn [{:keys [rel work]} clause]
      (let [result
            (cond
              (shape/eav-pattern? clause)
              (lookup
                database rel (first clause) (second clause) (nth clause 2)
                budget)
              (shape/scalar-comparison-predicate? clause)
              (predicate rel clause budget)
              :else
              (unsupported! :unsupported-body))]
        ;; Subsampling inside an existence body would change its meaning.
        (when (and (:input result)
                   (not= (:input result)
                         (.size ^List (:tuples rel))))
          (unsupported! :body-fanout))
        {:rel  (:rel result)
         :work (+ (double work) (double (:work result)))}))
    {:rel rel :work 0.0} clauses))

(defn- sample-keys
  [rel vars]
  (when-not (every? #(contains? (:attrs rel) %) vars)
    (unsupported! :unbound-sample-key))
  (r/project-distinct rel vars))

(defn- filter-existence
  [database outer clause budget]
  (let [[head vars & clauses]
        clause

        _        (when-not (= head 'not-join) (unsupported!))
        semi?    (and (= 1 (count clauses))
                      (= 'not-join (ffirst clauses))
                      (= vars (second (first clauses))))
        clauses  (if semi? (nnext (first clauses)) clauses)
        keys     (sample-keys outer vars)
        sampled  (body database keys clauses budget)
        matched  (sample-keys (:rel sampled) vars)
        rejected (if semi? (join/subtract-rel keys matched) matched)]
    {:keys (.size ^List (:tuples keys))
     :rel  (join/subtract-rel outer rejected)
     :work (+ (double (:work sampled)) (.size ^List (:tuples outer)))}))

(defn- filters
  [database rel clauses budget]
  (reduce
    (fn [{:keys [rel work probes]} clause]
      (let [result (filter-existence database rel clause budget)]
        {:rel    (:rel result)
         :probes (+ (long probes) (long (:keys result)))
         :work   (+ (double work) (double (:work result)))}))
    {:rel rel :work 0.0 :probes 0} clauses))

(defn- sample-var
  [step index]
  (or (cols/column-var (get (:cols step) index))
      (unsupported! :missing-sample-column)))

(defn- step
  [database rel previous physical budget]
  (let [input-var #(sample-var previous %)]
    (case (plan/step-type physical)
      :tuple-predicate (predicate rel (:clause physical) budget)
      :identity        {:rel rel :work 0.0}
      :link
      (let [output-var (or (when (:fidx physical)
                             (input-var (:fidx physical)))
                           (when (int? (:var physical))
                             (input-var (:var physical)))
                           (:var physical))]
        (lookup database rel output-var (:attr physical)
                (input-var (:index physical)) budget))
      :merge
      ;; EAV appends one column per emitted field in stable aid order.
      ;; Two occurrences of the same attribute can bind different variables.
      (reduce
        (fn [{:keys [rel work slot]} [attr {:keys [skip? fidx pred]}]]
          (let [entity     (input-var (:index physical))
                v          (cond
                             (some? fidx) (input-var fidx)
                             skip?        (gensym "?placement")
                             :else        (sample-var physical slot))
                result     (lookup database rel entity attr v budget)
                result-rel (:rel result)
                value-idx  ((:attrs result-rel) v)
                selected
                (if pred
                  (assoc result-rel :tuples
                         (r/select-tuples
                           #(pred (aget ^objects % (int value-idx)))
                           (:tuples result-rel))) result-rel)]
            {:rel  selected
             :slot (if skip? slot (inc (long slot)))
             :work (+ (double work) (double (:work result)))}))
        {:rel  rel
         :slot (count (:cols previous))
         :work 0.0}
        (sort-by #(get-in (db/-schema database) [(first %) :db/aid])
                 (:attrs-v physical)))
      (unsupported!
        (keyword (str "unsupported-" (name (plan/step-type physical))))))))

(defn- read-initial
  [database physical budget]
  (let [entity (first (:vars physical))
        attr   (:attr physical)
        value  (:val physical)]
    (when (:know-e? physical)
      (unsupported! :unsupported-initialization))
    (if (some? value)
      (let [found (facts database attr [value] false budget)
            rows  (FastList.
                    ^Collection (mapv #(object-array [(aget ^objects % 1)])
                                      found))]
        {:rel       (r/relation! {entity 0} (bounded rows))
         :rows      (.size rows)
         :all-rows? (<= (.size rows) (long *sample-size*))})
      (let [props  (get (db/-schema database) attr)
            _      (when-not (#{:db.type/long :db.type/ref :db.type/boolean
                                :db.type/instant :db.type/double :db.type/float}
                               (:db/valueType props))
                     (unsupported! :unsupported-initialization))

            _      (charge! budget (min (long *sample-size*)
                                        (long (:mcount physical))))

            tuples (binding [c/init-exec-size-threshold *sample-size*]
                     (plan/step-sample
                       (assoc physical :result nil) database nil))]
        {:rel  (r/relation!
                 (plan/cols->attrs (:cols physical)) (bounded tuples))
         :rows (:mcount physical)}))))

(defn- initial [database root budget]
  ;; Reuse only tuples for this exact scan on this invocation. The cached
  ;; plan strips both fields. A filtered sample needs its own yield estimate.
  (sampled-props database (:attr root))
  (let [done (:result root)
        rows (or done (when-not (:pred root) (:sample root)))]
    (if (and (instance? List rows)
             (not (:know-e? root)))
      (let [input (bounded rows)]
        (charge! budget (.size ^List input))
        {:rel       (r/relation! (plan/cols->attrs (:cols root)) input)
         :rows      (if done (.size ^List rows) (:mcount root))
         :all-rows? (and (some? done)
                         (identical? rows input))})
      (read-initial database root budget))))

(defn- ready? [stage entries]
  (let [cols  (:cols (peek (:steps stage)))
        bound (set (keys (plan/cols->attrs cols)))]
    (= (count entries) (count (req/ready-clause-indices bound entries)))))

(defn- legal-sites [plans entries]
  (into [] (keep-indexed #(when (ready? %2 entries) %1)) plans))

(defn- advance
  [database budget {:keys [rel rows work previous all-rows?]} physical]
  (let [n (.size ^List (:tuples rel))]
    (when (zero? n) (unsupported! :empty-prefix))
    (let [result (step database rel previous physical budget)
          input  (long (or (:input result) n))
          output (:rel result)
          tuples (bounded (:tuples output))
          factor (/ (double rows) input)]
      {:rel       (assoc output :tuples tuples)
       :rows      (* factor (.size ^List (:tuples output)))
       :work      (+ (double work) (* factor (double (:work result))))
       :previous  physical
       :all-rows? (and all-rows?
                       (= input n)
                       (identical? tuples (:tuples output)))})))

(defn- snapshots
  "Sample each prefix once per order. The root scan is common to all sites
  within one order, but its price can differ between orders."
  [database plans budget]
  (let [root  (first (:steps (first plans)))
        _     (when-not (= :init (plan/step-type root))
                (unsupported! :unsupported-initialization))
        start (initial database root budget)
        scan  (* (double (:rows start)) (double c/magic-cost-init-scan-e))]
    (loop [stages plans
           state  (assoc start :work scan :previous root)
           out    []]
      (if-let [stage (first stages)]
        (let [steps (:steps stage)
              steps (if (empty? out) (next steps) steps)
              state (reduce (partial advance database budget) state steps)]
          (recur (next stages) state (conj out state)))
        out))))

(defn- price-site [database clauses budget states site]
  (let [{:keys [rel rows work all-rows?]} (states site)
        n                                 (.size ^List (:tuples rel))]
    ;; A small untruncated input is useful even below the sample floor.
    (when (or (zero? n)
              (and (< n 24)
                   (not all-rows?)))
      (unsupported! :thin-sample))
    (let [result     (filters database rel clauses budget)
          survivors  (.size ^List (:tuples (:rel result)))
          ;; Smooth rare outcomes. A sample zero cannot prove absence.
          yield      (/ (double (inc survivors)) (+ n 2.0))
          check-cost (* (/ (double rows) n) (double (:work result)))
          suffix     (- (double (:work (peek states))) (double work))]
      {:site           site
       :input-rows     rows
       :sample-input   n
       :sample-keys    (:probes result)
       :sample-output  survivors
       :yield          yield
       :prefix-cost    work
       :existence-cost check-cost
       :suffix-cost    suffix
       :cost           (+ (double work) check-cost (* yield suffix))})))

(defn choose-placement
  "Apply the stability margin once, against the original late placement."
  ([alternatives] (choose-placement alternatives (peek alternatives)))
  ([alternatives incumbent]
   (let [best (memo/winner alternatives)]
     (if (and best
              (< (* (double *min-improvement*) (double (:cost best)))
                 (double (:cost incumbent))))
       best incumbent))))

(defn- price-order [database clauses budget plans sites]
  (try
    (let [states (snapshots database plans budget)]
      {:alternatives (mapv #(price-site database clauses budget states %)
                           sites)})
    (catch clojure.lang.ExceptionInfo e
      (if (::unavailable (ex-data e))
        {:reason (:reason (ex-data e))}
        (throw e)))))

(defn- late [plans reason]
  {:site (dec (count plans)) :strategy :late :reason reason})

(defn select
  "Place the checks on an already fixed join order."
  [database plans clauses]
  (let [clauses (mapv shape/strip-clause-source clauses)
        sites   (legal-sites plans (req/clause-entries #{} {} clauses))]
    (cond
      (= *strategy* :late) (late plans :forced)
      (empty? sites)       (late plans :no-legal-site)
      (= *strategy* :early)
      {:site (first sites) :strategy :early :reason :forced}
      (< (count sites) 2)  (late plans :single-legal-site)
      :else
      (let [budget (volatile! 0)
            priced (price-order database clauses budget plans sites)]
        (assoc (if-let [reason (:reason priced)]
                 (late plans reason)
                 (let [site (choose-placement (:alternatives priced))]
                   (assoc priced :strategy :cost :reason :estimated-total-work
                          :site (:site site) :cost (:cost site))))
               :sample-work @budget)))))

(defn- order-key [plans]
  (mapv (comp :out peek :steps) plans))

(defn- candidate [entries plans]
  (let [sites (legal-sites plans entries)]
    (when (= (peek sites) (dec (count plans)))
      {:order (order-key plans) :plan plans :sites sites})))

(defn- priority [{:keys [sites plan]}]
  ;; Prefer a key available sooner, then a cheaper continuation. This is
  ;; a budget decision and does not establish dominance.
  [(first sites) (:cost (peek plan))])

(defn- trials [database clauses budget candidates]
  (loop [todo candidates
         done []]
    (if-let [{:keys [plan sites] :as c} (first todo)]
      (let [before (long @budget)
            priced (price-order database clauses budget plan sites)
            trial  (assoc (merge c priced) :sample-work (- (long @budget)
                                                          before))
            out    (conj done trial)]
        (if (or (= :sample-budget (:reason trial))
                (and (empty? done)
                     (:reason trial)))
          out
          (recur (next todo) out)))
      done)))

(defn- with-site [trial site]
  (if site
    (assoc trial :site (:site site) :cost (:cost site))
    trial))

(defn- choose-order [orders]
  (let [start (first orders)
        late  (peek (:alternatives start))]
    (if late
      (choose-placement (filterv :cost orders) (with-site start late))
      start)))

(defn- compare-orders [database clauses candidates available]
  (let [budget (volatile! 0)
        trials (mapv #(with-site % (memo/winner (:alternatives %)))
                     (trials database clauses budget candidates))
        winner (choose-order trials)
        choice (if-let [reason (:reason winner)]
                 (late (:plan winner) reason)
                 (assoc (select-keys winner [:site :cost :alternatives])
                        :strategy :cost :reason :estimated-total-work))]
    {:plan (:plan winner)
     :decision
     (assoc choice
            :order (:order winner)
            :orders (mapv #(dissoc % :plan :sites) trials)
            :untried (- (long available) (count trials))
            :sample-work @budget)}))

(defn select-order
  "Price the incumbent first. Share the existing sample allowance across
  orders and keep the incumbent available if a rival exhausts the budget."
  [database incumbent orders clauses]
  (let [clauses (mapv shape/strip-clause-source clauses)
        entries (req/clause-entries #{} {} clauses)]
    (when-let [base (candidate entries incumbent)]
      (let [rivals (into []
                         (comp (remove #(= (:order base) (order-key %)))
                               (keep #(candidate entries %)))
                         orders)
            limit  (dec (long *max-orders*))
            plans  (into [base] (take limit) (sort-by priority rivals))]
        (when (and (next plans)
                   (some #(< 1 (count (:sites %))) plans))
          (let [samples (long *sample-size*)
                share   (min samples (max 24 (quot samples (count plans))))]
            (binding [*sample-size* share]
              (compare-orders database clauses plans
                              (inc (count rivals))))))))))

(defn valid-site?
  "Recheck the actual columns after any later physical rewrites."
  [plans clauses decision]
  (when-let [stage (get plans (:site decision))]
    (and (= (:order decision) (order-key plans))
         (ready? stage (req/clause-entries #{} {} clauses)))))

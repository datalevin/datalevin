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
   [datalevin.query.optimizer.allowance :as allowance]
   [datalevin.bits :as bits]
   [datalevin.constants :as c]
   [datalevin.db :as db]
   [datalevin.interface :as i]
   [datalevin.query.optimizer.estimates :as est]
   [datalevin.query.optimizer.evidence :as evidence]
   [datalevin.query.optimizer.join-acquisition :as acquisition]
   [datalevin.query.optimizer.memo :as memo]
   [datalevin.query.optimizer.plan-build.filters :as schedule]
   [datalevin.query.optimizer.population :as population]
   [datalevin.query.optimizer.pricing :as pricing]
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
   [java.util.concurrent.atomic AtomicLong]
   [org.eclipse.collections.impl.list.mutable FastList]))

(def ^:dynamic *strategy* :cost)
(def ^:dynamic *sample-size* 128)
(def ^:dynamic *max-orders* 2)
(def ^:dynamic *max-rows* 32768)
(def ^:dynamic *min-improvement* 1.15)
(def ^:dynamic *budget* nil)

(defn query-budget
  "Nested planners and bound workers share the invocation's remaining
  placement work. Individual trials still report their own charges."
  []
  (or *budget* (AtomicLong. (long *max-rows*))))

(defn cacheable-decision?
  "An exhausted invocation must not suppress a later trial with fresh work."
  [decision]
  (let [exhausted? #(= :sample-budget (:reason %))]
    (not (or (exhausted? decision)
             (exhausted? (:prefix-acquisition decision))
             (some exhausted? (:orders decision))))))

(defn settings
  []
  [*strategy* *sample-size* *max-rows* *min-improvement* *max-orders*
   c/init-exec-size-threshold
   c/magic-cost-link-probe c/magic-cost-link-retrieval
   c/magic-cost-hash-join-output-tuple c/magic-cost-hash-join-output-cell
   c/magic-cost-merge-scan-v c/magic-cost-pred c/magic-cost-init-scan-e])

(defn- unsupported!
  ([] (unsupported! :unsupported-step))
  ([reason] (throw (ex-info "Existence placement sample unavailable"
                           {::unavailable true :reason reason}))))

(def ^:dynamic ^:private *work* nil)

(defn- reserve! [^AtomicLong remaining ^long n]
  (loop []
    (let [left (.get remaining)]
      (when (< left n) (unsupported! :sample-budget))
      (when-not (.compareAndSet remaining left (- left n))
        (recur)))))

(defn- charge!
  [budget operation ^long n]
  (timeout/assert-time-left)
  (let [used (long @budget)]
    (when (> n (- (long *max-rows*) used)) (unsupported! :sample-budget))
    (when *budget* (reserve! *budget* n))
    (when-not (allowance/admit! :positions :placement n)
      ;; Undo just this reservation. Other workers can charge concurrently.
      (when *budget* (.addAndGet ^AtomicLong *budget* n))
      (unsupported! :sample-budget))
    (when *work* (vswap! *work* update operation (fnil + 0) n))
    (vreset! budget (+ used n))))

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

(defn- lookup-key
  "Decline incompatible bindings before a degree probe or cursor encodes
  them. Sampling only supports the native representation of each key."
  [type value]
  (when-not (case type
              (:db.type/long :db.type/ref) (int? value)
              :db.type/boolean (boolean? value)
              :db.type/string  (and (string? value)
                                    (<= (count value) 128))
              :db.type/instant (instance? java.util.Date value)
              :db.type/float   (and (instance? Float value)
                                    (not (Float/isNaN (float value))))
              :db.type/double  (and (instance? Double value)
                                    (not (Double/isNaN (double value))))
              false)
    (unsupported! :unsupported-lookup-key))
  value)

(defn- facts
  "Controlled cursors admit each row before decoding. Giant/custom values and
  oversized fanout abandon the estimate and unwind the native reader."
  [database attr values entity? budget]
  (let [schema (db/-schema database)
        props  (get schema attr)
        keys   (FastList.
                 ^Collection (mapv #(object-array [%]) (distinct values)))
        output (FastList.)
        policy {:schema       schema
                :check!       timeout/assert-time-left
                :unsupported! unsupported!
                :admit-row!   (fn [])
                :with-key!
                (fn [key read!]
                  (charge! budget :posting-seeks 1)
                  (if entity?
                    (read! {})
                    (read! {:index-range
                            [(scan/ave-key-range
                               (:db/aid props) (:db/valueType props)
                               [[:closed (aget ^objects key 0)]
                                [:closed (aget ^objects key 0)]]) :avg]})))
                :visit-value!
                (fn [raw _ emit]
                  (charge! budget :posting-entries 1)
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
  (let [props       (sampled-props database attr)
        attrs       (:attrs rel)
        tuples      ^List (:tuples rel)
        entity?     (contains? attrs entity)
        key         (if entity? entity value)
        _           (when-not (contains? attrs key)
                      (unsupported! :unbound-sample-key))
        _           (when (= entity value)
                      (unsupported! :repeated-sample-key))
        key-type    (if entity? :db.type/ref (:db/valueType props))
        slot        (int (attrs key))
        keys        (mapv #(lookup-key key-type (aget ^objects % slot)) tuples)
        ;; Limit the input cohort before a wide indexed expansion. Actual row
        ;; admission still enforces the bound if counted metadata is stale.
        n
        (long (if entity?
                (.size tuples)
                (loop [n     0
                       total 0]
                  (if (< n (.size tuples))
                    (let [_   (charge! budget :degree-lookups 1)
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
        _           (charge! budget :sample-pairs pairs)
        result      (join/hash-join input (r/relation! fact-attrs found))
        work        (+ (* n (double (if entity?
                                      c/magic-cost-merge-scan-v
                                      c/magic-cost-link-probe)))
                       (* (long pairs) (double c/magic-cost-link-retrieval)))]
    {:rel result :input n :work work}))

(defn- predicate
  [rel clause budget]
  (charge! budget :predicate-tests (.size ^List (:tuples rel)))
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
        probes   (.size ^List (:tuples keys))
        _        (when *work*
                   (vswap! *work* update :check-keys (fnil + 0) probes))
        sampled  (body database keys clauses budget)
        matched  (sample-keys (:rel sampled) vars)
        rejected (if semi? (join/subtract-rel keys matched) matched)]
    {:probes probes
     :rejected rejected
     :rel    (join/subtract-rel outer rejected)
     :work (+ (double (:work sampled)) (.size ^List (:tuples outer)))}))

(defn- filters
  [database rel clauses budget]
  (reduce
    (fn [{:keys [rel work probes]} clause]
      (let [result (filter-existence database rel clause budget)]
        {:rel    (:rel result)
         :probes (+ (long probes) (long (:probes result)))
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

(defn- sample-initial-values
  "Charge every input value before decoding, even if the predicate rejects
  it. A hidden EAV value contributes at most one row per sampled entity
  occurrence. An AVE range instead samples individual datoms."
  [database {:keys [attr vars pred range mcount]} budget]
  (let [schema (db/-schema database)
        props  (get schema attr)
        type   (:db/valueType props)
        size   (long *sample-size*)
        left   (min (- (long *max-rows*) (long @budget))
                    (if *budget* (.get ^AtomicLong *budget*) Long/MAX_VALUE))
        value? (< 1 (count vars))
        output (FastList.)
        match? (volatile! false)
        policy {:schema schema
                :check! timeout/assert-time-left
                :admit-row! (fn [])
                :visit-value!
                (fn [raw eid emit]
                  (charge! budget :acquired-rows 1)
                  (let [v (when (or pred value?)
                            (bits/avg->inline-value raw))]
                    (when (or (nil? pred) (pred v))
                      (cond
                        value? (emit v)
                        range  (.add output (object-array [eid]))
                        :else  (vreset! match? true)))))}]
    (when-not (#{:db.type/long :db.type/ref :db.type/boolean
                 :db.type/instant :db.type/double :db.type/float} type)
      (unsupported! :unsupported-initialization))
    (when-not (pos? left) (unsupported! :sample-budget))
    (if range
      (db/-init-tuples-controlled
        database output attr true
        (assoc policy :sample-ranges
               {:type type :ranges range :population mcount :limit size
                :charge! #(charge! budget :range-requests 1)}))
      (do
        ;; The entity sampler reads its population and then the ranks.
        ;; A tight local limit needs a separate population check first.
        (when-not (allowance/admit! :positions :placement-seeds
                                    (+ size (if (< left size) 2 1)))
          (unsupported! :sample-budget))
        (when (and (< left size)
                   (< left (long (i/a-size (:store database) attr))))
          (unsupported! :sample-budget))
        (let [seeds (binding [c/init-exec-size-threshold size]
                      (scan/sort-tuples-by-eid (db/-e-sample database attr) 0))
              policy
              (if value? policy
                  (assoc policy :with-key!
                         (fn [key read!]
                           (vreset! match? false)
                           (read! {})
                           (when @match? (.add output key)))))]
          (db/-lookup-tuples-controlled database output attr seeds true
                                        policy))))
    output))

(defn- read-initial
  [database physical budget]
  (let [entity (first (:vars physical))
        attr   (:attr physical)
        value  (:val physical)]
    (when (:know-e? physical)
      (unsupported! :unsupported-initialization))
    (if (some? value)
      (let [type  (:db/valueType (sampled-props database attr))
            found (facts database attr [(lookup-key type value)] false budget)
            rows  (FastList.
                    ^Collection (mapv #(object-array [(aget ^objects % 1)])
                                      found))]
        {:rel       (r/relation! {entity 0} (bounded rows))
         :rows      (.size rows)
         :all-rows? (<= (.size rows) (long *sample-size*))})
      (let [tuples (sample-initial-values database physical budget)]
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
        (charge! budget :consumed-rows (.size ^List input))
        {:rel       (r/relation! (plan/cols->attrs (:cols root)) input)
         :rows      (if done (.size ^List rows) (:mcount root))
         :all-rows? (and (some? done)
                         (identical? rows input))})
      (read-initial database root budget))))

(defn- ready-indices [stage entries]
  (let [cols  (:cols (peek (:steps stage)))
        bound (set (keys (plan/cols->attrs cols)))]
    (req/ready-clause-indices bound entries)))

(defn- ready? [stage entries]
  (= (count entries) (count (ready-indices stage entries))))

(defn track-prefix
  "Record the first bound prefix for each outstanding check. Keep equal
  clause occurrences distinct and defer execution until the full comparison."
  [entries previous stage]
  (let [sites (or (::memo/check-sites previous)
                  (vec (repeat (count entries) nil)))
        depth (dec (count (:out (peek (:steps stage)))))]
    (assoc stage ::entries entries
           ::memo/check-sites
           (reduce (fn [v i] (if (v i) v (assoc v i depth)))
                   sites (ready-indices stage entries)))))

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

(defn- check-input [{:keys [rel all-rows?]}]
  (let [n (.size ^List (:tuples rel))]
    ;; A small untruncated input is useful even below the sample floor.
    (when (or (zero? n)
              (and (< n 24)
                   (not all-rows?)))
      (unsupported! :thin-sample))
    rel))

(defn- price-site [states site result]
  (let [{:keys [rel rows work]} (states site)
        n          (.size ^List (:tuples rel))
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
     :cost           (+ (double work) check-cost (* yield suffix))}))

(defn- check-profile
  "At each ready site, measure a check alone and, where possible, the
  other check on its survivors. Only scalar prices leave this function."
  [database clauses budget states site ready]
  (when (seq ready)
    (let [input (check-input (states site))]
      (into {}
            (map
              (fn [i]
                (let [a      (filter-existence database input (clauses i)
                                               budget)
                      single (price-site states site a)
                      b      (when (= 2 (count ready))
                               (filter-existence database (:rel a)
                                                 (clauses (- 1 (long i)))
                                                 budget))]
                  [i (cond-> {:single single}
                       b (assoc :joint
                                (price-site
                                  states site
                                  {:rel    (:rel b)
                                   :probes (+ (long (:probes a))
                                              (long (:probes b)))
                                   :work   (+ (double (:work a))
                                              (double (:work b)))})))])))
            ready))))

(defn- split-price
  "The second check sees the first check's survivors at its own site.
  Never multiply two unconditioned selectivities."
  [occurrence early {:keys [single joint]}]
  (let [n (long (:sample-output single))]
    (when (pos? n)
      (let [i       (:site early)
            j       (:site single)
            share   (double (:yield early))
            rows    (* share (double (:input-rows single)))
            between (- (double (:prefix-cost single))
                       (double (:prefix-cost early)))
            extra   (- (double (:existence-cost joint))
                       (double (:existence-cost single)))
            check   (* extra (/ (double (:sample-input single)) n) share)
            yield   (/ (double (inc (long (:sample-output joint)))) (+ n 2.0))
            cost    (+ (double (:prefix-cost early))
                       (double (:existence-cost early))
                       (* share between)
                       check
                       (* share yield (double (:suffix-cost single))))]
        {:placements (if (zero? (long occurrence)) [i j] [j i])
         :first-check occurrence
         :first-yield share
         :second-input rows
         :conditional-yield yield
         :existence-cost (+ (double (:existence-cost early)) check)
         :cost cost}))))

(defn- pair-prices [database clauses budget states ready]
  (let [profiles (mapv #(check-profile database clauses budget states %1 %2)
                       (range) ready)]
    ;; Source order breaks ties within a site. The all-late completion
    ;; must remain last for the single stability comparison.
    (into []
          (for [j (range (count profiles))
                :let [both (profiles j)]
                :when (= 2 (count both))
                i (range (inc (long j)))
                k (if (= i j) [0] (ready i))
                :let [price (if (= i j)
                              (assoc (:joint (both k)) :placements [j j])
                              (split-price k (:single ((profiles i) k))
                                           (both k)))]
                :when price]
            price))))

(defn- schedule-price
  "Estimate a complete schedule. At each new site replay earlier checks
  on that site's sample before measuring the next checks. Only the latter
  are execution work. All observations consume the acquisition budget."
  [database clauses budget states ready placements]
  (let [groups (group-by placements (range (count clauses)))]
    (loop [sites (sort (keys groups))
           prior []
           start 0.0
           share 1.0
           cost  0.0
           work  0.0]
      (if-let [i (first sites)]
        (when (every? (set (ready i)) prior)
          (let [state (states i)
                rel   (check-input state)
                input (:rel (filters database rel (map clauses prior) budget))
                n     (.size ^List (:tuples input))]
            ;; A sample with no survivors cannot price the conditional work.
            (when (pos? n)
              (let [batch  (groups i)
                    result (filters database input (map clauses batch) budget)
                    rows   (.size ^List (:tuples (:rel result)))
                    at     (double (:work state))
                    check  (* share (/ (double (:rows state)) n)
                              (double (:work result)))
                    yield  (/ (double (inc rows)) (+ n 2.0))]
                (recur (next sites) (into prior batch) at (* share yield)
                       (+ cost (* share (- at start)) check)
                       (+ work check))))))
        {:placements placements :existence-cost work
         :cost (+ cost (* share (- (double (:work (peek states))) start)))}))))

(defn- multiple-prices
  "Bound search to one move per occurrence and one joint move. Always
  retain the source-order all-late completion for the stability check."
  [database clauses budget states ready]
  (let [last-site (dec (count states))
        late      (vec (repeat (count clauses) last-site))
        earliest  (reduce-kv
                    (fn [sites i indices]
                      (reduce #(assoc %1 %2 (min (long (%1 %2)) (long i)))
                              sites indices))
                    late ready)
        moves     (keep-indexed (fn [i site]
                                  (when (not= site last-site)
                                    (assoc late i site)))
                                earliest)
        plans     (distinct (cons earliest moves))
        price     #(schedule-price database clauses budget states ready %)
        baseline  (price late)]
    (conj (into [] (comp (remove #{late}) (keep price)) plans) baseline)))

(defn choose-placement
  "Apply the stability margin once, against the original late placement."
  ([alternatives] (choose-placement alternatives (peek alternatives)))
  ([alternatives incumbent]
   (let [best (memo/winner alternatives)]
     (if (and best
              (< (* (double *min-improvement*) (double (:cost best)))
                 (double (:cost incumbent))))
       best incumbent))))

(defn- price-order [database clauses budget {:keys [plan sites ready]}]
  (try
    (when-not (evidence/admit-sample? database :existence-placement clauses)
      (unsupported! :policy))
    (let [states (snapshots database plan budget)]
      {:alternatives
       (cond
         (empty? clauses)
         [{:site (dec (count plan)) :cost (:work (peek states))}]

         (and ready
              (< 2 (count clauses)))
         (multiple-prices database clauses budget states ready)

         ready (pair-prices database clauses budget states ready)

         :else
         (mapv (fn [site]
                 (let [input (check-input (states site))]
                   (price-site states site (filters database input clauses
                                                    budget))))
               sites))})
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
            priced (price-order database clauses budget
                                {:plan plans :sites sites})]
        (assoc (if-let [reason (:reason priced)]
                 (late plans reason)
                 (let [site (choose-placement (:alternatives priced))]
                   (assoc priced :strategy :cost :reason :estimated-total-work
                          :site (:site site) :cost (:cost site))))
               :sample-work @budget)))))

(defn- order-key [plans]
  (mapv (comp :out peek :steps) plans))

(defn- check-unit ^double []
  (+ 1.0 (double c/magic-cost-merge-scan-v)
     (double c/magic-cost-link-retrieval)))

(defn- prefix-quote
  "Start from a retained root cohort. Each link checks the degree before
  seeking and decoding its postings. The trial also materializes the
  hash join of each set of postings with its incoming sample."
  [plan site early]
  (let [root (first (:steps (first plan)))
        rows (or (:result root) (when-not (:pred root) (:sample root)))]
    (when (and (instance? List rows)
               (not (#{:none :pre-deo} (:control pricing/*profile*)))
               (not (:know-e? root))
               (pos? (long *sample-size*)))
      (when *work*
        (vswap! *work* update :prefix-quote-calculations (fnil inc 0)))
      (let [n    (min (.size ^List rows) (long *sample-size*)
                      (if (:control pricing/*profile*)
                        (pricing/batch-limit acquisition/initial-batch)
                        (long acquisition/initial-batch)))
            work (when (or *work* pricing/*profile*)
                   (volatile! {:consumed-rows n :predicate-tests n
                               :check-keys (if early n 0)}))
            cost (loop [i     0
                        total (* n (double c/magic-cost-init-scan-e))]
                   (if (< i (max (long site) (long (or early 0))))
                     (let [m     (max 1 (long (:size (plan i))))
                           stage (plan (inc i))
                           width (count (:cols (first (:steps stage))))
                           in    (min n m)
                           out   (* in (/ (double (:size stage)) m))]
                       (when work
                         (vswap! work (partial merge-with +)
                                 {:degree-lookups in :posting-seeks in
                                  :posting-entries out :sample-pairs out}))
                       (recur (inc i)
                              (+ total
                                 (pricing/setup)
                                 (* in (double c/magic-cost-link-probe))
                                 (if pricing/*profile*
                                   (pricing/degree-cost
                                     :scalar {:degree-lookups in} nil)
                                   (* in (double c/magic-cost-link-probe)))
                                 (* out (double c/magic-cost-link-retrieval))
                                 (est/materialized-output-cost
                                   (est/estimate-round out) width))))
                     (+ total (est/estimate-row-evaluation-cost
                                (if pricing/*profile* n (+ n 2)))
                        (if early (* n (check-unit)) 0.0))))]
        (when (and (pos? n)
                   (<= n (long *max-rows*)))
          (cond-> {:positions n :cost cost :check? (some? early)}
            work (assoc :work @work)))))))

(defn- check-schedule
  "At the same stage the scalar comparison runs first. Before it, a
  keyed check can also save the predicate evaluation on rejected rows."
  [plan fixed ^long scalar ^long site]
  (let [stage  (plan site)
        at     (double (:cost stage))
        charge (* (double (:size stage)) (check-unit))
        end    (double (:cost (peek plan)))]
    (if (< site scalar)
      {:site site :fixed (+ at charge)
       :scalar-tail 0.0 :check-tail (- (double fixed) at)
       :joint-tail (- end (double (:cost (plan scalar))))}
      {:site site :fixed fixed
       :scalar-tail (+ (- at (double (:cost (plan scalar)))) charge)
       :check-tail 0.0 :joint-tail (- end at)})))

(defn- check-sites
  "Keep the first legal check and the first legal check after the
  comparison. The final placement is always priced separately."
  [plan entries scalar]
  (let [sites (legal-sites plan entries)]
    (when (= (peek sites) (dec (count plan)))
      (let [early (pop sites)]
        (cond-> []
          (seq early) (conj (first early))
          (and (seq early)
               (< (long (first early)) (long scalar))
               (some #{scalar} early))
          (conj scalar))))))

(defn- prefix-order
  "One indexed expansion per stage makes the first legal predicate site
  a stage boundary. Only work downstream of the comparison scales with
  its pass fraction. Retain the final keyed test as a fallback."
  [vars entries plans]
  (let [plan (vec plans)
        root (first (:steps (first plan)))
        end  (peek plan)]
    (when (and (= :init (plan/step-type root))
               (every? #(= 1 (count (:steps %))) plan)
               (every? #(= :link (plan/step-type (first (:steps %))))
                       (next plan)))
      (when-let [[site] (schedule/filter-position plan vars)]
        (let [at       (plan site)
              pred     (est/estimate-row-evaluation-cost (:size at))
              sites    (when entries (check-sites plan entries site))
              check    (if entries
                         (* (double (:size end)) (check-unit))
                         0.0)
              fixed    (+ (double (:cost at)) pred)
              suffix   (- (double (:cost end)) (double (:cost at)))
              bindings (cols/cols->attrs (:cols (first (:steps at))))]
          (when (and (or (nil? entries) sites)
                     (not (neg? suffix))
                     (every? #(<= 0.0 (double (:cost (plan %)))
                                  (double (:cost end))) sites)
                     (every? #(contains? bindings %) vars))
            (cond-> {:plan plan :order (order-key plan) :site site
                     :fixed fixed :remaining (+ suffix check) :check-cost check
                     :quote (prefix-quote plan site (first sites))}
              (and (seq sites)
                   (<= (long site) (long (first sites))))
              (assoc :check-expansions
                     (mapv (fn [^long i]
                             (/ (double (:size (plan (inc i))))
                                (max 1 (long (:size (plan i))))))
                           (range site (first sites))))
              entries
              (assoc :late (dec (count plan)) :margin *min-improvement*
                     :early
                     (mapv #(check-schedule plan fixed site %) sites)))))))))

(defn- tuple-count ^long [rel] (.size ^List (:tuples rel)))

(defn- pass-rate ^double [^long passed ^long tested]
  (/ (double (inc passed)) (+ tested 2.0)))

(defn- sample-check
  "When the key is available first, all later rows descend from sampled
  keys. Test those keys once and reuse their rejection set on scalar
  survivors. Otherwise extend just the survivors to the first key."
  [database check budget states survivors {:keys [plan site early]}]
  (let [idx     (long (:site (first early)))
        scalar  (long site)
        before? (< idx scalar)
        input   (if before?
                  (check-input (states idx))
                  (:rel
                    (reduce
                      (fn [state stage]
                        (if (zero? (tuple-count (:rel state)))
                          (reduced state)
                          (advance database budget state
                                   (first (:steps stage)))))
                      (assoc (peek states) :rel survivors)
                      (subvec plan (inc scalar) (inc idx)))))
        n       (tuple-count input)
        result  (when (pos? n)
                  (filter-existence database input check budget))
        kept    (if result (tuple-count (:rel result)) 0)
        checked (if before? (tuple-count survivors) n)
        both    (if before?
                  (do (charge! budget :membership-tests checked)
                      (tuple-count
                        (join/subtract-rel survivors (:rejected result))))
                  kept)]
    {:check-site idx :sample-keys (or (:probes result) 0)
     :check-input n :check-output kept
     :check-pass (when before? (pass-rate kept n))
     :conditional-input checked :conditional-output both
     :conditional-pass (pass-rate both checked)}))

(defn- share-prefix
  "Identical physical steps on this invocation supply the same cohort.
  Share the scalar work, then follow each branch to its own check key."
  [[a b :as orders]]
  (let [site (:site a)
        qa   (:quote a)
        qb   (:quote b)]
    (if (and qa
             qb
             (= site (:site b))
             (every? (fn [i]
                       (identical? (first (:steps ((:plan a) i)))
                                   (first (:steps ((:plan b) i)))))
                     (range (inc (long site)))))
      (let [common (prefix-quote (:plan a) site nil)
            cost   (+ (double (:cost qa)) (double (:cost qb))
                      (- (double (:cost common)))
                      (if pricing/*profile*
                        0.0
                        (double (est/estimate-row-evaluation-cost 2))))]
        [(assoc a :quote
                (cond-> (assoc qa :shared? true :cost cost
                               :check? (or (:check? qa) (:check? qb)))
                  (:work qa)
                  (assoc :work (merge-with - (merge-with + (:work qa)
                                                         (:work qb))
                                           (:work common)))))
         (dissoc b :quote)])
      orders)))

(defn- sample-prefix*
  [database [clause check] budget orders i]
  (let [{:keys [plan site quote] :as order} (orders i)
        before (long @budget)]
    (try
      (let [prefix (subvec plan 0 (inc (long site)))
            states (snapshots database prefix budget)
            input  (check-input (peek states))
            result (predicate input clause budget)
            n      (tuple-count input)
            passed (tuple-count (:rel result))
            pass   (pass-rate passed n)
            rates  (fn [branch]
                     (if (seq (:early branch))
                       (let [keyed (sample-check database check budget states
                                                 (:rel result) branch)
                             q     (double (:conditional-pass keyed))]
                         (assoc keyed :pass pass :joint-pass (* pass q)))
                       {:pass pass}))
            main   (rates order)
            other  (when (:shared? quote) (rates (orders 1)))]
        (cond-> (assoc main :sample-input n :sample-output passed
                       :sample-work (- (long @budget) before))
          other (assoc :other other)))
      (catch clojure.lang.ExceptionInfo e
        (if (::unavailable (ex-data e))
          {:reason (:reason (ex-data e)) :sample-work (- (long @budget) before)}
          (throw e))))))

(defn- sample-prefix [database filters budget orders i]
  (if-not *work*
    (sample-prefix* database filters budget orders i)
    (let [trial  (volatile! {})
          result (binding [*work* trial]
                   (sample-prefix* database filters budget orders i))
          work   @trial]
      (vswap! *work* (partial merge-with +) work)
      (assoc result :work work))))

(defn- key-site ^long [order]
  (long (or (:site (first (:early order))) (:late order) Long/MAX_VALUE)))

(defn- prefix-placement [order choice]
  (let [site (or (:site choice) (:late order))]
    (cond-> {:order (:order order) :site site :sample-work 0}
      (:reason choice)
      (assoc :strategy :late :reason (:reason choice))
      (:cost choice)
      (assoc :strategy :cost :reason :joint-prefix :cost (:cost choice)
             :alternatives
             (mapv (fn [[k cost]]
                     {:site (if (= :prefix k) (:late order) k) :cost cost})
                   (:prices choice))))))

(defn- comparison-scope
  "Only unrestricted, fresh entity bindings on a common value have this
  witness population. Preserve every pattern through the comparison."
  [clause {:keys [plan site]}]
  (let [steps (mapv (comp first :steps) (subvec plan 0 (inc (long site))))
        root  (first steps)
        [e v] (:vars root)
        links (rest steps)]
    (when (and (= '< (ffirst clause))
               (= 2 (count (:vars root)))
               (not (:know-e? root))
               (nil? (:pred root))
               (nil? (:range root))
               (nil? (:val root))
               (every? #(and (= :val-eq (:type %))
                             (= 1 (:index %))
                             (nil? (:fidx %))
                             (symbol? (:var %))) links)
               (apply distinct? e v (map :var links)))
      [clause (into [[e (:attr root) v]]
                    (map (fn [link] [(:var link) (:attr link) v])) links)])))

(defn- replay-cuts
  "Use only counts already available for the same pinned population.
  An unrecognised shape, another reader revision or a pending transaction
  retains the full interval. Never read additional data for this screen."
  [database clause orders]
  (let [{:keys [store revision cuts]} (:prefix-counts pricing/*profile*)]
    (if (and revision
             (identical? store (:store database))
             (= revision (evidence/revision database)))
      (mapv (fn [order]
              (if-let [cut (some->> (comparison-scope clause order)
                                    (get cuts))]
                (assoc order :counted-cut cut)
                order))
            orders)
      orders)))

(defn- prefix-population [clause check order]
  (population/describe
    [clause check (:site order) (key-site order)
     (mapv #(select-keys (first (:steps %)) [:attr :out :index :var])
           (:plan order))]))

(defn- select-prefix*
  [database incumbent orders [clause raw-check]]
  (let [vars    (shape/collect-vars clause)
        check   (some-> raw-check shape/strip-clause-source)
        entries (when check (req/clause-entries #{} {} [check]))
        offer   (partial prefix-order vars entries)
        budget  (volatile! 0)]
    (when-let [base (offer incumbent)]
      (let [rival (->> orders
                       (keep offer)
                       (filter #(or (< (long (:site %)) (long (:site base)))
                                    (< (key-site %) (key-site base))))
                       (sort-by (if *work*
                                  #(acquisition/initial-price
                                     (assoc % :price-work *work*))
                                  acquisition/initial-price))
                       first)]
        (when (and (or rival (seq (:early base)))
                   (evidence/admit-sample?
                     database :prefix-placement [clause check]))
          (let [plans  (share-prefix
                         (cond-> [(assoc base :original? true)]
                           rival (conj rival)))
                plans  (if (and (nil? check)
                                (:prefix-counts pricing/*profile*))
                         (replay-cuts database clause plans)
                         plans)
                prices (mapv #(dissoc % :plan) plans)
                prices (if (:replay-id pricing/*profile*)
                         (mapv (fn [price plan]
                                 (assoc price :population
                                        (prefix-population clause check plan)))
                               prices plans)
                         prices)
                read!  (fn [i]
                         (binding [*sample-size* (get-in plans
                                                        [i :quote :positions])]
                           (sample-prefix database [clause check] budget
                                          plans i)))
                inputs (if *work*
                         (mapv #(assoc % :price-work *work*) prices)
                         prices)
                choice (acquisition/search-prefixes inputs read!)
                winner (plans (:winner choice))]
            (when *work*
              (evidence/trace-prefix! clause check prices choice @*work*))
            {:plan (:plan winner)
             :decision
             (assoc (when check (prefix-placement winner choice))
                    :prefix-acquisition
                    (assoc choice :orders prices :sample-work @budget))}))))))

(defn select-prefix
  "Retain a rival making either filter available earlier. Return the
  unfiltered plan and the winning placement for normal installation."
  [database incumbent orders checks]
  (if evidence/*trace*
    (binding [*work* (volatile! {})]
      (or (select-prefix* database incumbent orders checks)
          (do (evidence/trace-unused-prefix! @*work*)
              nil)))
    (select-prefix* database incumbent orders checks)))

(defn- candidate [entries plans]
  (let [sites (legal-sites plans entries)]
    (when (= (peek sites) (dec (count plans)))
      (cond-> {:order (order-key plans) :plan plans :sites sites}
        (< 1 (count entries))
        (assoc :ready (mapv #(ready-indices % entries) plans))))))

(defn- first-ready [{:keys [sites ready]}]
  (if ready (first (keep-indexed #(when (seq %2) %1) ready)) (first sites)))

(defn- priority [{:keys [plan] :as candidate}]
  ;; Prefer a key available sooner, then a cheaper continuation. This is
  ;; a budget decision and does not establish dominance.
  [(first-ready candidate) (:cost (peek plan))])

(defn- trials [database clauses budget candidates]
  (loop [todo candidates
         done []]
    (if-let [c (first todo)]
      (let [before (long @budget)
            priced (price-order database clauses budget c)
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
    (merge (dissoc trial :site :placements)
           (select-keys site [:site :placements :cost]))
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
                 (assoc (select-keys winner
                                     [:site :placements :cost :alternatives])
                        :strategy :cost :reason :estimated-total-work))]
    {:plan (:plan winner)
     :decision
     (assoc choice
            :order (:order winner)
            :orders (mapv #(dissoc % :plan :sites :ready) trials)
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
        (when (and (or (next plans) (:ready base))
                   (some #(< (long (first-ready %)) (dec (count incumbent)))
                         plans))
          (let [samples (long *sample-size*)
                share   (min samples (max 24 (quot samples (count plans))))]
            (binding [*sample-size* share]
              (compare-orders database clauses plans
                              (inc (count rivals))))))))))

(defn select-filtered-order
  "Price each order after placing all numeric comparisons. Recover the
  original trace by occurrence so normal lowering installs each predicate
  exactly once. Keyed sites are checked again on that final layout."
  [database incumbent orders checks]
  (let [[scalars keyed] (split-with shape/scalar-comparison-predicate? checks)
        prepare (fn [trace]
                  (when-let [steps (schedule/scalar-trace trace scalars)]
                    (with-meta steps {::original trace})))]
    (when-let [base (prepare incumbent)]
      (when-let [{:keys [plan] :as choice}
                 (select-order database base (keep prepare orders) keyed)]
        (when-let [original (::original (meta plan))]
          (-> choice
              (assoc :plan original)
              (assoc-in [:decision :scalar-count] (count scalars))))))))

(defn valid-site?
  "Recheck the actual columns after any later physical rewrites."
  [plans clauses decision]
  (let [sites   (or (:placements decision)
                    (repeat (count clauses) (:site decision)))
        entries (req/clause-entries #{} {} clauses)]
    (and (= (:order decision) (order-key plans))
         (= (count clauses) (count sites))
         (every? (fn [[i site]]
                   (when-let [stage (get plans site)]
                     (some #{i} (ready-indices stage entries))))
                 (map-indexed vector sites)))))

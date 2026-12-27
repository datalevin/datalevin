;;
;; Copyright (c) Huahai Yang. All rights reserved.
;; The use and distribution terms for this software are covered by the
;; Eclipse Public License 2.0 (https://opensource.org/license/epl-2-0)
;; which can be found in the file LICENSE at the root of this distribution.
;; By using this software in any fashion, you are agreeing to be bound by
;; the terms of this license.
;; You must not remove this notice, or any other, from this software.
;;
(ns ^:no-doc datalevin.query.optimizer.plan-build.scan
  "Count matching datoms and construct and price native entity scans."
  (:require
   [datalevin.query.optimizer.allowance :as allowance]
   [datalevin.constants :as c]
   [datalevin.db :as db]
   [datalevin.interface :as i]
   [datalevin.pipe :as pipe]
   [datalevin.query.shape :as shape]
   [datalevin.query.optimizer.acquisition :as acq]
   [datalevin.query.optimizer.estimates
    :refer [add-plan-cost bound-posting-filter estimate-hash-join-cost
            estimate-link-cost estimate-round posting-filter-cost
            posting-limit truncate-estimate]]
   [datalevin.query.optimizer.evidence :as evidence]
   [datalevin.query.optimizer.memo.cost :as cost]
   [datalevin.query.optimizer.plan-cost
    :refer [estimate-base-cost estimate-base-size estimate-scan-v-cost
            point-scan-value]]
   [datalevin.query.optimizer.producer-trace :as trace]
   [datalevin.query.optimizer.range :as qor]
   [datalevin.query.optimizer.sampling :refer [-sample initial-positions]]
   [datalevin.query.optimizer.schedule :as schedule]
   [datalevin.query.plan :as qplan :refer [find-index]]
   [datalevin.query.plan.columns :as cols]
   [datalevin.query.predicate :as qpred]
   [datalevin.query.snapshot :refer [map+]]
   [datalevin.query.resolve :as qresolve]
   [datalevin.storage :as storage]
   [datalevin.storage.scan :as scans]
   [datalevin.timeout :as timeout]
   [datalevin.util :as u :refer [concatv]])
  (:import
   [datalevin.db DB]
   [datalevin.storage Store]
   [java.util Arrays Collections List Random]
   [java.util.concurrent ThreadLocalRandom]
   [org.eclipse.collections.impl.list.mutable FastList]))

(def ^:private add-pred qor/add-pred)

(def ^:private range->inequalities qor/range->inequalities)

(defn- activate-var-pred
  [var clause]
  (qor/activate-var-pred {:make-call qresolve/make-call
                          :prepare-call qresolve/prepare-call
                          :resolve-pred qresolve/resolve-pred}
                         var clause))

(defn- attr-var [{:keys [var]}] (or var '_))

(defn- filtering-clause?
  "Whether scanning this clause tests its values: a constant, a range or a
  predicate."
  [{:keys [pred range val]}]
  (boolean (or pred range (some? val))))

(defn- count-cap
  "Count one past the smallest complete live count to distinguish ties."
  ^long [^long measured-min]
  (if (= measured-min Long/MAX_VALUE) measured-min (inc measured-min)))

(defn- scan-clauses [{:keys [bound free]}]
  (let [flat (fn [k clauses]
               (map-indexed (fn [i clause] [k i clause]) clauses))]
    (concat (flat :bound bound) (flat :free free))))

(defn- scan-choice [e clauses i]
  {:kind :init-scan :entity e
   :selected-idxs [i] :selected-clauses [(nth clauses i)]})

(defn- span-price [{:keys [selected-clauses]}]
  (let [[_ _ clause] (first selected-clauses)
        n            (long (or (:count clause) Long/MAX_VALUE))]
    {:cost n :size n}))

(defn membership-shape?
  "A single point posting can filter the one projected grouping key."
  [group {:keys [bound free]}]
  (and (= 1 (count bound))
       (= 1 (count free))
       (= group (:var (first free)))
       (some? (:val (first bound)))
       (not (filtering-clause? (first free)))))

(defn- group-span
  "Keep a legal alternative by clause position, before scan prices discard
  its order. Only move point filters across one projected group key."
  [node primary memo]
  (when-let [group (::group-key (meta node))]
    (when (and (= :bound (first primary))
               (= 1 (count (:free node)))
               (every? #(and (some? (:val %))
                             (nil? (:pred %))
                             (nil? (:range %)))
                       (:bound node)))
      (some (fn [alt]
              (let [[k i clause] (get-in alt [:plan :producer
                                              :selected-clauses 0])]
                (when (and (= k :free)
                           (= group (:var clause))
                           (not (filtering-clause? clause)))
                  {:kind :group-scan :path [k i] :attr (:attr clause)
                   :key group :primary primary})))
            (:alternatives memo)))))

(defn- choose-span [e node deferred?]
  (let [clauses (vec (scan-clauses node))
        choices (mapv #(scan-choice e clauses %) (range (count clauses)))
        ;; Preserve the original tie breaks. A filtered initial scan wins
        ;; ties in canonical order. Deferred plans prefer the last tie.
        ordered (if deferred?
                  (rseq choices)
                  (sort-by #(not (filtering-clause?
                                   (last (first (:selected-clauses %)))))
                           choices))
        memo    (schedule/choose e clauses ordered span-price)
        winner  (:selected memo)
        path    (when winner
                  (let [i     (first (get-in winner [:plan :idxs]))
                        [k j] (nth clauses i)]
                    [k j]))
        other   (when-not deferred? (group-span node path memo))]
    (when trace/*trace*
      (trace/spans! (::source (meta node)) e deferred? ordered memo other))
    (if winner
      (cond-> (assoc node :mpath path :mcount (:size winner))
        other (assoc ::alternative other))
      (assoc node :mpath nil :mcount Long/MAX_VALUE))))

(defn recount-node [node e]
  (choose-span e (dissoc node ::alternative) true))

(defn- count-datoms [db e node]
  ;; Prices compete for the initial scan. Only complete live counts can
  ;; cap subsequent measurements, even when a probe supplies the price.
  (loop [clauses      (scan-clauses node)
         measured-min Long/MAX_VALUE
         node         node]
    (if-let [[k i clause] (first clauses)]
      (let [cap  (count-cap measured-min)
            fact (evidence/planner-count db e clause cap)
            kind (evidence/scan-kind fact)
            size (evidence/scan-size fact)]
        (if (and (= :exact kind)
                 (zero? size))
          (assoc node :mpath nil :mcount 0)
          ;; Deferring attributes can change the winning clause later.
          (let [live     (when (= :estimate kind)
                           (::evidence/live (meta fact)))
                measured (evidence/exact-count (or live fact))
                ;; A recount can change both the price and its authority.
                clause   (if (::count-kind clause)
                           (dissoc clause ::count-kind ::population
                                   ::prediction)
                           clause)
                priced   (cond-> (assoc clause :count size)
                           (not= :exact kind) (assoc ::count-kind kind)
                           (and live
                                measured)
                           (assoc ::population live)
                           (and evidence/*trace*
                                (= :estimate kind))
                           (assoc ::prediction
                                  (select-keys fact [:quantity :entity :source
                                                     :attr :value :price])))
                node     (assoc-in node [k i] priced)]
            (recur (next clauses)
                   (if measured (min measured-min (long measured)) measured-min)
                   node))))
      (choose-span e node false))))

(defn- count-node [db e node]
  (let [{:keys [mpath mcount] :as priced} (count-datoms db e node)
        clause                            (get-in priced mpath)]
    ;; Acquire the selected scan's live population before deciding whether
    ;; to sample. Keep its price separate for the cost model.
    (if (and (::count-kind clause)
             (nil? (::population clause))
             (pos? (long mcount)))
      (assoc-in priced mpath
                (assoc clause ::population
                       (evidence/planner-population db e clause)))
      priced)))

(defn- exact-clause-count [clause]
  (if (::count-kind clause)
    (some-> (::population clause) evidence/exact-count)
    (:count clause)))

(defn exact-root-count
  "Return the exact size of the selected scan span, if established."
  [{:keys [mpath] :as node}]
  (when mpath
    (exact-clause-count (get-in node mpath))))

(defn attribute-rows
  "Collect whole-attribute counts from freshly priced nodes, including
  clauses that lost the initial scan choice. A prediction can carry a
  separate live measurement. Never promote the prediction itself."
  [nodes]
  (reduce-kv
    (fn [rows e {:keys [mcount] :as node}]
      ;; An empty clause ends pricing before later clauses are visited.
      (if (or (int? e) (not (pos? (long mcount))))
        rows
        (reduce
          (fn [rows [_ _ {:keys [attr] :as clause}]]
            (if (filtering-clause? clause)
              rows
              (if-some [n (exact-clause-count clause)]
                (assoc rows attr n)
                rows)))
          rows (scan-clauses node))))
    {} nodes))

(defn- live-population [db e clause]
  ;; A deferred alternative can pick a different clause after count-node.
  (or (::population clause) (evidence/planner-population db e clause)))

(defn string-points?
  "A union of closed string points can use a single membership test."
  [ranges]
  (and (vector? ranges)
       (< 1 (count ranges))
       (every? (fn [[lo hi]]
                 (and (= lo hi)
                      (= :closed (first lo))
                      (string? (second lo))))
               ranges)))

(defn- add-back-range
  [v {:keys [pred range]}]
  (cond
    (nil? range) pred
    (= range :empty-range) (qpred/shareable-predicate (constantly false))
    (string-points? range)
    (let [values (into #{} (map (comp second first)) range)]
      (add-pred pred (qpred/shareable-predicate #(contains? values %))))
    :else
    (let [range-pred
          (reduce
            (fn [p r]
              (if r
                (add-pred
                  p
                  (reduce (fn [p clause]
                            (add-pred p (activate-var-pred v clause)))
                          nil (range->inequalities v r))
                  true)
                p))
            nil range)]
      (add-pred pred range-pred))))

(defn- simple-range-pred?
  "Price one string comparison with a widened index bound as a range
  check. The decoded comparison remains mandatory for correctness."
  [{:keys [pred range]}]
  (and (vector? range)
       (= 1 (count range))
       (or (nil? pred)
           (let [forms (::qor/residuals (meta pred))
                 form  (first forms)]
             (and (= 1 (count forms))
                  (#{'< '<= '> '>=} (first form))
                  (= 3 (count form))
                  (some string? form))))))

(defn string-range-init?
  "A single literal inequality on the projected scan value. The range
  estimates visits, but the decoded predicate determines overlap."
  [{:keys [pred vars mcount] :as init}]
  (when (and pred
             (pos? (long (or mcount 0)))
             (simple-range-pred? init))
    (let [v       (second vars)
          [_ x y] (first (::qor/residuals (meta pred)))]
      (and (symbol? v)
           (or (and (= v x)
                    (string? y))
               (and (= v y)
                    (string? x)))))))

(defn- literal-like?
  [var form]
  (and (seq? form)
       (#{'like 'not-like} (first form))
       (= var (second form))
       (= 3 (count form))
       (string? (nth form 2))))

(defn- literal-string-filter?
  ([clause] (literal-string-filter? (:var clause) clause))
  ([var {:keys [pred range]}]
   (let [forms (::qor/residuals (meta pred))]
     (and (nil? range)
          (seq forms)
          (every? #(literal-like? var %) forms)))))

(defn merge-pred-options
  [v {:keys [range] :as clause}]
  (let [pred (add-back-range v clause)]
    (cond-> {:pred pred}
      (and (:pred clause)
           (simple-range-pred? clause))
      (assoc :comparison-range? true)

      (and pred
           (shape/binding-var? v)
           (literal-string-filter? v clause))
      (assoc :literal-like? true)

      (and pred
           (nil? (:pred clause))
           (vector? range)
           (seq range))
      (assoc (if (next range) :disjoint-range-pred? :range-pred?) true))))

(defn- attrs-vec
  [attrs pred-options skips fidxs]
  (mapv (fn [a options skip? f]
          [a (cond-> (assoc options :skip? false :fidx nil)
               skip?     (assoc :skip? true)
               f         (assoc :fidx f :skip? true))])
        attrs pred-options skips fidxs))

(defn aid [db] #(((db/-schema db) %) :db/aid))

(defn- predicate-only-clause?
  [materialized-vars {:keys [var pred range]}]
  (and (some? materialized-vars)
       (shape/binding-var? var)
       (not (shape/placeholder? var))
       (not (contains? materialized-vars var))
       (or pred range)))

(defn- scan-local-scalar?
  [schema materialized-vars clause]
  (when-let [props (get schema (:attr clause))]
    (and (not= :db.cardinality/many (:db/cardinality props))
         (predicate-only-clause? materialized-vars clause))))

(def ^:dynamic *root-sample-target*
  "Stop filtering a sampled root once this many rows survive; nil reads all."
  256)

(def root-sample-batch 64)

(defn- stratified-ranks
  "One random posting rank per interval. Rotate the intervals so every rank
  has the same inclusion probability even when their lengths differ."
  ^longs [^long n ^long k]
  (let [^Random rng (if-some [seed u/*reservoir-sampling-seed*]
                      (Random. (long seed))
                      (ThreadLocalRandom/current))
        ranks       (long-array k)
        width       (quot n k)
        extra       (rem n k)]
    (loop [j  0
           lo (- (.nextLong rng n) n)]
      (when (< j k)
        (let [hi   (+ lo width (if (< j extra) 1 0))
              rank (.nextLong rng lo hi)]
          (aset-long ranks j (if (neg? rank) (+ rank n) rank))
          (recur (inc j) hi))))
    (doto ranks Arrays/sort)))

(defn- sample-point-rows
  [store init value ^long k]
  (let [n (long (or (:mcount init) 0))]
    (when (< 0 k n)
      (let [rows  (FastList. (int k))
            bound [:closed value]]
        (i/ave-tuples store rows (:attr init) [[bound bound]] nil
                      (< 1 (count (:vars init))) (stratified-ranks n k))
        (pipe/remove-end-scan rows)))))

(defn- dimension-point-size
  "Quote the short draw before reading any distinct-key counters."
  [^DB db links init step]
  (when (and step
             *root-sample-target*
             (not (:know-e? init))
             (seq links)
             (some? (point-scan-value init))
             (instance? Store (.-store db)))
    (let [schema (db/-schema db)]
      (when (and (every? (fn [[a opts]]
                           (and (nil? (:pred opts))
                                (not= :db.cardinality/many
                                      (:db/cardinality (schema a)))))
                         (:attrs-v step))
                 (every? (fn [{:keys [type attr]}]
                           (and (= :_ref type)
                                (not (:db/noindex (schema attr)))))
                         links))
        (min (long *root-sample-target*)
             (long c/init-exec-size-threshold))))))

(defn- sparse-reverse-links?
  [db links ^long population]
  ;; Even if every distinct reference lands inside this point restriction,
  ;; the fact cannot cover all its dimension keys.
  (every? (fn [{:keys [attr]}]
            (when-some [keys (evidence/distinct-values db attr :reverse-sample)]
              (< 0 (long keys) population)))
          links))

(defn- dimension-point-sample
  "A single AVE value orders dimension entities by ID. Sample across that
  order when the entity feeds reverse lookups and the merge only projects
  scalar attributes. Missing projections use ordinary survivor sampling."
  [^DB db links init step]
  (when-let [size (dimension-point-size db links init step)]
    (let [k (long size)]
      ;; A short draw restarts the root sample. Reserve this attempt
      ;; separately so the remaining allowance covers that restart.
      (when (and (sparse-reverse-links? db links (long (or (:mcount init) 0)))
                 (evidence/admit-positions?
                   db :dimension-point (:attr init) (* 2 k)))
        (when-let [rows (sample-point-rows (.-store db) init
                                           (point-scan-value init) k)]
          (let [n         (.size ^List rows)
                projected (when (= k n) (-sample step db rows))
                kept      (when projected (.size ^List projected))]
            (if (= k kept)
              [(assoc init :sample rows)
               (assoc step :sample projected)]
              (evidence/trace-rejected-sample! db init n kept))))))))

(defn- merge-sample
  "Filter sampled roots in random order. With a survivor target, stop after
  the batch that reaches it and keep only the inspected prefix as input, so
  the observed yield stays an unbiased ratio over the rows actually read."
  [init step db]
  (let [target      *root-sample-target*
        ^List input (:sample init)
        n           (.size input)]
    (if (or (nil? target) (<= n (long target)))
      [init (assoc step :sample (-sample step db input))]
      (let [rows        (FastList. input)
            ^Random rng (if-some [seed u/*reservoir-sampling-seed*]
                          (Random. (long seed))
                          (ThreadLocalRandom/current))
            _           (Collections/shuffle rows rng)
            out         (FastList.)]
        (loop [i 0]
          (if (or (>= i n) (>= (.size out) (long target)))
            (cond-> [(assoc init :sample (FastList. (.subList rows 0 i)))
                     (assoc step :sample out)]
              (evidence/detailed? db)
              (vary-meta assoc ::acq/sample-work {:acquired-rows n}))
            (let [j (min n (+ i (long root-sample-batch)))]
              (.addAll out
                       ^List (-sample step db (FastList. (.subList rows i j))))
              (recur j))))))))

(defn- root-sample
  [^DB db [{:keys [attr vars pred range mcount] :as init} step :as steps]]
  (timeout/assert-time-left)
  (let [store    (.-store db)
        ;; Keep the original draw for the denominator of a filtered scan.
        ;; A second lookup can sample again when the index cache is disabled.
        raw      (when (and pred
                            (not (:know-e? init))
                            (nil? range)
                            (nil? (:val init))
                            (not (db/multival? db attr)))
                   (db/-e-sample db attr))
        measured (when (and (nil? raw)
                            (instance? Store store)
                            (seq range)
                            (scans/measure-spans? range))
                   (FastList.))
        requests (when (and measured
                            (evidence/detailed? db))
                   (volatile! 0))
        draw     (when measured
                   (storage/sample-ave-rows
                     (.-lmdb ^Store store) ((db/-schema db) attr)
                     measured mcount range pred (< 1 (count vars))
                     (when requests
                       #(vswap! requests (fn [n] (inc (long n)))))))
        rows     (cond
                   raw
                   (db/-eav-scan-v-list
                     db raw 0 [[attr {:pred pred :skip? (= 1 (count vars))}]])
                   measured measured
                   :else (-sample init db nil))
        ;; Measure yield before the merge retains only an inspected prefix.
        input    (cond
                   raw (.size ^List raw)
                   measured (:drawn draw)
                   pred (min (long mcount) (long c/init-exec-size-threshold)))
        initial  (cond-> (assoc init :sample rows)
                   measured (assoc :sample-population (:population draw))
                   input (assoc :sample-input-size input)
                   (or (:value-scan-keys init)
                       (and pred
                            step
                            rows))
                   (assoc :sample-hit-count (.size ^List rows)))
        sampled  (if (and step
                          rows)
                   (merge-sample initial step db)
                   (assoc steps 0 initial))]
    (timeout/assert-time-left)
    (if requests
      (vary-meta sampled assoc-in [::acq/sample-work :range-requests]
                 @requests)
      sampled)))

(defn- native-base-steps
  [[{:keys [mcount] :as init} step :as steps] db {:keys [links]}]
  (if (<= (long mcount) (long c/init-exec-size-threshold))
    (let [rows (qplan/step-execute init db nil)]
      (cond-> (assoc-in steps [0 :result] rows)
        (and step
             rows) (assoc-in [1 :result] (qplan/step-execute step db rows))))
    (or (dimension-point-sample db links init step)
        (root-sample db steps))))

(defn- ranked-sample
  "Custom ranks are relative to one unfiltered point or attribute span."
  [^DB db [init step] ^longs ranks source]
  (let [{:keys [attr val vars]} init
        rows  (FastList. (alength ranks))
        span  [[[:closed (if (some? val) val c/v0)]
                [:closed (if (some? val) val c/vmax)]]]
        _     (i/ave-tuples (.-store db) rows attr span nil
                            (< 1 (count vars)) ranks)
        first (assoc init :sample (pipe/remove-end-scan rows)
                     ::acq/sample-source source)]
    (if step (merge-sample first step db) [first])))

(defn- acquire-sample [^DB db [init :as steps] node request]
  (let [response (when (and (:population request)
                            (acq/provider db)
                            (instance? Store (.-store db))
                            (not (db/pending-tx-cache? db))
                            (not (:know-e? init))
                            (not (:range init))
                            (not (:pred init)))
                   (acq/supply db request))
        sampled  (if-let [ranks (acq/sample-ranks response request)]
                   (ranked-sample db steps ranks (:source response))
                   (native-base-steps steps db node))]
    (cond-> sampled
      response (vary-meta update ::acq/sample-work merge (:work response)))))

(defn- sample-positions ^long [db [init step] ^long limit]
  (+ (initial-positions db init limit) (if step limit 0)))

(defn acquisition-cost
  "Optimistic price of the other root, without buying evidence. A point
  draw may restart and a filtered merge may need more survivor batches."
  ^double [db node {:keys [steps cost]}]
  (let [[init step] steps
        limit       (long c/init-exec-size-threshold)]
    (if (<= (long (:mcount init)) limit)
      (double cost)
      (let [reserve (sample-positions db steps limit)]
        (if (allowance/available? :positions reserve)
          (let [links  (:links node)
                point  (dimension-point-size db links init step)
                short? (and point
                            (allowance/available?
                              :positions
                              (+ reserve (count links) (* 2 (long point)))))
                batch  (long root-sample-batch)
                target (long (or *root-sample-target* limit))
                prefix (* batch (quot (+ target (dec batch)) batch))]
            (double (estimate-base-cost
                      {:mcount (if short? point limit) :merge-limit prefix}
                      steps)))
          ;; Without the reservation, search skips the sample. Charge zero
          ;; so explore? can stop early only if replanning alone costs at
          ;; least as much as the incumbent's remaining work.
          0.0)))))

(defn- sample-base-steps [steps db node]
  (let [init  (first steps)
        n     (long (:mcount init))
        limit (long c/init-exec-size-threshold)]
    (if (<= n limit)
      (native-base-steps steps db node)
      (let [request (when (acq/configured? db)
                      (acq/star-request db (first (:vars init)) node
                                        (evidence/revision db)
                                        (exact-root-count node)))]
        (cond
          (and request
               (= :skip (acq/decide db request :sample #{:sample :skip})))
          steps
          (not (allowance/admit!
                 :positions :star-sample
                 (sample-positions db steps limit)))
          steps
          request (acquire-sample db steps node request)
          :else (native-base-steps steps db node))))))

(defn- filtered-scalar-projection?
  [db init clauses skips]
  (when (and (some? (:val init))
             (= 1 (count clauses))
             (not (first skips)))
    (let [clause (first clauses)]
      (when (literal-string-filter? clause)
        (let [props (get (db/-schema db) (:attr clause))]
          (and (= :db.type/string (:db/valueType props))
               (not= :db.cardinality/many (:db/cardinality props))))))))

(defn- sampled-string-filters?
  "Speculative root comparisons may evaluate each merge predicate on a new
  cohort."
  [node]
  (every? (fn [{:keys [pred var]}]
            (or (nil? pred)
                (let [forms (::qor/residuals (meta pred))]
                  (and (seq forms)
                       (every? #(or (literal-like? var %)
                                    (and (= 'or (first %))
                                         (every? (partial literal-like? var)
                                                 (rest %))))
                               forms)))))
          (concat (:free node) (:bound node))))

(defn- whole-string-scan?
  "Only a free AVE scan visits the entire attribute before filtering."
  [e kind clause]
  (and (= kind :free)
       (not (int? e))
       (nil? (:val clause))
       (literal-string-filter? clause)))

(def ^:const min-reference-sample 16)

(defn- value-scan-keys
  [db node {:keys [attr] :as clause} population order-fixed?]
  (when (and (db/local-db? db)
             (evidence/domain-population? population)
             (>= (long population) 4096)
             (let [props ((db/-schema db) attr)]
               (and (db/indexed-scalar-string? props)
                    (not (:db/unique props)))))
    ;; Only normalize whole-attribute fanout for an unrestricted star.
    ;; For compound predicates require enough surviving rows to price
    ;; the subsequent reference check before relying on sampled fanout.
    (let [forms (::qor/residuals (meta (:pred clause)))
          hits  (long (or (:sample-hit-count clause) 0))
          rows  (when (and (empty? (:bound node))
                           (or order-fixed?
                               (not (next forms))
                               (<= min-reference-sample hits)))
                  population)
          keys  (long (or (evidence/value-scan-domain db attr rows) 0))
          ;; For the same AVE scan both implementations test the same
          ;; predicates in the same order. Compare visits only.
          tests (if order-fixed? 1 (max 1 (count forms)))]
      (when (and (pos? keys)
                 (<= (* 8.0 keys tests) (double population)))
        keys))))

(defn- compound-value-scan [steps db node order-fixed?]
  (let [init (first steps)]
    (if-let [keys (value-scan-keys db node init (:mcount init) order-fixed?)]
      (assoc steps 0
             (-> init
                 (assoc :value-scan-keys keys)
                 (update :pred vary-meta assoc ::qpred/value-scan true)))
      steps)))

(defn select-initial-scan
  "Once the join order is fixed, fanout can price the same scan over AVE
  keys without using a sparse sample to choose downstream joins."
  [db nodes plan]
  (let [init (first (:steps (first plan)))
        e    (first (:vars init))
        hits (:sample-hit-count init)]
    (if (and hits
             (< (long hits) min-reference-sample)
             (nil? (:value-scan-keys init))
             (nil? (:result init))
             (= :init (qplan/step-type init))
             (nil? (:val init))
             (not (:know-e? init))
             (next (::qor/residuals (meta (:pred init))))
             (literal-string-filter? (second (:vars init)) init)
             (contains? nodes e)
             (empty? (:bound (get nodes e))))
      (update-in plan [0 :steps] compound-value-scan db (get nodes e) true)
      plan)))

(defn- init-steps
  [db e node single? sample? materialized-vars]
  (let [{:keys [bound free mpath]}
        node
        {:keys [attr var val range pred] :as clause}
        (get-in node mpath)

        ;; Multi-entity base plans still need their output columns for sampling.
        scalar-schema (when (and single?
                                 db) (db/-schema db))
        know-e?       (int? e)
        no-var?       (or (not var)
                          (shape/placeholder? var)
                          (and (not know-e?)
                               (scan-local-scalar?
                                 scalar-schema materialized-vars clause)))
        population    (if (::count-kind clause)
                        (evidence/scan-size (live-population db e clause))
                        (:count clause))
        whole?        (whole-string-scan? e (first mpath) clause)
        compound?     (and whole?
                           (not single?)
                           sample?
                           (seq (:links node))
                           (next (::qor/residuals (meta pred))))
        value-keys
        (when (and whole?
                   (not compound?))
          (or (:value-scan-keys clause)
              (value-scan-keys db node clause population false)))
        pred          (if (and know-e?
                               var)
                        (add-back-range var clause)
                        (cond-> pred
                          value-keys (vary-meta assoc ::qpred/value-scan true)))

        init          (cond-> (qplan/map->InitStep
                                {:attr attr :vars [e] :out [e]
                                 :mcount population})
                        var         (assoc :pred pred
                                           :vars (cond-> [e]
                                                   (not no-var?) (conj var))
                                           :range range)
                        value-keys  (assoc :value-scan-keys value-keys)
                        (predicate-only-clause? materialized-vars clause)
                        (assoc :predicate-only? true)
                        (some? val) (assoc :val val)
                        know-e?     (assoc :know-e? true)
                        true        (#(let [vars (:vars %)]
                                        (assoc % :cols (if (= 1 (count vars))
                                                         [e]
                                                         [e #{attr var}])
                                               :strata [(set vars)]
                                               :seen-or-joins #{}))))]
    (cond-> [init]
      (< 1 (+ (count bound) (count free)))
      (conj
        (let [[k i]   mpath
              bound1  (mapv
                        (fn [{:keys [val] :as b}]
                          (-> b
                              (update :pred add-pred
                                      (qpred/shareable-predicate
                                        #(= val %)))
                              ;; A constant is checked by the predicate;
                              ;; no later operator consumes its value.
                              (assoc :var '_)))
                        (if (= k :bound) (u/vec-remove bound i) bound))
              all     (->> (concatv bound1
                                    (if (= k :free) (u/vec-remove free i) free))
                           (sort-by (fn [{:keys [attr]}] ((aid db) attr))))
              attrs   (mapv :attr all)
              vars    (mapv attr-var all)
              ;; A constant or placeholder in one clause must not suppress a
              ;; variable from another clause on the same attribute.
              skips   (mapv
                        (fn [v clause]
                          (or (= v '_)
                              (shape/placeholder? v)
                              (scan-local-scalar?
                                scalar-schema materialized-vars clause)))
                        vars all)
              pred-options
              (mapv (fn [v clause]
                      (cond-> (merge-pred-options v clause)
                        (predicate-only-clause?
                          materialized-vars clause)
                        (assoc :predicate-only? true)))
                    vars all)
              attrs-v (attrs-vec attrs pred-options skips (repeat nil))
              cols    (into (:cols init)
                            (sequence
                              (comp
                                (map (fn [a v skip?]
                                       (when-not skip? #{a v})))
                                (remove nil?))
                              attrs vars skips))
              strata  (conj (:strata init) (set vars))]
          (cond-> (qplan/->MergeScanStep
                    0 attrs-v vars [e] [e] cols strata #{} nil nil)
            (and sample?
                 (filtered-scalar-projection? db init all skips))
            (assoc :filtered-scalar-projection? true))))
      (and (not single?)
           sample?) (sample-base-steps db node)
      compound? (compound-value-scan db node false))))

(defn- point-filter?
  "Moving a point lookup into EAV requires the same equality test."
  [schema {:keys [attr val]}]
  (let [props (schema attr)]
    (and (not= :db.cardinality/many (:db/cardinality props))
         (case (:db/valueType props)
           (:db.type/ref :db.type/long) (int? val)
           :db.type/keyword (keyword? val)
           :db.type/string (string? val)
           :db.type/boolean (boolean? val)
           false))))

(defn group-scan
  "Bind a competing AVE scan without reading it. Both paths implement the
  same filtered star, so share its row estimate but price their own steps.
  Never borrow a sample or a materialized result in a different order."
  [db schema e node base group]
  (when-let [{:keys [primary path attr key]} (::alternative node)]
    (let [clause (get-in node path)
          props  (schema attr)
          probe  (assoc node :mpath path)
          n      (exact-root-count probe)
          prev   (peek (:steps base))]
      (when (and (= primary (:mpath node))
                 (= key group (:var clause))
                 (= attr (:attr clause))
                 (not (int? e))
                 (not= e key)
                 (nil? (:result prev))
                 (not (:deferred-projection? prev))
                 (#{:db.type/long :db.type/ref} (:db/valueType props))
                 (not= :db.cardinality/many (:db/cardinality props))
                 (every? #(point-filter? schema %) (:bound node))
                 n
                 (pos? (long n)))
        (let [priced (assoc probe :mcount (:count clause))
              steps  (init-steps db e priced false false #{key})]
          (when (= (:cols prev) (:cols (peek steps)))
            (evidence/inherit-price
              (qplan/->Plan steps (estimate-base-cost priced steps)
                            (:size base) 0)
              base)))))))

(defn group-membership
  "Replace a single point check on the group scan with a scan semijoin.
  Bind the same entity on both sides. Only the executor builds the set."
  [node base grouped]
  (let [[point]       (:steps base)
        [scan filter] (:steps grouped)
        entity        (first (:vars scan))
        clause        (get-in node (:mpath node))
        n             (exact-root-count node)]
    (when (and (membership-shape? (second (:vars scan)) node)
               (= [:bound 0] (:mpath node))
               (= [entity] (:cols point))
               (= entity (first (:cols scan)))
               (= (:cols scan) (:cols filter))
               (= (:attr clause) (:attr point) (ffirst (:attrs-v filter)))
               (= 1 (count (:attrs-v filter)))
               (some? (:val point))
               (= (:val clause) (:val point))
               (nil? (:result point))
               n
               (<= 1 (long n) (long c/hash-join-max-probe-keys)))
      (let [rows    (long (:mcount scan))
            lookup  (estimate-link-cost 1 (long n))
            build   (estimate-hash-join-cost rows (long n))
            visit   (estimate-base-cost {:mcount rows} [scan])
            keys    (assoc point :sample nil)
            semi    (assoc (qplan/->SemiJoinStep
                             (:out scan) (:out filter) (:cols scan)
                             (:cols filter) (:strata filter)
                             (:seen-or-joins filter) [keys])
                           :key-indices [0] :scan-key-index 0)]
        (cond-> (assoc grouped :steps [scan semi]
                       :cost (add-plan-cost visit lookup build))
          trace/*trace* (assoc :membership {:keys n :scan visit
                                            :lookup lookup :hash build}))))))

(defn ^:no-doc initialization-step
  "Emit the existing native initialization for one complete fixed attribute.
  This is pure: no metadata refresh, statistics, cache, sampling or read is
  needed to choose between a single pattern's physical alternatives. The
  caller validates its schema and supplies nil for an unobserved value."
  [entity attribute value-variable]
  (first (init-steps
           nil entity
           {:free  [{:attr attribute :var value-variable}]
            :bound [] :mpath [:free 0]}
           true false (if value-variable #{value-variable} #{}))))

(defn ^:no-doc entity-lookup-step
  "Emit the native merge scan for a single attribute over an entity-key spool.
  Like initialization-step this is pure; schema and read ownership stay with
  the caller. nil value-variable means each matching entry needs no payload."
  [entity attribute value-variable]
  (qplan/->MergeScanStep
    0 [[attribute {:skip? (nil? value-variable)}]]
    (if value-variable [value-variable] []) [entity] [entity]
    (cond-> [entity] value-variable (conj #{attribute value-variable}))
    [(cond-> #{entity} value-variable (conj value-variable))] #{} nil nil))

(defn ^:no-doc value-lookup-step
  "Emit the native equal-value link over a distinct value-key spool. The
  caller admits keys, validates the pinned schema and owns read execution."
  [entity attribute value-variable]
  (qplan/->LinkStep
    :val-eq 0 attribute entity nil [value-variable] [value-variable entity]
    [#{attribute value-variable} entity] [#{value-variable} #{entity}] #{}))

(defn- reference-point
  "Only a constant on an indexed, many-valued reference can replace a
  multi-value check. The execution reader verifies the posting size again."
  [db attr value entries]
  (when (and (pos-int? value)
             (<= 1 (long (or entries 0)) (posting-limit))
             (instance? Store (:store db)))
    (let [props (get (db/-schema db) attr)]
      (when (and (= :db.type/ref (:db/valueType props))
                 (= :db.cardinality/many (:db/cardinality props))
                 (not (:db/noindex props))
                 (evidence/revision db))
        {:attr attr :values [value] :entries entries}))))

(defn- star-posting
  "The unselected constant must be the only predicate. Its position in
  the EAV layout depends on attribute IDs, not the order of the clauses."
  [db {:keys [bound mpath]} fields]
  (when (and (= :bound (first mpath))
             (= 2 (count bound)))
    (let [{:keys [attr val pred range count]}
          (nth bound (- 1 (long (second mpath))))
          checks (keep-indexed (fn [i [_ opts]] (when (:pred opts) i)) fields)
          index  (first checks)
          [field opts] (get fields index)]
      (when (and (= attr field)
                 (not (next checks))
                 (nil? pred)
                 (nil? range)
                 (:skip? opts)
                 (nil? (:fidx opts)))
        (when-let [access (reference-point db attr val count)]
          (assoc access :field index))))))

(defn- star-membership
  "Compare the constant check alone. Projecting the surviving entities
  costs the same on both paths, regardless of their overlap."
  [db node [init lookup :as steps]]
  (let [rows   (long (or (:mcount init) 0))
        access (when (and lookup
                          (not (:know-e? init))
                          (<= (long c/init-exec-size-threshold) rows))
                 (star-posting db node (:attrs-v lookup)))
        price  (when access (estimate-scan-v-cost rows 0 1 0))
        winner (when access
                 (cost/choose
                   :star-membership
                   {:kind :lookup :cost price}
                   {:kind :posting :cost (posting-filter-cost access rows)}))]
    (if (= :posting (:kind winner))
      [init (-> lookup
                (assoc :posting-filter (bound-posting-filter access rows price))
                (update-in [:attrs-v (:field access) 1] assoc
                           :constant-pred? true
                           :constant-value (first (:values access))))]
      steps)))

(defn- joined-membership
  "An incoming value equality supplies the only projected reference.
  Keep the full prefix and filter each appended entity by the point."
  [db [{:keys [attr val mcount know-e? pred range]} lookup :as steps]]
  (when (and (pos-int? val)
             (= 2 (count steps))
             (not know-e?)
             (nil? pred)
             (nil? range)
             (= 1 (count (:attrs-v lookup))))
    (let [[ref opts] (first (:attrs-v lookup))]
      (when (and (shape/binding-var? (first (:vars lookup)))
                 (not (:skip? opts))
                 (nil? (:pred opts))
                 (not= ref attr)
                 (= :db.type/ref (:db/valueType (get (db/-schema db) ref))))
        (when-let [access (reference-point db attr val mcount)]
          (assoc access :ref ref :join-var (first (:vars lookup))))))))

(defn- reference-posting
  "A forward reference already supplies the entity. A single constant
  clause needs only membership in the corresponding AVE posting."
  [db [{:keys [attr val mcount know-e? pred range vars]} :as steps]]
  (when (and (= 1 (count steps))
             (= 1 (count vars))
             (string? val)
             (not know-e?)
             (not pred)
             (not range)
             (<= 1 (long (or mcount 0)) (posting-limit))
             (instance? Store (:store db))
             (evidence/revision db)
             (db/indexed-scalar-string? (get (db/-schema db) attr)))
    {:attr attr :entries mcount :values [val]}))

(defn- posting-filter
  "A reverse lookup supplies the reference. The only remaining work must
  be an exact point union on a scalar value that no consumer needs."
  [db [init lookup]]
  (let [{:keys [attr range mcount]} init]
    (when (and (:predicate-only? init)
               (not (:know-e? init))
               (nil? (:pred init))
               (nil? (:val init))
               (vector? range)
               (<= 2 (count range) (long c/hash-join-max-probe-keys))
               (<= 1 (long (or mcount 0)) (posting-limit))
               (= 1 (count (:attrs-v lookup)))
               (instance? Store (:store db))
               (evidence/revision db))
      (let [[ref opts] (first (:attrs-v lookup))
            schema     (db/-schema db)
            props      (schema attr)]
        (when (and (= :db.type/ref (:db/valueType (schema ref)))
                   (not (:pred opts))
                   (not (:skip? opts))
                   (db/indexed-scalar-string? props)
                   (string-points? range))
          {:attr attr :ref ref :entries mcount
           :values (mapv (comp second first) range)})))))

(defn- priced-base [db e node steps sample?]
  (let [rows       (:result (peek steps))
        prediction (when-not rows (evidence/star-size db e node steps))
        ;; Open endpoints can exclude entire postings. Scale the observed
        ;; yield by the measured draw population, preserving advisory prices.
        population (:sample-population (first steps))
        node       (if (and population
                            (not= :estimate (::count-kind
                                              (get-in node (:mpath node)))))
                     (assoc node :mcount (max 1 (long population)))
                     node)
        size       (cond
                     prediction prediction
                     (and rows
                          (= :estimate (::count-kind
                                         (get-in node (:mpath node)))))
                     (max 1 (.size ^List rows))
                     sample? (estimate-base-size (:mcount node) steps)
                     :else   (:mcount node))
        origin     (when (and evidence/*trace*
                              (nil? rows))
                     (if prediction
                       {:quantity :star-rows :entity e :price size
                        :source (:id (evidence/estimator db))}
                       (::prediction (get-in node (:mpath node)))))]
    (when (and evidence/*trace*
               (nil? prediction))
      (evidence/trace-native-star! db e node steps size origin))
    (let [plan (qplan/->Plan steps (estimate-base-cost node steps) size 0)]
      (evidence/with-price-origin
        (if-let [access (or (posting-filter db steps)
                            (joined-membership db steps)
                            (reference-posting db steps))]
          (assoc plan ::posting-filter access)
          plan)
        origin))))

(defn- string-scan [db e node clauses i]
  (let [[k _ {:keys [attr] :as clause}] (nth clauses i)]
    (when (whole-string-scan? e k clause)
      (let [fact   (evidence/planner-population db e {:attr attr})
            n      (evidence/scan-size fact)
            clause (-> clause
                       (assoc :count n)
                       (dissoc ::count-kind ::population ::prediction))
            keys   (value-scan-keys db node clause n false)]
        (when (and keys
                   (< (long keys) (long (:mcount node))))
          (assoc (scan-choice e clauses i)
                 :kind :value-scan
                 :clause (assoc clause :value-scan-keys keys)))))))

(defn- cheaper-string-scan
  "Compare complete base scans, including the remaining EAV checks."
  [db e node materialized-vars base]
  (let [clauses (vec (scan-clauses node))
        indices (range (count clauses))
        [k i]   (:mpath node)
        start   (if (= k :free) (+ (count (:bound node)) (long i)) i)
        choices (cons (scan-choice e clauses start)
                      (keep #(string-scan db e node clauses %) indices))
        price   (fn [{:keys [clause selected-clauses]}]
                  (let [plan
                        (if clause
                          (let [[k i] (first selected-clauses)
                                path  [k i]
                                alt   (-> node (assoc-in path clause)
                                          (assoc :mpath path
                                                 :mcount (:count clause)))]
                            (priced-base
                              db e alt
                              (init-steps db e alt false true materialized-vars)
                              true))
                          base)]
                    {:plan plan :cost (:cost plan) :size (:size plan)}))
        memo    (schedule/choose e clauses choices price)]
    (get-in memo [:selected :plan :value])))

(defn base-plan
  ([db nodes e]
   (base-plan db nodes e false true))
  ([db nodes e single?]
   (base-plan db nodes e single? true))
  ([db nodes e single? sample?]
   (base-plan db nodes e single? sample? nil))
  ([db nodes e single? sample? materialized-vars]
   (let [node   (get nodes e)
         mcount (:mcount node)]
     (when (and (:mpath node)
                (not (zero? ^long mcount)))
       (let [isteps (cond->> (init-steps db e node single? sample?
                                        materialized-vars)
                      (not sample?)
                      (mapv #(assoc % :deferred-projection? true)))]
         (if single?
           (qplan/->Plan (star-membership db node isteps) nil nil 0)
           (let [base (priced-base db e node isteps sample?)
                 init (first isteps)]
             (if (and sample?
                      (:range init)
                      (:pred init)
                      (<= 4096 (long mcount))
                      (not (int? e))
                      (db/local-db? db)
                      (sampled-string-filters? node))
               (cheaper-string-scan db e node materialized-vars base)
               base))))))))

(defn update-nodes
  ([db nodes]
   (if (= (count nodes) 1)
     (let [[e node] (first nodes)] {e (count-node db e node)})
     (let [f (bound-fn [e] [e (count-node db e (get nodes e))])]
       (into {} (if (db/writing? db)
                  (map f (keys nodes))
                  (map+ f (keys nodes)))))))
  ([db nodes src consumer]
   ;; Metadata survives deferred recounting without changing node equality.
   (update-nodes db
                 (if (or consumer trace/*trace*)
                   (update-vals nodes #(vary-meta % assoc
                                                  ::source src
                                                  ::group-key (:key consumer)))
                   nodes))))

(defn within-scan-limit?
  "Check physical scan limits against the chosen index spans. An estimate
  may win the comparison but cannot certify the size of a materialization."
  [db nodes ^long limit]
  (every?
    (fn [[e {:keys [mpath mcount] :as node}]]
      (let [clause (get-in node mpath)]
        (if (::count-kind clause)
          (when-some [n (evidence/exact-count (live-population db e clause))]
            (<= 1 (long n) limit))
          (<= 1 (long mcount) limit))))
    nodes))

(defn build-base-plans
  [db nodes component deferred materialized-vars]
  (let [f (bound-fn [e]
            (when-let [plan (base-plan db nodes e false
                                      (not (contains? deferred e))
                                      materialized-vars)]
              [[e] plan]))]
    (into {} (if (db/writing? db)
               (keep f component)
               (keep identity (map+ f component))))))

(defn- proven-eav-clause?
  [step entity-idx attr value-idx]
  (= value-idx (get-in step [:eav-provenance entity-idx attr])))

(defn merge-scan-step
  [db last-step index new-key new-steps]
  (let [in               (:out last-step)
        out              (if (set? in) (set new-key) new-key)
        lcols            (:cols last-step)
        lstrata          (:strata last-step)
        ncols            (:cols (peek new-steps))
        [s1 s2]          new-steps
        val1             (:val s1)
        [_ v1]           (:vars s1)
        bound-idx        (when v1 (find-index v1 lcols))
        logical-emit-v1? (and v1
                              (some? (find-index v1 ncols)))
        predicate-v1?    (and logical-emit-v1?
                              (nil? bound-idx)
                              (:predicate-only? s1))
        emit-v1?         (and logical-emit-v1?
                              (nil? bound-idx)
                              (not predicate-v1?))
        a1               (:attr s1)
        ip-options       (merge-pred-options v1 s1)
        ip               (cond-> (:pred ip-options)
                           (some? val1)
                           (add-pred
                             (qpred/shareable-predicate #(= % val1))))
        ip-options       (cond-> (assoc ip-options :pred ip)
                           (some? val1)
                           (dissoc :range-pred? :disjoint-range-pred?
                                   :comparison-range? :literal-like?)
                           (and (some? val1)
                                (nil? (:pred s1))
                                (nil? (:range s1)))
                           (assoc :constant-pred? true
                                  :constant-value val1))
        checks           (filterv (comp :skip? second) (:attrs-v s2))
        attrs-v2         (remove (comp :skip? second) (:attrs-v s2))
        get-a            (fn [coll] (some #(when (keyword? %) %) coll))
        [raw-attrs-v vars cols elided predicate-vars]
        (reduce
          (fn [[attrs-v vars cols elided predicate-vars] col]
            (let [v (some #(when (symbol? %) %) col)]
              (if (and ip
                       (= v v1))
                [attrs-v vars cols elided predicate-vars]
                (let [a          (get-a col)
                      attr-options
                      (or (some (fn [[attr options]]
                                  (when (and (= a attr)
                                             (:pred options))
                                    options))
                                attrs-v2)
                          (some (fn [[attr options]]
                                  (when (= a attr) options))
                                attrs-v2))
                      options    (if attr-options
                                   (select-keys
                                     attr-options
                                     [:pred :range-pred? :disjoint-range-pred?
                                      :comparison-range? :literal-like?
                                      :predicate-only?])
                                   {:pred nil})
                      predicate? (boolean (:predicate-only? options))]
                  (if-let [f (find-index v lcols)]
                    (if (and (nil? (:pred options))
                             (proven-eav-clause? last-step index a f))
                      [attrs-v vars cols
                       (conj elided
                             [a (assoc options :skip? true :fidx f)])
                       predicate-vars]
                      [(conj attrs-v
                             [a (assoc options :skip? true :fidx f)])
                       vars cols elided predicate-vars])
                    (if predicate?
                      [(conj attrs-v
                             [a (assoc options :skip? true :fidx nil)])
                       vars cols elided (conj predicate-vars v)]
                      [(conj attrs-v
                             [a (assoc options
                                       :skip? false
                                       :fidx nil)])
                       (conj vars v) (conj cols col) elided
                       predicate-vars]))))))
          (if (or ip (nil? v1))
            [[[a1 (assoc ip-options
                         :skip? (not emit-v1?)
                         :fidx bound-idx)]]
             (if emit-v1? [v1] [])
             (if emit-v1? [#{a1 v1}] [])
             []
             (if predicate-v1? [v1] [])]
            [[] [] [] [] []])
          (rest ncols))
        ;; Constants and wildcards have no output column, but remain physical
        ;; checks. Keep them separate from a projected value of the same
        ;; attribute: on cardinality-many data those are independent clauses.
        raw-attrs-v      (into raw-attrs-v checks)
        ;; MergeScanStep requires at least one physical attribute. Retain one
        ;; otherwise redundant check for degenerate duplicate-clause queries.
        [scan-attrs-v remaining-elided]
        (if (and (empty? raw-attrs-v)
                 (seq elided))
          [[(first elided)] (vec (rest elided))]
          [raw-attrs-v elided])
        elided-attrs     (mapv first remaining-elided)
        cost-attrs-v     (when (seq remaining-elided)
                           (into scan-attrs-v remaining-elided))
        ;; The tuple-dependent equality check disabled the entity cache. Keep
        ;; that allocation-free mode after provenance makes the check itself
        ;; redundant; linked expansion inputs are normally unique by entity.
        attrs-v          (if (seq remaining-elided)
                           (mapv
                             (fn [[attr options]]
                               [attr (assoc options :cache-eids? false)])
                             scan-attrs-v)
                           scan-attrs-v)
        fcols            (into lcols (sort-by (comp (aid db) get-a) cols))
        strata           (conj lstrata (set vars))
        lseen            (:seen-or-joins last-step)
        step             (qplan/->MergeScanStep index attrs-v vars in out fcols
                                                strata lseen nil nil)]
    (cond-> step
      (seq remaining-elided)
      (assoc :elided-eav-attrs elided-attrs
             :cost-attrs-v cost-attrs-v)

      (seq predicate-vars)
      (assoc :predicate-only-vars predicate-vars
             :cost-var-count (+ (count vars) (count predicate-vars))))))

(defn col-var
  [col]
  (cols/column-var col))

(defn col-attr
  [col]
  (when (set? col)
    (some #(when (keyword? %) %) col)))

(defrecord ^:private MergeCostLayout [variables predicates])

(defn merge-cost-layout
  "Describe the target-side work shared by all prefixes that can join this
  scan."
  [steps]
  (let [[init merge]  steps
        [_ first-var] (:vars init)
        columns       (:cols (peek steps))
        initial-pred? (or (:pred init) (:range init)
                          (some? (:val init)))
        costly?       (fn [opts] (and (:pred opts)
                                      (not (:range-pred? opts))
                                      (not (:comparison-range? opts))))
        checks        (filter (comp :skip? second) (:attrs-v merge))
        attrs-v       (remove (comp :skip? second) (:attrs-v merge))
        initial-preds (+ (count (filter (comp costly? second) checks))
                         (if (and initial-pred?
                                  (or (some? (:val init))
                                      (not (simple-range-pred? init))))
                           1 0))]
    (loop [remaining  (next columns)
           variables  []
           predicates (long initial-preds)]
      (if-let [col (first remaining)]
        (let [v (col-var col)]
          (if (and initial-pred?
                   (= v first-var))
            (recur (next remaining) (conj variables v) predicates)
            (let [a       (col-attr col)
                  ;; The first predicate on this attribute supplies its cost.
                  options (some (fn [[attr opts]]
                                  (when (and (= a attr)
                                             (:pred opts)) opts))
                                attrs-v)]
              (recur (next remaining) (conj variables v)
                     (if (costly? options) (inc predicates) predicates)))))
        (->MergeCostLayout variables predicates)))))

(defn prepared-merge-scan-cost
  "Price a prepared scan using the columns already bound by this prefix."
  [input-cols ^MergeCostLayout layout size]
  (let [variables (.-variables layout)
        bound     (long (reduce
                          (fn [^long n v]
                            (if (some? (find-index v input-cols)) (inc n) n))
                          0 variables))]
    (estimate-scan-v-cost (long size)
                          (- (count variables) bound)
                          (long (.-predicates layout)) bound)))

(defn attribute-group-price
  "Price the fields read from an already bound owner. Keep the field
  layout so the winning extension binds exactly the work that was priced."
  [{:keys [steps cost size]} {:keys [clauses selectivity]}]
  (let [lcols (:cols (peek steps))
        [attrs-v vars cols]
        (reduce
          (fn [[attrs-v vars cols] {:keys [attr var] :as clause}]
            (let [options (merge-pred-options var clause)]
              (if-let [fidx (find-index var lcols)]
                [(conj attrs-v [attr (assoc options :skip? true :fidx fidx)])
                 vars cols]
                [(conj attrs-v [attr (assoc options :skip? false :fidx nil)])
                 (conj vars var)
                 (conj cols #{attr var})])))
          [[] [] []] clauses)
        fields {:attrs-v attrs-v :vars vars :cols cols}
        rows   (cond
                 (zero? (long size)) 0
                 (zero? (double selectivity)) 0
                 :else (max 1 (estimate-round
                                (* (double size) (double selectivity)))))]
    {:cost (add-plan-cost
             cost (truncate-estimate (estimate-scan-v-cost fields size)))
     :size rows :fields fields}))

(defn attribute-group-plan
  [{:keys [steps recency]} new-key index
   {:keys [cost size fields link]}]
  (let [{:keys [id owner role]}     link
        {:keys [attrs-v vars cols]} fields
        last-step (peek steps)
        in        (:out last-step)
        out       (if (set? in) (set new-key) new-key)
        step      (assoc
                    (qplan/->MergeScanStep
                      index attrs-v vars in out (into (:cols last-step) cols)
                      (conj (:strata last-step) (set vars))
                      (:seen-or-joins last-step) nil nil)
                    :attribute-group id
                    :attribute-group-owner owner
                    :attribute-group-role role)]
    (qplan/->Plan [step] cost size recency)))

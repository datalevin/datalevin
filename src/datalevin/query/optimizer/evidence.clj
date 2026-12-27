;;
;; Copyright (c) Huahai Yang. All rights reserved.
;; The use and distribution terms for this software are covered by the
;; Eclipse Public License 2.0 (https://opensource.org/license/epl-2-0)
;; which can be found in the file LICENSE at the root of this distribution.
;; By using this software in any fashion, you are agreeing to be bound by
;; the terms of this license.
;; You must not remove this notice, or any other, from this software.
;;
(ns ^:no-doc datalevin.query.optimizer.evidence
  "Observations about one native read view and optional pricing estimates."
  (:require
   [datalevin.constants :as c]
   [datalevin.datom :as dd]
   [datalevin.db :as db]
   [datalevin.interface :as i]
   [datalevin.query.optimizer.acquisition :as acq :refer [cardinality]]
   [datalevin.query.optimizer.admission :as admission]
   [datalevin.query.optimizer.allowance :as allowance]
   [datalevin.query.optimizer.estimates :as estimates]
   [datalevin.query.optimizer.population :as pop]
   [datalevin.query.view :as view]
   [datalevin.storage :as storage]
   [datalevin.storage.scan :as scans]
   [datalevin.validate :as validate])
  (:import
   [datalevin.db DB]
   [datalevin.storage Store]
   [java.util List]))

(defn with-estimator
  "Return a DB view with a thread-safe, advisory cardinality estimator.
  predict receives a request map. Return nil to use native estimation, a
  nonnegative integer for :scan-entries, :distinct-values or :star-rows,
  or {:rows n :visits m} for :join-rows. Requests describe the producer,
  key domains and witnesses as data. Forward references need only :rows.
  Use a new view when changing catalogs to isolate cached plans."
  [database id predict]
  (acq/install database ::estimator id predict))

(defn cardinality-estimator
  "Compile explain estimates once for all native sources in this invocation."
  [estimates]
  (if (map? estimates)
    (do
      (doseq [[attr n] estimates]
        (when-not (keyword? attr)
          (throw (ex-info "Expected an attribute keyword" {:attr attr})))
        (cardinality n))
      (fn [{:keys [quantity attr]}]
        (when (= quantity :scan-entries) (get estimates attr))))
    (let [n (cardinality estimates)]
      (fn [{:keys [quantity]}]
        (when (#{:scan-entries :star-rows} quantity) n)))))

(defn with-provider
  "Supply a count or bound map for :scan-entries or :distinct-values,
  a nonnegative finite :fanout-ratio, AVE ranks for :star-sample or a
  vector of degrees for :degrees. Return nil to use the live provider.
  Explain counts each call in :provider-reads, including delegation.
  Sample work separates :acquired-rows from :consumed-rows (roots used
  for estimation) and :sample-rows (output after merging)."
  [database id observe]
  (acq/install database ::acq/provider id observe))

(defn with-acquisition-policy
  "Choose one of the request's :choices, or nil for its :default.
  Required checks always use the live view."
  [database id decide]
  (acq/install database ::acq/policy id decide))

(defn estimator [database] (db/runtime-opt database ::estimator))

(def revision view/revision)

(def ^:dynamic *trace* nil)

(defn detailed? [db]
  (or *trace*
      (let [opts (db/runtime-opts db)]
        (or (::estimator opts) (::acq/provider opts) (::acq/policy opts)))))

(defn price-origin [priced]
  (when *trace* (::price-origin (meta priced))))

(defn with-price-origin
  "Follow an advisory price through search without changing candidate
  equality or putting physical plans in the trace."
  [priced origin]
  (if origin (vary-meta priced assoc ::price-origin origin) priced))

(defn inherit-price
  "A native extension uses the preceding row price unless the estimator
  supplied a new one."
  [priced input]
  (if *trace*
    (with-price-origin priced (price-origin input))
    priced))

(defn- record!
  "Bound the observation list but include omitted work in the totals.
  A candidate already includes the work of its nested observations.
  Never retain predicates, plans, database handles or the catalog."
  [observation]
  (when *trace*
    (swap! *trace*
           (fn [trace]
             (let [work  (merge-with + (:work trace) (:work observation))
                   trace (assoc trace :work work)]
               (if (< (count (:observations trace)) 256)
                 (update trace :observations conj observation)
                 (update trace :omitted inc))))))
  observation)

(defn admit-sample?
  "Offer optional work on the current reader. A veto cannot suppress
  required execution. Describe the scope only for an installed policy."
  [database quantity scope]
  (admission/admit-sample?
    database quantity scope
    (when *trace*
      #(record! (assoc % :acquisition :skipped :kind :unknown :work {})))))

(defn admit-positions?
  "Offer the method before reserving its maximum input positions.
  A refusal leaves the original implementation in place."
  [database quantity scope ^long n]
  (and (admit-sample? database quantity scope)
       (allowance/admit! :positions quantity n)))

(defn- prediction
  [provider request]
  (let [answer ((:invoke provider) request)]
    (when (and (nil? answer)
               *trace*)
      (record! (assoc (dissoc request :node :clause :link :observations)
                      :source (:id provider) :kind :unknown
                      :work {:predictions 1})))
    answer))

(defn- price ^long [^long n]
  ;; Zero predictions cannot short-circuit planning. Long/MAX_VALUE is
  ;; reserved for an uninitialized scan or an infeasible plan.
  (max 1 (min (dec Long/MAX_VALUE) n)))

(defn- endpoint [v]
  (when-not (or (identical? v c/v0) (identical? v c/vmax)) v))

(defn- range-count
  ^long [db {:keys [attr range]} ^long cap requests]
  (if (identical? range :empty-range)
    0
    (loop [rs  (seq range)
           sum 0]
      (if rs
        (let [[[_ lo] [_ hi]] (first rs)
              lo              (endpoint lo)
              hi              (endpoint hi)
              left            (- cap sum)
              _               (when requests (vswap! requests #(inc (long %))))
              n               (if (db/pending-tx-cache? db)
                                (bounded-count
                                  left (db/-index-range db attr lo hi))
                                (db/-index-range-size db attr lo hi))
              n               (long n)]
          (if (>= n left) cap (recur (next rs) (+ sum n))))
        sum))))

(defn- entity-attribute-count
  "A key count covers every attribute of e. Inspect the attribute's own
  EAV span before claiming an exact population."
  ^long [^DB db e attr ^long cap]
  (let [store (.-store db)]
    (if (or (db/pending-tx-cache? db)
            (not (instance? Store store)))
      ;; An overlay can introduce an attribute before it has a stored ID.
      (min cap (long (bounded-count cap (db/-search db [e attr nil]))))
      (let [schema (db/-schema db)
            props  (schema attr)]
        (cond
          (nil? (:db/aid props)) 0
          (= :db.cardinality/many (:db/cardinality props))
          (scans/bounded-ea-count (.-lmdb ^Store store) schema e attr cap)
          :else (if (db/-ea-populated? db e attr) 1 0))))))

(defn- validate-scan [db e attr]
  ;; A bound entity uses EAV even when the attribute has no AVE index.
  (when-not (int? e)
    (validate/validate-indexed-attr (db/-schema db) attr)))

(defn- count-span
  ^long [^DB db e {:keys [attr val range] :as clause} ^long cap]
  (cond
    (int? e)    (entity-attribute-count db e attr cap)
    (some? val) (if (db/pending-tx-cache? db)
                  (db/-count db [nil attr val] cap)
                  (i/av-size (.-store db) attr val))
    range       (range-count db clause cap (::requests clause))
    :else       (db/-count db [nil attr nil] cap)))

(defn index-count
  "Count the inclusive index spans before residual predicates. A count
  reaching the cap may be partial. Count transaction overlays in the view."
  ^long [db e clause ^long cap]
  (validate-scan db e (:attr clause))
  (count-span db e clause cap))

(defn- present?
  "Confirm absence against actual entries. Count metadata once reported
  zero for a populated attribute (issue #371)."
  [^DB db {:keys [attr val range] :as clause}]
  (let [store (.-store db)]
    (cond
      ;; Pending writes can introduce an attribute before it has a stored ID.
      (db/pending-tx-cache? db)
      (if (and range
               (nil? val))
        (pos? (range-count db clause 1 nil))
        (db/-first db [nil attr val]))

      (nil? (:db/aid ((db/-schema db) attr))) false

      ;; Giant values can share an AVE prefix. Check the full value.
      (some? val) (some? (i/av-first-e store attr val))

      range
      (when-not (identical? range :empty-range)
        (some (fn [[[_ lo] [_ hi]]]
                (i/populated? store :ave
                              (dd/datom c/e0 attr (endpoint lo))
                              (dd/datom c/emax attr (endpoint hi))))
              range))

      :else
      (i/populated? store :ave (dd/datom c/e0 attr nil)
                    (dd/datom c/emax attr nil)))))

(defn- scan-request [db e {:keys [attr val range]} cap]
  ;; A known entity scan checks any value restriction after reading EAV.
  ;; Range counts include open endpoints. Preserve the measured scope.
  {:quantity :scan-entries :revision (revision db) :entity (pop/describe e)
   :attr attr :cap cap
   :scope    (cond
               (int? e)    :entity-attribute
               (some? val) {:value (pop/describe val)}
               range       {:inclusive-spans
                            (if (= range :empty-range)
                              []
                              (mapv (fn [[[_ lo] [_ hi]]]
                                      (pop/describe
                                        [(endpoint lo) (endpoint hi)]))
                                    range))}
               :else       :attribute)})

(deftype ^:private ScanCount [^long value kind source])

(defn- probe ^ScanCount [db clause]
  (if (present? db clause)
    (ScanCount. 1 :lower-bound :existence-probe)
    (ScanCount. 0 :exact :existence-probe)))

(defn- live-count
  "Shared proof rules for the compact planner path and detailed requests."
  ^ScanCount [db e clause ^long cap]
  (let [n (count-span db e clause cap)]
    (cond
      (and (zero? n)
           (not (int? e))) (probe db clause)
      (and (>= n cap)
           (if (int? e)
             (db/multival? db (:attr clause))
             (or (and (nil? (:val clause))
                      (:range clause))
                 (db/pending-tx-cache? db))))
      (ScanCount. n :lower-bound :index)
      :else (ScanCount. n :exact :index))))

(defn- describe-count [request ^ScanCount fact counted?]
  (let [source (.-source fact)]
    (assoc request :kind (.-kind fact) :source source :value (.-value fact)
           :work (cond-> {}
                   counted? (assoc :counts 1)
                   (= source :existence-probe) (assoc :probes 1)))))

(defn empty-span?
  "Prove absence on the execution reader. Never use a price or a cached
  count to authorize reordering a potentially throwing expression."
  [database attr lo hi]
  (when (and (instance? DB database)
             (revision database)
             (not (:db/noindex (get (db/-schema database) attr))))
    (let [clause {:attr attr :range [[[:closed lo] [:closed hi]]]}
          fact   (probe database clause)]
      (when *trace*
        (record! (describe-count
                   (assoc (scan-request database nil clause 1)
                          :purpose :predicate-safety)
                   fact false)))
      (zero? (.-value fact)))))

(defn- range-quote [db request]
  (when-let [spans (get-in request [:scope :inclusive-spans])]
    {:method (if (db/pending-tx-cache? db) :overlay-range :range-count)
     :work {:range-requests (count spans)}}))

(defn- counted-fact [db e clause cap request response]
  ;; Count requests, not physical descents. A cached interval may never
  ;; reach storage, and a cap can stop before later intervals are opened.
  (let [quote    (or (:quote request) (range-quote db request))
        requests (when quote (volatile! 0))
        input    (cond-> clause requests (assoc ::requests requests))
        counted  (live-count db e input (long cap))]
    (cond-> (describe-count request counted true)
      quote (assoc :quote quote)
      requests (assoc-in [:work :range-requests] @requests)
      response (update :work merge (:work response)))))

(defn proven-empty? [{:keys [quantity kind value authority]}]
  (and (= :scan-entries quantity)
       (not= :advisory authority)
       (= :exact kind)
       (zero? (long value))))

(defn scan-kind [fact]
  (if (instance? ScanCount fact) (.-kind ^ScanCount fact) (:kind fact)))

(defn- scan-value ^long [fact]
  (if (instance? ScanCount fact)
    (.-value ^ScanCount fact)
    (long (:value fact))))

(defn exact-count
  "Return a count only for a complete, live scan observation."
  [fact]
  (when (and (= :exact (scan-kind fact))
             (or (instance? ScanCount fact)
                 (and (= :scan-entries (:quantity fact))
                      (not= :advisory (:authority fact)))))
    (scan-value fact)))

(defn scan-size
  "Use a conservative price when a probe contradicted the index count."
  ^long [fact]
  (let [n (scan-value fact)]
    (cond
      (= :estimate (scan-kind fact)) (price n)
      (and (= :lower-bound (scan-kind fact))
           (= :existence-probe (if (instance? ScanCount fact)
                                 (.-source ^ScanCount fact)
                                 (:source fact))))
      (long estimates/verified-non-empty-size)
      :else n)))

(defn- branch-observation
  [db attr scope n]
  (record! {:quantity :scan-entries :revision (revision db)
            :purpose :factored-aggregate :attr attr :scope scope
            :source :index :kind :exact :value n :work {:counts 1}}))

(defn branch-count
  "Count entries for a state budget using the pinned standalone reader.
  A selector counts its actual AVE interval before entity deduplication."
  (^long [^DB db attr]
   (validate-scan db nil attr)
   (let [n (long (i/a-size (.-store db) attr))]
     (when *trace* (branch-observation db attr :attribute n))
     n))
  (^long [^DB db schema {:keys [attr value window]}]
   (validate-scan db nil attr)
   (let [n (long
             (if window
               (let [{:keys [db/aid db/valueType]} (schema attr)]
                 (i/key-range-list-count
                   (db/standalone-local-kv db) c/ave
                   (scans/ave-key-range aid valueType window) :avg))
               (i/av-size (.-store db) attr value)))]
     (when *trace*
       (branch-observation db attr (if window
                                     {:ave-range (pop/describe window)}
                                     {:value (pop/describe value)})
                           n))
     n)))

(defn- report-stat! [ledger fact]
  (if ledger
    (acq/observe! ledger (dissoc fact :work) (:work fact))
    (record! fact)))

(defn- counter-id
  [^DB db attr]
  (when (instance? Store (.-store db))
    (:db/aid ((db/-schema db) attr))))

(defn- counter
  "An optional domain price must never fall through to counting every
  distinct AVE key. An unavailable counter leaves the domain unknown."
  [^DB db aid]
  (when aid
    (storage/stored-cardinality (.-lmdb ^Store (.-store db)) aid)))

(defn- read-counter [db aid attr counters]
  ;; A provider's reply, a model price and a missing counter are all
  ;; specific to the request. Only the native value is a reader fact.
  (when-some [n (counter db aid)]
    (when counters (vswap! counters assoc attr n))
    n))

(defn- attribute-fact
  [db {:keys [quantity attr] :as request} base decision
   {:keys [ratios counters]} aid retained]
  (cond
    (= :skip decision)
    (assoc base :source :policy :kind :unknown :work {})

    (and (not= :fanout-ratio quantity)
         (or (nil? retained) (acq/provider db))
         (not (allowance/admit! :positions quantity 1)))
    (assoc base :source :budget :kind :unknown :work {})

    (= :probe decision)
    (describe-count base (probe db {:attr attr}) false)

    (= :fanout-ratio quantity)
    (merge base (acq/fanout db request ratios))

    :else
    (let [response (acq/supply db request)]
      (if-some [given (acq/supplied-count response)]
        (merge base given)
        (cond
          (some? retained)
          (assoc base :kind :exact :source :reuse :value retained
                 :quote (:native-quote request)
                 :work (assoc (:work response) :counter-reuses 1))

          (= quantity :scan-entries)
          (counted-fact db nil {:attr attr} Long/MAX_VALUE base response)

          :else
          (let [quote (:native-quote request)
                fact  (assoc base :source :index :quote quote
                             :work (merge (:work response) (:work quote)))]
            (if-some [n (read-counter db aid attr counters)]
              (assoc fact :kind :exact :value n)
              (assoc fact :kind :unknown :reason :no-counter))))))))

(defn domain-population?
  "Exclude the unknown count and counts that round to it as doubles."
  [rows]
  (and (int? rows)
       (< 0.0 (double rows) (double Long/MAX_VALUE))))

(defn- domain-from-ratio [rows ratio]
  ;; Each stored key has at least one posting and at most the whole span.
  (when (and (domain-population? rows)
             (number? ratio)
             (<= 1.0 (double ratio) (double rows)))
    (Math/round (/ (double rows) (double ratio)))))

(defn- domain-observation [db offer retained]
  (let [request  (assoc offer :quantity :fanout-ratio :scope :attribute)
        choices  #{:native :skip}
        decision (if (= :skip (acq/decide db offer :native choices))
                   :skip
                   (acq/decide db request :native choices))
        fact     (assoc (dissoc offer :native-quote)
                        :policy (:id (acq/policy db)) :decision decision
                        :quote (:native-quote offer))]
    (if (= :skip decision)
      (assoc fact :source :policy :kind :unknown :work {})
      (let [prior (acq/fanout db request nil retained)
            ratio (:value prior)
            keys  (domain-from-ratio (:population offer) ratio)
            fact  (merge fact (dissoc prior :value))]
        (cond
          keys  (assoc fact :fanout ratio :value keys)
          ratio (assoc fact :fanout ratio :kind :unknown
                       :reason (if (zero? (double ratio))
                                 :zero-fanout :invalid-fanout))
          :else fact)))))

(defn- sampled-domain
  "Price only the missing work. A retained mean needs no storage sample.
  Only a live, unrestricted population can normalize the prior."
  [db attr rows request]
  (when (and (domain-population? rows)
             (not (db/pending-tx-cache? db)))
    (let [cost (* allowance/prior-positions (double c/magic-cost-link-probe))
          work (* (double rows) (double c/magic-cost-init-scan-e)
                  (double c/magic-cost-pred))]
      (if-not request
        (domain-from-ratio
          rows (acq/native-prior db nil attr (< cost work) nil))
        (let [retained (acq/native-prior db nil attr false nil)]
          (when (or retained (< cost work))
            (let [quote {:method :fanout-prior
                         :positions (if retained 0 allowance/prior-positions)
                         :cost (if retained 0.0 cost) :scan-cost work}]
              (domain-observation
                db (assoc request :budget :bounded-sample :population rows
                          :native-quote quote)
                retained))))))))

(defn- domain-price [model ledger request base facts]
  (let [answer ((:invoke model) (assoc request :observations facts))
        result (when-some [n answer] (price (cardinality n)))]
    (report-stat! ledger
                  (cond-> (assoc base :kind :unknown :source (:id model)
                                 :work {:predictions 1})
                    result (assoc :kind :estimate :value answer :price result)))
    (or result (:value (peek facts)))))

(defn- attribute-stat
  "Acquire a cost input for the whole attribute. Keep the consuming
  join's restrictions in the request, outside the measured scope."
  [db ledger attr quantity purpose
   {:keys [variable population counters] :as options}]
  (validate-scan db nil attr)
  (let [rows?    (= quantity :scan-entries)
        domain?  (= quantity :distinct-values)
        base     (cond-> {:quantity quantity :attr attr :purpose purpose
                          :revision (if ledger (:revision @ledger)
                                        (revision db))
                          :scope (if domain? :stored-ave-keys :attribute)}
                   domain? (assoc :budget :counter-only)
                   (= quantity :fanout-ratio) (assoc :budget :bounded-sample)
                   variable (assoc :var (pop/describe variable))
                   rows? (assoc :cap Long/MAX_VALUE :clause {:attr attr}))
        retained (when counters (get @counters attr))
        aid      (when (and domain?
                            (nil? retained))
                   (counter-id db attr))
        request  (cond-> (merge base (acq/conditioning ledger))
                   domain?
                   (assoc :native-quote
                          {:method :counter
                           :work {:cardinalities (if aid 1 0)}}))
        decision (if rows?
                   (acq/decide db request :count #{:count :probe :skip})
                   (acq/decide db request :native #{:native :skip}))
        base     (assoc base :policy (:id (acq/policy db)) :decision decision)
        fact     (attribute-fact db request base decision options aid retained)
        sample   (when (and population
                            aid
                            (= :no-counter (:reason fact)))
                   (sampled-domain db attr population request))]
    (report-stat! ledger fact)
    (when sample (report-stat! ledger sample))
    ;; Predictions cannot decide which degree probes or samples to acquire.
    (if-some [model (when (and domain?
                               (not= purpose :reverse-sample))
                      (estimator db))]
      (if sample
        (let [scope {:budget :bounded-sample :population population}
              input (assoc (merge request scope) :native-quote (:quote sample))]
          (domain-price model ledger input (merge base scope) [fact sample]))
        (domain-price model ledger request base [fact]))
      (when-not (= :probe decision) (:value (or sample fact))))))

(defn- domain-counter [db attr population counters]
  (validate-scan db nil attr)
  (or (when counters (get @counters attr))
      (when (allowance/admit! :positions :distinct-values 1)
        (when-let [aid (counter-id db attr)]
          (or (read-counter db aid attr counters)
              (when population (sampled-domain db attr population nil)))))))

(defn value-scan-domain
  "Price predicate evaluations on distinct AVE keys. The fallback is
  specific to this choice and cannot establish a domain bound."
  [db attr population]
  (if (detailed? db)
    (attribute-stat db nil attr :distinct-values :value-scan
                    {:population population})
    (domain-counter db attr population nil)))

(defn price-domain
  "Offer the request for each purpose, sharing native counters only
  within a single reader. A provider still needs its own position."
  [db attr purpose counters]
  (if (detailed? db)
    (attribute-stat db nil attr :distinct-values purpose {:counters counters})
    (domain-counter db attr nil counters)))

(defn distinct-values
  "Price a value domain. A skipped observation leaves the caller's prior."
  ([db attr purpose]
   (price-domain db attr purpose nil))
  ([db ledger attr variable]
   (if (or ledger (detailed? db))
     (attribute-stat db ledger attr :distinct-values :additional-key
                     {:variable variable})
     (domain-counter db attr nil nil))))

(defn fanout-prior
  "Share the native attribute mean within one search. Providers and policies
  still see each conditioned request, including on reuse."
  (^double [db ledger attr] (fanout-prior db ledger attr nil))
  (^double [db ledger attr ratios]
   (if (or ledger (detailed? db))
     (double (or (attribute-stat db ledger attr :fanout-ratio :visits
                                 {:ratios ratios})
                 c/magic-link-ratio))
     (acq/native-fanout db ratios attr))))

(defn normalization-rows
  "A missing denominator supplies no selectivity discount."
  ^long [db ledger attr purpose]
  (if (or ledger (detailed? db))
    (long (or (attribute-stat db ledger attr :scan-entries purpose nil) 0))
    (if (allowance/admit! :positions :scan-entries 1)
      (long (db/-count db [nil attr nil]))
      0)))

(defn- priced-scan [db e clause cap request]
  (let [quote     (range-quote db request)
        query     (cond-> (assoc request :clause (pop/clause clause))
                    quote (assoc :native-quote quote))
        decision  (acq/decide db query :count #{:count :probe})
        request   (if-let [policy (acq/policy db)]
                    (assoc request :policy (:id policy) :decision decision)
                    request)
        response  (when (= decision :count) (acq/supply db query))
        supplied  (when-let [fact (acq/supplied-count response)]
                    (merge query fact))
        count?    (and (= decision :count)
                       (nil? supplied))
        live      (if count?
                    (counted-fact db e clause cap
                                  (cond-> request
                                    quote (assoc :quote quote))
                                  response)
                    (describe-count request (probe db clause) false))
        facts     (cond-> [live] supplied (conj supplied))
        estimator (estimator db)
        predicted (when (and estimator
                             (not (proven-empty? live)))
                    (prediction estimator (assoc query :observations facts)))
        source    (if (some? predicted) (:id estimator) (:source supplied))]
    (if (or (proven-empty? live) (nil? source))
      (do (when (and *trace*
                     supplied)
            (record! supplied))
          (record! live))
      (let [value (if (some? predicted) predicted (:value supplied))
            size  (cardinality value)]
        (when *trace* (run! record! facts))
        (record!
          (with-meta
            (assoc request :kind :estimate :value size :price (price size)
                   :source source
                   :work (if (some? predicted) {:predictions 1} {}))
            {::live live}))))))

(defn scan-evidence
  "Describe a scoped observation or the advisory price derived from it."
  [db e clause ^long cap]
  (when-not (pos? cap)
    (throw (ex-info "Expected a positive count cap" {:cap cap})))
  (validate-scan db e (:attr clause))
  (let [request (scan-request db e clause cap)]
    (if (or (int? e)
            (not (or (estimator db) (acq/configured? db))))
      (record! (counted-fact db e clause cap request nil))
      (priced-scan db e clause cap request))))

(defn planner-count
  "Ordinary planning uses no request, scope, revision or trace maps."
  [db e clause ^long cap]
  (if (detailed? db)
    (scan-evidence db e clause cap)
    (do (validate-scan db e (:attr clause))
        (live-count db e clause cap))))

(defn population
  "Sampling ranks and the eager execution threshold require a live count."
  [db e clause]
  (validate-scan db e (:attr clause))
  (record! (counted-fact db e clause Long/MAX_VALUE
                         (scan-request db e clause Long/MAX_VALUE) nil)))

(defn planner-population [db e clause]
  (if (detailed? db)
    (population db e clause)
    (planner-count db e clause Long/MAX_VALUE)))

(defn- star-request [db e node]
  {:quantity :star-rows :entity (pop/describe e) :revision (revision db)
   :scope    (mapv :attr (concat (:bound node) (:free node)))
   :star     (pop/star node pop/clause)})

(defn trace-rejected-sample!
  "Charge an abandoned draw separately from the fallback's yield."
  [db init acquired projected]
  (when *trace*
    (record!
      {:quantity :star-sample :source :native :purpose :dimension-point
       :revision (revision db) :entity (pop/describe (first (:vars init)))
       :attr (:attr init) :population (:mcount init) :scope (pop/clause init)
       :reason (if projected :missing-projection :short-draw)
       :output-rows projected
       :work {:acquired-rows acquired
              :consumed-rows (if projected acquired 0)}}))
  nil)

(defn- star-acquisition
  "Record the work on this candidate even if another plan ultimately wins."
  [request steps]
  (let [{:keys [result sample deferred-projection?]} (peek steps)
        init (first steps)
        work (::acq/sample-work (meta steps) {})]
    (cond
      result (assoc request :acquisition :executed
                    :work (assoc work :rows (.size ^List result)))
      sample
      (let [source   (or (::acq/sample-source init) :native)
            rows     (.size ^List sample)
            consumed (.size ^List (:sample init))
            acquired (or (:sample-input-size init)
                         (:acquired-rows work) consumed)
            fact     {:quantity :star-sample :kind :sample :source source
                      :revision (:revision request) :scope (:star request)
                      :entity (:entity request) :attr (:attr init)
                      :population (or (:sample-population init) (:mcount init))
                      :output-rows rows
                      :sample-input-size (:sample-input-size init)
                      :sample-hit-count (:sample-hit-count init)
                      :acquired-rows acquired :consumed-rows consumed
                      :root-rows consumed}]
        (assoc request :acquisition :sampled :observations [fact]
               :work (assoc work :acquired-rows acquired :consumed-rows consumed
                            :root-rows consumed :sample-rows rows)))
      deferred-projection? (assoc request :acquisition :deferred :work work)
      :else (assoc request :acquisition :skipped :work work))))

(defn star-size
  "Ask for surviving rows when the star has not already executed."
  [db e node steps]
  (when-let [provider (estimator db)]
    (let [request (star-acquisition (star-request db e node) steps)]
      (when-some [n (prediction provider (assoc (pop/describe request)
                                               :node (pop/priced-star node)))]
        (let [size (cardinality n)]
          (record! (-> request
                       (assoc :kind :estimate :source (:id provider)
                              :value size :price (price size))
                       (assoc-in [:work :predictions] 1)))
          (price size))))))

(defn trace-native-star! [db e node steps size origin]
  (let [request (star-acquisition (star-request db e node) steps)]
    (record!
      (if-let [n (get-in request [:work :rows])]
        (assoc request :kind :exact :source :execution :value n :price size)
        (cond-> (assoc request :kind :estimate :source :native :value size)
          origin (assoc :derived-from origin))))))

(defn join-request [db e link input-rows target-rows producer context]
  (let [source  (pop/describe e)
        edge    (pop/link link)
        target  (:side context)
        input   (:bindings producer)
        output  (:bindings target)
        primary (case (:type edge)
                  :ref (:tgt edge)
                  :_ref source
                  :val-eq (:var edge)
                  :or-join (first (:free-vars edge))
                  nil)]
    {:quantity        :join-rows
     :entity          source
     :revision        (revision db)
     :scope           edge
     :input-rows      input-rows
     :target-rows     target-rows
     :producer        producer
     :target          target
     :join-key        {:var primary
                       :producer (if (= :or-join (:type edge))
                                   #{[:or-join (:bound-var edge)]}
                                   (get input primary))
                       :target (get output primary)}
     :additional-keys (pop/additional-keys input output primary)
     :witnesses       (:witnesses context)}))

(defn join-sizes
  "Predict after acquisition, before additional equality corrections."
  ([db e link input-rows target-rows]
   (join-sizes db (join-request db e link input-rows target-rows nil nil)))
  ([db {:keys [entity scope] :as request}]
   (when-let [est (estimator db)]
     (when (or (not= :or-join (:type scope))
               (and (:clause scope)
                    (:bound-var scope)
                    (seq (:free-vars scope))
                    (:tgt-attr scope)))
       (when-some [answer (prediction est (assoc request :link scope))]
         (let [visits (when-not (= :ref (:type scope))
                        (cardinality (:visits answer)))
               rows   (cardinality (:rows answer))
               sizes  [(when visits (price (long visits))) (price rows)]]
           (when *trace*
             (record! (-> request
                          (assoc :kind :estimate :source (:id est)
                                 :value rows :visits visits
                                 :price (second sizes))
                          (update-in [:work :predictions] (fnil inc 0)))))
           (if *trace*
             (with-price-origin
               sizes {:quantity :join-rows :source (:id est)
                      :entity entity :value rows :price (second sizes)})
             sizes)))))))

(defn- offer-work
  "Count every quote, including deferred or rejected ones. Screened
  offers need no predictive price evaluations."
  [work decisions offers-key evaluations-key]
  (let [offers (mapcat :offers decisions)]
    (assoc work offers-key (count offers)
           evaluations-key (reduce + 0 (keep :evaluations offers)))))

(defn trace-native-join! [request [visits rows] origin]
  (let [decisions (:decisions request)]
    (record!
      (cond-> (assoc request :kind :estimate :source :native
                     :value rows :visits visits)
        decisions
        (update :work offer-work decisions :join-offers :join-evaluations)
        ;; A deferred order keeps its prepared offers. Only a purchase
        ;; advances its draw offset and creates a new set of quotes.
        decisions
        (assoc-in [:work :join-prepared-offers]
                  (reduce + 0 (map #(count (:offers (first %)))
                                   (partition-by :draws decisions))))
        decisions
        (assoc-in [:work :join-probes] (count (:observations request)))
        origin (assoc :derived-from origin)))))

(defn trace-search!
  "Count a competition once, independently of the number of orders,
  offers and retained events. A switch compares the initial and final
  cheapest alternatives before binding. A failed trial has no winner."
  [family purchases before after]
  (swap! *trace* update-in [:searches family] (partial merge-with +)
         {:decisions 1 :purchases purchases
          :switches (if (and after
                             (not= before after)) 1 0)}))

(defn trace-posting! [decision]
  (let [{:keys [trial winner incumbent]} decision
        n (if trial 1 0)]
    (trace-search! :posting n incumbent winner)
    (record! (assoc decision :quantity :posting-trial :source :native
                    :work {:posting-trials n
                           :posting-visits (:visits trial 0)}))))

(defn trace-unused-prefix! [work]
  (swap! *trace* update :work (partial merge-with +)
         (assoc work :prefix-declines 1)))

(defn trace-prefix! [clause check prices result work]
  (let [trials    (:trials result)
        decisions (concat (mapcat :choices trials) (:choices result))
        charges   (offer-work work decisions
                              :prefix-offers :prefix-evaluations)
        failed    (count (remove :pass trials))
        initial   (or (:choices (first trials)) (:choices result))
        repriced  (reduce + 0 (for [{:keys [index pass other]} trials
                                    :when pass
                                    i (if other [index 1] [index])]
                                (inc (count (:early (prices i))))))]
    (trace-search! :prefix (count trials)
                   (:incumbent (first initial))
                   (:incumbent (first (:choices result))))
    (record! (assoc result :quantity :prefix-selection :source :native
                    :predicate (pop/describe clause) :check (pop/describe check)
                    :orders prices
                    :work (assoc charges :prefix-decisions 1
                                 :prefix-prepared-offers
                                 (count (filter :quote prices))
                                 :prefix-trials (count trials)
                                 :failed-prefix-trials failed
                                 :prefix-repricings (- (count trials) failed)
                                 :prefix-plan-repricings repriced
                                 :prefix-sample-work
                                 (reduce + 0 (keep :sample-work trials)))))))

(defn trace-join-binding!
  "Successful bindings need no event in the bounded observation list."
  []
  (swap! *trace* update-in [:work :join-bindings] (fnil inc 0)))

(defn trace-join-retry! [declined fallback bound?]
  (record! {:quantity :join-binding :source :native
            :declined declined :fallback fallback :bound? bound?
            :work {:join-bindings (if fallback 2 1)
                   :join-retries (if fallback 1 0)
                   :failed-join-bindings (if (and fallback
                                                  (not bound?)) 2 1)}}))

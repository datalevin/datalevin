;;
;; Copyright (c) Huahai Yang. All rights reserved.
;; The use and distribution terms for this software are covered by the
;; Eclipse Public License 2.0 (https://opensource.org/license/epl-2-0)
;; which can be found in the file LICENSE at the root of this distribution.
;; By using this software in any fashion, you are agreeing to be bound by
;; the terms of this license.
;; You must not remove this notice, or any other, from this software.
;;
(ns ^:no-doc datalevin.query.optimizer.join-enumeration
  "Implement one extension of a native join prefix. The graph search owns
  traversal and budgets. Only surviving alternatives need executable steps."
  (:require
   [datalevin.constants :as c]
   [datalevin.db :as db]
   [datalevin.query.optimizer.pricing :as pricing]
   [datalevin.query.optimizer.acquisition :as acq]
   [datalevin.query.optimizer.degree :as degree]
   [datalevin.query.optimizer.estimates
    :refer [add-plan-cost bound-posting-filter estimate-hash-join-cost
            estimate-link-cost group-completion posting-filter-cost
            sampled-link-ratio]]
   [datalevin.query.optimizer.evidence :as evidence]
   [datalevin.query.optimizer.join-acquisition :as acquisition]
   [datalevin.query.optimizer.memo :as memo]
   [datalevin.query.optimizer.plan-build.join :as join]
   [datalevin.query.optimizer.plan-build.scan :as scan]
   [datalevin.query.optimizer.plan-cost :as cost]
   [datalevin.query.optimizer.population :as population]
   [datalevin.query.optimizer.producer-trace :as trace]
   [datalevin.query.plan :as qplan]
   [datalevin.query.plan.alternative-ir :as ir])
  (:import
   [datalevin.storage Store]
   [java.util List]))

(deftype ^:private Extension [previous link index base estimates leaf])
(defrecord ^:private JoinBinding
    [db previous source output choice physical-ir])
(defrecord ^:private JoinChoice
    [cost size kind link index base e-size result-size required-vars
     prefix-opportunity])

(defn choice? [choice] (instance? JoinChoice choice))

(def ^:private complete {:complete? true :quality :exact})
(def ^:private indexed (memo/->Candidate :indexed complete nil))
(def ^:private hashed (memo/->Candidate :hash complete nil))
(def ^:private semi (memo/->Candidate :semi complete nil))

;; Without live target variables, declarations are independent of the
;; prefix, database and cardinality estimates.
(def ^:private index-only [indexed])
(def ^:private expansions [indexed hashed])
(def ^:private index-leaf [indexed semi])
(def ^:private all-leaf [indexed hashed semi])

(defn grouping-hint
  "Observe the group domain once, before choosing a driving scan. A small
  posting can execute eagerly and leave no ordered rival to price."
  [db nodes consumer]
  (let [group (:key consumer)
        hint  (memo/opportunity consumer {:ordering [group :asc]})
        attr  (when (:ordering consumer)
                (some #(when (= group (:var %)) (:attr %))
                      (mapcat :free (vals nodes))))]
    (cond-> hint
      attr (assoc :estimated-groups
                  (evidence/distinct-values db attr :grouping)))))

(defn- ordered-base [plan hint]
  (let [size   (long (:size plan))
        groups (min size (long (or (:estimated-groups hint) size)))]
    (assoc plan :prefix-opportunity (assoc hint :estimated-groups groups))))

(defn- retain-group-scan [db schema entity node base hint]
  (if-let [proposed (::scan/alternative node)]
    (let [group    (get-in hint [:consumer :key])
          scan     (scan/group-scan db schema entity node base group)
          bounded  (when (and scan
                              (evidence/revision db))
                     (scan/group-membership node base scan))
          ;; Sorting EAV probes by entity can split a group. Compete that
          ;; scan against the unordered start and preserve membership for
          ;; the ordered slot, even if the hash build costs more.
          reorder? (and scan
                        (> (long c/query-pipe-batch-size) 1)
                        (> (long (:mcount (first (:steps scan)))) 1))
          primary  (if (and reorder?
                            bounded)
                     (memo/prefer-prefix base scan)
                     base)
          other    (cond
                     (nil? bounded) scan
                     reorder?       bounded
                     :else          (memo/prefer-prefix scan bounded))]
      (when trace/*trace*
        (trace/bases! entity group base proposed scan bounded primary other))
      (if other
        (let [ctx   (::population/context base)
              hint  (cond-> hint
                      (and reorder?
                           (identical? other scan)) (assoc :reorder? true))
              rival (cond-> (ordered-base other hint)
                      ctx (assoc ::population/context ctx))]
          (memo/retain-rival
            memo/prefer-prefix
            (cond-> primary ctx (assoc ::population/context ctx))
            rival))
        base))
    base))

(defn ordered-bases
  "Retain one useful alternative as a starting prefix only. AVE order is
  a prediction through an EAV filter. The consumer must verify actual order."
  [database bases hint nodes]
  (let [schema (db/-schema database)
        group  (get-in hint [:consumer :key])]
    (update-vals
      bases
      (fn [{:keys [steps] :as base}]
        (let [{:keys [vars attr val range know-e?]} (first steps)
              [entity value] vars]
          (cond
            know-e? base
            (and (= 1 (count steps))
                 (or (and (= entity group)
                          (some? val))
                     (and (= value group)
                          (<= (count range) 1)
                          (#{:db.type/long :db.type/ref}
                            (get-in schema [attr :db/valueType])))))
            (ordered-base base hint)
            :else
            (retain-group-scan database schema entity (nodes entity)
                               base hint)))))))

(defn- preserve-order
  [^Extension facts hint candidates]
  (let [key      (first (:ordering (:expected hint)))
        previous (.-previous facts)
        index    (.-index facts)
        indexed? (and (some? index)
                      (= key (scan/col-var
                               (get (:cols (peek (:steps previous))) index)))
                      ;; A second lookup after reverse expansion sorts on
                      ;; the newly bound entity, not the original key.
                      (or (= :ref (:type (.-link facts)))
                          (= 1 (count (:steps (.-base facts))))))]
    (mapv (fn [candidate]
            (if (or (= :semi (:kind candidate))
                    (and indexed?
                         (= :indexed (:kind candidate))))
              (update candidate :properties assoc :opportunity hint)
              candidate))
          candidates)))

(defn- hash-eligible? [base link ^long size]
  (and base
       (#{:_ref :val-eq} (:type link))
       (<= (long c/hash-join-min-input-size) size)))

(defn- candidates
  [demand ^Extension facts]
  (let [previous (.-previous facts)
        size     (long (:size previous))
        hash?    (hash-eligible? (.-base facts) (.-link facts) size)
        semi?    (and (.-leaf facts)
                      (< size (long (nth (.-estimates facts) 1))))]
    ;; All extensions preserve the prefix. Compare only live target
    ;; bindings. An existence test can supply those from the prefix alone.
    (if-let [live (:required-vars demand)]
      (let [prefix (join/plan-bindings previous)
            target (join/plan-bindings (.-base facts))
            bound  (reduce (fn [vars v]
                             (if (or (contains? target v)
                                     (contains? prefix v))
                               vars
                               (disj vars v)))
                           live live)
            props  (assoc complete :bindings bound)]
        (cond-> [(assoc indexed :properties props)]
          hash? (conj (assoc hashed :properties props))
          semi? (conj (assoc semi :properties
                             (assoc complete :bindings
                                    (into #{} (filter prefix) live))))))
      (if hash?
        (if semi? all-leaf expansions)
        (if semi? index-leaf index-only)))))

(defn- membership? [previous link base]
  (when-let [access (::scan/posting-filter base)]
    (if-let [ref (:ref access)]
      (let [bound (join/plan-bindings previous)
            value (second (:vars (first (:steps base))))]
        (and (not (contains? bound (:tgt link)))
             (if-let [v (:join-var access)]
               (and (= :val-eq (:type link))
                    (= v (:var link))
                    (= ref (get (:attrs link) (:tgt link))))
               (and (= :_ref (:type link))
                    (= (:attr link) ref)
                    (not (contains? bound value))))))
      (and (= :ref (:type link))
           (<= (long c/hash-join-min-input-size) (long (:size previous)))))))

(defn- generate [demand ^Extension facts]
  (let [choices (candidates demand facts)
        choices (if (membership? (.-previous facts) (.-link facts)
                                (.-base facts))
                  (conj choices (assoc (first choices)
                                       :kind :posting-membership))
                  choices)]
    (if-let [hint (memo/prefix-opportunity (.-previous facts))]
      (preserve-order facts hint choices)
      choices)))

(defn hash-join-work
  "Merged width lies between the input width and the sum of both widths.
  The estimated cost is monotone in width, so equal endpoint costs are exact."
  ^long [prev-plan base result-size]
  (let [left        (long (or (:size prev-plan) 0))
        right       (long (or (:size base) 0))
        result      (long result-size)
        input-cols  (:cols (peek (:steps prev-plan)))
        target-cols (:cols (peek (:steps base)))
        width       (count input-cols)
        narrow      (estimate-hash-join-cost left right result width)
        wide        (estimate-hash-join-cost left right result
                                             (+ width (count target-cols)))]
    (if (= narrow wide)
      narrow
      (estimate-hash-join-cost left right result
                               (join/join-output-width input-cols
                                                       target-cols)))))

(defn- membership-cost
  [previous base visits]
  (let [access (::scan/posting-filter base)
        size   (:size previous)]
    (if (:ref access)
      (add-plan-cost (:cost previous)
                     (estimate-link-cost size visits)
                     (posting-filter-cost access visits))
      (add-plan-cost (:cost previous) (posting-filter-cost access size)))))

(defn extension-bound
  "Price the cheapest possible next step without reading more evidence.
  An indexed semijoin pays the probe cost. A scan semijoin or hash join
  pays for both inputs, even with no output. Include posting membership
  when it can replace the final lookup."
  ^long [previous link base ^long visits]
  (let [input (long (:size previous))
        index (long (join/indexed-join-cost previous link base visits))
        probe (if (membership? previous link base)
                (min index (long (membership-cost previous base visits)))
                index)]
    (if (hash-eligible? base link input)
      (min probe
           (add-plan-cost (:cost previous) (or (:cost base) 0)
                          (estimate-hash-join-cost input (or (:size base) 0))))
      probe)))

(defn- scan-key
  "A leaf can test membership in the independent target scan when the
  driving value is the only correlation. Other shared columns require
  the indexed implementation to check the full tuple."
  [previous link base]
  (when (and (= :val-eq (:type link))
             (:size base)
             (<= (long c/hash-join-min-input-size) (long (:size previous))))
    (let [key    (:var link)
          prefix (join/plan-bindings previous)
          target (join/plan-bindings base)]
      (when (and (contains? target key)
                 (not-any? prefix (disj target key)))
        (qplan/find-index key (:cols (peek (:steps base))))))))

(defn- price
  [candidate demand ^Extension facts]
  (let [kind      (:kind candidate)
        previous  (.-previous facts)
        link      (.-link facts)
        base      (.-base facts)
        estimates (.-estimates facts)
        visits    (nth estimates 0)
        rows      (nth estimates 1)
        cost      (case kind
                    :posting-membership (membership-cost previous base visits)
                    :hash
                    (add-plan-cost (:cost previous) (or (:cost base) 0)
                                   (hash-join-work previous base rows))
                    (join/indexed-join-cost previous link base visits))
        semi?     (= kind :semi)
        size      (if semi? (:size previous) rows)
        scan-idx  (when semi? (scan-key previous link base))
        scan-cost (when scan-idx
                    (add-plan-cost (:cost previous) (or (:cost base) 0)
                                   (estimate-hash-join-cost
                                     size (:size base) size 1)))
        scan?     (and scan-idx
                       (< (long scan-cost) (long cost)))]
    (evidence/inherit-price
      (cond-> (->JoinChoice (if scan? scan-cost cost)
                            size kind link (.-index facts) base visits rows
                            (:required-vars demand)
                            (:opportunity (:properties candidate)))
        scan? (assoc :scan-key-index scan-idx))
      (if semi? previous estimates))))

(defn- preserves-prefix?
  "Later steps still address earlier variables by position. An extension
  may add attribute aliases to those columns or append new columns."
  [before after]
  (let [n (count before)]
    (and (<= n (count after))
         (loop [i 0]
           (or (= i n)
               (let [a (nth before i)
                     b (nth after i)]
                 (and (or (identical? a b)
                          (= (scan/col-var a) (scan/col-var b)))
                      (recur (inc i)))))))))

(defn- extend-bindings
  "The verified prefix keeps its variables even when a step adds aliases.
  Check delivery and price the next extensions using the same set."
  [previous before after]
  (let [n (count after)]
    (loop [i     (count before)
           bound (join/plan-bindings previous)]
      (if (< i n)
        (let [v (scan/col-var (nth after i))]
          (recur (inc i) (if (nil? v) bound (conj bound v))))
        bound))))

(defn- bind-membership [plan previous ^JoinChoice choice]
  ;; Both alternatives pay for the link. Only the final lookup changes.
  (let [access (::scan/posting-filter (.-base choice))
        rows   (if (:ref access) (.-e-size choice) (:size previous))
        steps  (:steps plan)
        price  (cost/estimate-scan-v-cost (peek steps) rows)]
    (-> plan
        (assoc :cost (.-cost choice))
        (assoc-in [:steps (dec (count steps)) :posting-filter]
                  (bound-posting-filter access rows price)))))

(defn- bind-join
  [^JoinBinding input {:keys [kernel key]}]
  (let [db          (.-db input)
        previous    (.-previous input)
        source      (.-source input)
        output      (.-output input)
        ^JoinChoice choice (.-choice input)
        link        (.-link choice)
        base        (.-base choice)
        visits      (.-e-size choice)
        rows        (.-result-size choice)
        before      (:cols (peek (:steps previous)))
        driver      (join/key-variable source link)]
    (when (and (some? driver)
               (= key (.-index choice))
               (= (count before) (get-in (.-physical-ir input) [:input :width]))
               (= (:type link)
                  (get-in (.-physical-ir input) [:operators 0 :link]))
               (= kernel (ir/join-kernel (.-kind choice)))
               (= driver (scan/col-var (get before key))))
      (let [plan  (case kernel
                    :attribute-group
                    (scan/attribute-group-plan previous output key choice)
                    :or-join
                    (join/or-join-plan db previous source output key choice)
                    :hash-join
                    (join/hash-join-plan
                      db previous source link output base rows)
                    :semi-join
                    (if-let [target (:scan-key-index choice)]
                      (join/scan-semi-join-plan
                        previous output key base target (.-cost choice))
                      (join/index-semi-join-plan
                        db previous source link output base visits rows))
                    (:index-join :posting-membership)
                    (let [p (join/e-plan db previous key source link output
                                         base visits rows)]
                      (if (= kernel :posting-membership)
                        (bind-membership p previous choice)
                        p)))
            after (:cols (peek (:steps plan)))]
        (when (and plan
                   (preserves-prefix? before after))
          (let [bound (extend-bindings previous before after)]
            (when (every? bound (.-required-vars choice))
              (assoc plan :join-ir (.-physical-ir input)
                     ::join/bindings bound))))))))

(def ^:private family
  {:generate generate :price price :lower ir/join :bind bind-join})

(defn alternatives
  "Share one observation across implementations. A non-leaf target can
  have live outputs even though it always requires expansion."
  ([output previous link index base estimates leaf-vars]
   (alternatives output previous link index base estimates
                 (some? leaf-vars) (set leaf-vars)))
  ([output previous link index base estimates leaf? live]
   (let [demand (cond-> complete (seq live) (assoc :required-vars live))
         facts  (Extension. previous link index base estimates leaf?)]
     (memo/frontier (memo/enumerate output demand facts family)))))

(defn select
  "Keep the cheapest implementation and a smaller or ordered competitor."
  [frontier]
  (when-let [best (memo/winner frontier)]
    (let [choice (:plan best)]
      (if (= 1 (count frontier))
        choice
        (let [ordered (when-not (memo/prefix-opportunity choice)
                        (some #(when (memo/prefix-opportunity (:plan %)) %)
                              frontier))
              rival   (or ordered (memo/smaller-rival best frontier))]
          (cond-> choice
            rival (assoc ::memo/rival (:plan rival))))))))

(defn- pair-pricer
  "Freeze legality before considering any optional work. Repricing and
  the eventual lowering use the same candidate declarations."
  [previous link index base live]
  (let [demand  (assoc complete :required-vars live)
        initial (Extension. previous link index base [0 0] false)
        choices (generate demand initial)]
    (when (and (some #(= :indexed (:kind %)) choices)
               (not (join/prefix-supplies-vars?
                      (:cols (peek (:steps previous))) live))
               (every? #(memo/alternative-satisfies? % demand) choices))
      (fn [visits]
        (let [rows  (cost/estimate-scan-v-size visits (:steps base))
              facts (Extension. previous link index base [visits rows] false)]
          (reduce (fn [plans candidate]
                    (assoc plans (:kind candidate)
                           (price candidate demand facts)))
                  {} choices))))))

(defn- target-population [base attr]
  (let [target (first (:steps base))]
    (when (and (= :init (qplan/step-type target))
               (= attr (:attr target))
               (not (:know-e? target))
               (nil? (:val target))
               (nil? (:range target))
               (nil? (:pred target)))
      (:mcount target))))

(defn- visit-ceiling
  "Bound visits at the given input price. Distinct producer keys visit
  each target fact at most once. Only an unrestricted AVE span supplies
  that limit. The target's estimated output cannot replace it."
  [schema previous link base attr]
  (let [root  (first (:steps previous))
        total (target-population base attr)]
    (cond
      (:db/unique (schema attr))
      {:visits (:size previous) :source :unique-target}

      (and (= 1 (count (:steps previous)))
           (= :init (qplan/step-type root))
           total
           (case (:type link)
             :_ref (or (some? (:val root))
                       (and (schema (:attr root))
                            (not= :db.cardinality/many
                                  (:db/cardinality (schema (:attr root))))))
             :val-eq (:db/unique (schema (:attr root)))
             false))
      {:visits total :source :distinct-producer-keys})))

(defn- visit-prior
  "Repeated keys can revisit the same posting many times. Use the mean
  posting length as a prior only, never as a bound. An absent counter
  must not trigger a scan of the target."
  [db base attr bound]
  (or (when-not bound
        (when-some [total (target-population base attr)]
          (when-some [keys (evidence/distinct-values db attr :visits)]
            (when (pos? (long keys))
              (/ (double total) (long keys))))))
      c/magic-link-ratio))

(defn- previous-rule
  "The historical estimator needs matching positions as well as total
  visits. A unique target cannot exceed the guarded prior."
  [order db attr link]
  (let [{:keys [previous index ledger]} order
        degree (evidence/fanout-prior db ledger attr)
        floor  (max (double c/magic-link-ratio) degree)]
    (cond-> (assoc order :prior floor
                   :sample-ratio
                   (fn [n hits mean]
                     (let [ratio (sampled-link-ratio n hits mean degree)]
                       (join/producer-ratio previous (:type link) index
                                            n hits mean degree ratio))))
      (and (>= floor 1.0)
           (:db/unique ((db/-schema db) attr)))
      (assoc :limit 0))))

(defn- order-input
  [db {:keys [source previous link index base attr sample reprice]}]
  (let [ledger (join/join-ledger db source link previous base)
        n      (.size ^List sample)
        policy (when (acq/policy db)
                 (let [scope {:side :producer :input :sample :positions n
                              :purpose :visits}]
                   (acq/decide db (assoc (acq/conditioning ledger)
                                         :quantity :degrees :attr attr
                                         :scope scope)
                               :native #{:native :skip :full :by-method})))
        limit  (if (= policy :full)
                 n
                 (min n (long c/init-exec-size-threshold)))
        price  (fn [visits] (update-vals (reprice visits) :cost))
        ;; Count actual candidate prices before shared orders merge their
        ;; minima. A cached price or a fixed forward rival does no work here.
        prices (if evidence/*trace*
                 (fn [visits]
                   (let [costs (price visits)]
                     (when-not (:initial-costs @ledger)
                       (vswap! ledger assoc :initial-costs costs))
                     (vswap! ledger update-in [:work :join-plan-prices]
                             (fnil + 0) (count costs))
                     costs))
                 price)
        report (when evidence/*trace*
                 (fn [choice]
                   (vswap! ledger update :decisions (fnil conj []) choice)))
        bound  (visit-ceiling (db/-schema db) previous link base attr)
        old?   (= :pre-deo (:control pricing/*profile*))]
    (cond->
      {:source source :previous previous :ledger ledger :reprice reprice
       :size (:size previous) :limit limit :mode policy :ceiling bound
       :index index
       :span! (when (and (= n limit)
                         (> n 1))
                (fn []
                  (let [note (when ledger
                               #(vswap! ledger assoc-in [:work :span-key-tests]
                                        %))]
                    (when-let [span (degree/sample-span sample index note)]
                      (assoc span :access (:method span))))))
       :prior (when-not old? (visit-prior db base attr bound))
       :price prices :report! report
       :prepare! (acq/degree-preparer ledger db sample index)
       :read! (acq/degree-reader ledger db attr index)}
      old? (previous-rule db attr link)
      (:replay-id pricing/*profile*)
      (assoc :population
             (population/describe
               {:source source :target (:tgt link) :attr attr
                :prefix (mapv #(select-keys % [:attr :out :index :var])
                              (:steps previous))})))))

(defn- trace-orders! [left a right b]
  ;; A shared price takes minima across sources and loses their identity.
  ;; Compare the original alternatives without another call to the pricer.
  (let [initial (fn [order best]
                  (if-let [ledger (:ledger order)]
                    (let [{:keys [indexed hash]} (:initial-costs @ledger)]
                      (if (and hash
                               (neg? (compare hash indexed)))
                        {:kind :hash :cost hash}
                        {:kind :indexed :cost indexed}))
                    best))
        winner  (fn [x y]
                  (if (and y
                           (neg? (compare (:cost y) (:cost x))))
                    [1 (:kind y)]
                    [0 (:kind x)]))
        probes  (fn [order]
                  (if-let [ledger (:ledger order)]
                    (count (:observations @ledger))
                    0))]
    (evidence/trace-search!
      (if b :join-order :join-implementation)
      (+ (long (probes left)) (long (probes right)))
      (winner (initial left a) (initial right b)) (winner a b))))

(defn- finish-order
  [{:keys [ledger previous reprice rival shared prior]} visits]
  (let [pair   (reprice visits)
        idx    (:indexed pair)
        hashed (:hash pair)
        best   (if hashed (memo/cheaper idx hashed) idx)]
    (when evidence/*trace*
      (let [owner   (or shared ledger)
            updates (count (:observations @owner))
            request (-> @ledger
                        (cond-> rival (assoc :rival-source rival)
                                shared (assoc :shared-visits-from rival))
                        (assoc :prior prior)
                        (assoc-in [:work :join-decisions] (if shared 0 1))
                        (assoc-in [:work :join-repricings] updates)
                        (assoc-in [:work :join-plan-repricings]
                                  (* updates (count pair)))
                        (assoc-in [:work :join-final-prices] (count pair)))]
        (evidence/trace-native-join!
          request [visits (:result-size best)]
          (evidence/price-origin previous))))
    (cond-> best
      hashed (assoc ::fallback (if (identical? best idx) hashed idx)))))

(defn- exclude-order! [reason]
  ;; The same edge can be considered by paired and single-order search.
  ;; Count attempts without filling the bounded observation list.
  (when evidence/*trace*
    (swap! evidence/*trace* update-in [:join-exclusions reason] (fnil inc 0)))
  nil)

(defn- sampled-order
  "One sampled producer, one equality and its legal expansions.
  Leave additional keys, range corrections, ordering, semijoins and
  externally supplied evidence with their existing estimator."
  [db source previous link index base live]
  (let [sample (:sample (peek (:steps previous)))
        attr   (case (:type link)
                 :_ref (:attr link)
                 :val-eq (get (:attrs link) (:tgt link))
                 nil)]
    (cond
      (not attr) (exclude-order! :link)
      ;; Pair acquisition only models indexed expansion and hash build.
      (membership? previous link base) (exclude-order! :posting-membership)
      (not (seq sample)) (exclude-order! :no-sample)
      (not (contains? live (:tgt link))) (exclude-order! :target-not-live)
      (memo/prefix-opportunity previous) (exclude-order! :prefix-opportunity)
      (:fanout-count-floors previous) (exclude-order! :fanout-floor)
      (and (= :_ref (:type link))
           (:range (first (:steps previous)))
           (:range (first (:steps base))))
      (exclude-order! :paired-ranges)
      (not (instance? Store (:store db))) (exclude-order! :store)
      (db/pending-tx-cache? db) (exclude-order! :overlay)
      (db/runtime-opt db :sample-fanout-bounds) (exclude-order! :fanout-bounds)
      (acq/provider db) (exclude-order! :provider)
      (evidence/estimator db) (exclude-order! :estimator)
      (:db/noindex ((db/-schema db) attr)) (exclude-order! :unindexed)
      (not (#{:db.type/long :db.type/ref}
             (:db/valueType ((db/-schema db) attr))))
      (exclude-order! :key-type)
      :else
      (if-let [reprice (pair-pricer previous link index base live)]
        {:source source :previous previous :link link :index index
         :base base :attr attr :sample sample :reprice reprice}
        (exclude-order! :delivery)))))

(defn- replay-orders
  "Offer only retained implementations of this decision. A diagnostic
  replay may select an existing identity, never supply a plan or cost.
  Binding must still succeed before reporting the path as replayed."
  [select! orders]
  (let [options (into {}
                      (for [[source best] orders
                            choice [best (::fallback best)]
                            :when choice]
                        [[source (:kind choice)] choice]))
        id      (select! :offered (vec (sort (keys options))))]
    (if (nil? id)
      orders
      (if-let [choice (options id)]
        {(first id) (assoc choice ::forced id)}
        (throw (ex-info "Unavailable join continuation" {:id id}))))))

(defn acquired-choice
  "One order without an independently priced competitor."
  [db source previous link index base live]
  (if (< (long (:size previous)) (long c/hash-join-min-input-size))
    (exclude-order! :small-input)
    (when-let [order (sampled-order db source previous link index base live)]
      (let [input (order-input db order)
            best  (finish-order input
                                (first (acquisition/search-orders [input])))]
        (when evidence/*trace* (trace-orders! input best nil nil))
        (if-let [select! (:replay-join pricing/*profile*)]
          (get (replay-orders select! {source best}) source)
          best)))))

(defn- sampled-edge [db bases {:keys [source target links live]}]
  (let [previous (bases [source])
        link     (first links)
        cols     (:cols (peek (:steps previous)))]
    (when-some [index (join/index-by-link cols source link)]
      (sampled-order db source previous link index (bases [target]) live))))

(defn- forward-choice
  [previous base {:keys [source target live links]}]
  (let [link (first links)
        cols (:cols (peek (:steps base)))]
    (when-some [index (join/index-by-link cols source link)]
      (let [rows (cost/estimate-scan-v-size (:size base) (:steps previous))
            fwd  (select (alternatives [source target] base link index previous
                                       [nil rows] true live))]
        (when (= :indexed (:kind fwd)) fwd)))))

(defn- reference-orders
  "Forward EAV work is priced per referencing row. It is a constant
  rival to both implementations of the reverse lookup. Decline when
  computing the forward size itself needs a coverage observation."
  [db bases reverse-edge forward-edge]
  (when-let [rev (sampled-edge db bases reverse-edge)]
    (let [{:keys [previous base]} rev
          {:keys [source target links]} forward-edge
          link (first links)]
      (when (and (= (:attr rev) (:attr link))
                 (not (::join/filtered-keys previous)))
        (when-let [fwd (forward-choice previous base forward-edge)]
          (let [input (assoc (order-input db rev) :rival source)
                price (:price input)
                fixed (assoc input :price
                             #(assoc (price %) :rival (:cost fwd)))
                [v]   (acquisition/search-orders [fixed])
                best  (finish-order input v)]
            (when evidence/*trace*
              (trace-orders! input best nil fwd)
              (evidence/trace-native-join!
                @(join/join-ledger db source link base previous)
                [nil (:result-size fwd)] (evidence/price-origin base)))
            {source fwd target best}))))))

(defn- whole-key-scan? [{:keys [previous index source link]}]
  (let [[step :as steps] (:steps previous)]
    (and (= 1 (count steps))
         (= :init (qplan/step-type step))
         (= index 1)
         (= (:attr step) (get (:attrs link) source))
         (not (:know-e? step))
         (nil? (:val step))
         (nil? (:pred step))
         (nil? (:range step)))))

(defn- finish-pair [left u right v]
  (let [a (finish-order left u)
        b (finish-order right v)]
    (when evidence/*trace* (trace-orders! left a right b))
    {(:source left) a (:source right) b}))

(defn- shared-orders
  "Both raw visit totals count exactly the same pairs. Compare the lower
  indexed cost and the lower legal hash cost at each common estimate.
  Use the cheaper initial producer to measure the total once."
  [a b]
  (let [[primary other] (if (<= (long (:size a)) (long (:size b)))
                          [a b] [b a])
        price (fn [v]
                (let [x     ((:price a) v)
                      y     ((:price b) v)
                      costs (merge-with min x y)]
                  (if pricing/*profile*
                    (with-meta costs {:plan-count (+ (count x) (count y))})
                    costs)))
        input (assoc primary :price price)
        [v]   (acquisition/search-orders [input])]
    (finish-pair primary v (assoc other :shared (:ledger primary)) v)))

(defn- equality-orders [db bases left right]
  (when-let [a (sampled-edge db bases left)]
    (when-let [b (sampled-edge db bases right)]
      (let [x  (:source a)
            y  (:source b)
            ia (assoc (order-input db a) :rival y)
            ib (assoc (order-input db b) :rival x)]
        (if (and (whole-key-scan? a)
                 (whole-key-scan? b)
                 (= (:mode ia) (:mode ib)))
          (shared-orders ia ib)
          (let [[u v] (acquisition/search-orders [ia ib])]
            (finish-pair ia u ib v)))))))

(defn competing-orders
  "Price both directions before the subset search discards either.
  The returned choices still go through normal DP binding and retry."
  [db bases edges]
  (when (and (= 2 (count edges))
             (every? #(and (some? (:semi-vars %))
                           (= 1 (count (:links %)))
                           (symbol? (:source %)))
                     edges))
    (let [[a b] (sort-by :source edges)
          kind  #(-> % :links first :type)]
      (when (and (= (:source a) (:target b))
                 (= (:source b) (:target a)))
        (let [orders (case [(kind a) (kind b)]
                       [:_ref :ref] (reference-orders db bases a b)
                       [:ref :_ref] (reference-orders db bases b a)
                       [:val-eq :val-eq] (equality-orders db bases a b)
                       nil)]
          (if-let [select! (and orders
                                (:replay-join pricing/*profile*))]
            (replay-orders select! orders)
            orders))))))

(defn- keyed-candidates
  [_ {:keys [kind previous input]}]
  (let [cols     (:cols (peek (:steps previous)))
        index    (qplan/find-index input cols)
        bindings (if (some? index) #{input} #{})]
    [(memo/->Candidate kind (assoc complete :bindings bindings) index)]))

(defn- keyed-price
  [{:keys [kind payload]} _
   {:keys [previous link db sources rules source target ratios build-cache
           live]}]
  (case kind
    :attribute-group
    (let [{:keys [cost size fields]} (scan/attribute-group-price previous link)]
      (assoc (->JoinChoice cost size kind link payload nil nil size
                           (set (:vars fields)) nil)
             :fields fields))
    :or-join
    (let [[visits rows :as estimates]
          (join/estimate-join-size db sources rules source link ratios
                                   build-cache previous nil target)
          cost (join/or-join-price previous link target visits)]
      (evidence/inherit-price
        (assoc (->JoinChoice cost rows kind link payload nil visits rows
                             (into (conj live (:tgt link)) (:free-vars link))
                             nil)
               :sources sources :rules rules :target target)
        estimates))))

(def ^:private keyed-family
  (assoc family :generate keyed-candidates :price keyed-price))

(defn- keyed-choice
  "Only a prefix that supplies the actual owner can drive this extension.
  Defer step construction until the prefix survives join-order pruning."
  [output {:keys [input] :as facts}]
  (let [demand (assoc complete :required-vars #{input})]
    (select (memo/frontier (memo/enumerate output demand facts keyed-family)))))

(defn attribute-group [previous output group]
  (keyed-choice output {:kind :attribute-group :previous previous
                        :input (:owner group)
                        :link (assoc group :type :attribute-group)}))

(defn or-join
  ([db sources rules ratios cache previous source output link target]
   (or-join db sources rules ratios cache previous source output link target
            #{}))
  ([db sources rules ratios cache previous source output link target live]
   (keyed-choice output {:kind :or-join :previous previous
                         :input (:bound-var link) :link link
                         :db db :sources sources :rules rules
                         :source source :target target :live live
                         :ratios ratios :build-cache cache})))

(defn finish-grouping
  "Keep group cardinality for either winner. Only the ordered prefix may
  offer runs to execution. Use the lower fanout to bound potential savings."
  [ordinary grouped]
  (let [hint    (:prefix-opportunity grouped)
        rows    (min (long (:size ordinary)) (long (:size grouped)))
        plain   (group-completion rows hint false)
        ordered (group-completion rows hint true)
        savings (+ (- (double (:grouping plain)) (double (:grouping ordered)))
                   (- (double (:enforcer plain)) (double (:enforcer ordered))))
        wins?   (<= (- (long (:cost grouped)) (long (:cost ordinary)))
                    savings)]
    (when trace/*trace*
      (trace/grouping! ordinary grouped plain ordered wins?))
    (assoc (if wins? grouped ordinary)
           :group-estimate {:consumer (:consumer hint)
                            :estimated-groups (:estimated-groups hint)
                            :witness-rows rows})))

(defn materialize
  "Bind after order pruning. A declined implementation leaves the search
  free to continue with another prefix."
  [db previous source output choice]
  (let [bound (memo/bind-plan
                (->JoinBinding db previous source output choice nil) family)]
    (when-let [id (::forced choice)]
      (if bound
        ((:replay-join pricing/*profile*) :bound id)
        (throw (ex-info "Join replay failed binding" {:id id}))))
    (if bound
      (do (when evidence/*trace* (evidence/trace-join-binding!))
          bound)
      (let [fallback (::fallback choice)
            retry    (when fallback
                       (memo/bind-plan
                         (->JoinBinding db previous source output fallback nil)
                         family))]
        (when evidence/*trace*
          (evidence/trace-join-retry! (:kind choice) (:kind fallback)
                                      (some? retry)))
        retry))))

(defn indexed-extension
  "Rebuild a fixed indexed suffix through the normal binding checks.
  Reordering cannot change the physical join or drop its target."
  [database previous source output link index base estimates]
  (let [demand (assoc complete :required-vars #{(:tgt link)})
        facts  (Extension. previous link index base estimates false)
        choice (price indexed demand facts)]
    (materialize database previous source output choice)))

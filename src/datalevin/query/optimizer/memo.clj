;;
;; Copyright (c) Huahai Yang. All rights reserved.
;; The use and distribution terms for this software are covered by the
;; Eclipse Public License 2.0 (https://opensource.org/license/epl-2-0)
;; which can be found in the file LICENSE at the root of this distribution.
;; By using this software in any fashion, you are agreeing to be bound by
;; the terms of this license.
;; You must not remove this notice, or any other, from this software.
;;
(ns ^:no-doc datalevin.query.optimizer.memo
  "Compare implementations of one logical population. Candidate families
  supply generation, pricing and lowering. This namespace owns legality,
  dominance, selection and retry."
  (:require
   [clojure.set :as set]
   [datalevin.query-util :as qu]
   [datalevin.query.access :as qaccess]
   [datalevin.query.optimizer.memo.cost :as cost]
   [datalevin.query.optimizer.requirements :as req]
   [datalevin.query.plan :as qplan]
   [datalevin.query.plan.physical-ir :as ir]))

(defn- quality-satisfies?
  [provided required]
  (or (nil? required)
      (= provided required)
      (and (= required :approximate)
           (= provided :exact))))

(defn- ordering-satisfies?
  [provided required]
  (let [provided (qu/ordering-terms provided)
        required (qu/ordering-terms required)]
    (or (empty? required)
        (and (<= (count required) (count provided))
             (= required (subvec provided 0 (count required)))))))

(defn- grouping-satisfies?
  "Grouping means that all rows for a key are contiguous. Ordering by a
  permutation of the group keys followed by more terms also supplies it."
  [provided keys]
  (or (empty? keys)
      (= keys (:grouping provided))
      (let [prefix (take (count keys)
                         (qu/ordering-terms (:ordering provided)))]
        (= keys (into #{} (map first) prefix)))))

(defn- matches-window?
  [provided required]
  (let [page (:window provided)]
    (or (nil? page)
        (and (vector? page)
             (= 2 (count page))
             (nat-int? (first page))
             (pos-int? (second page))
             (not (:complete? provided))
             (not (contains? (:capabilities provided) :complete))
             (if-let [requested (:window required)]
               (and (= page requested)
                    (or (nil? (:offset required))
                        (= (first page) (:offset required)))
                    (or (nil? (:limit required))
                        (= (second page) (:limit required))))
               (= page [(or (:offset required) 0) (:limit required)]))))))

(defn properties-satisfy?
  "Return true when provided physical properties are a superset of required
   properties for one logical subset."
  [provided required]
  (and (req/covers? provided required)
       (matches-window? provided required)
       (or (nil? (:grouping required))
           (grouping-satisfies? provided (:grouping required)))
       (or (nil? (:ordering required))
           (ordering-satisfies? (:ordering provided) (:ordering required)))
       (or (not (:resumable? required)) (:resumable? provided))
       (or (not (:complete? required)) (:complete? provided))
       (quality-satisfies? (:quality provided) (:quality required))
       (or (nil? (:capabilities required))
           (set/subset? (:capabilities required) (:capabilities provided)))))

(defn- useful? [{:keys [preference]} expected]
  (and (seq preference)
       (properties-satisfy? expected preference)))

(defn opportunity
  "A prediction can justify keeping an alternative. It never supplies
  a required property. The consumer must verify the realized input."
  [consumer expected]
  (when (useful? consumer expected)
    {:consumer consumer :expected expected}))

(defn prefix-opportunity
  "Only a prediction matching the scoped consumer merits a rival slot."
  [prefix]
  (when-let [{:keys [consumer expected] :as hint} (:prefix-opportunity prefix)]
    (when (useful? consumer expected) hint)))

(defn- single-finish [plan]
  (when (= 1 (count plan))
    (let [components (val (first plan))]
      (when (= 1 (count components))
        (last (first components))))))

(defn grouped-opportunity
  "Only the final prefix of a single component can deliver groups to this
  consumer. Recheck the complete basis and window on a cached plan."
  [parsed plan]
  (when-let [hint (prefix-opportunity (single-finish plan))]
    (when (= (:consumer hint) (req/grouped-count parsed))
      hint)))

(defn group-estimate
  "Cardinality survives losing order. It never authorizes ordered execution."
  [parsed plan]
  (let [finish (single-finish plan)
        hint   (prefix-opportunity finish)]
    (when-let [estimate (or (:group-estimate finish) hint)]
      (when (= (:consumer estimate) (req/grouped-count parsed))
        (assoc estimate :ordered? (and (= (:consumer hint) (:consumer estimate))
                                       (not (:reorder? hint))))))))

(defn- alternative-dominates?
  [left right]
  (and (= (:logical-key left) (:logical-key right))
       (if (and (instance? Long (:cost left))
                (instance? Long (:cost right)))
         (<= (long (:cost left)) (long (:cost right)))
         (<= (double (:cost left)) (double (:cost right))))
       (<= (long (:size left)) (long (:size right)))
       (or (identical? (:properties left) (:properties right))
           (and (or (nil? (:opportunity (:properties right)))
                    (= (:opportunity (:properties right))
                       (:opportunity (:properties left))))
                (properties-satisfy? (:properties left)
                                     (:properties right))))))

(defn retain
  "Keep the nondominated alternatives for one consumer. Retain the
  earlier choice when two candidates dominate each other."
  [dominates? alternatives candidate]
  (case (count alternatives)
    0 [candidate]
    1 (let [best (first alternatives)]
        (cond
          (dominates? best candidate) [best]
          (dominates? candidate best) [candidate]
          :else [best candidate]))
    (if (some #(dominates? % candidate) alternatives)
      (vec alternatives)
      (conj
        (into [] (remove #(dominates? candidate %)) alternatives)
        candidate))))

(defn retain-property-alternative
  "Retain a Pareto frontier for alternatives implementing one logical
  subset. Cheaper alternatives with a property superset dominate."
  [alternatives candidate]
  (retain alternative-dominates? alternatives candidate))

(defn- delivery-satisfies?
  "An incomplete stream needs a proof for the requested finite window."
  [props demand]
  (boolean
    (and (properties-satisfy? props (req/producer-demand props demand))
         (or (:complete? props)
             (:window props)
             (qaccess/adaptive-top-k-properties?
               (:ordering props) (:capabilities props) demand)))))

(defn alternative-satisfies?
  [candidate demand]
  (delivery-satisfies? (:properties candidate) demand))

(defrecord Candidate [kind properties payload])

(defn- priced
  [key candidate estimate]
  ;; A cost model cannot change a candidate's scope or delivered properties.
  ;; Compact choices can carry their own price until a search layer closes.
  (let [plan (get estimate :plan estimate)
        work (:cost-breakdown estimate)]
    (cond-> (qplan/->PlanAlternative
              (:kind candidate) key (:properties candidate) plan
              (:cost estimate) (:size estimate) nil)
      work (assoc :cost-breakdown work))))

(defn enumerate
  "Return legal, priced alternatives without building executable plans.
  A search may prune many orders before it needs to bind any of them."
  ([key demand evidence family]
   (enumerate key demand evidence family nil))
  ([key demand evidence {:keys [generate price]} rejected]
   (reduce
     (fn [plans candidate]
       (if (alternative-satisfies? candidate demand)
         (conj plans (priced key candidate (price candidate demand evidence)))
         (do
           (when rejected
             (vswap! rejected conj {:kind (:kind candidate)
                                    :reason :unsatisfied-properties}))
           plans)))
     [] (generate demand evidence))))

(defn frontier [plans]
  (if (< (count plans) 2)
    plans
    (reduce retain-property-alternative [] plans)))

(defn cheaper
  "Prefer the first alternative on a cost tie."
  [left right]
  (cost/cheaper left right))

(defn prefer-prefix
  "Compare equivalent prefixes on cost, then rows, then traversal order."
  [left right]
  (if (= (:cost left) (:cost right))
    (if (< (long (:size right)) (long (:size left))) right left)
    (cheaper left right)))

(defn earlier-check?
  "A prefix can offer an earlier legal site for a particular occurrence.
  Unbound occurrences have no site yet. This is a reason to retain a rival,
  never permission to omit a check."
  [candidate incumbent]
  (when-let [sites (::check-sites candidate)]
    (let [other (::check-sites incumbent)]
      (loop [i 0]
        (when (< i (count sites))
          (let [site (nth sites i)
                prev (get other i)]
            (if (and site
                     (or (nil? prev) (< (long site) (long prev))))
              true
              (recur (inc i)))))))))

(defn- useful-rival? [candidate incumbent]
  (or (and (prefix-opportunity candidate)
           (not (prefix-opportunity incumbent)))
      (earlier-check? candidate incumbent)))

(defn prefixes [best]
  (if-let [rival (::rival best)] [best rival] [best]))

(defn- offer-rival
  [prefer smaller best other]
  (let [saved (::rival best)
        keep? (cond
                (useful-rival? other best)
                (or (not (useful-rival? saved best))
                    (let [earlier? (earlier-check? other saved)
                          later?   (earlier-check? saved other)]
                      (if (= (boolean earlier?) (boolean later?))
                        (identical? other (prefer saved other))
                        earlier?)))

                (>= (long (:size other)) (long (:size best))) false
                (nil? saved) true
                (useful-rival? saved best) false
                :else (identical? other (smaller saved other)))]
    (if keep? (assoc best ::rival (dissoc other ::rival)) best)))

(defn retain-rival
  "Reserve at most one alternative per subset. Prefer a useful property
  missing from the winner, otherwise keep its smaller rival. Each entry
  owns its predecessor."
  ([prefer best loser]
   (retain-rival prefer prefer-prefix best loser))
  ([prefer smaller best loser]
   (let [best (offer-rival prefer smaller best loser)]
     (if-let [other (::rival loser)]
       (offer-rival prefer smaller best other)
       best))))

(defn merge-prefixes
  ([prefer left right]
   (merge-prefixes prefer prefer-prefix left right))
  ([prefer smaller left right]
   (if (identical? left (prefer left right))
     (retain-rival prefer smaller left right)
     (retain-rival prefer smaller right left))))

(defn winner [frontier]
  (cost/winner frontier))

(defn choose-realized
  "Compare already bound alternatives for the same consumer. Apply the
  switching margin only to legal rivals and keep the incumbent on ties."
  [demand incumbent rivals ^double margin]
  (let [legal? #(alternative-satisfies? % demand)
        base   (when (legal? incumbent) incumbent)
        best   (winner (filterv legal? rivals))]
    (cond
      (nil? base) best
      (nil? best) base
      (< (double (:cost best)) (- (double (:cost base)) margin)) best
      :else base)))

(defn- bound-satisfies? [{:keys [plan properties] :as prior} demand]
  (and (alternative-satisfies? prior demand)
       (or (not (contains? plan :delivery))
           (let [actual (:delivery plan)]
             (and (properties-satisfy? actual properties)
                  (delivery-satisfies? actual demand))))))

(defn compare-window
  "Offer a bound page to the selected access or ordinary implementation
  of the same query. Both searches have already retried failed lowerings.
  Keep the ordinary baseline and the existing winner on a tie."
  [incumbent page]
  (let [current (:selected incumbent)
        offered (:selected page)
        actual  (get-in offered [:plan :delivery])
        key     (:logical-key incumbent)
        request (:demand incumbent)
        demand  (:demand page)
        ;; Raw rows may still need a tuple layout. Keep every other
        ;; obligation of the original consumer, including hidden witnesses.
        common  (cond-> (assoc request :result-processor? true)
                  (nil? (:tuple-columns request))
                  (assoc :tuple-columns (:tuple-columns demand)))]
    (when (and current
               (:window actual)
               (not (:complete? request))
               (= (:quality demand) (:quality request))
               (= (:required-vars demand) (:required-vars request))
               (= (:ordering demand) (:ordering request))
               (= (:limit demand) (:limit request))
               (= (or (:offset demand) 0) (or (:offset request) 0))
               (bound-satisfies? current common)
               (properties-satisfy? actual (:properties offered))
               (delivery-satisfies? actual demand)
               (delivery-satisfies? actual common))
      (let [candidate (assoc offered :logical-key key :properties actual)
            frontier  (retain-property-alternative
                        (:frontier incumbent) candidate)]
        (assoc incumbent
               :demand common
               :alternatives (conj (:alternatives incumbent) candidate)
               :frontier frontier
               :selected (cheaper current candidate))))))

(defn smaller-rival
  "Keep one strictly smaller alternative when the next extension can
  still recover its higher cost. Do not depend on generation order."
  [best frontier]
  (when (< 1 (count frontier))
    (reduce (fn [rival candidate]
              (if (< (long (:size candidate)) (long (:size best)))
                (if rival (prefer-prefix rival candidate) candidate)
                rival))
            nil frontier)))

(defn bind-plan
  "Lower a retained choice and validate its IR before binding runtime data."
  [plan {:keys [lower bind]}]
  (when-let [program (lower plan)]
    (when-let [analysis (ir/analyze program)]
      (bind (assoc plan :physical-ir program) analysis))))

(defn- implement
  "A family may supply an already executable incumbent. Families that
  lower the incumbent use the same validation and retry as every rival."
  [{:keys [kind plan properties] :as best} demand
   {:keys [bound-properties] :as family}]
  (if (and (= :conventional kind)
           (not (:lower-conventional? family)))
    best
    (when-let [bound (bind-plan plan family)]
      ;; Property coverage alone cannot prove that a partial stream
      ;; delivers the requested page. Recheck the bound producer itself.
      (when (or (nil? bound-properties)
                (when-let [actual (bound-properties bound)]
                  (and (properties-satisfy? actual properties)
                       (delivery-satisfies? actual demand))))
        (assoc best :plan bound)))))

(def ^:dynamic *select-plan*
  "Test hook receiving a decision key, winner and executable alternatives.
  Return one of those choices. Callers must isolate the plan cache."
  nil)

(defn- select-implementation
  [key selected prior rival plans demand family]
  ;; Reuse the already bound winner. Rejected lowerings must never become
  ;; executable just because a test requested another plan.
  (let [winner (if (identical? selected prior) prior rival)
        others (cond-> plans prior (conj prior))]
    (*select-plan*
      key selected
      (keep (fn [offer]
              (when-not (identical? offer winner)
                (if (identical? offer prior)
                  prior
                  (implement offer demand family))))
            (sort-by :cost others)))))

(defn- search
  [key demand evidence family incumbent]
  (let [prior    (:selected incumbent)
        declined (volatile! (vec (:rejected incumbent)))
        offers   (enumerate key demand evidence family declined)]
    (loop [plans    offers
           rejected @declined]
      (let [retained (frontier plans)
            rival    (winner retained)
            keep?    (and prior
                          (or (nil? rival)
                              (identical? prior (cheaper prior rival))))
            best     (if keep?
                       prior
                       (when rival (implement rival demand family)))
            selected (if (and *select-plan*
                              best
                              (or (next plans) (and prior rival)))
                       (select-implementation key best prior rival plans
                                              demand family)
                       best)]
        (cond
          selected
          (if prior
            (let [all (into (:alternatives incumbent) plans)
                  f   (into (:frontier incumbent) retained)]
              (assoc incumbent :demand demand :alternatives all
                     :selected selected :frontier (frontier f)
                     :rejected rejected))
            (assoc (qplan/->PropertyMemo key demand plans selected
                                         {key retained})
                   :frontier retained :rejected rejected))

          rival
          (recur (filterv #(not (identical? % rival)) plans)
                 (conj rejected {:kind (:kind rival)
                                 :reason :unsupported-lowering})))))))

(defn optimize
  "Price legal choices, then lower only the winner. A failed lowering
  leaves even previously dominated alternatives available for retry."
  [key demand evidence family]
  (search key demand evidence family nil))

(defn extend-root
  "Retain the bound incumbent and its fallback. Compare new candidates
  against its original price. Ties and failed lowerings keep the incumbent."
  [incumbent demand evidence family]
  (when (bound-satisfies? (:selected incumbent) demand)
    (search (:logical-key incumbent) demand evidence family incumbent)))

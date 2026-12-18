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
   [datalevin.query.optimizer.estimates
    :refer [add-plan-cost estimate-hash-join-cost top-k-enforcer-cost]]
   [datalevin.query.optimizer.evidence :as evidence]
   [datalevin.query.optimizer.memo :as memo]
   [datalevin.query.optimizer.plan-build.join :as join]
   [datalevin.query.optimizer.plan-build.scan :as scan]
   [datalevin.query.optimizer.population :as population]
   [datalevin.query.optimizer.producer-trace :as trace]
   [datalevin.query.plan :as qplan]
   [datalevin.query.plan.alternative-ir :as ir]))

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

(defn- ordered-base [db plan hint]
  (let [consumer (:consumer hint)
        init     (first (:steps plan))
        prior    (when (and (:ordering consumer)
                            (= (:key consumer) (second (:vars init))))
                   (evidence/distinct-values db (:attr init) :grouping))
        groups   (min (long (:size plan)) (long (or prior Long/MAX_VALUE)))]
    (assoc plan :prefix-opportunity (assoc hint :estimated-groups groups))))

(defn- retain-group-scan [db schema entity node base hint]
  (if-let [proposed (::scan/alternative node)]
    (let [group   (get-in hint [:consumer :key])
          scan    (scan/group-scan db schema entity node base group)
          bounded (when (and scan
                             (evidence/revision db))
                    (scan/group-membership node base scan))
          ;; Same bindings, witness population, order opportunity and
          ;; row estimate. Every suffix charges these two starts equally.
          other   (if bounded (memo/prefer-prefix scan bounded) scan)]
      (when trace/*trace*
        (trace/bases! entity group base proposed scan bounded other))
      (if other
        (let [ctx   (::population/context base)
              rival (cond-> (ordered-base db other hint)
                      ctx (assoc ::population/context ctx))]
          (memo/retain-rival memo/prefer-prefix base rival))
        base))
    base))

(defn ordered-bases
  "Retain one useful alternative as a starting prefix only. AVE order is
  a prediction through an EAV filter. The consumer must verify actual order."
  [database bases consumer nodes]
  (let [schema (db/-schema database)
        group  (:key consumer)
        hint   (memo/opportunity consumer {:ordering [group :asc]})]
    (update-vals
      bases
      (fn [{:keys [steps] :as base}]
        (let [{:keys [vars attr val range know-e?]} (first steps)
              [entity value] vars]
          (cond
            (or (nil? hint) know-e?) base
            (and (= 1 (count steps))
                 (or (and (= entity group)
                          (some? val))
                     (and (= value group)
                          (<= (count range) 1)
                          (#{:db.type/long :db.type/ref}
                            (get-in schema [attr :db/valueType])))))
            (ordered-base database base hint)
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

(defn- candidates
  [demand ^Extension facts]
  (let [previous (.-previous facts)
        size     (long (:size previous))
        hash?    (and (.-base facts)
                      (#{:_ref :val-eq} (:type (.-link facts)))
                      (<= (long c/hash-join-min-input-size) size))
        semi?    (and (.-leaf facts)
                      (< size (long (nth (.-estimates facts) 1))))]
    ;; All extensions preserve the prefix. Compare only live target
    ;; bindings. An existence test can supply those from the prefix alone.
    (if-let [live (:required-vars demand)]
      (let [visible (comp (map scan/col-var) (filter live))
            kept    (into #{} visible (:cols (peek (:steps previous))))
            target  (:cols (peek (:steps (.-base facts))))
            props   (assoc complete :bindings (into kept visible target))]
        (cond-> [(assoc indexed :properties props)]
          hash? (conj (assoc hashed :properties props))
          semi? (conj (assoc semi :properties
                             (assoc complete :bindings kept)))))
      (if hash?
        (if semi? all-leaf expansions)
        (if semi? index-leaf index-only)))))

(defn- generate [demand ^Extension facts]
  (let [choices (candidates demand facts)]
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

(defn- price
  [candidate demand ^Extension facts]
  (let [kind      (:kind candidate)
        previous  (.-previous facts)
        link      (.-link facts)
        base      (.-base facts)
        estimates (.-estimates facts)
        visits    (nth estimates 0)
        rows      (nth estimates 1)
        cost      (if (= kind :hash)
                    (add-plan-cost (:cost previous) (or (:cost base) 0)
                                   (hash-join-work previous base rows))
                    (join/indexed-join-cost previous link base visits))
        semi?     (= kind :semi)
        size      (if semi? (:size previous) rows)]
    (evidence/inherit-price
      (->JoinChoice cost size kind link (.-index facts) base visits rows
                    (:required-vars demand)
                    (:opportunity (:properties candidate)))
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
                    (join/index-semi-join-plan
                      db previous source link output base visits rows)
                    :index-join
                    (join/e-plan
                      db previous key source link output base visits rows))
            after (:cols (peek (:steps plan)))]
        (when (and plan
                   (preserves-prefix? before after)
                   (join/prefix-supplies-vars? after (.-required-vars choice)))
          (assoc plan :join-ir (.-physical-ir input)))))))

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

(defn prefer-grouping?
  "Charge the unordered consumer for retaining a group key per witness.
  Both plans still deduplicate witnesses. Use the lower row estimate so
  a disagreement on fanout cannot inflate the credit."
  [ordinary grouped]
  (let [hint     (:prefix-opportunity grouped)
        consumer (:consumer hint)
        rows     (min (long (:size ordinary)) (long (:size grouped)))
        groups   (min rows (long (or (:estimated-groups hint) rows)))
        work     (* (double rows) (double c/magic-cost-hash-join-output-cell))
        sort     (double (top-k-enforcer-cost groups consumer))
        saved    (if (= [(:key-column consumer) :asc] (:ordering consumer))
                   sort 0.0)
        wins?    (<= (- (long (:cost grouped)) (long (:cost ordinary)))
                     (+ work saved))]
    (when trace/*trace*
      (trace/grouping! ordinary grouped work sort saved wins?))
    wins?))

(defn materialize
  "Bind after order pruning. A declined implementation leaves the search
  free to continue with another prefix."
  [db previous source output choice]
  (memo/bind-plan (->JoinBinding db previous source output choice nil)
                  family))

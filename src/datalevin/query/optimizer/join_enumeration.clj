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
   [datalevin.query.optimizer.estimates
    :refer [add-plan-cost estimate-hash-join-cost]]
   [datalevin.query.optimizer.evidence :as evidence]
   [datalevin.query.optimizer.memo :as memo]
   [datalevin.query.optimizer.plan-build.join :as join]
   [datalevin.query.optimizer.plan-build.scan :as scan]
   [datalevin.query.plan.alternative-ir :as ir]))

(deftype ^:private Extension [previous link index base estimates leaf])
(defrecord ^:private JoinBinding
    [db previous source output choice physical-ir])
(defrecord ^:private JoinChoice
    [cost size kind link index base e-size result-size])

(defn choice? [choice] (instance? JoinChoice choice))

(def ^:private complete {:complete? true :quality :exact})
(def ^:private indexed (memo/->Candidate :indexed complete nil))
(def ^:private hashed (memo/->Candidate :hash complete nil))
(def ^:private semi (memo/->Candidate :semi complete nil))

;; Most edges have no live target variables to check. Their declarations
;; are independent of the prefix, database and cardinality estimates.
(def ^:private index-only [indexed])
(def ^:private expansions [indexed hashed])
(def ^:private index-leaf [indexed semi])
(def ^:private all-leaf [indexed hashed semi])

(defn- generate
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
      ;; The graph derives live from the target's output columns.
      (let [props (assoc complete :bindings live)
            full  (cond-> [(assoc indexed :properties props)]
                    hash? (conj (assoc hashed :properties props)))]
        (if semi?
          (let [cols  (-> previous :steps peek :cols)
                kept  (into #{} (comp (map scan/col-var) (filter live)) cols)
                props (assoc complete :bindings kept)]
            (conj full (assoc semi :properties props)))
          full))
      (if hash?
        (if semi? all-leaf expansions)
        (if semi? index-leaf index-only)))))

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
  [candidate _ ^Extension facts]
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
      (->JoinChoice cost size kind link (.-index facts) base visits rows)
      (if semi? previous estimates))))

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
        plan        (case kernel
                      :hash-join
                      (join/hash-join-plan
                        db previous source link output base rows)
                      :semi-join
                      (join/index-semi-join-plan
                        db previous source link output base visits rows)
                      :index-join
                      (join/e-plan
                        db previous key source link output base visits rows))]
    (when plan (assoc plan :join-ir (.-physical-ir input)))))

(def ^:private family
  {:generate generate :price price :lower ir/join :bind bind-join})

(defn alternatives
  "Share one cardinality observation across all implementations. Nil
  leaf-vars requires expansion. An empty collection permits existence."
  [output previous link index base estimates leaf-vars]
  (let [demand (cond-> complete
                 (seq leaf-vars) (assoc :required-vars (set leaf-vars)))
        facts  (Extension. previous link index base estimates
                           (some? leaf-vars))]
    (memo/frontier (memo/enumerate output demand facts family))))

(defn materialize
  "Bind an implementation after order pruning. Native join instructions
  are total for the admitted link types and a resolved prefix key."
  [db previous source output choice]
  (or (memo/bind-plan (->JoinBinding db previous source output choice nil)
                      family)
      (throw (ex-info "Invalid native join extension"
                      {:kind (:kind choice) :link (:type (:link choice))
                       :index (:index choice)}))))
